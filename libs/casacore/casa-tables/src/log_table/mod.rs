// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA-compatible logging sinks and `tracing` integration.
//!
//! The instrumentation facade for workspace code is [`tracing`]. This module
//! owns the CASA-specific priority model, log-table serialization, and sink
//! / layer building blocks. CLI flag/environment configuration and global
//! subscriber initialization belong to `casars-cli`.
//!
//! An event's fields follow its message as `name=value`, separated by
//! spaces: a string value containing whitespace, or an empty one, is
//! written as a quoted Rust string literal, a `?` value as its `Debug` form
//! (quoted for strings) and a `%` value as its `Display` form.

use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{ColumnSchema, ColumnType, DataManagerKind, Table, TableInfo, TableOptions};
use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use thiserror::Error;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, Filter};
use tracing_subscriber::registry::LookupSpan;

mod replay;

pub use replay::replay_info_record;

const UNIX_EPOCH_MJD_DAYS: f64 = 40587.0;
const SECONDS_PER_DAY: f64 = 86400.0;
const LOG_TABLE_README: &str = "Repository for software-generated logging messages";
const TIME_COLUMN_COMMENT: &str = "MJD in seconds";

/// CASA/casacore log-message priority, in ascending severity order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CasaPriority {
    /// Most verbose debugging level, DEBUGGING.
    Debugging,
    /// Detailed debugging level, DEBUG2.
    Debug2,
    /// Routine debugging level, DEBUG1.
    Debug1,
    /// Most verbose informational level, INFO5.
    Info5,
    /// Detailed informational level, INFO4.
    Info4,
    /// Informational detail level INFO3.
    Info3,
    /// Informational detail level INFO2.
    Info2,
    /// Informational detail level INFO1, immediately below INFO.
    Info1,
    /// Default informational level for routine messages.
    Info,
    /// Warning for a recoverable problem.
    Warn,
    /// Highest severity for a failed operation.
    Severe,
}

impl CasaPriority {
    /// All CASA priorities in ascending severity order.
    pub const ALL: [Self; 11] = [
        Self::Debugging,
        Self::Debug2,
        Self::Debug1,
        Self::Info5,
        Self::Info4,
        Self::Info3,
        Self::Info2,
        Self::Info1,
        Self::Info,
        Self::Warn,
        Self::Severe,
    ];

    /// Return the exact string persisted by casacore `LogMessage::toString`.
    pub fn as_casa_str(self) -> &'static str {
        match self {
            Self::Debugging => "DEBUGGING",
            Self::Debug2 => "DEBUG2",
            Self::Debug1 => "DEBUG1",
            Self::Info5 => "INFO5",
            Self::Info4 => "INFO4",
            Self::Info3 => "INFO3",
            Self::Info2 => "INFO2",
            Self::Info1 => "INFO1",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Severe => "SEVERE",
        }
    }

    /// Map a `tracing` level to the default CASA priority.
    pub fn from_tracing_level(level: &Level) -> Self {
        match *level {
            Level::ERROR => Self::Severe,
            Level::WARN => Self::Warn,
            Level::INFO => Self::Info,
            Level::DEBUG => Self::Debug1,
            Level::TRACE => Self::Debugging,
        }
    }
}

impl fmt::Display for CasaPriority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_casa_str())
    }
}

impl FromStr for CasaPriority {
    type Err = CasaLoggingError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_uppercase().as_str() {
            "DEBUGGING" | "TRACE" => Ok(Self::Debugging),
            "DEBUG2" => Ok(Self::Debug2),
            "DEBUG1" | "DEBUG" => Ok(Self::Debug1),
            "INFO5" => Ok(Self::Info5),
            "INFO4" => Ok(Self::Info4),
            "INFO3" => Ok(Self::Info3),
            "INFO2" => Ok(Self::Info2),
            "INFO1" => Ok(Self::Info1),
            "INFO" | "NORMAL" => Ok(Self::Info),
            "WARN" | "WARNING" => Ok(Self::Warn),
            "SEVERE" | "ERROR" => Ok(Self::Severe),
            other => Err(CasaLoggingError::InvalidPriority(other.to_string())),
        }
    }
}

/// A CASA log record ready for sink delivery.
#[derive(Debug, Clone, PartialEq)]
pub struct CasaLogRecord {
    /// Timestamp in seconds since MJD zero as stored in a CASA log table.
    pub time_mjd_seconds: f64,
    /// Severity used to filter and label the record.
    pub priority: CasaPriority,
    /// Text of the log entry.
    pub message: String,
    /// Origin or source location supplied by the caller.
    pub location: String,
    /// CASA object identifier, or an empty string for a source without one.
    pub object_id: String,
}

impl CasaLogRecord {
    /// Create a record with the current wall-clock timestamp.
    pub fn new(
        priority: CasaPriority,
        message: impl Into<String>,
        location: impl Into<String>,
    ) -> Self {
        Self {
            time_mjd_seconds: system_time_to_mjd_seconds(SystemTime::now()),
            priority,
            message: trim_message(message.into()),
            location: location.into(),
            object_id: String::new(),
        }
    }

    /// Attach a CASA object id string.
    pub fn with_object_id(mut self, object_id: impl Into<String>) -> Self {
        self.object_id = object_id.into();
        self
    }
}

/// A reusable scalar Boolean TaQL predicate over the five CASA log columns.
pub struct LogFilterTaql(crate::taql::RecordExpression);

impl LogFilterTaql {
    /// Parse a filter such as `PRIORITY == 'WARN' && LOCATION == 'gaincal'`.
    ///
    /// # Errors
    /// Returns a syntax error for invalid expressions. Field names and
    /// result types are checked at evaluation.
    pub fn parse(source: &str) -> Result<Self, crate::taql::TaqlError> {
        crate::taql::RecordExpression::parse(source).map(Self)
    }

    /// Test a message using the same values that the log table stores.
    ///
    /// # Errors
    /// Returns an error for invalid fields, evaluation errors or a result
    /// other than a scalar Boolean.
    pub fn matches(&self, message: &CasaLogRecord) -> Result<bool, crate::taql::TaqlError> {
        self.0.matches(&log_record_to_row(message))
    }
}

/// Convert `SystemTime` to CASA TableLogSink TIME units: MJD seconds UTC.
pub fn system_time_to_mjd_seconds(time: SystemTime) -> f64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_secs_f64() + UNIX_EPOCH_MJD_DAYS * SECONDS_PER_DAY,
        Err(error) => UNIX_EPOCH_MJD_DAYS * SECONDS_PER_DAY - error.duration().as_secs_f64(),
    }
}

fn trim_message(mut message: String) -> String {
    while message.ends_with('\n') || message.ends_with('\r') {
        message.pop();
    }
    message
}

/// Errors produced by CASA logging setup, sinks, and table serialization.
#[derive(Debug, Error)]
pub enum CasaLoggingError {
    #[error("invalid CASA log priority {0:?}")]
    /// Unrecognized CASA priority spelling.
    InvalidPriority(String),
    #[error("log table schema is missing required column {0}")]
    /// A column required by the CASA log schema is absent.
    MissingColumn(&'static str),
    #[error("log table has incompatible TableInfo type {0:?}")]
    /// Table type or subtype is incompatible with a CASA log table.
    IncompatibleTableInfo(String),
    #[error("log table column {column} has incompatible type")]
    /// A required log column has an incompatible schema.
    IncompatibleColumn {
        /// Name of the incompatible column.
        column: &'static str,
    },
    #[error("sink lock was poisoned")]
    /// A logging sink's shared state was poisoned.
    PoisonedLock,
    #[error("log write failed: {0}")]
    /// The underlying writer could not accept or flush a record.
    Write(#[source] std::io::Error),
    #[error("table error: {0}")]
    /// Opening, validating, or updating the backing table failed.
    Table(#[from] crate::TableError),
}

/// Runtime sink for CASA log records.
pub trait CasaLogSink: Send + Sync {
    /// Reports whether this sink accepts records at the given priority.
    fn enabled(&self, priority: CasaPriority) -> bool;
    /// Submits one record to the sink and returns any write or buffering error.
    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError>;
    /// Drains buffered records to the sink's destination. Returns an error if the flush fails.
    fn flush(&self) -> Result<(), CasaLoggingError>;
}

/// Sink that discards every record.
#[derive(Debug, Default)]
pub struct NullSink;

impl CasaLogSink for NullSink {
    fn enabled(&self, _priority: CasaPriority) -> bool {
        false
    }

    fn write(&self, _record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        Ok(())
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        Ok(())
    }
}

/// In-memory sink for tests and embedded callers.
#[derive(Debug)]
pub struct MemorySink {
    threshold: CasaPriority,
    records: Mutex<Vec<CasaLogRecord>>,
}

impl MemorySink {
    /// Creates an empty in-memory sink with the given minimum accepted priority.
    pub fn new(threshold: CasaPriority) -> Self {
        Self {
            threshold,
            records: Mutex::new(Vec::new()),
        }
    }

    /// Returns an owned snapshot of accepted records in insertion order. A poisoned lock returns an
    /// error.
    pub fn records(&self) -> Result<Vec<CasaLogRecord>, CasaLoggingError> {
        Ok(self
            .records
            .lock()
            .map_err(|_| CasaLoggingError::PoisonedLock)?
            .clone())
    }
}

impl CasaLogSink for MemorySink {
    fn enabled(&self, priority: CasaPriority) -> bool {
        priority >= self.threshold
    }

    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        if self.enabled(record.priority) {
            self.records
                .lock()
                .map_err(|_| CasaLoggingError::PoisonedLock)?
                .push(record.clone());
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        Ok(())
    }
}

/// Stderr sink with CASA-like text formatting.
#[derive(Debug)]
pub struct StderrSink {
    threshold: CasaPriority,
}

impl StderrSink {
    /// Creates a terminal sink with the given minimum accepted priority.
    pub fn new(threshold: CasaPriority) -> Self {
        Self { threshold }
    }
}

impl CasaLogSink for StderrSink {
    fn enabled(&self, priority: CasaPriority) -> bool {
        priority >= self.threshold
    }

    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        if self.enabled(record.priority) {
            eprintln!("{}", text_line(record));
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        Ok(())
    }
}

/// A record as the text sinks write it: priority, location, message.
fn text_line(record: &CasaLogRecord) -> String {
    format!(
        "{} {} {}",
        record.priority.as_casa_str(),
        record.location,
        record.message
    )
}

/// Sink writing [`StderrSink`]'s text lines to a writer its owner shares,
/// such as the standard error a task binary's `main` hands the task front
/// end, so the owner's own lines and the log interleave in one stream.
pub struct WriterSink<W> {
    threshold: CasaPriority,
    writer: Arc<Mutex<W>>,
}

impl<W> WriterSink<W> {
    /// Wraps a writer shared with the caller. The sink filters records below the minimum priority
    /// and locks the writer during access.
    pub fn new(writer: Arc<Mutex<W>>, threshold: CasaPriority) -> Self {
        Self { threshold, writer }
    }
}

impl<W: std::io::Write + Send> CasaLogSink for WriterSink<W> {
    fn enabled(&self, priority: CasaPriority) -> bool {
        priority >= self.threshold
    }

    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        if self.enabled(record.priority) {
            let mut writer = self
                .writer
                .lock()
                .map_err(|_| CasaLoggingError::PoisonedLock)?;
            let line = text_line(record) + "\n";
            std::io::Write::write_all(&mut *writer, line.as_bytes())
                .map_err(CasaLoggingError::Write)?;
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| CasaLoggingError::PoisonedLock)?;
        std::io::Write::flush(&mut *writer).map_err(CasaLoggingError::Write)
    }
}

/// Fan-out sink that writes each record to all child sinks.
#[derive(Default)]
pub struct CompositeSink {
    sinks: Vec<Arc<dyn CasaLogSink>>,
}

impl CompositeSink {
    /// Combines the supplied sinks, retaining their individual priority filters.
    pub fn new(sinks: Vec<Arc<dyn CasaLogSink>>) -> Self {
        Self { sinks }
    }
}

impl CasaLogSink for CompositeSink {
    fn enabled(&self, priority: CasaPriority) -> bool {
        self.sinks.iter().any(|sink| sink.enabled(priority))
    }

    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        let mut first_error = None;
        for sink in &self.sinks {
            if sink.enabled(record.priority)
                && let Err(error) = sink.write(record)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        let mut first_error = None;
        for sink in &self.sinks {
            if let Err(error) = sink.flush()
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// Open mode for CASA log-table sinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableLogOpenMode {
    /// Creates a log table when absent or appends to a compatible one.
    CreateOrAppend,
    /// Requires a new log table at the specified path.
    CreateNew,
    /// Requires an existing compatible log table.
    AppendExisting,
}

thread_local! {
    static IN_LOG_TABLE_FLUSH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct FlushGuard {
    previous: bool,
}

impl FlushGuard {
    fn enter() -> Self {
        let previous = IN_LOG_TABLE_FLUSH.with(|flag| flag.replace(true));
        Self { previous }
    }
}

impl Drop for FlushGuard {
    fn drop(&mut self) {
        IN_LOG_TABLE_FLUSH.with(|flag| flag.set(self.previous));
    }
}

fn in_log_table_flush() -> bool {
    IN_LOG_TABLE_FLUSH.with(std::cell::Cell::get)
}

#[derive(Debug, Default)]
struct FlushState {
    created: bool,
}

/// Buffered sink that writes casacore `TableLogSink` compatible rows.
#[derive(Debug)]
pub struct CasaTableLogSink {
    path: PathBuf,
    threshold: CasaPriority,
    mode: TableLogOpenMode,
    pending: Mutex<Vec<CasaLogRecord>>,
    flush_state: Mutex<FlushState>,
}

impl CasaTableLogSink {
    /// Creates a buffered sink for a CASA log-table path, priority threshold, and open policy.
    pub fn new(path: impl Into<PathBuf>, threshold: CasaPriority, mode: TableLogOpenMode) -> Self {
        Self {
            path: path.into(),
            threshold,
            mode,
            pending: Mutex::new(Vec::new()),
            flush_state: Mutex::new(FlushState::default()),
        }
    }

    /// Returns the number of queued entries awaiting flush. A poisoned lock returns an error.
    pub fn pending_len(&self) -> Result<usize, CasaLoggingError> {
        Ok(self
            .pending
            .lock()
            .map_err(|_| CasaLoggingError::PoisonedLock)?
            .len())
    }

    fn flush_records(
        &self,
        records: &[CasaLogRecord],
        state: &mut FlushState,
    ) -> Result<(), CasaLoggingError> {
        if records.is_empty() {
            return Ok(());
        }
        // Table::open / Table::save emit tracing events (including SEVERE on
        // save failure). Suppress CASA logging on this thread so flushing never
        // re-enters CasaLogLayer, deadlocks flush_state, or logs itself.
        let _guard = FlushGuard::enter();
        let effective_mode = match self.mode {
            TableLogOpenMode::CreateNew if state.created => TableLogOpenMode::AppendExisting,
            mode => mode,
        };
        let mut table = open_or_create_log_table(&self.path, effective_mode)?;
        validate_log_table(&table)?;
        for record in records {
            table.add_row(log_record_to_row(record))?;
        }
        table.save(log_table_options(&self.path))?;
        state.created = true;
        Ok(())
    }
}

impl CasaLogSink for CasaTableLogSink {
    fn enabled(&self, priority: CasaPriority) -> bool {
        priority >= self.threshold
    }

    fn write(&self, record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
        if !self.enabled(record.priority) || in_log_table_flush() {
            return Ok(());
        }
        {
            self.pending
                .lock()
                .map_err(|_| CasaLoggingError::PoisonedLock)?
                .push(record.clone());
        }
        if record.priority >= CasaPriority::Warn {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&self) -> Result<(), CasaLoggingError> {
        let mut state = self
            .flush_state
            .lock()
            .map_err(|_| CasaLoggingError::PoisonedLock)?;
        let records = {
            let mut pending = self
                .pending
                .lock()
                .map_err(|_| CasaLoggingError::PoisonedLock)?;
            if pending.is_empty() {
                return Ok(());
            }
            std::mem::take(&mut *pending)
        };
        if let Err(error) = self.flush_records(&records, &mut state) {
            let mut pending = self
                .pending
                .lock()
                .map_err(|_| CasaLoggingError::PoisonedLock)?;
            let mut retry = records;
            retry.append(&mut *pending);
            *pending = retry;
            return Err(error);
        }
        Ok(())
    }
}

/// Create the canonical CASA log table schema.
pub fn log_table_schema() -> crate::TableSchema {
    crate::TableSchema::new(vec![
        ColumnSchema::scalar("TIME", PrimitiveType::Float64).with_comment(TIME_COLUMN_COMMENT),
        ColumnSchema::scalar("PRIORITY", PrimitiveType::String).with_max_length(9),
        ColumnSchema::scalar("MESSAGE", PrimitiveType::String),
        ColumnSchema::scalar("LOCATION", PrimitiveType::String),
        ColumnSchema::scalar("OBJECT_ID", PrimitiveType::String),
    ])
    .expect("canonical log table schema is valid")
}

/// Build a new empty CASA-compatible log table.
pub fn create_log_table() -> Table {
    let mut table = Table::with_schema(log_table_schema());
    table.set_info(TableInfo {
        table_type: "LOG".to_string(),
        sub_type: String::new(),
        readme: vec![LOG_TABLE_README.to_string()],
    });
    table.set_column_keywords("TIME", time_column_keywords());
    table
}

fn time_column_keywords() -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("UNIT", Value::Scalar(ScalarValue::String("s".to_string()))),
        RecordField::new(
            "MEASURE_TYPE",
            Value::Scalar(ScalarValue::String("EPOCH".to_string())),
        ),
        RecordField::new(
            "MEASURE_REFERENCE",
            Value::Scalar(ScalarValue::String("UTC".to_string())),
        ),
    ])
}

fn open_or_create_log_table(
    path: &Path,
    mode: TableLogOpenMode,
) -> Result<Table, CasaLoggingError> {
    match mode {
        TableLogOpenMode::CreateNew => {
            if path.symlink_metadata().is_ok() {
                return Err(CasaLoggingError::Write(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("log table path already exists: {}", path.display()),
                )));
            }
            Ok(create_log_table())
        }
        TableLogOpenMode::AppendExisting => {
            Table::open(TableOptions::new(path)).map_err(Into::into)
        }
        TableLogOpenMode::CreateOrAppend => {
            if path.exists() {
                Table::open(TableOptions::new(path)).map_err(Into::into)
            } else {
                Ok(create_log_table())
            }
        }
    }
}

fn log_table_options(path: &Path) -> TableOptions {
    TableOptions::new(path)
        .with_data_manager(DataManagerKind::StandardStMan)
        .with_data_manager_group("SSM")
}

/// Validate that a table can receive canonical CASA log rows.
pub fn validate_log_table(table: &Table) -> Result<(), CasaLoggingError> {
    let table_type = table.info().table_type.as_str();
    if !matches!(table_type, "LOG" | "Log message") {
        return Err(CasaLoggingError::IncompatibleTableInfo(
            table.info().table_type.clone(),
        ));
    }
    let schema = table
        .schema()
        .ok_or(CasaLoggingError::MissingColumn("TIME"))?;
    for (name, primitive) in [
        ("TIME", PrimitiveType::Float64),
        ("PRIORITY", PrimitiveType::String),
        ("MESSAGE", PrimitiveType::String),
        ("LOCATION", PrimitiveType::String),
        ("OBJECT_ID", PrimitiveType::String),
    ] {
        let column = schema
            .column(name)
            .ok_or(CasaLoggingError::MissingColumn(name))?;
        if !matches!(column.column_type(), ColumnType::Scalar)
            || column.data_type() != Some(primitive)
        {
            return Err(CasaLoggingError::IncompatibleColumn { column: name });
        }
    }
    Ok(())
}

fn log_record_to_row(record: &CasaLogRecord) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new(
            "TIME",
            Value::Scalar(ScalarValue::Float64(record.time_mjd_seconds)),
        ),
        RecordField::new(
            "PRIORITY",
            Value::Scalar(ScalarValue::String(
                record.priority.as_casa_str().to_string(),
            )),
        ),
        RecordField::new(
            "MESSAGE",
            Value::Scalar(ScalarValue::String(record.message.clone())),
        ),
        RecordField::new(
            "LOCATION",
            Value::Scalar(ScalarValue::String(record.location.clone())),
        ),
        RecordField::new(
            "OBJECT_ID",
            Value::Scalar(ScalarValue::String(record.object_id.clone())),
        ),
    ])
}

/// `tracing_subscriber` layer that converts events into CASA log records.
pub struct CasaLogLayer {
    sink: Arc<dyn CasaLogSink>,
}

impl CasaLogLayer {
    /// The layer writing to `sink`, behind its own per-layer filter: an
    /// event below every sink's threshold is disabled for this layer alone,
    /// so it is never formatted here and other layers stacked with it still
    /// receive it. The filter's level hint is the most verbose level a sink
    /// takes, so when no other layer asks for more, the `tracing` macros
    /// skip lower events before building them and `tracing::enabled!`
    /// reports them off. A `casa.priority` field sets the record's priority
    /// but cannot bring in an event below that level.
    pub fn filtered<S>(sink: Arc<dyn CasaLogSink>) -> impl Layer<S> + Send + Sync + 'static
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        Self { sink: sink.clone() }.with_filter(SinkThreshold { sink })
    }
}

/// A [`CasaLogLayer`]'s filter: its sinks' thresholds.
struct SinkThreshold {
    sink: Arc<dyn CasaLogSink>,
}

impl<S> Filter<S> for SinkThreshold {
    fn enabled(&self, metadata: &Metadata<'_>, _cx: &Context<'_, S>) -> bool {
        if !metadata.is_span() && in_log_table_flush() {
            return false;
        }
        // Spans only name an event's location. `tracing::enabled!` asks with
        // a hint, which is not an event but is filtered as one.
        metadata.is_span()
            || metadata.fields().field("casa.priority").is_some()
            || self
                .sink
                .enabled(CasaPriority::from_tracing_level(metadata.level()))
    }

    // Sinks keep their thresholds for the process, but tests install
    // subscribers with others, so interest is decided per event.
    fn callsite_enabled(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }

    // The registry reports an event enabled while any per-layer filter's
    // bit is clear, so only the level hint turns `tracing::enabled!` off.
    fn max_level_hint(&self) -> Option<LevelFilter> {
        let levels = [
            Level::TRACE,
            Level::DEBUG,
            Level::INFO,
            Level::WARN,
            Level::ERROR,
        ];
        Some(
            levels
                .into_iter()
                .find(|level| self.sink.enabled(CasaPriority::from_tracing_level(level)))
                .map_or(LevelFilter::OFF, LevelFilter::from_level),
        )
    }
}

impl<S> Layer<S> for CasaLogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        if in_log_table_flush() {
            return;
        }
        let metadata = event.metadata();
        let mut visitor = EventVisitor::default();
        event.record(&mut visitor);
        let priority = visitor
            .priority
            .and_then(|value| CasaPriority::from_str(&value).ok())
            .unwrap_or_else(|| CasaPriority::from_tracing_level(metadata.level()));
        if !self.sink.enabled(priority) {
            return;
        }
        // Structured fields follow the message as `name=value`, so a log
        // line carries what the event recorded.
        let message = match visitor.message {
            Some(message) if visitor.fields.is_empty() => message,
            Some(message) => format!("{} {}", trim_message(message), visitor.fields),
            None => visitor.fields,
        };
        let location = visitor.location.unwrap_or_else(|| {
            event_location(
                metadata.target(),
                metadata.file(),
                metadata.line(),
                ctx.lookup_current().map(|span| span.name()),
            )
        });
        let record = CasaLogRecord {
            time_mjd_seconds: visitor
                .time_mjd_seconds
                .unwrap_or_else(|| system_time_to_mjd_seconds(SystemTime::now())),
            priority,
            message: trim_message(message),
            location,
            object_id: visitor.object_id.unwrap_or_default(),
        };
        if let Err(error) = self.sink.write(&record) {
            eprintln!("casa logging sink error: {error}");
        }
    }
}

fn event_location(
    target: &str,
    file: Option<&str>,
    line: Option<u32>,
    span: Option<&str>,
) -> String {
    let mut location = String::new();
    if let Some(span) = span {
        let _ = write!(location, "{span}::");
    }
    location.push_str(target);
    if let Some(file) = file {
        match line {
            Some(line) => {
                let _ = write!(location, " (file {file}, line {line})");
            }
            None => {
                let _ = write!(location, " (file {file})");
            }
        }
    }
    location
}

#[derive(Default)]
struct EventVisitor {
    message: Option<String>,
    priority: Option<String>,
    location: Option<String>,
    object_id: Option<String>,
    time_mjd_seconds: Option<f64>,
    fields: String,
}

impl EventVisitor {
    fn push_field(&mut self, name: &str, value: impl fmt::Display) {
        if !self.fields.is_empty() {
            self.fields.push(' ');
        }
        let _ = write!(self.fields, "{name}={value}");
    }
}

impl Visit for EventVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        if field.name() == "casa.time_mjd_seconds" {
            self.time_mjd_seconds = Some(value);
        } else {
            self.push_field(field.name(), format_args!("{value:?}"));
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let rendered = format!("{value:?}");
        match field.name() {
            "message" => self.message = Some(rendered),
            "casa.priority" => self.priority = Some(strip_outer_quotes(&rendered).to_string()),
            "casa.location" => self.location = Some(strip_outer_quotes(&rendered).to_string()),
            "casa.object_id" => self.object_id = Some(strip_outer_quotes(&rendered).to_string()),
            name => self.push_field(name, rendered),
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.message = Some(value.to_string()),
            "casa.priority" => self.priority = Some(value.to_string()),
            "casa.location" => self.location = Some(value.to_string()),
            "casa.object_id" => self.object_id = Some(value.to_string()),
            name if value.is_empty() || value.contains(char::is_whitespace) => {
                self.push_field(name, format_args!("{value:?}"));
            }
            name => self.push_field(name, value),
        }
    }
}

fn strip_outer_quotes(rendered: &str) -> &str {
    rendered
        .strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
        .unwrap_or(rendered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_writer_sink_writes_the_stderr_lines_to_its_shared_writer() {
        let writer = Arc::new(Mutex::new(Vec::<u8>::new()));
        let sink = WriterSink::new(writer.clone(), CasaPriority::Warn);
        sink.write(&CasaLogRecord::new(CasaPriority::Info, "quiet", "here"))
            .unwrap();
        sink.write(&CasaLogRecord::new(CasaPriority::Severe, "loud", "here"))
            .unwrap();
        sink.flush().unwrap();
        assert_eq!(
            String::from_utf8(writer.lock().unwrap().clone()).unwrap(),
            "SEVERE here loud\n"
        );
    }

    #[test]
    fn priority_strings_round_trip() {
        for priority in CasaPriority::ALL {
            assert_eq!(
                CasaPriority::from_str(priority.as_casa_str()).unwrap(),
                priority
            );
        }
    }

    #[test]
    fn priority_threshold_order_matches_casa() {
        assert!(CasaPriority::Warn >= CasaPriority::Info);
        assert!(CasaPriority::Severe >= CasaPriority::Warn);
        assert!(CasaPriority::Info < CasaPriority::Severe);
        assert!(CasaPriority::Debugging < CasaPriority::Debug2);
    }

    #[test]
    fn tracing_level_default_mapping() {
        assert_eq!(
            CasaPriority::from_tracing_level(&Level::ERROR),
            CasaPriority::Severe
        );
        assert_eq!(
            CasaPriority::from_tracing_level(&Level::WARN),
            CasaPriority::Warn
        );
        assert_eq!(
            CasaPriority::from_tracing_level(&Level::INFO),
            CasaPriority::Info
        );
        assert_eq!(
            CasaPriority::from_tracing_level(&Level::DEBUG),
            CasaPriority::Debug1
        );
        assert_eq!(
            CasaPriority::from_tracing_level(&Level::TRACE),
            CasaPriority::Debugging
        );
    }

    #[test]
    fn unix_epoch_mjd_seconds_matches_casa_units() {
        assert_eq!(
            system_time_to_mjd_seconds(UNIX_EPOCH),
            UNIX_EPOCH_MJD_DAYS * SECONDS_PER_DAY
        );
    }

    #[test]
    fn message_trims_trailing_newlines() {
        let record = CasaLogRecord::new(CasaPriority::Info, "hello\n\n", "test");
        assert_eq!(record.message, "hello");
    }

    #[test]
    fn creates_and_reads_canonical_log_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("casa.log");
        let sink =
            CasaTableLogSink::new(&path, CasaPriority::Info, TableLogOpenMode::CreateOrAppend);
        let record = CasaLogRecord::new(CasaPriority::Info, "Task started", "test::task")
            .with_object_id("object-1");
        sink.write(&record).unwrap();
        sink.flush().unwrap();
        let append_sink =
            CasaTableLogSink::new(&path, CasaPriority::Info, TableLogOpenMode::CreateOrAppend);
        append_sink
            .write(&CasaLogRecord::new(
                CasaPriority::Warn,
                "Task warning",
                "test::task",
            ))
            .unwrap();
        append_sink.flush().unwrap();

        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        validate_log_table(&reopened).unwrap();
        assert_eq!(reopened.info().table_type, "LOG");
        assert_eq!(reopened.info().readme, vec![LOG_TABLE_README.to_string()]);
        let schema = reopened.schema().unwrap();
        assert_eq!(
            schema.column("TIME").unwrap().comment(),
            TIME_COLUMN_COMMENT
        );
        assert_eq!(schema.column("PRIORITY").unwrap().max_length(), 9);
        let time_keywords = reopened.column_keywords("TIME").unwrap();
        assert!(matches!(
            time_keywords.get("UNIT"),
            Some(Value::Scalar(ScalarValue::String(unit))) if unit == "s"
        ));
        assert_eq!(reopened.row_count(), 2);
    }

    #[test]
    fn rejects_missing_required_log_column() {
        let schema =
            crate::TableSchema::new(vec![ColumnSchema::scalar("TIME", PrimitiveType::Float64)])
                .unwrap();
        let mut table = Table::with_schema(schema);
        table.set_info(TableInfo {
            table_type: "LOG".to_string(),
            sub_type: String::new(),
            readme: Vec::new(),
        });
        let err = validate_log_table(&table).unwrap_err();
        assert!(matches!(err, CasaLoggingError::MissingColumn("PRIORITY")));
    }

    #[test]
    fn rejects_non_log_table_info() {
        let mut table = create_log_table();
        table.set_info(TableInfo {
            table_type: "MeasurementSet".to_string(),
            sub_type: String::new(),
            readme: Vec::new(),
        });
        let err = validate_log_table(&table).unwrap_err();
        assert!(matches!(
            err,
            CasaLoggingError::IncompatibleTableInfo(table_type) if table_type == "MeasurementSet"
        ));
    }

    #[test]
    fn memory_sink_filters_by_threshold() {
        let sink = MemorySink::new(CasaPriority::Warn);
        sink.write(&CasaLogRecord::new(CasaPriority::Info, "skip", "test"))
            .unwrap();
        sink.write(&CasaLogRecord::new(CasaPriority::Severe, "keep", "test"))
            .unwrap();
        let records = sink.records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].priority, CasaPriority::Severe);
    }

    #[test]
    fn a_debug_sink_enables_debug_profiles() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;

        let sink = Arc::new(MemorySink::new(CasaPriority::Debug1));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::enabled!(target: "casa_tables::profile", tracing::Level::DEBUG));
            assert!(!tracing::enabled!(target: "casa_tables::profile", tracing::Level::TRACE));
            tracing::debug!(target: "casa_tables::profile", rows = 3_u64, "profile");
        });
        assert_eq!(sink.records().unwrap()[0].message, "profile rows=3");
    }

    #[test]
    fn an_event_logs_its_fields_after_its_message() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;

        let sink = Arc::new(MemorySink::new(CasaPriority::Info));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::enabled!(tracing::Level::INFO));
            assert!(!tracing::enabled!(tracing::Level::DEBUG));
            tracing::debug!("below the threshold");
            tracing::info!("plain\n");
            tracing::info!(phase = ?"major cycle 1", seconds = 0.5, "imaging phase\n");
            tracing::info!(bytes = 7_u64);
            tracing::info!(elapsed = 2.0_f64, "elapsed time");
            tracing::info!(path = "/My Data/x.ms", empty = "", name = "x.ms", "opened");
        });
        let messages = sink
            .records()
            .unwrap()
            .into_iter()
            .map(|record| record.message)
            .collect::<Vec<_>>();
        assert_eq!(
            messages,
            [
                "plain",
                "imaging phase phase=\"major cycle 1\" seconds=0.5",
                "bytes=7",
                "elapsed time elapsed=2.0",
                "opened path=\"/My Data/x.ms\" empty=\"\" name=x.ms"
            ]
        );
    }

    #[test]
    fn an_event_can_replay_a_casa_history_timestamp() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;
        let sink = Arc::new(MemorySink::new(CasaPriority::Info));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                casa.time_mjd_seconds = 42.25_f64,
                casa.location = "::origin",
                "original"
            );
        });
        let records = sink.records().unwrap();
        assert_eq!(records[0].time_mjd_seconds, 42.25);
        assert_eq!(records[0].location, "::origin");
        assert_eq!(records[0].message, "original");
    }

    /// Counts the events it receives, as an independent collector would.
    struct Counting(Arc<std::sync::atomic::AtomicUsize>);

    impl<S: Subscriber> Layer<S> for Counting {
        fn on_event(&self, _event: &Event<'_>, _ctx: Context<'_, S>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn debug_event() {
        tracing::debug!(target: "casa_tables::log_table::law", "below an INFO sink");
    }

    #[test]
    fn a_casa_sink_filters_only_its_own_layer() {
        let _guard = crate::tracing_test_lock();
        use tracing::subscriber::with_default;
        use tracing_subscriber::layer::SubscriberExt;

        let sink = Arc::new(MemorySink::new(CasaPriority::Info));
        let alone = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
        with_default(alone, || {
            assert!(!tracing::enabled!(target: "casa_tables::log_table::law", Level::DEBUG));
        });
        for casa_first in [true, false] {
            let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let collector = Counting(count.clone());
            let registry = tracing_subscriber::registry();
            if casa_first {
                let stack = registry
                    .with(CasaLogLayer::filtered(sink.clone()))
                    .with(collector);
                with_default(stack, debug_event);
            } else {
                let stack = registry
                    .with(collector)
                    .with(CasaLogLayer::filtered(sink.clone()));
                with_default(stack, debug_event);
            }
            assert_eq!(
                count.load(std::sync::atomic::Ordering::Relaxed),
                1,
                "the collector receives the event whether the CASA layer is first or not \
                 (first: {casa_first})"
            );
        }
        assert!(sink.records().unwrap().is_empty());
    }

    #[test]
    fn each_subscriber_applies_its_own_sink_threshold() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;

        let records = |priority| {
            let sink = Arc::new(MemorySink::new(priority));
            let subscriber =
                tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
            tracing::subscriber::with_default(subscriber, debug_event);
            sink.records().unwrap().len()
        };
        assert_eq!(records(CasaPriority::Debug1), 1);
        assert_eq!(records(CasaPriority::Info), 0);
        assert_eq!(records(CasaPriority::Debug1), 1);
    }

    #[test]
    fn table_log_sink_flush_does_not_reenter_tracing_on_success_or_failure() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;

        let dir = tempfile::tempdir().unwrap();
        let good_path = dir.path().join("good.log");
        let good_sink = Arc::new(CasaTableLogSink::new(
            &good_path,
            CasaPriority::Info,
            TableLogOpenMode::CreateNew,
        ));
        let mirror = Arc::new(MemorySink::new(CasaPriority::Info));
        let composite = Arc::new(CompositeSink::new(vec![good_sink.clone(), mirror.clone()]));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(composite));
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!("first warning");
            tracing::error!("second error");
        });
        assert_eq!(good_sink.pending_len().unwrap(), 0);
        assert_eq!(mirror.records().unwrap().len(), 2);
        let reopened = Table::open(TableOptions::new(&good_path)).unwrap();
        assert_eq!(reopened.row_count(), 2);

        // Save failure on a regular file path must not recurse infinitely via Table::save's SEVERE event.
        let blocked = dir.path().join("not_a_dir");
        std::fs::write(&blocked, b"file").unwrap();
        let failing_sink = Arc::new(CasaTableLogSink::new(
            &blocked,
            CasaPriority::Info,
            TableLogOpenMode::CreateOrAppend,
        ));
        let failing_sub =
            tracing_subscriber::registry().with(CasaLogLayer::filtered(failing_sink.clone()));
        tracing::subscriber::with_default(failing_sub, || {
            tracing::error!("trigger save error");
        });
        assert_eq!(failing_sink.pending_len().unwrap(), 1);
    }

    #[test]
    fn create_new_rejects_existing_path_and_preserves_rows_across_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("existing.log");
        std::fs::create_dir(&existing).unwrap();
        let reject_sink =
            CasaTableLogSink::new(&existing, CasaPriority::Info, TableLogOpenMode::CreateNew);
        let err = reject_sink
            .write(&CasaLogRecord::new(CasaPriority::Warn, "blocked", "test"))
            .unwrap_err();
        assert!(matches!(
            err,
            CasaLoggingError::Write(ref io) if io.kind() == std::io::ErrorKind::AlreadyExists
        ));
        assert_eq!(reject_sink.pending_len().unwrap(), 1);

        let fresh = dir.path().join("fresh.log");
        let sink = CasaTableLogSink::new(&fresh, CasaPriority::Info, TableLogOpenMode::CreateNew);
        sink.write(&CasaLogRecord::new(CasaPriority::Warn, "row-1", "test"))
            .unwrap();
        sink.write(&CasaLogRecord::new(CasaPriority::Severe, "row-2", "test"))
            .unwrap();
        let table = Table::open(TableOptions::new(&fresh)).unwrap();
        assert_eq!(table.row_count(), 2);
    }

    #[test]
    fn concurrent_table_log_flushes_do_not_drop_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.log");
        let sink = Arc::new(CasaTableLogSink::new(
            &path,
            CasaPriority::Info,
            TableLogOpenMode::CreateOrAppend,
        ));
        std::thread::scope(|scope| {
            for thread_id in 0..4 {
                let sink = sink.clone();
                scope.spawn(move || {
                    for idx in 0..4 {
                        sink.write(&CasaLogRecord::new(
                            CasaPriority::Warn,
                            format!("t{thread_id}-m{idx}"),
                            "concurrent",
                        ))
                        .unwrap();
                    }
                });
            }
        });
        sink.flush().unwrap();
        let table = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(table.row_count(), 16);
    }

    struct FailingSink;

    impl CasaLogSink for FailingSink {
        fn enabled(&self, _priority: CasaPriority) -> bool {
            true
        }

        fn write(&self, _record: &CasaLogRecord) -> Result<(), CasaLoggingError> {
            Err(CasaLoggingError::Write(std::io::Error::other("boom")))
        }

        fn flush(&self) -> Result<(), CasaLoggingError> {
            Err(CasaLoggingError::Write(std::io::Error::other("flush boom")))
        }
    }

    #[test]
    fn composite_sink_delivers_and_flushes_healthy_children_after_error() {
        let healthy = Arc::new(MemorySink::new(CasaPriority::Info));
        let composite = CompositeSink::new(vec![Arc::new(FailingSink), healthy.clone()]);
        assert!(
            composite
                .write(&CasaLogRecord::new(CasaPriority::Severe, "alert", "test"))
                .is_err()
        );
        assert!(composite.flush().is_err());
        let records = healthy.records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].message, "alert");
    }

    #[test]
    fn event_visitor_preserves_quotes_in_formatted_messages() {
        let _guard = crate::tracing_test_lock();
        use tracing_subscriber::layer::SubscriberExt;

        let sink = Arc::new(MemorySink::new(CasaPriority::Info));
        let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(sink.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!("missing column \"DATA\"");
            tracing::info!("\"quoted\"");
            tracing::info!(casa.location = ?"origin", "ok");
        });
        let records = sink.records().unwrap();
        assert_eq!(records[0].message, "missing column \"DATA\"");
        assert_eq!(records[1].message, "\"quoted\"");
        assert_eq!(records[2].location, "origin");
    }
}
