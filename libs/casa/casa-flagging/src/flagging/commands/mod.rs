// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native CASA `flagcmd` execution: reading/writing `FLAG_CMD`, parsing flag lists
//! and SDM `Flag.xml`, applying/unapplying/clearing/listing/extracting flag commands.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use casa_core::cancellation::Cancellation;
use casa_ms::MeasurementSet;

use super::calibration;
use super::{
    FlagDataAction, FlagDataMode, FlagDataReport, FlaggingError, ShadowAntenna, check_cancelled,
    flagdata_ms_program, save_next_casa_flag_backup, validate_calibration_flag_averaging,
    validate_ms_flag_averaging,
};

pub mod parser;
pub mod table;
pub mod xml;

/// Input source for `flagcmd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlagCmdInputMode {
    /// Read from `FLAG_CMD` subtable (of `vis` or `inpfile`).
    Table,
    /// Read from command string(s) or text file(s).
    List,
    /// Read from SDM XML (`Flag.xml`, `Antenna.xml`, `SpectralWindow.xml`).
    Xml,
}

/// Action requested by `flagcmd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlagCmdAction {
    /// Apply commands to flags.
    Apply,
    /// Unapply commands from flags (only valid with `Table`).
    Unapply,
    /// List commands (and optionally save to `FLAG_CMD` or `outfile`).
    List,
    /// Clear rows from `FLAG_CMD`.
    Clear,
    /// Prepare plot data for `FLAG_CMD` / list / XML entries.
    Plot,
    /// Extract commands into structured map/entries.
    Extract,
}

/// Source specification for `inpmode='list'`.
#[derive(Debug, Clone)]
pub enum FlagCmdListInput {
    /// No input provided (`""`).
    Empty,
    /// File path (or empty string).
    File(PathBuf),
    /// List of command strings or list of file paths.
    Items(Vec<String>),
}

/// Parsed value inside a flag command `key=value` assignment.
#[derive(Debug, Clone)]
pub enum FlagCmdParam {
    /// String parameter.
    String(String),
    /// Boolean parameter.
    Bool(bool),
    /// Integer parameter.
    Int(i64),
    /// Floating-point parameter.
    Float(f64),
    /// Array of floating-point values (e.g. `clipminmax=[0, 4]`).
    Floats(Vec<f64>),
    /// Triples `[field, spw, threshold]` (e.g. `timedev`, `freqdev`).
    DevTriples(Vec<[f64; 3]>),
    /// Antenna specs (`addantenna`).
    Antennas(Vec<ShadowAntenna>),
}

/// One flag command entry from `FLAG_CMD`, a list/file, or SDM XML.
#[derive(Debug, Clone)]
pub struct FlagCmdEntry {
    /// Zero-based row index in `FLAG_CMD` (or command index when parsed from list/XML).
    pub row_index: usize,
    /// Command identifier (`id`).
    pub id: String,
    /// Normalized agent mode (`""`, `"manual"`, `"clip"`, `"online"`, etc.).
    pub mode: String,
    /// Antenna selector string (`antenna`).
    pub antenna: String,
    /// Time range string (`timerange`).
    pub timerange: String,
    /// Midpoint MJD seconds (`TIME` column).
    pub time: f64,
    /// Duration seconds (`INTERVAL` column).
    pub interval: f64,
    /// Command type (`"FLAG"` or `"UNFLAG"`).
    pub cmd_type: String,
    /// Reason tag (`REASON` column).
    pub reason: String,
    /// Severity level (`LEVEL` column).
    pub level: i32,
    /// Severity code (`SEVERITY` column).
    pub severity: i32,
    /// Whether this command is marked applied (`APPLIED` column).
    pub applied: bool,
    /// Command line string (`COMMAND` column, excluding metadata keys like `reason`).
    pub command: String,
    /// Parsed parameter assignments (without metadata keys).
    pub params: BTreeMap<String, FlagCmdParam>,
}

/// Options matching CASA 6.7.6.14 `flagcmd`.
#[derive(Debug, Clone)]
pub struct FlagCmdOptions {
    /// Target MeasurementSet or Calibration table path.
    pub vis: PathBuf,
    /// Input mode (`table`, `list`, `xml`).
    pub inpmode: FlagCmdInputMode,
    /// Optional path to `FLAG_CMD` MS or SDM directory for `Table` / `Xml`.
    pub inpfile_path: Option<PathBuf>,
    /// Input list/file specification for `List`.
    pub inpfile_list: FlagCmdListInput,
    /// Specific row indices to read from `FLAG_CMD` (empty = all).
    pub tablerows: Vec<usize>,
    /// Reason filter (`empty` or `["any"]` keeps all reasons).
    pub reasons: Vec<String>,
    /// Include already-applied rows when reading `FLAG_CMD`.
    pub useapplied: bool,
    /// Time padding `[before_s, after_s]` for `timerange` / XML timestamps.
    pub tbuff: [f64; 2],
    /// Antenna filter for `Xml` mode.
    pub ants: Vec<String>,
    /// Action to execute.
    pub action: FlagCmdAction,
    /// Save a `flagcmd_N` flag backup before modifying flags.
    pub flagbackup: bool,
    /// Safety guard for `Clear` action.
    pub clearall: bool,
    /// Rows to delete in `Clear` (`empty` deletes all when `clearall == true`).
    pub rowlist: Vec<usize>,
    /// Destination path for `Plot`.
    pub plotfile: Option<PathBuf>,
    /// Save commands to `FLAG_CMD` or `outfile`, or update `APPLIED`.
    pub savepars: bool,
    /// Output command text file path (`None` or empty saves into `FLAG_CMD`).
    pub outfile: Option<PathBuf>,
    /// Allow overwriting an existing `outfile`.
    pub overwrite: bool,
    /// Cooperative cancellation token.
    pub cancellation: Option<Cancellation>,
}

impl Default for FlagCmdOptions {
    fn default() -> Self {
        Self {
            vis: PathBuf::new(),
            inpmode: FlagCmdInputMode::Table,
            inpfile_path: None,
            inpfile_list: FlagCmdListInput::Empty,
            tablerows: Vec::new(),
            reasons: Vec::new(),
            useapplied: false,
            tbuff: [0.0, 0.0],
            ants: Vec::new(),
            action: FlagCmdAction::Apply,
            flagbackup: true,
            clearall: false,
            rowlist: Vec::new(),
            plotfile: None,
            savepars: false,
            outfile: None,
            overwrite: false,
            cancellation: None,
        }
    }
}

/// Plot specification returned when `action == FlagCmdAction::Plot`.
#[derive(Debug, Clone)]
pub struct FlagCmdPlotData {
    /// Page filenames (`["out.png"]` or `["out-001.png", ...]`).
    pub plotfiles: Vec<PathBuf>,
    /// MS start time in MJD seconds.
    pub ms_start_mjd_s: f64,
    /// MS end time in MJD seconds.
    pub ms_end_mjd_s: f64,
    /// Unique sorted antennas across plotted commands.
    pub antennas: Vec<String>,
    /// Commands included in plot.
    pub entries: Vec<FlagCmdEntry>,
}

/// Outcome returned by [`flag_cmd`].
#[derive(Debug, Clone)]
pub enum FlagCmdOutcome {
    /// Commands applied, unapplied, listed, or cleared.
    Done {
        /// Number of commands processed.
        commands: usize,
        /// Per-command execution reports (when `Apply` / `Unapply`).
        reports: Vec<Option<FlagDataReport>>,
    },
    /// Extracted flag command entries (`Extract`).
    Extracted(Vec<FlagCmdEntry>),
    /// Plot specification (`Plot`).
    Plot(FlagCmdPlotData),
}

/// Execute CASA 6.7.6.14-compatible `flagcmd` on a MeasurementSet or Calibration table.
///
/// # Errors
/// Returns an error if arguments or input commands are invalid, `vis` cannot be
/// opened, `unapply` is used with `List`/`Xml` or on a Calibration table, or
/// table/file I/O fails.
pub fn flag_cmd(options: &FlagCmdOptions) -> Result<FlagCmdOutcome, FlaggingError> {
    check_cancelled(options.cancellation.as_ref())?;
    if options.vis.as_os_str().is_empty() || !options.vis.exists() {
        return Err(FlaggingError::MutateFlags {
            path: options.vis.display().to_string(),
            reason: "Visibility data set not found - please verify the name".to_owned(),
        });
    }

    let main = casa_tables::Table::open(casa_tables::TableOptions::new(&options.vis)).map_err(
        |source| FlaggingError::MutateFlags {
            path: display_ms_path_or(&options.vis),
            reason: source.to_string(),
        },
    )?;
    let is_cal = main.info().table_type == "Calibration";

    if is_cal && !matches!(options.action, FlagCmdAction::Apply | FlagCmdAction::List) {
        return Err(FlaggingError::InvalidFlagCmd(
            "Unsupported action for cal tables. Only apply and list are supported.".to_owned(),
        ));
    }
    if is_cal && matches!(options.inpmode, FlagCmdInputMode::Xml) {
        return Err(FlaggingError::InvalidFlagCmd(
            "Unsupported inpmode for cal tables".to_owned(),
        ));
    }
    if is_cal && matches!(options.inpmode, FlagCmdInputMode::Table) {
        let Some(inp) = options
            .inpfile_path
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty())
        else {
            return Err(FlaggingError::InvalidFlagCmd(
                "inpmode='table' needs an MS as inpfile".to_owned(),
            ));
        };
        if let Ok(inp_tab) = casa_tables::Table::open(casa_tables::TableOptions::new(inp))
            && inp_tab.info().table_type == "Calibration"
        {
            return Err(FlaggingError::InvalidFlagCmd(
                "inpmode='table' needs an MS as inpfile, not a cal table".to_owned(),
            ));
        }
    }

    if options.action == FlagCmdAction::Clear {
        drop(main);
        check_cancelled(options.cancellation.as_ref())?;
        if options.clearall {
            table::clear_flag_cmd_table(&options.vis, &options.rowlist)?;
        } else {
            tracing::warn!("Safety Mode: you chose not to set clearall=True, no action");
        }
        return Ok(FlagCmdOutcome::Done {
            commands: 0,
            reports: Vec::new(),
        });
    }

    if options.action == FlagCmdAction::Unapply && options.inpmode != FlagCmdInputMode::Table {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "Unsupported action='unapply' for inpmode={:?}",
            options.inpmode
        )));
    }

    let outfile_path = options
        .outfile
        .as_deref()
        .filter(|p| !p.as_os_str().is_empty());
    let saving_to_table = options.savepars && outfile_path.is_none();
    if is_cal
        && saving_to_table
        && matches!(options.action, FlagCmdAction::Apply | FlagCmdAction::List)
    {
        return Err(FlaggingError::InvalidFlagCmd(
            "Saving parameters to FLAG_CMD table is not supported for cal tables; specify outfile"
                .to_owned(),
        ));
    }
    if options.savepars
        && matches!(
            options.action,
            FlagCmdAction::Apply | FlagCmdAction::Unapply | FlagCmdAction::List
        )
        && let Some(out) = outfile_path
        && !options.overwrite
        && out.exists()
    {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "You have set overwrite to False. Remove {} before saving the flag commands",
            out.display()
        )));
    }

    let needs_time_bounds = options.action == FlagCmdAction::Plot
        || (options.inpmode == FlagCmdInputMode::List
            && (options.action == FlagCmdAction::Extract || saving_to_table));
    let (ms_start, ms_end) = if needs_time_bounds {
        ms_time_bounds_from_table(&main, &options.vis)?
    } else {
        (0.0, 0.0)
    };
    drop(main);

    let reasons = normalized_reasons(&options.reasons);

    let entries = match options.inpmode {
        FlagCmdInputMode::Table => {
            let source_ms = options
                .inpfile_path
                .as_deref()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(&options.vis);
            table::read_flag_cmd_table(source_ms, &options.tablerows, options.useapplied, &reasons)?
        }
        FlagCmdInputMode::List => parser::parse_flag_cmd_list(
            &options.inpfile_list,
            ms_start,
            ms_end,
            &reasons,
            options.tbuff,
        )?,
        FlagCmdInputMode::Xml => {
            let sdm_dir = options
                .inpfile_path
                .as_deref()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(&options.vis);
            xml::parse_flag_xml(sdm_dir, options.tbuff, &options.ants, &reasons)?
        }
    };

    if entries.is_empty() {
        return Err(FlaggingError::MutateFlags {
            path: display_ms_path_or(&options.vis),
            reason: "There are no unapplied flags in the input. Set useapplied=True to also use the previously-applied flags.".to_owned(),
        });
    }

    check_cancelled(options.cancellation.as_ref())?;
    match options.action {
        FlagCmdAction::Extract => Ok(FlagCmdOutcome::Extracted(entries)),
        FlagCmdAction::Plot => {
            let plot = build_plot_data(options, ms_start, ms_end, entries);
            Ok(FlagCmdOutcome::Plot(plot))
        }
        FlagCmdAction::List => {
            for entry in &entries {
                tracing::info!(
                    row = entry.row_index,
                    applied = entry.applied,
                    reason = %entry.reason,
                    command = %entry.command,
                    "FLAG_CMD"
                );
            }
            if options.savepars {
                let internal_table = options.inpmode == FlagCmdInputMode::Table
                    && options
                        .inpfile_path
                        .as_ref()
                        .is_none_or(|p| p.as_os_str().is_empty());
                if outfile_path.is_some() || !internal_table {
                    save_entries(options, &entries, false)?;
                }
            }
            Ok(FlagCmdOutcome::Done {
                commands: entries.len(),
                reports: Vec::new(),
            })
        }
        FlagCmdAction::Apply | FlagCmdAction::Unapply => {
            let ms = MeasurementSet::open(&options.vis).map_err(|source| {
                FlaggingError::MutateFlags {
                    path: display_ms_path_or(&options.vis),
                    reason: source.to_string(),
                }
            })?;
            execute_flag_cmd_entries(ms, options, &entries, is_cal)
        }
        FlagCmdAction::Clear => unreachable!("handled above"),
    }
}

fn execute_flag_cmd_entries(
    ms: MeasurementSet,
    options: &FlagCmdOptions,
    entries: &[FlagCmdEntry],
    is_cal: bool,
) -> Result<FlagCmdOutcome, FlaggingError> {
    let is_apply = options.action == FlagCmdAction::Apply;
    let column_names = table_column_names(&ms);
    let mut requests = Vec::with_capacity(entries.len());
    let mut averaging_configs = Vec::new();
    for entry in entries {
        check_cancelled(options.cancellation.as_ref())?;
        let action = match (is_apply, entry.cmd_type.as_str()) {
            (true, "UNFLAG") => FlagDataAction::Unflag,
            (true, _) => FlagDataAction::Flag,
            (false, "UNFLAG") => FlagDataAction::Flag,
            (false, _) => FlagDataAction::Unflag,
        };
        let mut req = parser::build_flag_data_request(
            entry,
            action,
            is_cal,
            &column_names,
            options.cancellation.clone(),
        )?;
        req.flagbackup = false;
        if !(is_cal && matches!(req.mode, FlagDataMode::Elevation | FlagDataMode::Shadow)) {
            let cavg = matches!(
                entry.params.get("channelavg"),
                Some(FlagCmdParam::Bool(true))
            );
            let tavg = matches!(entry.params.get("timeavg"), Some(FlagCmdParam::Bool(true)));
            let mode_str = averaging_mode_name(entry, req.mode);
            averaging_configs.push((mode_str, cavg, tavg));
        }
        requests.push(req);
    }
    if is_cal {
        validate_calibration_flag_averaging(averaging_configs.into_iter())?;
    } else {
        validate_ms_flag_averaging(averaging_configs.into_iter())?;
    }

    check_cancelled(options.cancellation.as_ref())?;
    if options.flagbackup {
        let _ = save_next_casa_flag_backup(&ms, "flagcmd")?;
    }
    let local_selection = entries.len() > 1;
    let reports = if is_cal {
        let mut ms_owned = ms;
        let res = calibration::run_program(
            &mut ms_owned,
            &requests,
            calibration::ProgramOptions {
                write_flags: true,
                sequential: true,
                local_selection,
                selected_rows: None,
            },
        )?;
        drop(ms_owned);
        res
    } else {
        flagdata_ms_program(ms, &requests, true, local_selection, None)?
    };

    let internal_table = options.inpmode == FlagCmdInputMode::Table
        && options
            .inpfile_path
            .as_ref()
            .is_none_or(|p| p.as_os_str().is_empty());
    if internal_table && !is_cal {
        let rows: Vec<usize> = entries.iter().map(|e| e.row_index).collect();
        table::update_flag_cmd_applied(&options.vis, &rows, is_apply)?;
    }
    if options.savepars {
        let has_outfile = options
            .outfile
            .as_ref()
            .is_some_and(|p| !p.as_os_str().is_empty());
        if has_outfile || !internal_table {
            save_entries(options, entries, is_apply)?;
        }
    }
    Ok(FlagCmdOutcome::Done {
        commands: entries.len(),
        reports,
    })
}

fn averaging_mode_name(entry: &FlagCmdEntry, mode: FlagDataMode) -> &'static str {
    match mode {
        FlagDataMode::Clip => "clip",
        FlagDataMode::Tfcrop => "tfcrop",
        FlagDataMode::Rflag => "rflag",
        FlagDataMode::Extend => "extend",
        FlagDataMode::Antint => "antint",
        FlagDataMode::Quack => "quack",
        FlagDataMode::Elevation => "elevation",
        FlagDataMode::Shadow => "shadow",
        FlagDataMode::Summary => {
            let raw = match entry.params.get("mode") {
                Some(FlagCmdParam::String(m)) => m.as_str(),
                _ => entry.mode.as_str(),
            };
            if raw == "display" {
                "display"
            } else {
                "summary"
            }
        }
        FlagDataMode::Manual => "manual",
    }
}

fn save_entries(
    options: &FlagCmdOptions,
    entries: &[FlagCmdEntry],
    applied: bool,
) -> Result<(), FlaggingError> {
    let outfile = options
        .outfile
        .as_deref()
        .filter(|p| !p.as_os_str().is_empty());
    if let Some(path) = outfile {
        table::write_flag_cmd_file(path, entries, options.overwrite)
    } else {
        table::write_flag_cmd_table(&options.vis, entries, applied)
    }
}

fn build_plot_data(
    options: &FlagCmdOptions,
    ms_start_mjd_s: f64,
    ms_end_mjd_s: f64,
    entries: Vec<FlagCmdEntry>,
) -> FlagCmdPlotData {
    let mut ant_set = BTreeSet::new();
    for entry in &entries {
        if entry.antenna.is_empty() {
            ant_set.insert("ALL".to_owned());
        } else {
            for part in entry.antenna.split(',') {
                let clean = part.trim().trim_end_matches("&&*");
                if !clean.is_empty() {
                    ant_set.insert(clean.to_owned());
                }
            }
        }
    }
    let antennas: Vec<String> = ant_set.into_iter().collect();
    let per_page = 28usize;
    let pages = antennas.len().max(1).div_ceil(per_page);
    let base = options
        .plotfile
        .clone()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("flagcmd.png"));
    let plotfiles = if pages <= 1 {
        vec![base]
    } else {
        let stem = base
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("flagcmd");
        let ext = base.extension().and_then(|s| s.to_str());
        let parent = base.parent();
        (1..=pages)
            .map(|page| {
                let name = match ext {
                    Some(ext) if !ext.is_empty() => format!("{stem}-{page:03}.{ext}"),
                    _ => format!("{stem}-{page:03}"),
                };
                match parent {
                    Some(dir) if !dir.as_os_str().is_empty() => dir.join(name),
                    _ => PathBuf::from(name),
                }
            })
            .collect()
    };
    FlagCmdPlotData {
        plotfiles,
        ms_start_mjd_s,
        ms_end_mjd_s,
        antennas,
        entries,
    }
}

fn ms_time_bounds_from_table(
    table: &casa_tables::Table,
    vis: &std::path::Path,
) -> Result<(f64, f64), FlaggingError> {
    let rows = table.row_count();
    if rows == 0 {
        return Ok((0.0, 0.0));
    }
    let mut min_t = f64::INFINITY;
    let mut max_t = f64::NEG_INFINITY;
    if let Ok(mut cols) = table.required_scalar_columns_owned(&["TIME"])
        && let Some(casa_tables::RequiredScalarColumnValues::Float64(times)) = cols.remove("TIME")
    {
        for t in times {
            if t.is_finite() {
                min_t = min_t.min(t);
                max_t = max_t.max(t);
            }
        }
    } else {
        let values = table
            .column_accessor("TIME")
            .and_then(|col| col.scalar_cells_owned())
            .map_err(|source| FlaggingError::MutateFlags {
                path: display_ms_path_or(vis),
                reason: format!("read TIME: {source}"),
            })?;
        for cell in values.into_iter().flatten() {
            if let casa_core::ScalarValue::Float64(t) = cell
                && t.is_finite()
            {
                min_t = min_t.min(t);
                max_t = max_t.max(t);
            }
        }
    }
    if min_t.is_finite() && max_t.is_finite() {
        Ok((min_t, max_t))
    } else {
        Ok((0.0, 0.0))
    }
}

fn table_column_names(ms: &MeasurementSet) -> Vec<String> {
    ms.main_table()
        .schema()
        .into_iter()
        .flat_map(casa_tables::TableSchema::columns)
        .map(|col| col.name().to_owned())
        .collect()
}

fn normalized_reasons(reasons: &[String]) -> Vec<String> {
    reasons
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && *s != "any")
        .map(str::to_owned)
        .collect()
}

fn display_ms_path_or(path: &std::path::Path) -> String {
    path.display().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_cmd_honors_cancellation_upfront() {
        let cancel = Cancellation::new();
        cancel.cancel();
        let err = flag_cmd(&FlagCmdOptions {
            vis: PathBuf::from("/nonexistent/test.ms"),
            cancellation: Some(cancel),
            ..FlagCmdOptions::default()
        })
        .unwrap_err();
        assert!(matches!(err, FlaggingError::Interrupted), "{err:?}");
    }

    #[test]
    fn averaging_mode_name_distinguishes_summary_from_display() {
        let summary_entry =
            parser::parse_single_command_line(0, "mode='summary'", 0.0, 0.0).unwrap();
        let display_entry =
            parser::parse_single_command_line(0, "mode='display'", 0.0, 0.0).unwrap();
        assert_eq!(
            averaging_mode_name(&summary_entry, FlagDataMode::Summary),
            "summary"
        );
        assert_eq!(
            averaging_mode_name(&display_entry, FlagDataMode::Summary),
            "display"
        );
    }
}
