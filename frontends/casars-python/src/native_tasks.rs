// SPDX-License-Identifier: LGPL-3.0-or-later
//! Python signal delivery and live log forwarding for native task runs.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use casa_contracts::{TaskFailureKind, TaskReply};
use casa_tables::log_table::{
    CasaLogLayer, CasaLogSink, CasaPriority, CasaTableLogSink, CompositeSink, TableLogOpenMode,
    WriterSink,
};
use casa_tasks::{NativeTaskOptions, TaskCancellation, run_task_in_process};
use pyo3::exceptions::{PyKeyboardInterrupt, PyRuntimeError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tracing_subscriber::{Registry, filter::Targets, layer::SubscriberExt};

use crate::convert::reply_value::reply_value;
use crate::parameters::{parameter_values, reason_error, to_python};
use crate::tasks::{TaskTableWrite, completion, decode_plot_documents_ref};

#[cfg(all(unix, feature = "flagdata-test-hooks"))]
use crate::native_flagdata_test_hooks as flagdata_test_hooks;
#[cfg(all(unix, feature = "immath-test-hooks"))]
use crate::native_immath_test_hooks as immath_test_hooks;
#[cfg(all(unix, feature = "immoments-test-hooks"))]
use crate::native_immoments_test_hooks as immoments_test_hooks;
#[cfg(all(unix, feature = "imregrid-test-hooks"))]
use crate::native_imregrid_test_hooks as imregrid_test_hooks;
#[cfg(all(unix, feature = "imstat-test-hooks"))]
use crate::native_imstat_test_hooks as imstat_test_hooks;
#[cfg(all(unix, feature = "selected-image-test-hooks"))]
use crate::native_selected_image_test_hooks as selected_image_test_hooks;
#[cfg(all(unix, feature = "solve-test-hooks"))]
use crate::native_solve_test_hooks as solve_test_hooks;
#[cfg(all(unix, feature = "transform-test-hooks"))]
use crate::native_transform_test_hooks as transform_test_hooks;

#[derive(FromPyObject)]
#[pyo3(from_item_all)]
pub(crate) struct PythonTaskOptions {
    argument_text: BTreeMap<String, String>,
    plot_payload: Option<PathBuf>,
    applycal_value_only: bool,
    bandpass_completed_pages: Option<usize>,
    #[cfg(unix)]
    table_write: Option<Py<TaskTableWrite>>,
}

/// A native reply retained through Python-side rendering and product checks.
#[pyclass(frozen)]
pub(crate) struct NativeTaskResult {
    reply: TaskReply,
    #[pyo3(get)]
    logs: String,
}

impl NativeTaskResult {
    pub(crate) fn reply(&self) -> &TaskReply {
        &self.reply
    }
}

#[pymethods]
impl NativeTaskResult {
    #[getter]
    fn status(&self) -> &'static str {
        match &self.reply {
            TaskReply::Succeeded { .. } => "succeeded",
            TaskReply::Failed { kind, .. } => match kind {
                TaskFailureKind::Validation => "refused",
                TaskFailureKind::Execution => "failed",
                TaskFailureKind::Interrupted => "interrupted",
            },
        }
    }

    #[getter]
    fn message(&self) -> Option<&str> {
        match &self.reply {
            TaskReply::Failed { message, .. } => Some(message),
            _ => None,
        }
    }

    #[getter]
    fn parameter(&self) -> Option<&str> {
        match &self.reply {
            TaskReply::Failed { parameter, .. } => parameter.as_deref(),
            _ => None,
        }
    }

    fn value<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match &self.reply {
            TaskReply::Succeeded { value, .. } => {
                reply_value(py, value).map(|value| value.into_bound(py))
            }
            _ => Ok(py.None().into_bound(py)),
        }
    }

    fn details<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match &self.reply {
            TaskReply::Succeeded { result, .. } => to_python(py, result),
            _ => Ok(py.None().into_bound(py)),
        }
    }

    fn plots<'py>(&self, py: Python<'py>, payload_bytes: u64) -> PyResult<Bound<'py, PyAny>> {
        let plots = match &self.reply {
            TaskReply::Succeeded {
                surface, result, ..
            } => py
                .detach(|| decode_plot_documents_ref(surface, result, payload_bytes))
                .map_err(|reason| reason_error(py, reason))?,
            _ => Vec::new(),
        };
        to_python(py, &plots)
    }

    fn completion<'py>(
        &self,
        py: Python<'py>,
        workspace: PathBuf,
        values: Vec<(String, String)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let TaskReply::Succeeded {
            surface, result, ..
        } = &self.reply
        else {
            return Ok(py.None().into_bound(py));
        };
        let projection = py
            .detach(|| {
                let result = serde_json::to_string(result).map_err(|error| error.to_string())?;
                completion(surface, &result, &workspace, values)
            })
            .map_err(|reason| reason_error(py, reason))?;
        to_python(py, &projection)
    }
}

pub(crate) enum WorkerMessage {
    Log(String),
    #[cfg(all(
        unix,
        any(
            feature = "transform-test-hooks",
            feature = "flagdata-test-hooks",
            feature = "imstat-test-hooks",
            feature = "immoments-test-hooks",
            feature = "solve-test-hooks",
            feature = "imregrid-test-hooks",
            feature = "immath-test-hooks",
            feature = "selected-image-test-hooks"
        )
    ))]
    TestInterrupt(Sender<()>),
    Finished,
}

#[cfg(all(
    unix,
    any(
        feature = "transform-test-hooks",
        feature = "flagdata-test-hooks",
        feature = "imstat-test-hooks",
        feature = "immoments-test-hooks",
        feature = "solve-test-hooks",
        feature = "imregrid-test-hooks",
        feature = "immath-test-hooks",
        feature = "selected-image-test-hooks"
    )
))]
pub(crate) fn signal_test_worker(sender: &Sender<WorkerMessage>) {
    // Only call from a test checkpoint with no shared table write lock.
    // The Python collector sets the token before releasing the worker.
    let (resume, wait) = channel();
    sender.send(WorkerMessage::TestInterrupt(resume)).unwrap();
    assert!(matches!(
        wait.recv_timeout(Duration::from_secs(15)),
        Err(RecvTimeoutError::Disconnected)
    ));
}

struct LogWriter(Sender<WorkerMessage>);

impl io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .send(WorkerMessage::Log(
                String::from_utf8_lossy(bytes).into_owned(),
            ))
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct TaskLogging {
    table: Option<(PathBuf, CasaPriority)>,
    stderr_priority: Option<CasaPriority>,
    default_output: bool,
    calibration_timing: bool,
}

impl TaskLogging {
    fn read(workspace: &Path) -> PyResult<Self> {
        let path = std::env::var_os("CASA_RS_LOG_TABLE");
        let stderr = std::env::var("CASA_RS_LOG_STDERR_PRIORITY").ok();
        let default_output = path.is_none() && stderr.is_none();
        let stderr_priority = match stderr.as_deref() {
            Some(value) if value.eq_ignore_ascii_case("off") => None,
            Some(value) => Some(parse_priority("CASA_RS_LOG_STDERR_PRIORITY", value)?),
            None => Some(CasaPriority::Warn),
        };
        let table_priority = match std::env::var("CASA_RS_LOG_TABLE_PRIORITY") {
            Ok(value) => parse_priority("CASA_RS_LOG_TABLE_PRIORITY", &value)?,
            Err(_) => CasaPriority::Info,
        };
        Ok(Self {
            table: path.map(|path| (workspace.join(path), table_priority)),
            stderr_priority,
            default_output,
            calibration_timing: default_output
                && std::env::var_os("CASA_RS_CALIBRATION_TIMING").is_some(),
        })
    }

    fn sink(self, sender: Sender<WorkerMessage>) -> Arc<dyn CasaLogSink> {
        let mut sinks: Vec<Arc<dyn CasaLogSink>> = Vec::new();
        if let Some((path, priority)) = self.table {
            sinks.push(Arc::new(CasaTableLogSink::new(
                path,
                priority,
                TableLogOpenMode::CreateOrAppend,
            )));
        }
        if let Some(priority) = self.stderr_priority {
            let priority = if self.calibration_timing {
                CasaPriority::Debug1
            } else {
                priority
            };
            sinks.push(Arc::new(WriterSink::new(
                Arc::new(Mutex::new(LogWriter(sender))),
                priority,
            )));
        }
        Arc::new(CompositeSink::new(sinks))
    }

    fn timing_filter(&self) -> Option<Targets> {
        self.calibration_timing.then(|| {
            Targets::new()
                .with_default(tracing::Level::WARN)
                .with_target("casa_calibration::timing", tracing::Level::DEBUG)
        })
    }
}

fn parse_priority(variable: &str, text: &str) -> PyResult<CasaPriority> {
    text.parse().map_err(|_| {
        pyo3::exceptions::PyValueError::new_err(format!("invalid {variable} priority {text:?}"))
    })
}

#[pyfunction]
pub(crate) fn run_native_task(
    py: Python<'_>,
    surface: String,
    workspace: PathBuf,
    values: &Bound<'_, PyDict>,
    originals: &Bound<'_, PyDict>,
    options: PythonTaskOptions,
) -> PyResult<NativeTaskResult> {
    py.check_signals()?;
    let values = parameter_values(values)?;
    let originals = parameter_values(originals)?;
    let sys = py.import("sys")?;
    let logging = TaskLogging::read(&workspace)?;
    let (sender, mut receiver) = channel();
    let diagnostic_lines = sender.clone();
    let execution = NativeTaskOptions {
        default_logs: logging.default_output,
        log_line: Some(Arc::new(move |line| {
            let _ = diagnostic_lines.send(WorkerMessage::Log(format!("{line}\n")));
        })),
        plot_payload: options.plot_payload,
        bandpass_completed_pages: options.bandpass_completed_pages,
        applycal_value_only: options.applycal_value_only,
        listcal_paged_reply: surface == "listcal",
        #[cfg(unix)]
        table_writes: options
            .table_write
            .as_ref()
            .and_then(|write| write.borrow(py).reservations.clone()),
        ..NativeTaskOptions::default()
    };
    let cancel = execution.cancel.clone();
    #[cfg(all(unix, feature = "solve-test-hooks"))]
    let solve_test = solve_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "flagdata-test-hooks"))]
    let flagdata_test = flagdata_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "immoments-test-hooks"))]
    let immoments_test = immoments_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "imregrid-test-hooks"))]
    let imregrid_test = imregrid_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "selected-image-test-hooks"))]
    let selected_image_test = selected_image_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "immath-test-hooks"))]
    let immath_test = immath_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "imstat-test-hooks"))]
    let imstat_test = imstat_test_hooks::take(&surface);
    #[cfg(all(unix, feature = "transform-test-hooks"))]
    let transform_test = transform_test_hooks::take(&surface);
    let worker = std::thread::Builder::new()
        .name(format!("casars-{surface}"))
        .spawn(move || {
            let timing_filter = logging.timing_filter();
            let sink = logging.sink(sender.clone());
            let subscriber = Registry::default()
                .with(CasaLogLayer::filtered(sink.clone()))
                .with(timing_filter);
            let run = || {
                run_task_in_process(
                    &surface,
                    values,
                    &originals,
                    &options.argument_text,
                    &workspace,
                    &execution,
                )
            };
            #[cfg(all(unix, feature = "transform-test-hooks"))]
            let run = || transform_test_hooks::run(transform_test, &sender, run);
            #[cfg(all(unix, feature = "solve-test-hooks"))]
            let run = || solve_test_hooks::run(solve_test, &sender, run);
            #[cfg(all(unix, feature = "flagdata-test-hooks"))]
            let run = || flagdata_test_hooks::run(flagdata_test, &sender, run);
            #[cfg(all(unix, feature = "immoments-test-hooks"))]
            let run = || immoments_test_hooks::run(immoments_test, &sender, run);
            #[cfg(all(unix, feature = "imregrid-test-hooks"))]
            let run = || imregrid_test_hooks::run(imregrid_test, &sender, run);
            #[cfg(all(unix, feature = "selected-image-test-hooks"))]
            let run = || selected_image_test_hooks::run(selected_image_test, &sender, run);
            #[cfg(all(unix, feature = "immath-test-hooks"))]
            let run = || immath_test_hooks::run(immath_test, &sender, run);
            #[cfg(all(unix, feature = "imstat-test-hooks"))]
            let run = || imstat_test_hooks::run(imstat_test, &sender, run);
            let (reply, lines) = tracing::subscriber::with_default(subscriber, run);
            for line in lines {
                if sender.send(WorkerMessage::Log(line + "\n")).is_err() {
                    break;
                }
            }
            if let Err(error) = sink.flush() {
                let _ = sender.send(WorkerMessage::Log(format!(
                    "Error: failed to flush logging: {error}\n"
                )));
            }
            let _ = sender.send(WorkerMessage::Finished);
            reply
        })
        .map_err(|error| {
            PyRuntimeError::new_err(format!("cannot start native task worker: {error}"))
        })?;
    let (logs, interrupted) = collect_logs(py, sys.as_any(), &mut receiver, &cancel, || {
        worker.is_finished()
    });
    let reply = py.detach(move || worker.join());
    if let Some(error) = interrupted {
        return Err(error);
    }
    let reply = reply.map_err(|_| PyRuntimeError::new_err("native task worker panicked"))?;
    Ok(NativeTaskResult { reply, logs })
}

/// Test observer for a legacy split. The caller supplies a lock-free window.
pub(crate) struct SplitCheckpoints {
    #[cfg(all(unix, feature = "transform-test-hooks"))]
    control: Option<transform_test_hooks::Control>,
    #[cfg(all(unix, feature = "transform-test-hooks"))]
    sender: Sender<WorkerMessage>,
}

impl SplitCheckpoints {
    pub(crate) fn run<T>(self, lock_free: bool, work: impl FnOnce() -> T) -> T {
        #[cfg(all(unix, feature = "transform-test-hooks"))]
        if lock_free {
            return transform_test_hooks::run(self.control, &self.sender, work);
        }
        let _ = lock_free;
        work()
    }
}

/// Run the timed legacy tool operation while its Python thread checks signals.
pub(crate) fn run_split_tool(
    py: Python<'_>,
    run: impl FnOnce(TaskCancellation, SplitCheckpoints) -> PyResult<bool> + Send,
) -> PyResult<bool> {
    py.check_signals()?;
    let sys = py.import("sys")?;
    let cancel = TaskCancellation::new();
    let worker_cancel = cancel.clone();
    let (sender, mut receiver) = channel();
    #[cfg(all(unix, feature = "transform-test-hooks"))]
    let control = transform_test_hooks::take("split");
    #[cfg(all(unix, feature = "transform-test-hooks"))]
    let logging = control
        .map(|_| TaskLogging::read(Path::new(".")))
        .transpose()?;
    std::thread::scope(|scope| {
        let worker = std::thread::Builder::new()
            .name("casars-ms-split".to_owned())
            .spawn_scoped(scope, move || {
                let work = || {
                    run(
                        worker_cancel,
                        SplitCheckpoints {
                            #[cfg(all(unix, feature = "transform-test-hooks"))]
                            control,
                            #[cfg(all(unix, feature = "transform-test-hooks"))]
                            sender: sender.clone(),
                        },
                    )
                };
                #[cfg(all(unix, feature = "transform-test-hooks"))]
                let result = if let Some(logging) = logging {
                    let timing_filter = logging.timing_filter();
                    let sink = logging.sink(sender.clone());
                    let subscriber = Registry::default()
                        .with(CasaLogLayer::filtered(sink.clone()))
                        .with(timing_filter);
                    let result = tracing::subscriber::with_default(subscriber, work);
                    if let Err(error) = sink.flush() {
                        let _ = sender.send(WorkerMessage::Log(format!(
                            "Error: failed to flush logging: {error}\n"
                        )));
                    }
                    result
                } else {
                    work()
                };
                #[cfg(not(all(unix, feature = "transform-test-hooks")))]
                let result = work();
                let _ = sender.send(WorkerMessage::Finished);
                result
            })
            .map_err(|error| PyRuntimeError::new_err(format!("cannot start ms.split: {error}")))?;
        let (_, interrupted) = collect_logs(py, sys.as_any(), &mut receiver, &cancel, || {
            worker.is_finished()
        });
        let result = py.detach(move || worker.join());
        if let Some(error) = interrupted {
            return Err(error);
        }
        result.map_err(|_| PyRuntimeError::new_err("ms.split worker panicked"))?
    })
}

fn collect_logs(
    py: Python<'_>,
    sys: &Bound<'_, PyAny>,
    receiver: &mut Receiver<WorkerMessage>,
    cancel: &TaskCancellation,
    worker_finished: impl Fn() -> bool,
) -> (String, Option<PyErr>) {
    let mut interrupted = None;
    let mut logs = String::new();
    loop {
        if let Err(error) = py.check_signals() {
            cancel.cancel();
            interrupted.get_or_insert(error);
        }
        let receiver = &mut *receiver;
        match py.detach(move || receiver.recv_timeout(Duration::from_millis(20))) {
            Ok(WorkerMessage::Log(line)) => {
                logs.push_str(&line);
                if interrupted.is_none()
                    && let Err(error) = relay_log(sys, &line)
                    && error.is_instance_of::<PyKeyboardInterrupt>(py)
                {
                    cancel.cancel();
                    interrupted = Some(error);
                }
            }
            #[cfg(all(
                unix,
                any(
                    feature = "transform-test-hooks",
                    feature = "flagdata-test-hooks",
                    feature = "imstat-test-hooks",
                    feature = "immoments-test-hooks",
                    feature = "solve-test-hooks",
                    feature = "imregrid-test-hooks",
                    feature = "immath-test-hooks",
                    feature = "selected-image-test-hooks"
                )
            ))]
            Ok(WorkerMessage::TestInterrupt(resume)) => {
                // SAFETY: a standard process signal handled by Python. This
                // collector is the same Python thread running the public task.
                assert_eq!(unsafe { libc::raise(libc::SIGINT) }, 0);
                if let Err(error) = py.check_signals() {
                    cancel.cancel();
                    interrupted.get_or_insert(error);
                }
                drop(resume);
            }
            Err(RecvTimeoutError::Timeout) if !worker_finished() => {}
            Ok(WorkerMessage::Finished) | Err(_) => break,
        }
    }
    if let Err(error) = py.check_signals() {
        interrupted.get_or_insert(error);
    }
    (logs, interrupted)
}

fn relay_log(sys: &Bound<'_, PyAny>, text: &str) -> PyResult<()> {
    let stderr = sys.getattr("stderr")?;
    if !stderr.is_none() {
        stderr.call_method1("write", (text,))?;
        stderr.call_method0("flush")?;
    }
    Ok(())
}
