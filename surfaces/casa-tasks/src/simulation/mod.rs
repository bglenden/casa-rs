// SPDX-License-Identifier: LGPL-3.0-or-later

//! The command-line and task surface of casa-rs's simulation tasks:
//! `simobserve`, `simanalyze`, `simalma`, and `predictcomp` (simulation
//! Phases 5c/6, #841), on the shared task front end (#931).

mod alma;
mod analysis;
pub mod predictcomp;
mod task_contract;

pub(crate) use alma::run as run_simalma;
pub use alma::{simalma_front_end, simalma_protocol_descriptor, simalma_task_schema_bundle};
pub(crate) use analysis::run as run_simanalyze;
pub use analysis::{
    simanalyze_front_end, simanalyze_protocol_descriptor, simanalyze_task_schema_bundle,
};
pub(crate) use predictcomp::run as run_predictcomp;
pub use predictcomp::{predictcomp_front_end, predictcomp_task_schema_bundle};
pub use task_contract::*;

use std::path::{Path, PathBuf};
use std::time::Instant;

use casa_contracts::RunProductKind;
use casa_plot_data::{PlotFigure, simulation::PlotDocumentSink};
use casa_simulation::SimulationPlotSink;
use casa_simulation::simobserve::{
    Cancel, SimobserveError, SimobserveOutcome, SimobserveParameters, SimobserveRequest,
    simobserve_with_controls,
};
use casa_simulation::simutil::direction::Directions;
use casa_simulation::{ExecutionControls, SessionResources, SimulatorFormat, SimulatorOptions};
use serde_json::{Map, Value};

use crate::{CasaValue, TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

/// The task's parameters from `resolved`, every simobserve parameter.
fn parameters_from(
    resolved: Map<String, Value>,
) -> Result<(SimobserveTaskParameters, SimobserveParameters), String> {
    let missing = |name: &str, what: &str| format!("simobserve parameter {name}: {what}");
    let text = |name: &str| {
        resolved
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| missing(name, "a string"))
    };
    let texts = |name: &str| -> Result<Vec<String>, String> {
        match resolved.get(name) {
            Some(Value::String(one)) => Ok(vec![one.clone()]),
            Some(Value::Array(many)) => many
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<_>>()
                .ok_or_else(|| missing(name, "strings")),
            _ => Err(missing(name, "a list of strings")),
        }
    };
    // The contract resolves a direction string to a list of one, so one
    // direction is taken as a string, and several as the pointings.
    let directions = |name: &str| -> Result<Directions, String> {
        let mut many = texts(name)?;
        Ok(match many.len() {
            0 => Directions::One(String::new()),
            1 => Directions::One(many.remove(0)),
            _ => Directions::List(many),
        })
    };
    let flag = |name: &str| {
        resolved
            .get(name)
            .and_then(Value::as_bool)
            .ok_or_else(|| missing(name, "a boolean"))
    };
    let integer = |name: &str| {
        resolved
            .get(name)
            .and_then(Value::as_i64)
            .ok_or_else(|| missing(name, "an integer"))
    };
    let number = |name: &str| {
        resolved
            .get(name)
            .and_then(Value::as_f64)
            .ok_or_else(|| missing(name, "a number"))
    };
    let parameters = SimobserveParameters {
        project: text("project")?,
        skymodel: text("skymodel")?,
        inbright: text("inbright")?,
        indirection: text("indirection")?,
        incell: text("incell")?,
        incenter: text("incenter")?,
        inwidth: text("inwidth")?,
        complist: text("complist")?,
        compwidth: text("compwidth")?,
        comp_nchan: integer("comp_nchan")?,
        setpointings: flag("setpointings")?,
        ptgfile: text("ptgfile")?,
        integration: text("integration")?,
        direction: directions("direction")?,
        mapsize: texts("mapsize")?,
        maptype: text("maptype")?,
        pointingspacing: text("pointingspacing")?,
        caldirection: text("caldirection")?,
        calflux: text("calflux")?,
        obsmode: text("obsmode")?,
        refdate: text("refdate")?,
        hourangle: text("hourangle")?,
        totaltime: text("totaltime")?,
        antennalist: text("antennalist")?,
        sdantlist: text("sdantlist")?,
        sdant: integer("sdant")?,
        outframe: text("outframe")?,
        thermalnoise: text("thermalnoise")?,
        user_pwv: number("user_pwv")?,
        t_ground: number("t_ground")?,
        t_sky: number("t_sky")?,
        tau0: number("tau0")?,
        seed: integer("seed")?,
        leakage: number("leakage")?,
        correlator: text("correlator")?,
        graphics: text("graphics")?,
        verbose: flag("verbose")?,
        overwrite: flag("overwrite")?,
        outformat: match text("outformat")?.as_str() {
            "msv2" => SimulatorFormat::Msv2,
            "msv4" => SimulatorFormat::Msv4,
            _ => return Err(missing("outformat", "msv2 or msv4")),
        },
    };
    Ok((SimobserveTaskParameters(resolved), parameters))
}

/// CASA's data directories: the measures data's candidates, which hold
/// `alma/simmos` in a CASA data tree.
fn data_roots() -> Result<Vec<PathBuf>, String> {
    casa_measures::MeasuresRuntime::discover_candidates()
        .map(|candidates| {
            candidates
                .into_iter()
                .map(|candidate| candidate.path)
                .collect()
        })
        .map_err(|error| format!("CASA's data directories: {error}"))
}

fn run_with_payload(
    parameters: SimobserveTaskParameters,
    task: SimobserveParameters,
    workspace: &Path,
    payload: Option<&Path>,
    cancel: &Cancel,
) -> Result<SimobserveRunTaskResult, String> {
    let started = Instant::now();
    let resources = SessionResources::from_controls(&ExecutionControls::default())
        .map_err(|error| error.to_string())?;
    let request = SimobserveRequest {
        workspace: Some(workspace.to_path_buf()),
        parameters: task,
        data_roots: data_roots()?,
        options: SimulatorOptions::from_system(resources).map_err(|error| error.to_string())?,
    };
    let (outcome, plots) = with_figures(payload, |sink| {
        simobserve_with_controls(&request, sink, cancel)
    })
    .map_err(|error| error.to_string())?;
    Ok(run_report(parameters, outcome, plots, started))
}

fn run_report(
    parameters: SimobserveTaskParameters,
    outcome: SimobserveOutcome,
    plots: Vec<PlotFigure>,
    started: Instant,
) -> SimobserveRunTaskResult {
    let mut artifacts: Vec<_> = outcome
        .products
        .iter()
        .map(|path| artifact(&outcome.stem, path))
        .collect();
    for plot in &plots {
        if let Some(path) = &plot.output_file {
            let mut product = artifact(&outcome.stem, path);
            product.exists = false;
            product.render_pending = true;
            artifacts.push(product);
        }
    }
    SimobserveRunTaskResult {
        request: parameters,
        run: SimobserveRunReport {
            stem: outcome.stem,
            directory: outcome.directory.display().to_string(),
            warnings: outcome.warnings,
            elapsed_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
        },
        artifacts,
        plots,
    }
}

/// The product at `path`, named by its suffix after `stem`.
fn artifact(stem: &str, path: &Path) -> SimobserveArtifact {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let kind = name
        .strip_prefix(stem)
        .and_then(|suffix| suffix.strip_prefix('.'))
        .unwrap_or(&name)
        .to_string();
    let resource_kind =
        if kind == "ms" || kind.ends_with(".ms") || kind == "ps.zarr" || kind.ends_with(".ps.zarr")
        {
            RunProductKind::MeasurementSet
        } else if kind.ends_with("skymodel")
            || kind.ends_with(".flat")
            || kind == "newmodel"
            || kind == "quick.psf"
        {
            RunProductKind::CasaImage
        } else if kind.ends_with(".txt") || kind.ends_with(".png") {
            RunProductKind::File
        } else {
            RunProductKind::CasaTable
        };
    SimobserveArtifact {
        label: name,
        kind,
        path: path.display().to_string(),
        exists: path.exists(),
        render_pending: false,
        resource_kind,
    }
}

/// The front end of the `simobserve` binary, which hosts `simobserve`.
pub fn task_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    TaskFrontEnd::new_with_deferred_schema(
        "simobserve",
        simobserve_task_schema_bundle(),
        &["simobserve"],
        run_task,
    )
    .expect("the simobserve contract carries its surface")
}

/// Run one resolved simobserve request.
pub(crate) fn run_task(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let (parameters, mut simulation) =
        parameters_from(task.plain_values()).map_err(TaskFailure::validation)?;
    if let Some(reason) = simulation.output_format_refusal() {
        return Err(TaskFailure::validation(reason).at("outformat"));
    }
    if task.native_options().is_some() {
        let project = task.io_path(&simulation.project);
        for path in [&mut simulation.skymodel, &mut simulation.complist] {
            *path = task.io_path(path.as_str()).to_string_lossy().into_owned();
        }
        simulation.project = project.to_string_lossy().into_owned();
    }
    let payload = plot_payload(task);
    let cancel = cancellation(task);
    let result = run_with_payload(
        parameters,
        simulation,
        task.workspace(),
        payload.as_deref(),
        &cancel,
    )
    .map_err(|error| simulation_failure(&cancel, SimobserveError::Raised(error)))?;
    let text = format!(
        "Wrote {} products of {} in {}\n",
        result.artifacts.len(),
        result.run.stem,
        result.run.directory
    );
    Ok(TaskSuccess::new(CasaValue::None, &result)?.with_text(text))
}

fn with_figures<T>(
    payload: Option<&Path>,
    run: impl FnOnce(Option<&mut dyn SimulationPlotSink>) -> Result<T, SimobserveError>,
) -> Result<(T, Vec<PlotFigure>), SimobserveError> {
    match payload {
        Some(path) => {
            let mut sink = PlotDocumentSink::new(path);
            let outcome = run(Some(&mut sink))?;
            Ok((outcome, sink.into_figures()))
        }
        None => run(None).map(|outcome| (outcome, Vec::new())),
    }
}

fn cancellation(task: &TaskInvocation<'_>) -> Cancel {
    task.cancellation().cloned().unwrap_or_default()
}

fn simulation_failure(cancel: &Cancel, error: SimobserveError) -> TaskFailure {
    if cancel.is_cancelled() {
        TaskFailure::interrupted(error.to_string())
    } else if let SimobserveError::Parameter { name, reason } = error {
        TaskFailure::validation(reason).at(name)
    } else {
        TaskFailure::execution(error.to_string())
    }
}

fn plot_payload(task: &TaskInvocation<'_>) -> Option<PathBuf> {
    task.native_options().map_or_else(
        || std::env::var_os("CASARS_PLOT_PAYLOAD").map(PathBuf::from),
        |options| options.plot_payload.clone(),
    )
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;

    use crate::{ParameterRuntime, TaskCommandLine, resolve_plain_values};

    use super::*;

    /// A command line as the front end resolves it, read into the task's
    /// parameters.
    fn resolve_cli_request(
        args: &[OsString],
    ) -> Result<(SimobserveTaskParameters, SimobserveParameters), String> {
        let bundle = casa_contracts::builtin_surface_bundle("simobserve")?;
        let line = TaskCommandLine::parse(&bundle, args)?;
        let session = ParameterRuntime::default()
            .open_session(line.open_session_request(bundle))
            .map_err(|error| error.to_string())?;
        parameters_from(TaskInvocation::new(&session, Path::new(".")).plain_values())
    }

    fn resolve_request(parameters: &Map<String, Value>) -> SimobserveParameters {
        let bundle = casa_contracts::builtin_surface_bundle("simobserve").unwrap();
        let resolved =
            resolve_plain_values(bundle, std::env::current_dir().unwrap(), parameters).unwrap();
        parameters_from(resolved).expect("simobserve parameters").1
    }

    #[test]
    fn the_defaults_resolve_to_casas() {
        assert_eq!(
            resolve_request(&Map::new()),
            SimobserveParameters::default()
        );
    }

    #[test]
    fn simanalyze_domain_defaults_match_catalog_resolution() {
        let catalog_defaults = resolve_plain_values(
            casa_contracts::builtin_surface_bundle("simanalyze").expect("simanalyze surface"),
            PathBuf::from("."),
            &Map::new(),
        )
        .expect("simanalyze defaults resolve");
        assert_eq!(
            casa_simulation::simanalyze::default_parameters(),
            catalog_defaults
        );
    }

    #[test]
    fn simalma_domain_defaults_match_catalog_resolution() {
        let catalog_defaults = resolve_plain_values(
            casa_contracts::builtin_surface_bundle("simalma").expect("simalma surface"),
            PathBuf::from("."),
            &Map::new(),
        )
        .expect("simalma defaults resolve");
        assert_eq!(
            casa_simulation::simalma::default_parameters(),
            catalog_defaults
        );
    }

    #[test]
    fn flags_and_json_resolve_alike() {
        let flags: Vec<OsString> = [
            "--project",
            "p",
            "--antennalist",
            "alma.out10.cfg",
            "--direction",
            "J2000 19h00m00 -23d00m00",
            "--no-overwrite",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        let (_, from_flags) = resolve_cli_request(&flags).expect("flags");
        let json = serde_json::json!({
            "project": "p",
            "antennalist": "alma.out10.cfg",
            "direction": "J2000 19h00m00 -23d00m00",
            "overwrite": false,
        });
        let json = json.as_object().expect("an object");
        let from_json = resolve_request(json);
        assert_eq!(from_flags, from_json);
        assert_eq!(
            from_json.direction,
            Directions::One("J2000 19h00m00 -23d00m00".to_string())
        );
        assert!(!from_json.overwrite);
        assert_eq!(from_json.ptgfile, "$project.ptg.txt");
        // A list of one is its direction; several are the pointings.
        let directions = |value: Value| {
            let mut json = json.clone();
            json.insert("direction".to_string(), value);
            resolve_request(&json).direction
        };
        assert_eq!(
            directions(serde_json::json!(["J2000 19h00m00 -23d00m00"])),
            from_json.direction
        );
        assert_eq!(
            directions(serde_json::json!([
                "J2000 19h00m00 -23d00m00",
                "J2000 19h00m01 -23d00m00"
            ])),
            Directions::List(vec![
                "J2000 19h00m00 -23d00m00".to_string(),
                "J2000 19h00m01 -23d00m00".to_string()
            ])
        );
        assert_eq!(
            directions(serde_json::json!([])),
            Directions::One(String::new())
        );
    }

    #[test]
    fn products_are_named_by_their_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path();
        let products = [
            "ms",
            "noisy.ms",
            "skymodel.flat",
            "quick.psf",
            "ptg.txt",
            "fullpol.cal",
        ]
        .map(|suffix| project.join(format!("p.alma.out01.{suffix}")));
        std::fs::create_dir(&products[0]).unwrap();
        let png = project.join("p.alma.out01.quick.png");
        std::fs::write(&png, "previous run").unwrap();
        let figure = |output_file| PlotFigure {
            output_file,
            show: true,
            document: casa_plot_data::PlotDocument {
                id: "summary".into(),
                title: String::new(),
                subtitle: String::new(),
                header_lines: vec![],
                axes: vec![],
                layers: vec![],
                annotations: vec![],
                panels: vec![],
                show_legend: false,
                layout: None,
            },
        };
        let report = run_report(
            SimobserveTaskParameters::default(),
            SimobserveOutcome {
                stem: "p.alma.out01".into(),
                directory: project.to_owned(),
                products: products.into(),
                warnings: vec!["summary".into()],
            },
            vec![figure(None), figure(Some(png))],
            Instant::now(),
        );
        assert_eq!(report.run.warnings, ["summary"]);
        assert_eq!(report.plots.len(), 2);
        assert!(report.artifacts[0].exists && !report.artifacts[0].render_pending);
        let pending = report.artifacts.last().unwrap();
        assert!(pending.render_pending && !pending.exists);
        let kinds: Vec<_> = report
            .artifacts
            .iter()
            .map(|a| (a.kind.as_str(), a.resource_kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("ms", RunProductKind::MeasurementSet),
                ("noisy.ms", RunProductKind::MeasurementSet),
                ("skymodel.flat", RunProductKind::CasaImage),
                ("quick.psf", RunProductKind::CasaImage),
                ("ptg.txt", RunProductKind::File),
                ("fullpol.cal", RunProductKind::CasaTable),
                ("quick.png", RunProductKind::File),
            ]
        );
    }
}
