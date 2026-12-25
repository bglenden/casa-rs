// SPDX-License-Identifier: LGPL-3.0-or-later

//! msexplore and plotms task completions from the real provider.
//!
//! A request goes as the Python tasks send it: the projection of a typed
//! parameter session, one `--json-run` request on stdin, whose typed reply
//! goes through the completion decoder (#835, #931). Nothing injects an
//! output format, so the user's `format` decides the summary in `output` and
//! on the binary's own command line (#836).

#[path = "../../../libs/casacore/casa-ms/tests/common/mod.rs"]
mod common;

use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use casa_contracts::{ParameterValue, RunProductKind, TaskReply, builtin_surface_bundle};
use casa_tasks::{
    ParameterSession, TaskCompletion, decode_task_completion, project_provider_invocation,
};
use common::{NUM_CHAN, NUM_CORR, TIME_BASE_SECONDS, create_msexplore_fixture_ms};
use tempfile::tempdir;

fn text(value: &str) -> ParameterValue {
    ParameterValue::String(value.to_string())
}

/// Run `surface` through the real msexplore provider with `parameters`,
/// returning its reply and decoded successful completion.
fn run(
    surface: &str,
    workspace: &Path,
    parameters: &[(&str, ParameterValue)],
) -> (TaskReply, TaskCompletion) {
    let bundle = builtin_surface_bundle(surface).expect("surface bundle");
    let mut session = ParameterSession::defaults(bundle).expect("default session");
    for (name, value) in parameters {
        session.set(*name, value.clone()).expect("set parameter");
    }
    let invocation = project_provider_invocation(&session).expect("provider invocation");
    assert_eq!(invocation.args, ["--json-run", "-"]);

    let mut child = Command::new(env!("CARGO_BIN_EXE_msexplore"))
        .args(&invocation.args)
        .current_dir(workspace)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run msexplore");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(invocation.stdin.expect("request").as_bytes())
        .expect("write request");
    let output = child.wait_with_output().expect("msexplore output");
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).expect("utf-8 stdout");
    let reply: TaskReply = serde_json::from_str(&stdout).expect("typed reply");
    let values = parameters
        .iter()
        .map(|(name, value)| {
            (
                (*name).to_string(),
                match value {
                    ParameterValue::String(value) => value.clone(),
                    ParameterValue::Bool(value) => value.to_string(),
                    other => panic!("unexpected test parameter value {other:?}"),
                },
            )
        })
        .collect::<Vec<_>>();
    let TaskReply::Succeeded { result, .. } = &reply else {
        panic!("{surface}: {reply:?}");
    };
    let completion = decode_task_completion(session.bundle(), result, workspace, &values)
        .unwrap_or_else(|error| panic!("{surface} completion: {error}\nstdout: {stdout}"));
    (reply, completion)
}

/// The binary's own command line for `surface`, returning its stdout.
fn command_line(surface: &str, workspace: &Path, args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_msexplore"))
        .arg(surface)
        .args(args)
        .arg("--no-save-last")
        .current_dir(workspace)
        .output()
        .expect("run msexplore");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("utf-8 stdout")
}

fn is_json(text: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(text).is_ok()
}

fn is_fixture_summary(summary: &serde_json::Value) -> bool {
    summary["measurement_set"]["path"]
        .as_str()
        .is_some_and(|path| path.ends_with("msexplore_fixture.ms"))
}

#[test]
fn user_format_decides_the_summary_on_stdout_and_in_output() {
    let surface = "msexplore";
    let workspace = tempdir().expect("tempdir");
    let vis_path = create_msexplore_fixture_ms(workspace.path());
    let vis_arg = vis_path.to_str().unwrap();
    let vis = text(vis_arg);

    let stdout = command_line(surface, workspace.path(), &[vis_arg]);
    assert!(
        !stdout.trim().is_empty() && !is_json(&stdout),
        "{surface} default format should print the text summary: {stdout}"
    );
    let stdout = command_line(surface, workspace.path(), &[vis_arg, "--format", "json"]);
    let summary: serde_json::Value = serde_json::from_str(&stdout).expect("JSON summary");
    assert!(is_fixture_summary(&summary), "{surface}: {summary}");

    // msexplore returns the summary record and includes it in the task result.
    let (reply, completion) = run(surface, workspace.path(), &[("vis", vis.clone())]);
    let TaskReply::Succeeded { value, result, .. } = reply else {
        panic!("{surface}: {reply:?}");
    };
    assert!(is_fixture_summary(&value.to_plain_json()));
    assert!(
        is_fixture_summary(&result["summary"]),
        "{surface}: {result}"
    );
    assert_eq!(completion.summary, format!("{surface} completed"));
    assert!(completion.products.is_empty(), "{surface}");

    for (format, file, json) in [
        ("text", "summary.txt", false),
        ("json", "summary.json", true),
    ] {
        let (_, completion) = run(
            surface,
            workspace.path(),
            &[
                ("vis", vis.clone()),
                ("format", text(format)),
                ("output", text(file)),
            ],
        );
        let written = fs::read_to_string(workspace.path().join(file)).expect("summary file");
        assert_eq!(is_json(&written), json, "{surface} {format}: {written}");
        assert_eq!(completion.products.len(), 1, "{surface} {format}");
        let product = &completion.products[0];
        assert_eq!(product.id, "output", "{surface}");
        assert_eq!(product.resource_kind, RunProductKind::File, "{surface}");
        assert!(product.exists, "{surface}: {product:?}");

        let cli_file = format!("cli-{file}");
        let stdout = command_line(
            surface,
            workspace.path(),
            &[vis_arg, "--format", format, "--output", &cli_file],
        );
        assert!(stdout.is_empty(), "{surface} {format}: {stdout}");
        assert_eq!(
            fs::read_to_string(workspace.path().join(cli_file)).expect("CLI report"),
            written,
        );
    }
}

#[cfg(unix)]
#[test]
fn structured_plain_msv4_request_writes_its_summary() {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::msexplore::{DEFAULT_MAX_PLOT_POINTS, MsExploreSpec, MsPageExportRange};
    use casa_tasks::ms::msexplore::task_contract::MsExploreRunTaskRequest;

    let workspace = tempdir().expect("tempdir");
    let archive = include_bytes!(
        "../../../libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz"
    );
    tar::Archive::new(flate2::read::GzDecoder::new(archive.as_slice()))
        .unpack(workspace.path())
        .expect("unpack independent MSv4 fixture");
    let output = workspace.path().join("summary.json");
    let request = MsExploreRunTaskRequest {
        spec: MsExploreSpec {
            ms_path: workspace.path().join("ms_trial.ps.zarr"),
            summary_format: MeasurementSetSummaryOutputFormat::Json,
            selection: MsSelection::default(),
            header_items: Vec::new(),
            page_title: None,
            exprange: MsPageExportRange::Current,
            max_plot_points: DEFAULT_MAX_PLOT_POINTS,
            plots: Vec::new(),
        },
        summary_output_path: Some(output.clone()),
        overwrite_outputs: false,
        flag_edit: None,
        plot_export: None,
    };
    let result = request.execute().expect("export MSv4 summary");
    assert_eq!(
        result.summary_output_path.as_deref(),
        Some(output.as_path())
    );
    assert_eq!(result.summary.measurement_set.row_count, 120);
    let written = fs::read(&output).expect("summary file");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&written).expect("JSON summary"),
        serde_json::to_value(&result.summary).expect("summary value"),
    );
    assert!(
        request
            .execute()
            .expect_err("existing report must be preserved")
            .contains("refusing to overwrite")
    );
    assert_eq!(fs::read(&output).expect("preserved report"), written);
}

#[test]
fn plot_and_flag_preview_products_are_reported_as_files() {
    let surface = "msexplore";
    let workspace = tempdir().expect("tempdir");
    let vis = create_msexplore_fixture_ms(workspace.path());
    let (_, completion) = run(
        surface,
        workspace.path(),
        &[
            ("vis", text(vis.to_str().unwrap())),
            ("preset", text("amplitude_vs_time")),
            ("plot_output", text("amp.txt")),
            ("flag_action", text("flag")),
            ("flag_selected", ParameterValue::Bool(true)),
            ("flag_output", text("preview.json")),
        ],
    );

    let ids = completion
        .products
        .iter()
        .map(|product| product.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["plot_output", "flag_output"], "{surface}");
    for product in &completion.products {
        assert_eq!(product.resource_kind, RunProductKind::File, "{surface}");
        assert!(product.exists, "{surface}: {product:?}");
    }
    let preview: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(workspace.path().join("preview.json")).expect("preview file"),
    )
    .expect("flag preview JSON");
    assert!(
        preview.get("matched_points").is_some(),
        "{surface}: {preview}"
    );
}

#[test]
#[cfg(feature = "calibration")]
fn plotms_callibrary_errors_distinguish_plain_and_calibrated_hosts() {
    let workspace = tempdir().unwrap();
    let vis = create_msexplore_fixture_ms(workspace.path());
    let request = serde_json::json!({
        "surface": "plotms",
        "values": {
            "vis": vis, "xaxis": "Time", "yaxis": "amp",
            "plotfile": "plot.txt", "showgui": false, "callib": ["missing.callib"]
        }
    });
    let path = workspace.path().join("request.json");
    fs::write(&path, request.to_string()).unwrap();
    let cli = |binary| {
        let output = Command::new(binary)
            .args(["plotms", "--json-run"])
            .arg(&path)
            .current_dir(workspace.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        serde_json::from_slice(&output.stdout).expect("typed refusal")
    };
    let check = |reply: TaskReply, reason: &str| {
        let TaskReply::Failed {
            parameter, message, ..
        } = reply
        else {
            panic!("accepted missing callibrary");
        };
        assert_eq!(parameter.as_deref(), Some("callib"), "{message}");
        assert!(message.contains(reason), "{message}");
    };
    check(
        cli(env!("CARGO_BIN_EXE_msexplore")),
        "use casars.tasks.plotms",
    );
    let missing = "callib file does not exist";
    check(cli(env!("CARGO_BIN_EXE_calibrate")), missing);
    let ParameterValue::Table(values) =
        ParameterValue::from_plain_json(&request["values"]).unwrap()
    else {
        unreachable!()
    };
    let (native, _) = casa_tasks::run_task_in_process(
        "plotms",
        values,
        &Default::default(),
        &Default::default(),
        workspace.path(),
        &Default::default(),
    );
    check(native, missing);
}

#[test]
fn casa_plotms_names_export_existing_measurement_set_plots() {
    let workspace = tempdir().expect("tempdir");
    let vis = create_msexplore_fixture_ms(workspace.path());
    let (reply, completion) = run(
        "plotms",
        workspace.path(),
        &[
            ("vis", text(vis.to_str().unwrap())),
            ("xaxis", text("Time")),
            ("yaxis", text("amp")),
            ("plotfile", text("plot.txt")),
            ("showgui", ParameterValue::Bool(false)),
        ],
    );
    let TaskReply::Succeeded { value, result, .. } = reply else {
        panic!("{reply:?}");
    };
    assert_eq!(value, casa_contracts::CasaValue::None);
    let path = workspace.path().join("plot.txt");
    let reported = result["text_file"].as_str().expect("PlotMS text file");
    assert_eq!(workspace.path().join(reported), path);
    let export = fs::read_to_string(&path).expect("PlotMS text export");
    assert!(export.lines().any(|line| line.starts_with("# Time Amp ")));
    let mut points = export.lines().filter(|line| !line.starts_with('#'));
    let first = points.next().expect("first visibility point");
    assert!(
        first.starts_with(&format!("{TIME_BASE_SECONDS:.3} 0 ")),
        "{first}"
    );
    assert_eq!(points.count() + 1, 4 * NUM_CORR * NUM_CHAN);
    assert_eq!(completion.products.len(), 1);
    assert_eq!(completion.products[0].id, "plotfile:1");
    assert!(completion.products[0].exists);
}
