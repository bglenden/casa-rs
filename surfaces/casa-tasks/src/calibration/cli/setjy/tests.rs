// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for `setjy` reference-frequency parsing and refusal ordering (#2990).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use casa_calibration::attachment::OpenedMs;
use casa_contracts::{CasaKey, CasaValue, ParameterValue};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{ArrayValue, Complex32};
use casa_ms::MeasurementSet;
use casa_ms::schema::main_table::VisibilityDataColumn;
use casa_tables::Slicer;
use ndarray::ArrayD;

use super::{reference_frequency, run, run_ms};
use crate::{OpenSessionRequest, ParameterRuntime, TaskFailure, TaskInvocation};

fn unpack_trial(root: &Path, archive_name: &str) -> PathBuf {
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../libs/casacore/casa-ms/tests/fixtures/ms_trial")
        .join(format!("{archive_name}.tgz"));
    let status = Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(root)
        .status()
        .expect("run tar");
    assert!(status.success(), "tar failed for {}", archive.display());
    root.join(archive_name)
}

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).expect("read_dir") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.is_dir() {
                visit(base, &path, out);
            } else if path.is_file() {
                let rel = path.strip_prefix(base).expect("strip_prefix").to_path_buf();
                out.insert(rel, std::fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}

fn open_session(workspace: &Path, overrides: &[(&str, ParameterValue)]) -> crate::ParameterSession {
    let bundle = casa_contracts::builtin_surface_bundle("setjy").expect("setjy bundle");
    let mut request = OpenSessionRequest::defaults(bundle, workspace);
    request.managed_save = false;
    for (name, value) in overrides {
        request
            .override_patch
            .values
            .insert((*name).to_owned(), value.clone());
    }
    ParameterRuntime::default()
        .open_session(request)
        .expect("open setjy session")
}

fn invoke_setjy_err(workspace: &Path, overrides: &[(&str, ParameterValue)]) -> TaskFailure {
    let session = open_session(workspace, overrides);
    run(&TaskInvocation::new(&session, workspace)).expect_err("expected setjy error")
}

fn invoke_setjy_ms_ok(
    workspace: &Path,
    ms: &Path,
    overrides: &[(&str, ParameterValue)],
) -> CasaValue {
    let session = open_session(workspace, overrides);
    let opened = OpenedMs::open(ms).expect("open ms");
    run_ms(
        &TaskInvocation::new(&session, workspace),
        ms,
        opened,
        &mut [],
        true,
        false,
    )
    .expect("expected setjy success")
}

fn first_stokes_i(value: &CasaValue) -> f64 {
    fn dict_get<'a>(value: &'a CasaValue, key: &str) -> &'a CasaValue {
        let CasaValue::Dict { entries } = value else {
            panic!("expected dict, got {value:?}");
        };
        &entries
            .iter()
            .find(|entry| matches!(&entry.key, CasaKey::String(name) if name == key))
            .expect("missing key")
            .value
    }
    let CasaValue::FloatArray { data, .. } = dict_get(dict_get(dict_get(value, "0"), "0"), "fluxd")
    else {
        panic!("expected fluxd array");
    };
    data[0].0
}

fn manual_args(
    vis: ParameterValue,
    field: &str,
    scratch: bool,
    spix: f64,
    reffreq: &str,
) -> Vec<(&'static str, ParameterValue)> {
    vec![
        ("vis", vis),
        ("field", ParameterValue::String(field.into())),
        ("standard", ParameterValue::String("manual".into())),
        ("usescratch", ParameterValue::Bool(scratch)),
        (
            "fluxdensity",
            ParameterValue::Array(vec![ParameterValue::Float(2.5)]),
        ),
        (
            "spix",
            ParameterValue::Array(vec![ParameterValue::Float(spix)]),
        ),
        ("reffreq", ParameterValue::String(reffreq.into())),
    ]
}

#[test]
fn reference_frequency_preserves_valid_controls_and_refuses_bad_values() {
    for (input, expected_hz, expected_frame) in [
        ("40GHz", 40.0e9, FrequencyRef::LSRK),
        ("1.4 GHz", 1.4e9, FrequencyRef::LSRK),
        ("1.5e9Hz", 1.5e9, FrequencyRef::LSRK),
        ("TOPO 40GHz", 40.0e9, FrequencyRef::TOPO),
        ("invalid 40GHz", 40.0e9, FrequencyRef::LSRK),
        (
            "LSRK 7.49481145mm",
            299_792_458.0 / 7.49481145e-3,
            FrequencyRef::LSRK,
        ),
        ("25ps", 1.0 / 25.0e-12, FrequencyRef::LSRK),
    ] {
        let freq = reference_frequency(input)
            .expect("valid reference")
            .expect("non-empty reference");
        assert_eq!(freq.refer(), expected_frame, "{input}");
        assert!(
            (freq.hz() - expected_hz).abs() <= expected_hz * 1.0e-12,
            "{input}: got {}",
            freq.hz()
        );
    }

    assert!(reference_frequency("").unwrap().is_none());
    assert!(reference_frequency("   ").unwrap().is_none());
    assert_eq!(reference_frequency("0GHz").unwrap().unwrap().hz(), 0.0);
    assert_eq!(reference_frequency("-1GHz").unwrap().unwrap().hz(), -1.0e9);

    for (input, needle) in [
        ("bad", "Empty QuantumHolder argument for asQuantumDouble"),
        (
            "TOPO bad",
            "Empty QuantumHolder argument for asQuantumDouble",
        ),
        ("NaNGHz", "Empty QuantumHolder argument for asQuantumDouble"),
        ("infGHz", "Empty QuantumHolder argument for asQuantumDouble"),
        ("LSRK", "Empty QuantumHolder argument for asQuantumDouble"),
        (
            "1GHz foo",
            "Empty QuantumHolder argument for asQuantumDouble",
        ),
        ("0m", "non-finite"),
        ("0s", "non-finite"),
        ("1Jy", "Quantum::assure non-conforming unit type 'Jy'"),
        ("TOPO 1Jy", "Quantum::assure non-conforming unit type 'Jy'"),
        ("1e9", "Quantum::assure non-conforming unit type ''"),
    ] {
        let err = reference_frequency(input).expect_err("must reject invalid reference");
        assert_eq!(err.parameter.as_deref(), Some("reffreq"), "{input}");
        assert!(err.message.contains(needle), "{input}: {}", err.message);
    }
}

#[test]
fn invalid_reffreq_leaves_fresh_sentinel_virtual_and_msv4_untouched() {
    for (reference, needle) in [
        ("bad", "Empty QuantumHolder argument for asQuantumDouble"),
        ("1Jy", "Quantum::assure non-conforming unit type 'Jy'"),
        ("0GHz", "invalid manual flux"),
        ("-1GHz", "invalid manual flux"),
    ] {
        // Fresh MSv2 (scratch and virtual).
        for scratch in [true, false] {
            let root = tempfile::tempdir().expect("tempdir");
            let ms = unpack_trial(root.path(), "ms_trial.ms");
            let before = snapshot_tree(&ms);
            let args = manual_args(
                ParameterValue::String(ms.to_string_lossy().into_owned()),
                "0",
                scratch,
                -0.8,
                reference,
            );
            let err = invoke_setjy_err(root.path(), &args);
            assert!(
                err.message.contains(needle),
                "{reference} scratch={scratch}: {}",
                err.message
            );
            assert_eq!(snapshot_tree(&ms), before, "{reference} scratch={scratch}");
            assert!(
                MeasurementSet::open(&ms)
                    .unwrap()
                    .main_table()
                    .schema()
                    .unwrap()
                    .column("MODEL_DATA")
                    .is_none()
            );
        }

        // Pre-existing MODEL_DATA sentinel (7 + 8j).
        let root = tempfile::tempdir().expect("tempdir");
        let ms = unpack_trial(root.path(), "ms_trial.ms");
        let opened = OpenedMs::open(&ms)
            .unwrap()
            .initialize(VisibilityDataColumn::ModelData)
            .unwrap();
        opened.release().unwrap();
        {
            let mut opened_ms = MeasurementSet::open(&ms).unwrap();
            let shape = opened_ms
                .main_table()
                .column_accessor("DATA")
                .unwrap()
                .array_cell(0)
                .unwrap()
                .shape()
                .to_vec();
            let slicer = Slicer::new(vec![0; shape.len()], shape.clone(), vec![1; shape.len()])
                .expect("full cell slicer");
            let sentinel =
                ArrayValue::Complex32(ArrayD::from_elem(shape, Complex32::new(7.0, 8.0)));
            for row in 0..opened_ms.row_count() {
                opened_ms
                    .main_table_mut()
                    .put_cell_slice("MODEL_DATA", row, &slicer, &sentinel)
                    .unwrap();
            }
            opened_ms.save().unwrap();
        }
        let before = snapshot_tree(&ms);
        let args = manual_args(
            ParameterValue::String(ms.to_string_lossy().into_owned()),
            "0",
            true,
            -0.8,
            reference,
        );
        let err = invoke_setjy_err(root.path(), &args);
        assert!(err.message.contains(needle), "{reference}: {}", err.message);
        assert_eq!(snapshot_tree(&ms), before, "{reference} sentinel mutated");

        // MSv4 store.
        let root = tempfile::tempdir().expect("tempdir");
        let msv4 = unpack_trial(root.path(), "ms_trial.ps.zarr");
        let before = snapshot_tree(&msv4);
        let args = manual_args(
            ParameterValue::String(msv4.to_string_lossy().into_owned()),
            "0",
            true,
            -0.8,
            reference,
        );
        let err = invoke_setjy_err(root.path(), &args);
        assert!(
            err.message.contains(needle),
            "{reference} msv4: {}",
            err.message
        );
        assert_eq!(snapshot_tree(&msv4), before, "{reference} msv4 mutated");
    }
}

#[test]
fn setjy_reffreq_precedence_unknown_prefix_and_empty_string() {
    let root = tempfile::tempdir().expect("tempdir");
    let ms = unpack_trial(root.path(), "ms_trial.ms");
    let vis = ParameterValue::String(ms.to_string_lossy().into_owned());

    let spix_zero = invoke_setjy_err(
        root.path(),
        &manual_args(vis.clone(), "0", true, 0.0, "bad"),
    );
    assert!(
        spix_zero.message.contains("Empty QuantumHolder"),
        "{}",
        spix_zero.message
    );

    let unmatched = invoke_setjy_err(
        root.path(),
        &manual_args(vis.clone(), "999", true, -0.8, "bad"),
    );
    assert!(
        unmatched.message.contains("Empty QuantumHolder"),
        "{}",
        unmatched.message
    );

    let bad_spix = invoke_setjy_err(
        root.path(),
        &manual_args(vis.clone(), "0", true, 11.0, "bad"),
    );
    assert!(
        bad_spix.message.contains("greater than 10"),
        "{}",
        bad_spix.message
    );

    let fluxscale = invoke_setjy_err(
        root.path(),
        &[
            ("vis", vis.clone()),
            ("field", ParameterValue::String("0".into())),
            ("standard", ParameterValue::String("fluxscale".into())),
            ("fluxdict", ParameterValue::Table(BTreeMap::new())),
            ("usescratch", ParameterValue::Bool(true)),
            ("reffreq", ParameterValue::String("bad".into())),
        ],
    );
    assert!(
        fluxscale.message.contains("fluxdict"),
        "{}",
        fluxscale.message
    );

    let solar = invoke_setjy_err(
        root.path(),
        &[
            ("vis", vis.clone()),
            ("field", ParameterValue::String("0".into())),
            (
                "standard",
                ParameterValue::String("Butler-JPL-Horizons 2012".into()),
            ),
            (
                "fluxdensity",
                ParameterValue::Array(vec![ParameterValue::Float(1.0)]),
            ),
            ("usescratch", ParameterValue::Bool(true)),
            ("reffreq", ParameterValue::String("bad".into())),
        ],
    );
    assert!(
        solar.message.contains("No componentlist is generated"),
        "{}",
        solar.message
    );

    let accepted = invoke_setjy_ms_ok(
        root.path(),
        &ms,
        &manual_args(vis, "0", true, -0.8, "invalid 40GHz"),
    );
    let expected = 2.5 * (44.0_f64 / 40.0).powf(-0.8);
    assert!((first_stokes_i(&accepted) - expected).abs() < 1.0e-10);

    let empty_root = tempfile::tempdir().expect("tempdir");
    let empty_ms = unpack_trial(empty_root.path(), "ms_trial.ms");
    let empty_vis = ParameterValue::String(empty_ms.to_string_lossy().into_owned());
    let empty = invoke_setjy_ms_ok(
        empty_root.path(),
        &empty_ms,
        &manual_args(empty_vis, "0", true, -0.8, ""),
    );
    assert!(matches!(empty, CasaValue::Dict { entries } if entries.is_empty()));
}
