// SPDX-License-Identifier: LGPL-3.0-or-later
//! Isolated counting-heap regression tests for `concat_with_memory` on the
//! MSv4 output path (#3184): widened 4096-channel admission & smaller-traversal
//! selection, small all-MSv4 preservation at 1 MiB, mixed MSv2/MSv4 with
//! synthesized groups and pointing, and append destination preservation on
//! early refusal.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use casa_ms::observation_io::{Msv4Observation, OpenOptions};
use casa_mstransform::concat::{ConcatRequest, concat, concat_with_memory};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, Observation,
    ObservationError, PointingDirection, PointingRequest, ReadEvent, Roles, TimeSelection,
    WeightRequest,
};
use num_complex::Complex32;
use serde_json::json;
use zarrs::array::{Array, ArrayMetadata, ArrayMetadataOptions, ArraySubset};
use zarrs::filesystem::FilesystemStore;
use zarrs::metadata::v3::ArrayMetadataV3;

use super::heap;

const LAW_VAR: &str = "CASA_RS_CONCAT_MSV4_LAW";
static SETTLED: AtomicBool = AtomicBool::new(false);

const MIB: usize = 1 << 20;
const KIB: usize = 1 << 10;

fn alone(name: &str) -> bool {
    assert_eq!(
        std::thread::current().name(),
        Some(name),
        "a counting law runs alone under its own name"
    );
    if std::env::var_os(LAW_VAR).is_some_and(|law| law == name) {
        std::thread::sleep(std::time::Duration::from_millis(10));
        SETTLED.store(true, Ordering::Relaxed);
        return true;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([name, "--exact", "--test-threads=1", "--nocapture"])
        .env(LAW_VAR, name)
        .output()
        .expect("spawn isolated test");
    assert!(
        output.status.success(),
        "{name} failed in isolated process:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

fn unpack_fixture(root: &Path, name: &str) -> PathBuf {
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures/ms_trial")
        .join(format!("{name}.tgz"));
    tar::Archive::new(flate2::read::GzDecoder::new(
        fs::File::open(archive).expect("fixture archive"),
    ))
    .unpack(root)
    .expect("unpack fixture");
    root.join(name)
}

fn copy_dir(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir dst");
    for entry in fs::read_dir(src).expect("read_dir src") {
        let entry = entry.expect("dir entry");
        let target = dst.join(entry.file_name());
        if entry.file_type().expect("file_type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}

fn shift_msv4_time(store: &Path, offset_s: f64) {
    let fs_store = Arc::new(FilesystemStore::new(store).expect("fs store"));
    let time = Array::open(fs_store.clone(), "/ms_trial_0/time").expect("open time");
    let values: Vec<f64> = time
        .retrieve_array_subset(&time.subset_all())
        .expect("read time");
    let shifted: Vec<f64> = values.iter().map(|t| t + offset_s).collect();
    time.store_array_subset(&time.subset_all(), &shifted)
        .expect("write shifted time");
    let centroid = Array::open(fs_store, "/ms_trial_0/TIME_CENTROID").expect("open TIME_CENTROID");
    let c_vals: Vec<f64> = centroid
        .retrieve_array_subset(&centroid.subset_all())
        .expect("read centroid");
    let c_shifted: Vec<f64> = c_vals.iter().map(|t| t + offset_s).collect();
    centroid
        .store_array_subset(&centroid.subset_all(), &c_shifted)
        .expect("write shifted centroid");
}

#[expect(
    clippy::too_many_arguments,
    reason = "local test helper mirroring Zarr v3 array metadata fields"
)]
fn create_blosc_array<T: zarrs::array::Element>(
    store: &Arc<FilesystemStore>,
    path: &str,
    shape: &[u64],
    chunks: &[u64],
    data_type: &str,
    type_size: usize,
    fill: serde_json::Value,
    dims: &[&str],
    attrs: serde_json::Value,
    data: &[T],
) {
    let doc = json!({
        "zarr_format": 3,
        "node_type": "array",
        "shape": shape,
        "data_type": data_type,
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": chunks}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": fill,
        "codecs": [
            {"name": "bytes", "configuration": {"endian": "little"}},
            {"name": "blosc", "configuration": {
                "typesize": type_size, "cname": "lz4", "clevel": 5, "shuffle": "noshuffle", "blocksize": 0
            }}
        ],
        "attributes": attrs,
        "dimension_names": dims,
    });
    let metadata: ArrayMetadataV3 = serde_json::from_value(doc).expect("array metadata");
    let array = Array::new_with_metadata(store.clone(), path, ArrayMetadata::V3(metadata))
        .expect("create array");
    array
        .store_metadata_opt(&ArrayMetadataOptions::default().with_include_zarrs_metadata(false))
        .expect("store metadata");
    array
        .store_array_subset(&ArraySubset::new_with_shape(shape.to_vec()), data)
        .expect("store data");
}

/// Build the widened 12 × 10 × 4096 × 4 Blosc LZ4 `[5, 10, 1024, 4]` fixture
/// from `ms_trial.ps.zarr` carrying `base` and `corrected` with shared roles.
fn build_widened_fixture(base_fixture: &Path, dst: &Path, time_offset_s: f64, seed: f32) {
    copy_dir(base_fixture, dst);
    if time_offset_s != 0.0 {
        shift_msv4_time(dst, time_offset_s);
    }
    let dataset = dst.join("ms_trial_0");
    for var in ["VISIBILITY", "FLAG", "WEIGHT", "frequency"] {
        let dir = dataset.join(var);
        if dir.exists() {
            fs::remove_dir_all(dir).expect("remove old var");
        }
    }
    let (times, baselines, channels, corrs) = (12usize, 10usize, 4096usize, 4usize);
    let shape = [
        times as u64,
        baselines as u64,
        channels as u64,
        corrs as u64,
    ];
    let chunks = [5u64, 10u64, 1024u64, 4u64];
    let store = Arc::new(FilesystemStore::new(dst).expect("fs store"));

    let total = times * baselines * channels * corrs;
    let mut base_vis = Vec::with_capacity(total);
    let mut corr_vis = Vec::with_capacity(total);
    let mut flags = Vec::with_capacity(total);
    let mut weights = Vec::with_capacity(total);
    for t in 0..times {
        for b in 0..baselines {
            for c in 0..channels {
                for p in 0..corrs {
                    let v = seed + t as f32 + 0.1 * b as f32 + 1e-4 * c as f32;
                    base_vis.push(Complex32::new(v, p as f32));
                    corr_vis.push(Complex32::new(v * 2.0, -(p as f32)));
                    flags.push((t + b + c + p) % 97 == 0);
                    weights.push(1.0 + (c % 7) as f32 * 0.25);
                }
            }
        }
    }
    let coords = "baseline_antenna1_name baseline_antenna2_name field_name scan_name";
    let dims = ["time", "baseline_id", "frequency", "polarization"];
    create_blosc_array(
        &store,
        "/ms_trial_0/VISIBILITY",
        &shape,
        &chunks,
        "complex64",
        8,
        json!(["NaN", "NaN"]),
        &dims,
        json!({"type": "quanta", "units": "Jy", "coordinates": coords}),
        &base_vis,
    );
    create_blosc_array(
        &store,
        "/ms_trial_0/VISIBILITY_CORRECTED",
        &shape,
        &chunks,
        "complex64",
        8,
        json!(["NaN", "NaN"]),
        &dims,
        json!({"type": "quanta", "units": "Jy", "coordinates": coords}),
        &corr_vis,
    );
    create_blosc_array(
        &store,
        "/ms_trial_0/FLAG",
        &shape,
        &chunks,
        "bool",
        1,
        json!(true),
        &dims,
        json!({"coordinates": coords}),
        &flags,
    );
    create_blosc_array(
        &store,
        "/ms_trial_0/WEIGHT",
        &shape,
        &chunks,
        "float32",
        4,
        json!("NaN"),
        &dims,
        json!({"coordinates": coords}),
        &weights,
    );

    let orig_freq = Array::open(
        Arc::new(FilesystemStore::new(base_fixture).unwrap()),
        "/ms_trial_0/frequency",
    )
    .expect("orig frequency");
    let orig_attrs = serde_json::to_value(orig_freq.attributes()).expect("freq attrs");
    let freqs: Vec<f64> = (0..channels)
        .map(|ch| 44_000_000_000.0 + ch as f64 * 128_000_000.0)
        .collect();
    create_blosc_array(
        &store,
        "/ms_trial_0/frequency",
        &[channels as u64],
        &[channels as u64],
        "float64",
        8,
        json!("NaN"),
        &["frequency"],
        orig_attrs,
        &freqs,
    );

    for path in [dst, &dataset] {
        let header = path.join("zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&header).expect("read header")).expect("parse header");
        doc.as_object_mut()
            .expect("object")
            .remove("consolidated_metadata");
        if path == dataset {
            let groups = &mut doc["attributes"]["data_groups"];
            let mut corrected = groups["base"].clone();
            corrected["correlated_data"] = "VISIBILITY_CORRECTED".into();
            groups["corrected"] = corrected;
        }
        fs::write(header, serde_json::to_vec(&doc).expect("encode header")).expect("write header");
    }
}

fn msv4_req(vis: Vec<PathBuf>, concatvis: PathBuf, copypointing: bool) -> ConcatRequest {
    ConcatRequest {
        vis,
        concatvis,
        freqtol: json!(""),
        dirtol: json!(""),
        respectname: false,
        timesort: false,
        copypointing,
        visweightscale: vec![],
        forcesingleephemfield: json!(""),
        outformat: "msv4".into(),
    }
}

type GroupDump = Vec<(String, Vec<Complex32>, Vec<bool>, Vec<f32>, Vec<f64>)>;

fn read_all_groups(path: &Path) -> GroupDump {
    let obs = Msv4Observation::open(path).expect("open msv4");
    let mut out = Vec::new();
    for id in obs.catalogue().partition_ids() {
        let entry = obs.catalogue().partition(id);
        let ch = entry.frequencies_hz.len();
        for dg in &entry.data_groups {
            let req = AccessRequest {
                partitions: vec![id],
                data_group: dg.name.clone(),
                roles: Roles::ALL,
                channels: 0..ch,
                times: TimeSelection::All,
                fields: FieldSelection::All,
                weights: WeightRequest::Stored,
                correlations: CorrelationRequest::ALL,
                grouping: Grouping::None,
                batch_bytes: usize::MAX,
            };
            let mut tr = obs.bind_read(&req).expect("bind_read");
            let mut buf = BatchBuffers::default();
            let (mut vals, mut flags, mut wgts, mut uvw) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            while let Some(ReadEvent::Batch(batch)) = tr.next(&mut buf).expect("next") {
                vals.extend(batch.group.values.unwrap().iter().copied());
                flags.extend(batch.group.flags.unwrap().iter().copied());
                wgts.extend(batch.group.weights.unwrap().iter().copied());
                uvw.extend(batch.group.uvw.unwrap().metres().iter().copied());
            }
            out.push((dg.name.clone(), vals, flags, wgts, uvw));
        }
    }
    out
}

fn dir_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).expect("read_dir") {
            let entry = entry.expect("entry");
            let path = entry.path();
            let rel = path.strip_prefix(root).expect("strip").to_path_buf();
            if entry.file_type().expect("type").is_dir() {
                stack.push(path);
            } else {
                files.insert(rel, fs::read(&path).expect("read"));
            }
        }
    }
    files
}

fn assert_no_staging_entries(parent: &Path, name: &str) {
    let prefix = format!(".{name}.");
    for entry in fs::read_dir(parent).expect("read parent") {
        let entry = entry.expect("entry");
        let file = entry.file_name().to_string_lossy().into_owned();
        assert!(
            !file.starts_with(&prefix),
            "leftover staging directory found: {file}"
        );
    }
}

#[test]
fn widened_4096ch_refuses_tight_and_selects_smaller_traversal() {
    if !alone("concat_msv4::widened_4096ch_refuses_tight_and_selects_smaller_traversal") {
        return;
    }
    let root = tempfile::tempdir().expect("tempdir");
    let raw = unpack_fixture(root.path(), "ms_trial.ps.zarr");
    let a = root.path().join("wide_a.ps.zarr");
    let b = root.path().join("wide_b.ps.zarr");
    build_widened_fixture(&raw, &a, 0.0, 1.0);
    build_widened_fixture(&raw, &b, 3600.0, 100.0);

    let control_out = root.path().join("control.ps.zarr");
    let control = concat_with_memory(
        &msv4_req(vec![a.clone(), b.clone()], control_out.clone(), false),
        256 * MIB,
    )
    .expect("control concat");
    assert_eq!(control.rows, 240);
    let expected = read_all_groups(&control_out);

    for (label, grant) in [("64KiB", 64 * KIB), ("1MiB", MIB), ("48MiB", 48 * MIB)] {
        let out = root.path().join(format!("refused_{label}.ps.zarr"));
        let (res, peak, _) = heap::measure(|| {
            concat_with_memory(
                &msv4_req(vec![a.clone(), b.clone()], out.clone(), false),
                grant,
            )
        });
        eprintln!("widened {label} ({grant}): peak={peak}, res={res:?}");
        assert!(
            matches!(res, Err(ObservationError::OverBudget { .. })),
            "{label}: expected OverBudget, got {res:?}"
        );
        assert!(peak <= grant as u64, "{label}: peak {peak} > grant {grant}");
        assert!(!out.exists(), "{label}: output must not exist");
        assert_no_staging_entries(root.path(), &format!("refused_{label}.ps.zarr"));
    }

    let out64 = root.path().join("at_64m.ps.zarr");
    let (res64, peak64, _) = heap::measure(|| {
        concat_with_memory(
            &msv4_req(vec![a.clone(), b.clone()], out64.clone(), false),
            64 * MIB,
        )
    });
    eprintln!("widened 64MiB ({}): peak={peak64}, res={res64:?}", 64 * MIB);
    assert!(peak64 <= (64 * MIB) as u64, "64MiB peak {peak64}");
    let req64 = match res64 {
        Err(ObservationError::OverBudget { required, .. }) => {
            assert!(!out64.exists());
            required
        }
        other => panic!("64 MiB must refuse Rust+native Blosc working set, got {other:?}"),
    };

    let mut peak70 = 0u64;
    for (label, grant, expected_batches) in [("70MiB", 70 * MIB, 24), ("80MiB", 80 * MIB, 12)] {
        let out = root.path().join(format!("ok_{label}.ps.zarr"));
        let (res, peak, _) = heap::measure(|| {
            concat_with_memory(
                &msv4_req(vec![a.clone(), b.clone()], out.clone(), false),
                grant,
            )
        });
        eprintln!("widened {label} ({grant}): peak={peak}, res={res:?}");
        let report = res.expect("viable grant succeeds");
        assert_eq!(report.rows, 240);
        assert_eq!(
            report.batches, expected_batches,
            "{label}: unexpected batch count"
        );
        if label == "70MiB" {
            peak70 = peak;
        }
        assert!(peak <= grant as u64, "{label}: peak {peak} > grant {grant}");
        assert_eq!(
            read_all_groups(&out),
            expected,
            "{label}: readback mismatch"
        );
        assert_no_staging_entries(root.path(), &format!("ok_{label}.ps.zarr"));
    }
    assert!(
        req64 as u64 >= peak70 + (3 * MIB + 32) as u64,
        "required {req64} below measured Rust peak {peak70} + native Blosc tmp"
    );
}

#[test]
fn small_all_msv4_fits_one_mib_and_preserves_readback() {
    if !alone("concat_msv4::small_all_msv4_fits_one_mib_and_preserves_readback") {
        return;
    }
    let root = tempfile::tempdir().expect("tempdir");
    let a = unpack_fixture(root.path(), "ms_trial.ps.zarr");
    let b = root.path().join("ms_trial_b.ps.zarr");
    copy_dir(&a, &b);
    shift_msv4_time(&b, 3600.0);

    let single_ctrl = root.path().join("single_ctrl.ps.zarr");
    concat(&msv4_req(vec![a.clone()], single_ctrl.clone(), false)).expect("single control");
    let single_out = root.path().join("single_1m.ps.zarr");
    let (res1, peak1, _) = heap::measure(|| {
        concat_with_memory(&msv4_req(vec![a.clone()], single_out.clone(), false), MIB)
    });
    eprintln!("small single all-MSv4 at 1MiB: peak={peak1}, res={res1:?}");
    let rep1 = res1.expect("single small MSv4 fits 1 MiB");
    assert_eq!(rep1.rows, 120);
    assert!(peak1 <= MIB as u64, "single peak {peak1} > 1 MiB");
    assert_eq!(read_all_groups(&single_out), read_all_groups(&single_ctrl));

    let pair_ctrl = root.path().join("pair_ctrl.ps.zarr");
    concat(&msv4_req(
        vec![a.clone(), b.clone()],
        pair_ctrl.clone(),
        false,
    ))
    .expect("pair control");
    let pair_out = root.path().join("pair_1m.ps.zarr");
    let (res2, peak2, _) =
        heap::measure(|| concat_with_memory(&msv4_req(vec![a, b], pair_out.clone(), false), MIB));
    eprintln!("small pair all-MSv4 at 1MiB: peak={peak2}, res={res2:?}");
    let rep2 = res2.expect("pair small MSv4 fits 1 MiB");
    assert_eq!(rep2.rows, 240);
    assert!(peak2 <= MIB as u64, "pair peak {peak2} > 1 MiB");
    assert_eq!(read_all_groups(&pair_out), read_all_groups(&pair_ctrl));
}

#[test]
fn mixed_msv2_and_msv4_with_pointing_and_synthesized_groups() {
    if !alone("concat_msv4::mixed_msv2_and_msv4_with_pointing_and_synthesized_groups") {
        return;
    }
    let root = tempfile::tempdir().expect("tempdir");
    let ms = unpack_fixture(root.path(), "ms_trial.ms");
    let ps = unpack_fixture(root.path(), "ms_trial.ps.zarr");
    shift_msv4_time(&ps, 3600.0);

    let dataset = ps.join("ms_trial_0");
    let fs_store = Arc::new(FilesystemStore::new(&ps).expect("fs store"));
    let base_arr = Array::open(fs_store.clone(), "/ms_trial_0/VISIBILITY").expect("base vis");
    let base_data: Vec<Complex32> = base_arr
        .retrieve_array_subset(&base_arr.subset_all())
        .expect("read base vis");
    let shape = base_arr.shape().to_vec();
    let chunks = base_arr
        .chunk_shape(&[0, 0, 0, 0])
        .expect("chunks")
        .iter()
        .map(|d| d.get())
        .collect::<Vec<_>>();
    let attrs = serde_json::to_value(base_arr.attributes()).expect("attrs");
    for (var, scale) in [
        ("VISIBILITY_CORRECTED", 2.0_f32),
        ("VISIBILITY_MODEL", 0.5_f32),
    ] {
        let vals: Vec<Complex32> = base_data.iter().map(|v| *v * scale).collect();
        create_blosc_array(
            &fs_store,
            &format!("/ms_trial_0/{var}"),
            &shape,
            &chunks,
            "complex64",
            8,
            json!(["NaN", "NaN"]),
            &["time", "baseline_id", "frequency", "polarization"],
            attrs.clone(),
            &vals,
        );
    }
    for path in [&ps, &dataset] {
        let header = path.join("zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&header).expect("read")).expect("json");
        doc.as_object_mut()
            .expect("obj")
            .remove("consolidated_metadata");
        if path == &dataset {
            let groups = &mut doc["attributes"]["data_groups"];
            for (name, var) in [
                ("corrected", "VISIBILITY_CORRECTED"),
                ("model", "VISIBILITY_MODEL"),
            ] {
                let mut entry = groups["base"].clone();
                entry["correlated_data"] = var.into();
                groups[name] = entry;
            }
        }
        fs::write(header, serde_json::to_vec(&doc).expect("vec")).expect("write");
    }

    let ctrl = root.path().join("mixed_ctrl.ps.zarr");
    let mut ctrl_req = msv4_req(vec![ms.clone(), ps.clone()], ctrl.clone(), true);
    ctrl_req.visweightscale = vec![2.0, 0.5];
    let ctrl_rep = concat(&ctrl_req).expect("mixed control");
    assert_eq!(ctrl_rep.rows, 240);

    let tight = root.path().join("mixed_1m.ps.zarr");
    let mut tight_req = msv4_req(vec![ms.clone(), ps.clone()], tight.clone(), true);
    tight_req.visweightscale = vec![2.0, 0.5];
    let (res_tight, peak_tight, _) = heap::measure(|| concat_with_memory(&tight_req, MIB));
    eprintln!("mixed MSv2/MSv4 at 1MiB: peak={peak_tight}, res={res_tight:?}");
    assert!(peak_tight <= MIB as u64, "tight peak {peak_tight} > 1 MiB");
    if res_tight.is_err() {
        assert!(matches!(
            res_tight,
            Err(ObservationError::OverBudget { .. })
        ));
        assert!(!tight.exists());
    }

    let ok = root.path().join("mixed_32m.ps.zarr");
    let mut ok_req = msv4_req(vec![ms, ps], ok.clone(), true);
    ok_req.visweightscale = vec![2.0, 0.5];
    let (res_ok, peak_ok, _) = heap::measure(|| concat_with_memory(&ok_req, 32 * MIB));
    eprintln!("mixed MSv2/MSv4 at 32MiB: peak={peak_ok}, res={res_ok:?}");
    let rep_ok = res_ok.expect("mixed 32 MiB succeeds");
    assert_eq!(rep_ok.rows, 240);
    assert!(
        peak_ok <= (32 * MIB) as u64,
        "mixed peak {peak_ok} > 32 MiB"
    );
    assert_eq!(read_all_groups(&ok), read_all_groups(&ctrl));

    let obs_ctrl = Msv4Observation::open_with(&ctrl, &OpenOptions::default()).expect("ctrl obs");
    let obs_ok = Msv4Observation::open_with(&ok, &OpenOptions::default()).expect("ok obs");
    for pid in obs_ok.catalogue().partition_ids() {
        let req = PointingRequest {
            partition: pid,
            direction: PointingDirection::Beam,
            antennas: (0..obs_ok.catalogue().antennas.len())
                .map(|a| casa_observation::AntennaId(a as u32))
                .collect(),
            times: -1e12..=1e12,
            budget_bytes: 16 * MIB,
        };
        let p_ctrl = obs_ctrl.pointing(&req).expect("ctrl pointing");
        let p_ok = obs_ok.pointing(&req).expect("ok pointing");
        assert_eq!(p_ok.frame, p_ctrl.frame);
        assert_eq!(p_ok.antennas.len(), p_ctrl.antennas.len());
        for (ant, own_ok) in &p_ok.antennas {
            let own_ctrl = &p_ctrl.antennas[ant];
            assert_eq!(own_ok.times_s(), own_ctrl.times_s());
        }
    }
}

#[test]
fn append_to_existing_msv4_refuses_early_preserving_destination_and_succeeds_with_grant() {
    if !alone(
        "concat_msv4::append_to_existing_msv4_refuses_early_preserving_destination_and_succeeds_with_grant",
    ) {
        return;
    }
    let root = tempfile::tempdir().expect("tempdir");
    let raw = unpack_fixture(root.path(), "ms_trial.ps.zarr");
    let a = root.path().join("wide_a.ps.zarr");
    let b = root.path().join("wide_b.ps.zarr");
    build_widened_fixture(&raw, &a, 0.0, 2.0);
    build_widened_fixture(&raw, &b, 3600.0, 50.0);

    let dest = root.path().join("append.ps.zarr");
    copy_dir(&a, &dest);
    let sentinel = dest.join("SENTINEL.txt");
    fs::write(&sentinel, b"preserve-me").expect("write sentinel");
    let before = dir_snapshot(&dest);

    let ctrl_dest = root.path().join("append_ctrl.ps.zarr");
    copy_dir(&a, &ctrl_dest);
    concat_with_memory(
        &msv4_req(vec![b.clone()], ctrl_dest.clone(), false),
        256 * MIB,
    )
    .expect("append control");
    let expected = read_all_groups(&ctrl_dest);

    for (label, grant) in [("64KiB", 64 * KIB), ("48MiB", 48 * MIB)] {
        let (res, peak, _) = heap::measure(|| {
            concat_with_memory(&msv4_req(vec![b.clone()], dest.clone(), false), grant)
        });
        eprintln!("append {label}: peak={peak}, res={res:?}");
        assert!(matches!(res, Err(ObservationError::OverBudget { .. })));
        assert!(peak <= grant as u64, "{label}: peak {peak} > grant {grant}");
        assert_eq!(dir_snapshot(&dest), before, "{label}: destination modified");
        assert_no_staging_entries(root.path(), "append.ps.zarr");
    }

    let (res_ok, peak_ok, _) =
        heap::measure(|| concat_with_memory(&msv4_req(vec![b], dest.clone(), false), 80 * MIB));
    eprintln!("append 80MiB: peak={peak_ok}, res={res_ok:?}");
    assert_eq!(res_ok.expect("append succeeds").rows, 240);
    assert!(peak_ok <= (80 * MIB) as u64);
    assert_eq!(read_all_groups(&dest), expected);
    assert_no_staging_entries(root.path(), "append.ps.zarr");
}
