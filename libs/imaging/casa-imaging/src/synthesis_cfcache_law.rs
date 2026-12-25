// SPDX-License-Identifier: LGPL-3.0-or-later
//! Laws of `synthesisimager` CF-cache lifecycle (`drygridding`, `fillcfcache`,
//! `reloadcfcache`), admission bounds, and CountingHeap memory accounting (#2793).

use std::path::{Path, PathBuf};

use casa_coordinates::{
    DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate, StokesCoordinate,
    StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_images::PagedImage;
use casa_imaging_model::ProductNormalization;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
};
use casa_imaging_operator::{AwCatalog, DryGridSpec};
use num_complex::Complex32;
use std::sync::atomic::Ordering;

use crate::counting_heap::{BASELINE, LIVE, MEASURING, PEAK};
use crate::normalizer::{Operation, Parameters, Store};
use crate::synthesis_cfcache::{CfCacheSummary, fill_cf_cache_with_context};
use crate::synthesis_imager::{Imager, Product};
use crate::{Cancel, HostResources, ResourcePolicy, RunContext};

fn record(entries: Vec<(&str, Value)>) -> RecordValue {
    let mut rec = RecordValue::default();
    for (k, v) in entries {
        rec.upsert(k, v);
    }
    rec
}

fn str_val(s: &str) -> Value {
    Value::Scalar(ScalarValue::String(s.to_string()))
}

fn int_val(i: i32) -> Value {
    Value::Scalar(ScalarValue::Int32(i))
}

fn float_val(f: f64) -> Value {
    Value::Scalar(ScalarValue::Float64(f))
}

fn bool_val(b: bool) -> Value {
    Value::Scalar(ScalarValue::Bool(b))
}

fn write_parabolic_surface(root: &Path) -> PathBuf {
    let path = root.join("VLA.surface");
    let mut text = String::new();
    for i in 0..=125 {
        let r = f64::from(i) / 10.0;
        let z = r * r / 36.0;
        let dz = r / 18.0;
        text.push_str(&format!("{r} {z} {dz}\n"));
    }
    std::fs::write(&path, text).expect("write surface");
    path
}

fn synthetic_evla_ms(root: &Path) -> PathBuf {
    use casa_simulation::synthetic::{
        AnalyticComponent, AnalyticSpectrum, ObservationRequest, SkyModel, SpectralSetup, generate,
        tutorial_vla_a_antennas,
    };

    let ms = root.join("evla_test.ms");
    let mut antennas = tutorial_vla_a_antennas();
    antennas.truncate(5);
    let count = antennas.len() as f64;
    let centroid = antennas.iter().fold([0.0; 3], |sum, a| {
        [
            sum[0] + a.position_m[0] / count,
            sum[1] + a.position_m[1] / count,
            sum[2] + a.position_m[2] / count,
        ]
    });
    for a in &mut antennas {
        for (pos, c) in a.position_m.iter_mut().zip(centroid) {
            *pos = c + (*pos - c) / 35.0;
        }
    }
    let mut req = ObservationRequest::vla_ppdisk(root.join("unused.fits"), &ms, antennas);
    req.telescope_name = "EVLA".to_string();
    req.duration_seconds = 120.0;
    req.integration_seconds = 60.0;
    req.spectral_windows = vec![SpectralSetup {
        name: "EVLA_L".to_string(),
        start_frequency_hz: 1.40e9,
        channel_width_hz: 20.0e6,
        channel_count: 2,
    }];
    req.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("pt".to_string()),
        components: vec![AnalyticComponent::Point {
            name: Some("pt".to_string()),
            l_rad: 0.0,
            m_rad: 0.0,
            spectrum: AnalyticSpectrum {
                flux_jy: 1.0,
                spectral_index: 0.0,
                reference_frequency_hz: Some(1.4e9),
                line_peak_jy: 0.0,
                line_center_fraction: 0.5,
                line_sigma_fraction: 0.1,
                absorption_peak_jy: 0.0,
                absorption_center_fraction: 0.5,
                absorption_sigma_fraction: 0.1,
            },
        }],
    });
    generate(&req).expect("generate EVLA MS");
    ms
}

/// Admission law: `fill_cf_cache_with_context` refuses a policy tighter than
/// `plan.generation_bytes(1)` before mutating any blank CF cell on disk, and
/// succeeds when the policy holds the charge.
#[test]
fn fill_cf_cache_admits_before_mutating_cells_and_bounds_peak_heap() {
    if !crate::counting_heap::alone(
        "synthesis_cfcache_law::fill_cf_cache_admits_before_mutating_cells_and_bounds_peak_heap",
    ) {
        return;
    }
    let root = tempfile::tempdir().expect("tempdir");
    let surface_path = write_parabolic_surface(root.path());
    let sky_cell = 10.0_f64.to_radians() / 3600.0;
    let conv_size = 64;
    let oversampling = 4;
    let working_cell = sky_cell * oversampling as f64 * 64.0 / conv_size as f64;
    let mut coords = casa_coordinates::CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-sky_cell, sky_cell],
        [32.0, 32.0],
    ));
    coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.4e9,
        1.0e6,
        0.0,
        1.4e9,
    ));
    let surface = EvlaDishSurface::new(
        (0..=125)
            .map(|i| {
                let r = f64::from(i) / 10.0;
                [r, r * r / 36.0, r / 18.0]
            })
            .collect(),
    )
    .expect("surface");
    let req = NativeAwRequestInput {
        surface: surface.clone(),
        antenna_diameter_m: 25.0,
        frequencies: vec![NativeAwFrequencyGroup {
            spectral_window: 0,
            channel_frequencies_hz: vec![1.4e9],
            cf_frequency_hz: 1.4e9,
        }],
        w_values: vec![0.0],
        w_increment: 0.0,
        pa_values: vec![0.2],
        mueller_elements: vec![0],
        reference_frequency_hz: 1.4e9,
        grid: NativeAwGrid {
            size: conv_size,
            sky_increment_rad: [-working_cell, working_cell],
            oversampling,
        },
        terms: NativeAwTerms {
            aperture: true,
            w_term: false,
            prolate_spheroidal: false,
            wideband: true,
            conjugate_beams: false,
        },
        maximum_cells: 4,
    };
    let cfdir = root.path().join("mem.cf");
    let names = AwCatalog::write_dry_grid_cache(
        &cfdir,
        &DryGridSpec {
            uvgrid_shape: [64, 64, 1, 1],
            uvgrid_coordinates: &coords,
            request: &req,
            telescope: "EVLA",
            band_names: &["EVLA_L".to_string()],
        },
    )
    .expect("dry grid");
    let plan = AwCatalog::plan_fill_cf_cache(&cfdir, &names, false, true, false).expect("plan");
    let required = plan.generation_bytes(1) + surface.resident_bytes() as u64;
    let host = HostResources {
        threads: 2,
        performance_cores: 2,
        available_memory: 1 << 40,
        metal: false,
    };

    // Tight policy refuses before writing any cell (remains [2, 2, 1, 1]).
    let tight = RunContext {
        host,
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: required - 1,
        },
        cancel: Cancel::new(),
        summary: None,
    };
    let err = fill_cf_cache_with_context(
        &names,
        "awproject",
        cfdir.to_str().unwrap(),
        false,
        true,
        false,
        Some(&surface_path),
        &tight,
    )
    .expect_err("tight memory must refuse fill");
    assert!(
        err.contains("resource policy") || err.contains("needs") || err.contains("memory"),
        "unexpected error: {err}"
    );
    let still_blank = PagedImage::<Complex32>::open(cfdir.join(&names[0])).expect("blank");
    assert_eq!(still_blank.shape(), &[2, 2, 1, 1]);

    // Ample policy fills cleanly and stays within its declared generation_bytes.
    let ample = RunContext {
        host,
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: 1 << 40,
        },
        cancel: Cancel::new(),
        summary: None,
    };
    PEAK.store(0, Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    fill_cf_cache_with_context(
        &names,
        "awproject",
        cfdir.to_str().unwrap(),
        false,
        true,
        false,
        Some(&surface_path),
        &ample,
    )
    .expect("ample fill succeeds");
    MEASURING.store(false, Ordering::Relaxed);
    let peak_delta = PEAK.load(Ordering::Relaxed);
    let filled = PagedImage::<Complex32>::open(cfdir.join(&names[0])).expect("filled");
    assert!(filled.shape()[0] > 2);
    // Allow small allocator/table overhead on top of the 64x64 cell workspace charge.
    assert!(
        peak_delta <= required + (2 << 20),
        "peak delta {peak_delta} exceeded charge {required}"
    );
}

/// Invalid call order, empty/non-awp NoOps, and HPG refusal.
#[test]
fn invalid_call_order_and_non_awp_controls() {
    let mut si = Imager::default();
    assert!(si.dry_gridding(&[String::new()]).is_err());
    assert!(si.reload_cf_cache().is_err());

    // Non-AWP ftmname is a clean NoOp even on an unconfigured imager.
    Imager::fill_cf_cache(
        &[String::new()],
        "",
        "/nonexistent",
        false,
        true,
        false,
        None,
    )
    .expect("empty ftmname is NoOp");
    Imager::fill_cf_cache(
        &[String::new()],
        "standard",
        "/nonexistent",
        false,
        true,
        false,
        None,
    )
    .expect("standard ftmname is NoOp");
    // Empty cflist is a clean NoOp.
    Imager::fill_cf_cache(&[], "awproject", "/nonexistent", false, true, false, None)
        .expect("empty cflist is NoOp");
    // Default [""] with awproject fails cleanly.
    assert!(
        Imager::fill_cf_cache(
            &[String::new()],
            "awproject",
            "/nonexistent",
            false,
            true,
            false,
            None
        )
        .is_err()
    );
    // HPG is explicitly refused.
    assert!(
        Imager::fill_cf_cache(
            &["CFS_0_0_CF_0_0_0.im".into()],
            "awphpg",
            "/nonexistent",
            false,
            true,
            false,
            None
        )
        .expect_err("awphpg refused")
        .contains("HPG")
    );
}

/// End-to-end Imager lifecycle with `aterm=false, psterm=true` (fast, no external
/// VLA.surface needed): drygridding -> selective fill -> reload rejection ->
/// full fill -> reload -> makepsf/makepb/executemajorcycle -> normalizer ->
/// fresh-imager reload bit-identical reuse + standard-grid control.
#[test]
fn synthesisimager_aw_cfcache_lifecycle_and_fresh_reload() {
    let root = tempfile::tempdir().expect("tempdir");
    let ms = synthetic_evla_ms(root.path());
    let ms_str = ms.to_str().unwrap();

    // Standard-grid control: drygridding and reloadcfcache are NoOps.
    let std_prefix = root.path().join("std_im");
    let mut std_si = Imager::default();
    std_si
        .select(record(vec![
            ("msname", str_val(ms_str)),
            ("field", str_val("0")),
            ("spw", str_val("0")),
            ("datacolumn", str_val("data")),
            ("readonly", bool_val(true)),
        ]))
        .expect("std select");
    std_si
        .define(
            record(vec![
                ("imagename", str_val(std_prefix.to_str().unwrap())),
                (
                    "imsize",
                    Value::Array(ArrayValue::from_i32_vec(vec![32, 32])),
                ),
                (
                    "cell",
                    Value::Array(ArrayValue::from_string_vec(vec![
                        "20arcsec".into(),
                        "20arcsec".into(),
                    ])),
                ),
                ("phasecenter", str_val("")),
                ("stokes", str_val("I")),
                ("specmode", str_val("mfs")),
                ("nchan", int_val(1)),
            ]),
            record(vec![
                ("imagename", str_val(std_prefix.to_str().unwrap())),
                ("gridder", str_val("standard")),
            ]),
        )
        .expect("std define");
    std_si
        .dry_gridding(&[String::new()])
        .expect("std drygridding NoOp");
    std_si.reload_cf_cache().expect("std reloadcfcache NoOp");
    assert!(std_si.cfcache_summary().is_none());

    // AW projection lifecycle (aterm=false, psterm=true, wprojplanes=1 -> 2 cells for Stokes I).
    let aw_prefix = root.path().join("aw_im");
    let cfdir = root.path().join("aw.cf");
    let impars = || {
        record(vec![
            ("imagename", str_val(aw_prefix.to_str().unwrap())),
            (
                "imsize",
                Value::Array(ArrayValue::from_i32_vec(vec![32, 32])),
            ),
            (
                "cell",
                Value::Array(ArrayValue::from_string_vec(vec![
                    "20arcsec".into(),
                    "20arcsec".into(),
                ])),
            ),
            ("phasecenter", str_val("")),
            ("stokes", str_val("I")),
            ("specmode", str_val("mfs")),
            ("nchan", int_val(1)),
        ])
    };
    let gridpars = |prefix: &Path| {
        record(vec![
            ("imagename", str_val(prefix.to_str().unwrap())),
            ("gridder", str_val("awproject")),
            ("cfcache", str_val(cfdir.to_str().unwrap())),
            ("wprojplanes", int_val(1)),
            ("aterm", bool_val(false)),
            ("psterm", bool_val(true)),
            ("wbawp", bool_val(false)),
            ("conjbeams", bool_val(false)),
            ("computepastep", float_val(360.0)),
            ("rotatepastep", float_val(360.0)),
        ])
    };
    let selpars = || {
        record(vec![
            ("msname", str_val(ms_str)),
            ("field", str_val("0")),
            ("spw", str_val("0")),
            ("datacolumn", str_val("data")),
            ("readonly", bool_val(true)),
        ])
    };

    let mut si = Imager::default();
    si.select(selpars()).expect("aw select");
    si.define(impars(), gridpars(&aw_prefix))
        .expect("aw define");
    si.dry_gridding(&[String::new()]).expect("aw drygridding");

    // Must reject imaging before reloadcfcache and reject reloadcfcache on blank stubs.
    assert!(si.form(Product::Psf).is_err());
    assert!(si.reload_cf_cache().is_err());

    let mut cfs: Vec<String> = std::fs::read_dir(&cfdir)
        .expect("read cfdir")
        .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
        .filter(|name| name.starts_with("CFS_"))
        .collect();
    cfs.sort();
    assert_eq!(cfs, vec!["CFS_0_0_CF_0_0_0.im", "CFS_0_0_CF_0_0_1.im"]);

    // Selective fill of first cell leaves second cell blank; reload still rejects.
    Imager::fill_cf_cache(
        &[cfs[0].clone()],
        "awproject",
        cfdir.to_str().unwrap(),
        true,
        false,
        false,
        None,
    )
    .expect("selective fill 0");
    assert!(si.reload_cf_cache().is_err());

    // Fill second cell; reload now succeeds and retains only O(1) CfCacheSummary.
    Imager::fill_cf_cache(
        &[cfs[1].clone()],
        "awproject",
        cfdir.to_str().unwrap(),
        true,
        false,
        false,
        None,
    )
    .expect("selective fill 1");
    si.reload_cf_cache().expect("reload succeeds");
    let summary = si.cfcache_summary().expect("retained summary");
    assert_eq!(summary.cell_count, 2);
    assert_eq!(summary.oversampling, 4);
    assert!(size_of::<CfCacheSummary>() <= 128);

    // Produce PSF + weight + sumwt, verify makepb is NoOp, produce residual, normalize.
    si.form(Product::Psf).expect("makepsf");
    si.form(Product::Pb).expect("makepb NoOp");
    assert!(!aw_prefix.with_extension("pb").exists());
    assert!(aw_prefix.with_extension("weight").is_dir());
    let sumwt = PagedImage::<f32>::open(aw_prefix.with_extension("sumwt")).expect("sumwt");
    assert!(matches!(
        sumwt.misc_info().get("useweightimage"),
        Some(Value::Scalar(ScalarValue::Bool(true)))
    ));
    si.form(Product::Residual).expect("executemajorcycle");
    normalize_aw_store(&aw_prefix);
    assert!(aw_prefix.with_extension("pb").is_dir());

    // Reload filled cache into a fresh Imager and verify identical raw PSF and residual.
    let warm_prefix = root.path().join("warm_im");
    let mut warm_si = Imager::default();
    warm_si.select(selpars()).expect("warm select");
    warm_si
        .define(aw_impars(&warm_prefix), gridpars(&warm_prefix))
        .expect("warm define");
    warm_si.reload_cf_cache().expect("warm reload");
    warm_si.form(Product::Psf).expect("warm makepsf");
    warm_si.form(Product::Residual).expect("warm residual");
    normalize_aw_store(&warm_prefix);

    for ext in ["psf", "weight", "pb", "residual"] {
        let cold = PagedImage::<f32>::open(aw_prefix.with_extension(ext))
            .expect("cold")
            .get()
            .expect("cold arr");
        let warm = PagedImage::<f32>::open(warm_prefix.with_extension(ext))
            .expect("warm")
            .get()
            .expect("warm arr");
        assert_eq!(cold, warm, "warm reload {ext} must match cold exactly");
    }
}

fn aw_impars(prefix: &Path) -> RecordValue {
    record(vec![
        ("imagename", str_val(prefix.to_str().unwrap())),
        (
            "imsize",
            Value::Array(ArrayValue::from_i32_vec(vec![32, 32])),
        ),
        (
            "cell",
            Value::Array(ArrayValue::from_string_vec(vec![
                "20arcsec".into(),
                "20arcsec".into(),
            ])),
        ),
        ("phasecenter", str_val("")),
        ("stokes", str_val("I")),
        ("specmode", str_val("mfs")),
        ("nchan", int_val(1)),
    ])
}

fn normalize_aw_store(prefix: &Path) {
    let params = Parameters {
        limit: 0.2,
        cutoff: 0.35,
        mode: ProductNormalization::FlatNoise,
    };
    let store = Store::single(prefix.to_path_buf());
    store.normalize(params, Operation::Weight).expect("weight");
    store.normalize(params, Operation::Beam).expect("pb");
    store.normalize(params, Operation::Psf).expect("psf");
    store
        .normalize(params, Operation::Residual(false))
        .expect("residual");
}
