// SPDX-License-Identifier: LGPL-3.0-or-later
//! Channel-band prediction and corruption passes for model cubes larger than
//! the session memory budget (#849).
//!
//! When a multi-plane model's prepared grids exceed what the budget leaves
//! alongside the writer, `predict` keeps the bounded-cache model header and
//! `close` executes contiguous channel-band passes, preparing and freeing
//! each band's grids while patching a single-channel-block visibility window.
//! Every supported combination must produce `DATA` bit-for-bit identical to
//! a single-pass session where both fit.

use std::path::{Path, PathBuf};

use casa_coordinates::{
    CoordinateSystem as ImageCoordinates, DirectionCoordinate, Projection, ProjectionType,
    SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::{EpochRef, MEpoch};
use casa_images::PagedImage;
use casa_imaging_runtime::{charge_process_caches, process_cache_bytes};
use casa_simulation::{
    AtmosphereSpec, CasaOutcome, GainSpec, NoiseSpec, PredictSpec, Simulator, SimulatorOptions,
    SimulatorResult, TsysParameters, VoltagePatternSpec,
};
use ndarray::{ArrayD, IxDyn};

use crate::pass_summary::{PassSummary, capture};
use crate::predict_support::{
    CELL_RAD, CENTRE_RAD, CHANNEL_HZ, FREQUENCY_HZ, OFFSET_RAD, bits, data, predict_spec,
    read_main, resources, scan, session_with_channels, write_point_list,
};

/// Serialize budget-sensitive tests in this module so they do not contend on
/// process-wide `reserved_memory()`.
static BUDGET_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Pixel extent used for parity cubes (~7.37 MiB per padded plane; 16 planes ~118 MiB).
const PARITY_PIXELS: usize = 768;
/// Pixel extent used for oversized multi-budget cubes (~3.28 MiB per padded plane; 96 planes ~314 MiB).
const OVERSIZED_PIXELS: usize = 512;
const PARITY_PLANES: usize = 16;

fn charge_caches() {
    let r = resources(2, 512 << 20);
    charge_process_caches(r.host(), r.policy()).expect("caches");
}

fn cube_coordinates(pixels: usize, planes: usize, ms_channels: usize) -> ImageCoordinates {
    let mut coordinates = ImageCoordinates::new();
    coordinates.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        CENTRE_RAD,
        [-CELL_RAD, CELL_RAD],
        [(pixels / 2) as f64, (pixels / 2) as f64],
    ));
    coordinates.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    let ratio = ms_channels as f64 / planes as f64;
    let first_hz = FREQUENCY_HZ + 0.5 * (ratio - 1.0) * CHANNEL_HZ;
    coordinates.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        first_hz,
        ratio * CHANNEL_HZ,
        0.0,
        first_hz,
    ));
    coordinates
}

/// Write a `pixels x pixels x 1 x planes` Stokes-I cube spanning `ms_channels`
/// channel by channel so test setup stays within a small heap footprint.
fn write_cube_model(
    dir: &Path,
    name: &str,
    pixels: usize,
    planes: usize,
    ms_channels: usize,
) -> PathBuf {
    let path = dir.join(name);
    let coordinates = cube_coordinates(pixels, planes, ms_channels);
    let mut image = PagedImage::<f32>::create(vec![pixels, pixels, 1, planes], coordinates, &path)
        .expect("create cube model");
    let centre = pixels / 2;
    let mut slice = ArrayD::<f32>::zeros(IxDyn(&[pixels, pixels, 1, 1]));
    for plane in 0..planes {
        slice.fill(0.0);
        slice[IxDyn(&[centre, centre, 0, 0])] = 1.0 + 0.05 * plane as f32;
        slice[IxDyn(&[centre + 12, centre - 7, 0, 0])] = 0.4 + 0.1 * (plane % 5) as f32;
        slice[IxDyn(&[centre - 19, centre + 11, 0, 0])] = 0.25;
        image
            .put_slice(&slice, &[0, 0, 0, plane])
            .expect("write model plane");
    }
    image.set_units("Jy/pixel").expect("units");
    image.save().expect("save cube model");
    path
}

fn tight_budget(extra_bytes: u64) -> u64 {
    charge_caches();
    process_cache_bytes() + extra_bytes
}

fn roomy_budget() -> u64 {
    charge_caches();
    process_cache_bytes() + (512 << 20)
}

fn run_fresh_session(
    ms: &Path,
    channels: usize,
    memory: u64,
    configure: impl FnOnce(&mut Simulator) -> SimulatorResult<()>,
) -> SimulatorResult<PassSummary> {
    let mut sm = session_with_channels(ms, "ALMA", "XX YY", channels, resources(2, memory));
    configure(&mut sm)?;
    let (closed, summary) = capture(|| sm.close());
    closed?;
    Ok(summary.expect("simulation pass summary"))
}

fn assert_fresh_bit_identity(
    dir: &Path,
    label: &str,
    channels: usize,
    tight_extra_bytes: u64,
    configure: impl Fn(&mut Simulator) -> SimulatorResult<()>,
) {
    let roomy_ms = dir.join(format!("{label}-roomy.ms"));
    let roomy =
        run_fresh_session(&roomy_ms, channels, roomy_budget(), &configure).expect("roomy pass");
    assert_eq!(
        roomy.channel_bands, 1,
        "{label}: expected single pass under roomy budget, got {roomy:?}"
    );

    let tight_ms = dir.join(format!("{label}-tight.ms"));
    let tight = run_fresh_session(
        &tight_ms,
        channels,
        tight_budget(tight_extra_bytes),
        &configure,
    )
    .expect("banded pass");
    assert!(
        tight.channel_bands > 1,
        "{label}: expected channel-band passes under tight budget, got {tight:?}"
    );

    let (roomy_rows, _) = read_main(&roomy_ms);
    let (tight_rows, _) = read_main(&tight_ms);
    assert_eq!(roomy_rows.len(), tight_rows.len(), "{label}: row count");
    assert_eq!(
        bits(&data(&tight_rows)),
        bits(&data(&roomy_rows)),
        "{label}: channel-band DATA diverged from single-pass DATA"
    );
}

#[test]
fn channel_bands_match_single_pass_bit_for_bit() {
    let _guard = BUDGET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let cube_32 = write_cube_model(dir.path(), "cube32.image", PARITY_PIXELS, PARITY_PLANES, 32);
    let cube_160 = write_cube_model(
        dir.path(),
        "cube160.image",
        PARITY_PIXELS,
        PARITY_PLANES,
        160,
    );
    let complist = dir.path().join("point.cl");
    write_point_list(&complist, OFFSET_RAD, 0.75);

    // 1a. Pure cube (GridFT, no beam), 32 MS channels.
    assert_fresh_bit_identity(dir.path(), "ft-32ch", 32, 98 << 20, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.predict(&predict_spec(&cube_32, false))
    });

    // 1b. Pure cube (GridFT, no beam), 160 MS channels.
    assert_fresh_bit_identity(dir.path(), "ft-160ch", 160, 108 << 20, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.predict(&predict_spec(&cube_160, false))
    });

    // 2a. Cube + default voltage pattern, single field.
    assert_fresh_bit_identity(dir.path(), "vp-single", 32, 98 << 20, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.set_vp(&VoltagePatternSpec::default())?;
        sm.predict(&predict_spec(&cube_32, false))
    });

    // 2b. Cube + default voltage pattern, two-field mosaic across passes.
    assert_fresh_bit_identity(dir.path(), "vp-mosaic", 32, 98 << 20, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.observe(&scan("offset", 20.0, 40.0))?;
        sm.observe(&scan("target", 40.0, 60.0))?;
        sm.set_vp(&VoltagePatternSpec::default())?;
        sm.predict(&predict_spec(&cube_32, false))
    });

    // 3. Cube + component list + simple noise + tsys-manual + tsys-atm + fbm gains.
    assert_fresh_bit_identity(dir.path(), "cube-complist-corrupt", 32, 98 << 20, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.observe(&scan("offset", 20.0, 40.0))?;
        sm.set_vp(&VoltagePatternSpec::default())?;
        sm.predict(&PredictSpec {
            images: vec![cube_32.clone()],
            component_lists: vec![complist.clone()],
            incremental: false,
        })?;
        sm.set_seed(12345);
        sm.set_noise(&NoiseSpec::simple(0.1))?;
        sm.corrupt()?;
        sm.set_noise(&NoiseSpec::tsys_manual(TsysParameters {
            tau: 0.2,
            ..TsysParameters::default()
        }))?;
        sm.corrupt()?;
        sm.set_noise(&NoiseSpec::tsys_atm(
            TsysParameters::default(),
            1.0,
            AtmosphereSpec::default(),
        ))?;
        sm.corrupt()?;
        sm.set_gain(&GainSpec {
            mode: "fbm".to_string(),
            table: String::new(),
            amplitude: vec![0.05],
        })?;
        sm.corrupt()
    });
}

#[test]
fn channel_bands_simulate_cube_multiples_of_budget() {
    let _guard = BUDGET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");

    let channels = 96;
    let cube = write_cube_model(
        dir.path(),
        "oversized.image",
        OVERSIZED_PIXELS,
        channels,
        channels,
    );
    let ms = dir.path().join("oversized.ms");
    let budget = tight_budget(108 << 20);
    let summary = run_fresh_session(&ms, channels, budget, |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.set_vp(&VoltagePatternSpec::default())?;
        sm.predict(&predict_spec(&cube, false))?;
        sm.set_noise(&NoiseSpec::simple(0.05))?;
        sm.corrupt()
    })
    .expect("3x-budget cube simulates cleanly via channel bands");

    assert!(
        summary.channel_bands >= 3,
        "expected >= 3 channel-band passes for 96-plane ~330 MiB cube under 108 MiB budget, got {summary:?}"
    );

    let (rows, correlations) = read_main(&ms);
    assert!(!rows.is_empty());
    for channel in 0..channels {
        let mut any_nonzero = false;
        for row in &rows {
            for corr in 0..correlations {
                let sample = row.data[channel * correlations + corr];
                assert!(
                    sample.re.is_finite() && sample.im.is_finite(),
                    "non-finite visibility at channel {channel}"
                );
                if sample.re != 0.0 || sample.im != 0.0 {
                    any_nonzero = true;
                }
            }
        }
        assert!(
            any_nonzero,
            "channel {channel} produced all-zero visibilities"
        );
    }
}

#[test]
fn channel_bands_openfromms_patch_matches_single_pass() {
    let _guard = BUDGET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let channels = 32;
    let cube = write_cube_model(
        dir.path(),
        "cube.image",
        PARITY_PIXELS,
        PARITY_PLANES,
        channels,
    );
    let base_ms = dir.path().join("base.ms");
    run_fresh_session(&base_ms, channels, roomy_budget(), |sm| {
        sm.observe(&scan("target", 0.0, 20.0))?;
        sm.observe(&scan("offset", 20.0, 40.0))?;
        Ok(())
    })
    .expect("create base MS");

    let patch_opts = |memory: u64| SimulatorOptions {
        measures: casa_test_support::deterministic_measures_provider(),
        resources: resources(2, memory),
        now: MEpoch::from_mjd(crate::predict_support::REFERENCE_MJD, EpochRef::UTC),
    };
    let copy_ms = |dst: &Path| {
        let output = std::process::Command::new("cp")
            .arg("-R")
            .arg(&base_ms)
            .arg(dst)
            .output()
            .expect("copy base MS");
        assert!(output.status.success(), "cp failed: {output:?}");
    };
    let apply_steps = |sm: &mut Simulator| -> SimulatorResult<()> {
        sm.set_vp(&VoltagePatternSpec::default())?;
        sm.predict(&predict_spec(&cube, false))?;
        sm.predict(&predict_spec(&cube, true))?;
        sm.set_seed(9876);
        sm.set_noise(&NoiseSpec::simple(0.1))?;
        sm.corrupt()?;
        sm.set_gain(&GainSpec {
            mode: "fbm".to_string(),
            table: String::new(),
            amplitude: vec![0.05],
        })?;
        sm.corrupt()
    };

    let roomy_ms = dir.path().join("patch-roomy.ms");
    copy_ms(&roomy_ms);
    let mut sm =
        Simulator::open_from_ms(&roomy_ms, patch_opts(roomy_budget())).expect("open roomy");
    apply_steps(&mut sm).expect("roomy patch steps");
    let (closed, summary) = capture(|| sm.close());
    closed.expect("roomy patch close");
    let roomy = summary.expect("roomy summary");
    assert_eq!(roomy.channel_bands, 1, "roomy patch: {roomy:?}");

    let tight_ms = dir.path().join("patch-tight.ms");
    copy_ms(&tight_ms);
    let mut sm =
        Simulator::open_from_ms(&tight_ms, patch_opts(tight_budget(98 << 20))).expect("open tight");
    apply_steps(&mut sm).expect("tight patch steps");
    let (closed, summary) = capture(|| sm.close());
    closed.expect("tight patch close");
    let tight = summary.expect("tight summary");
    assert!(tight.channel_bands > 1, "tight patch: {tight:?}");

    let (roomy_rows, _) = read_main(&roomy_ms);
    let (tight_rows, _) = read_main(&tight_ms);
    assert_eq!(bits(&data(&tight_rows)), bits(&data(&roomy_rows)));
}

#[test]
fn single_plane_beyond_budget_still_refuses_cleanly_without_writing() {
    let _guard = BUDGET_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");

    let cube = write_cube_model(dir.path(), "too_big.image", 2_048, 8, 8);
    let predict_refused_ms = dir.path().join("predict_refused.ms");
    let mut sm = session_with_channels(
        &predict_refused_ms,
        "ALMA",
        "XX YY",
        8,
        resources(2, tight_budget(16 << 20)),
    );
    sm.observe(&scan("target", 0.0, 20.0)).expect("observe");
    let err = sm
        .predict(&predict_spec(&cube, false))
        .expect_err("single 2048^2 plane must not fit in 16 MiB");
    assert_eq!(err.outcome(), CasaOutcome::Raises);
    assert!(
        err.admission_refused()
            .is_some_and(|admission| admission.phase.contains("the simulator's model grids")),
        "unexpected refusal message: {err}"
    );
    drop(sm);

    // A medium cube whose single plane fits at `predict` time, but whose
    // minimum band + writer streaming buffers exceed free memory at `close`,
    // refuses cleanly before creating any MS directory on disk.
    let close_refused_cube = write_cube_model(dir.path(), "close_refused.image", 512, 8, 32);
    let close_refused_ms = dir.path().join("close_refused.ms");
    let mut sm = session_with_channels(
        &close_refused_ms,
        "ALMA",
        "XX YY",
        32,
        resources(2, tight_budget(20 << 20)),
    );
    sm.observe(&scan("target", 0.0, 20.0)).expect("observe");
    sm.predict(&predict_spec(&close_refused_cube, false))
        .expect("single 512^2 plane fits 20 MiB at predict");
    let err = sm
        .close()
        .expect_err("writer + minimum channel band must refuse cleanly at close");
    assert_eq!(err.outcome(), CasaOutcome::Raises);
    assert!(
        err.admission_refused().is_some(),
        "expected admission refusal on close, got {err}"
    );
    assert!(
        !close_refused_ms.exists(),
        "close-time refusal left {} behind on disk",
        close_refused_ms.display()
    );
}
