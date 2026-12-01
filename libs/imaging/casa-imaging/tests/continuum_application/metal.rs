// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native runs on the Metal backend equal the same runs on the CPU, product
//! by product, to the order of the device's `f32` additions: an MFS clean, a
//! cleaned cube (native-channel residual predictions on the CPU, every grid
//! on the device), and a dirty cube with output channels twice the native
//! width imaged in waves. Skipped, saying so, without a Metal device.

use casa_imaging::{BackendChoice, availability::Unsupported};

use super::*;

/// Every pixel of a product within this fraction of the product's peak.
const TOLERANCE: f64 = 1.0e-4;

fn values(base: &Path, suffix: &str) -> (Vec<usize>, Vec<f32>) {
    let image = PagedImage::<f32>::open(PathBuf::from(format!("{}{suffix}", base.display())))
        .expect("open product");
    let shape = image.shape().to_vec();
    let values = image
        .get_slice(&vec![0; shape.len()], &shape)
        .expect("read product");
    (shape, values.iter().copied().collect())
}

fn peak(values: &[f32]) -> f64 {
    values
        .iter()
        .fold(0.0_f64, |peak, value| peak.max(f64::from(*value).abs()))
}

/// Every pixel of every product within [`TOLERANCE`] of the larger of the
/// product's peak and the restored image's: a residual's `f32` error scales
/// with the model the device predicts, not with what cleaning leaves.
fn assert_products_close(metal: &Path, cpu: &Path, suffixes: &[&str], label: &str) {
    let image_peak = peak(&values(cpu, ".image").1);
    assert!(image_peak > 0.0, "{label}: the restored image is empty");
    for suffix in suffixes {
        let (metal_shape, metal_values) = values(metal, suffix);
        let (cpu_shape, cpu_values) = values(cpu, suffix);
        assert_eq!(metal_shape, cpu_shape, "{label} {suffix}");
        let scale = peak(&cpu_values).max(image_peak);
        let worst = metal_values
            .iter()
            .zip(&cpu_values)
            .fold(0.0_f64, |worst, (m, c)| {
                worst.max((f64::from(*m) - f64::from(*c)).abs())
            });
        assert!(
            worst <= TOLERANCE * scale,
            "{label} {suffix}: largest difference {worst:e} against a peak of {scale:e}"
        );
    }
}

/// Run `imaging` with `backend = gpu`, then `cpu`, each under the
/// policy `policy` gives it; returns the Metal and CPU image names and the
/// Metal run's planes per wave, or `None` (saying so) when the host has no
/// Metal device.
fn both(
    root: &Path,
    label: &str,
    imaging: impl Fn(&Path, &str) -> ImagingRequest,
    policy: impl Fn(BackendChoice) -> ResourcePolicy,
) -> Option<(PathBuf, PathBuf, Option<u32>)> {
    let metal = root.join(format!("{label}-metal"));
    let outcome = match casa_imaging::execute(
        &imaging(&metal, "gpu"),
        context_with(policy(BackendChoice::Metal)),
    ) {
        Ok(outcome) => outcome,
        Err(ApplicationDispatchError::Unavailable(unavailable))
            if unavailable
                .unsupported()
                .contains(&Unsupported::NoMetalDevice) =>
        {
            eprintln!("skipped: no Metal device");
            return None;
        }
        Err(error) => panic!("{label} on Metal: {error:?}"),
    };
    let cpu = root.join(format!("{label}-cpu"));
    casa_imaging::execute(
        &imaging(&cpu, "cpu"),
        context_with(policy(BackendChoice::Cpu)),
    )
    .unwrap_or_else(|error| panic!("{label} on the CPU: {error:?}"));
    Some((metal, cpu, outcome.planes_per_wave))
}

#[test]
fn metal_mfs_clean_equals_the_cpu_clean() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let measurement_set = multi_row_measurement_set(root.path());
    let Some((metal, cpu, _)) = both(
        root.path(),
        "mfs",
        |name, backend| request(&measurement_set, name, json!({ "backend": backend })),
        |_| ResourcePolicy::Balanced,
    ) else {
        return;
    };
    assert_products_close(&metal, &cpu, &DIRTY_PRODUCT_SUFFIXES, "mfs");
}

#[test]
fn metal_cleaned_cube_equals_the_cpu_cube() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let measurement_set = spectral_line_measurement_set(root.path());
    let Some((metal, cpu, _)) = both(
        root.path(),
        "cube",
        |name, backend| {
            request(
                &measurement_set,
                name,
                json!({
                    "imsize": 64,
                    "spw": "0:0~3",
                    "channel_count": 4,
                    "specmode": "cube",
                    "outframe": "TOPO",
                    "niter": 3,
                    "cycleniter": 1,
                    "nmajor": 3,
                    "gain": 0.37,
                    "threshold": "1e-12Jy",
                    "backend": backend,
                }),
            )
        },
        |_| ResourcePolicy::Balanced,
    ) else {
        return;
    };
    assert_products_close(&metal, &cpu, &DIRTY_PRODUCT_SUFFIXES, "cube");
}

/// The IF-0 acceptance addition on #653: output channels wider than the
/// native spacing (two native channels each) on Metal, in waves, equal the
/// resident CPU cube.
#[test]
fn metal_cube_with_coarse_output_channels_in_waves_equals_the_cpu_cube() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let measurement_set = thirty_two_channel_multi_row_measurement_set(root.path());
    let Some((metal, cpu, waves)) = both(
        root.path(),
        "coarse",
        |name, backend| {
            request(
                &measurement_set,
                name,
                json!({
                    "niter": 0,
                    "imsize": 128,
                    "spw": "0:1~30",
                    "channel_start": 1,
                    "channel_count": 15,
                    "specmode": "cube",
                    "outframe": "TOPO",
                    "start": "1",
                    "width": "2",
                    "backend": backend,
                }),
            )
        },
        // Three workers stream on two beside the source's producer
        // (`ResourcePolicy::cores`): the passes have two owners.
        |backend| ResourcePolicy::Explicit {
            workers: 3,
            memory: match backend {
                BackendChoice::Metal => COARSE_METAL_MEMORY_BYTES + compile_resident(),
                BackendChoice::Cpu => 4 << 30,
            },
        },
    ) else {
        return;
    };
    assert!(
        waves.is_some_and(|planes| planes < 15),
        "the capped Metal cube runs in waves: {waves:?}"
    );
    assert_eq!(values(&metal, ".image").0, vec![128, 128, 1, 15]);
    assert_products_close(&metal, &cpu, &DIRTY_PRODUCT_SUFFIXES, "coarse");
}

/// Host memory for which the 128 × 128, 15-channel Metal cube needs waves
/// but two owners' rings and one plane fit: the two rings and 4 MiB. One
/// plane fits from about 1 MiB above the rings and every plane from about
/// 8 MiB (measured with six-slot rings of 18 MiB: 37 and 44 MiB).
const COARSE_METAL_MEMORY_BYTES: u64 = 2 * casa_imaging_metal::ring_bytes(2) + (4 << 20);

fn weight_error(actual: &[f32], reference: &[f32]) -> (f64, f64) {
    assert_eq!(actual.len(), reference.len());
    let mut err_sq = 0.0_f64;
    let mut ref_sq = 0.0_f64;
    let mut max_err = 0.0_f64;
    let mut peak = 0.0_f64;
    for (&a, &r) in actual.iter().zip(reference) {
        let diff = (f64::from(a) - f64::from(r)).abs();
        err_sq += diff * diff;
        ref_sq += f64::from(r) * f64::from(r);
        max_err = max_err.max(diff);
        peak = peak.max(f64::from(r).abs());
    }
    assert!(peak > 0.0 && ref_sq > 0.0, "empty reference weight image");
    ((err_sq / ref_sq).sqrt(), max_err / peak)
}

fn apply_time_varying_pointing(ms_path: &Path) {
    use casa_tables::{Table, TableOptions};

    let pointing_path = ms_path.join("POINTING");
    let mut pointing = Table::open(TableOptions::new(&pointing_path)).expect("open POINTING");
    let rows = pointing.row_count();
    assert!(rows > 1, "expected multi-row POINTING table");
    let arcsec_to_rad = (1.0_f64 / 3_600.0).to_radians();
    for row in 0..rows {
        let ArrayValue::Float64(mut dir) = pointing
            .row_accessor()
            .array_cell(row, "DIRECTION")
            .expect("read DIRECTION")
            .clone()
        else {
            panic!("expected Float64 DIRECTION array");
        };
        let d_ra = (1.0 + row as f64 * 0.05) * arcsec_to_rad;
        let d_dec = (-0.5 + ((row % 37) as f64) * 0.1 - row as f64 * 0.02) * arcsec_to_rad;
        let slice = dir.as_slice_mut().expect("contiguous DIRECTION");
        slice[0] += d_ra;
        slice[1] += d_dec;
        pointing
            .row_accessor_mut()
            .set_cell(row, "DIRECTION", Value::Array(ArrayValue::Float64(dir)))
            .expect("set DIRECTION");
    }
    pointing
        .save(TableOptions::new(&pointing_path))
        .expect("save POINTING");
}

/// #804: End-to-end mosaic Högbom clean on an ALMA MS with time-varying
/// row-by-row `POINTING` (`usepointing = true`). Verifies `.weight` on both
/// CPU `f32` and Metal agrees with CPU `f64` to <= 1e-6, and all clean
/// products match CPU `f64` without clean divergence.
#[test]
fn metal_mosaic_clean_with_time_varying_pointing_matches_f64() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("test root");
    let ms = synthetic_observation::pointed_observation_as(root.path(), 4, "ALMA");
    apply_time_varying_pointing(&ms);

    let mosaic_req =
        |name: &Path, backend: &str, precision: Option<&str>, usepointing: bool, niter: i64| {
            let mut values = json!({
                "vis": ms,
                "imagename": name,
                "imsize": 256,
                "cell": format!("{}arcsec", synthetic_observation::CELL_ARCSEC),
                "weighting": "natural",
                "gridder": "mosaic",
                "usepointing": usepointing,
                "write_pb": true,
                "niter": niter,
                "cycleniter": 5,
                "nmajor": 2,
                "gain": 0.37,
                "threshold": "1e-12Jy",
                "backend": backend,
            });
            if let Some(p) = precision {
                values
                    .as_object_mut()
                    .expect("request object")
                    .insert("gridprecision".into(), json!(p));
            }
            imaging::request(values)
        };

    let cpu_f64 = root.path().join("mosaic-cpu-f64");
    casa_imaging::execute(
        &mosaic_req(&cpu_f64, "cpu", Some("f64"), true, 10),
        context_with(ResourcePolicy::Balanced),
    )
    .expect("cpu f64 mosaic");

    let unpointed = root.path().join("mosaic-unpointed");
    casa_imaging::execute(
        &mosaic_req(&unpointed, "cpu", Some("f64"), false, 0),
        context_with(ResourcePolicy::Balanced),
    )
    .expect("unpointed control");
    let (_, pointed_unpointed_diff) = weight_error(
        &values(&unpointed, ".weight").1,
        &values(&cpu_f64, ".weight").1,
    );
    assert!(
        pointed_unpointed_diff > 1.0e-6,
        "time-varying POINTING did not move .weight: max_peak={pointed_unpointed_diff:e}"
    );

    let cpu_f32 = root.path().join("mosaic-cpu-f32");
    casa_imaging::execute(
        &mosaic_req(&cpu_f32, "cpu", Some("f32"), true, 10),
        context_with(ResourcePolicy::Balanced),
    )
    .expect("cpu f32 mosaic");
    let (f32_l2, f32_max) = weight_error(
        &values(&cpu_f32, ".weight").1,
        &values(&cpu_f64, ".weight").1,
    );
    eprintln!(
        "time-varying POINTING mosaic CPU f32 vs f64: rel_l2={f32_l2:e}, max_peak={f32_max:e}"
    );
    assert!(f32_l2 <= 1.0e-6, "CPU f32 .weight rel_l2={f32_l2:e}");
    assert!(f32_max <= 1.0e-6, "CPU f32 .weight max_peak={f32_max:e}");
    let all_suffixes = [
        ".weight",
        ".pb",
        ".psf",
        ".residual",
        ".model",
        ".image",
        ".sumwt",
    ];
    assert_products_close(&cpu_f32, &cpu_f64, &all_suffixes, "mosaic-cpu-f32");

    let metal_out = root.path().join("mosaic-metal");
    match casa_imaging::execute(
        &mosaic_req(&metal_out, "gpu", None, true, 10),
        context_with(ResourcePolicy::Balanced),
    ) {
        Ok(_) => {
            let (metal_l2, metal_max) = weight_error(
                &values(&metal_out, ".weight").1,
                &values(&cpu_f64, ".weight").1,
            );
            eprintln!(
                "time-varying POINTING mosaic Metal vs f64: rel_l2={metal_l2:e}, max_peak={metal_max:e}"
            );
            assert!(metal_l2 <= 1.0e-6, "Metal .weight rel_l2={metal_l2:e}");
            assert!(metal_max <= 1.0e-6, "Metal .weight max_peak={metal_max:e}");
            assert_products_close(&metal_out, &cpu_f64, &all_suffixes, "mosaic-metal");
        }
        Err(ApplicationDispatchError::Unavailable(unavailable))
            if unavailable
                .unsupported()
                .contains(&Unsupported::NoMetalDevice) =>
        {
            eprintln!("skipped: no Metal device");
        }
        Err(error) => panic!("mosaic on Metal: {error:?}"),
    }
}
