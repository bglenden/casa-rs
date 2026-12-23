// SPDX-License-Identifier: LGPL-3.0-or-later

//! Metal variants: `backend = gpu` through the production route agrees with
//! the CPU route product by product, to 1e-4 of the restored peak. The MFS
//! case also meets the CPU route's analytic laws (flux, position, beam,
//! residual noise). The cubes include output channels twice the native
//! width. Mosaics, MFS and cube, run on Metal since #787. Skipped, saying
//! so, on a host without a Metal device.

use serde_json::{Value, json};

use super::fixture::{Component, Observation, Products};
use super::standard_mfs::assert_recovers_the_point;

/// The application's refusal on a host whose inventory has no Metal device.
const NO_METAL_DEVICE: &str = "the Metal backend needs a unified-memory Metal 3 device";
const TOLERANCE: f64 = 1.0e-4;
/// Spectral index and its error, absolute, where the restored image is
/// above a tenth of its peak: `tt1/tt0` from terms that agree to 1e-4.
const ALPHA_TOLERANCE: f64 = 1.0e-3;

const POINT: Component = Component {
    offset_px: [24, 16],
    flux_jy: 1.0,
    fwhm_px: None,
    spectral_index: -2.0,
};

fn on_metal(mut controls: Value) -> Value {
    controls["backend"] = json!("gpu");
    controls
}

/// `true` (saying so) when the route refused Metal: off macOS, where
/// availability rejects it (pinned in the application's availability tests),
/// or for want of a device.
fn no_device(outcome: &Result<(casa_tasks::imaging::ImagerRunReport, Products), String>) -> bool {
    if !cfg!(target_os = "macos") {
        eprintln!("skipped: Metal is macOS only");
        return true;
    }
    let refused = outcome
        .as_ref()
        .is_err_and(|error| error.contains(NO_METAL_DEVICE));
    if refused {
        eprintln!("skipped: no Metal device");
    }
    refused
}

fn assert_products_agree(metal: &Products, cpu: &Products, label: &str) {
    assert_eq!(metal.suffixes(), cpu.suffixes(), "{label}");
    let peak = |values: &ndarray::ArrayD<f32>| {
        values
            .iter()
            .fold(0.0_f64, |peak, value| peak.max(f64::from(*value).abs()))
    };
    let restored = if cpu.suffixes().contains(".image") {
        ".image"
    } else {
        ".image.tt0"
    };
    let restored_image = cpu.get(restored).image.get().expect("read image");
    let image_peak = peak(&restored_image);
    assert!(image_peak > 0.0, "{label}: the restored image is empty");
    for suffix in cpu.suffixes() {
        let metal = metal.get(&suffix).image.get().expect("read Metal product");
        let cpu = cpu.get(&suffix).image.get().expect("read CPU product");
        assert_eq!(metal.shape(), cpu.shape(), "{label} {suffix}");
        if suffix.starts_with(".alpha") {
            // The spectral index and its error are cut where the image falls
            // below a threshold, so a pixel at the cut may land on either
            // side; they are compared where the image is bright, absolutely.
            let worst = metal
                .iter()
                .zip(&cpu)
                .zip(&restored_image)
                .filter(|(_, image)| f64::from(**image) > 0.1 * image_peak)
                .fold(0.0_f64, |worst, ((m, c), _)| {
                    worst.max((f64::from(*m) - f64::from(*c)).abs())
                });
            assert!(
                worst <= ALPHA_TOLERANCE,
                "{label} {suffix}: largest difference {worst:e} where the image is bright"
            );
            continue;
        }
        assert!(
            metal.iter().chain(&cpu).all(|value| value.is_finite()),
            "{label} {suffix}: non-finite science pixels"
        );
        let scale = peak(&cpu).max(image_peak);
        let worst = metal.iter().zip(&cpu).fold(0.0_f64, |worst, (m, c)| {
            worst.max((f64::from(*m) - f64::from(*c)).abs())
        });
        assert!(
            worst <= TOLERANCE * scale,
            "{label} {suffix}: largest difference {worst:e} against a peak of {scale:e}"
        );
    }
}

fn assert_masks_agree(metal: &Products, cpu: &Products) {
    let alpha_band = if cpu.suffixes().contains(".image.tt0")
        && cpu.suffixes().contains(".residual.tt0")
        && metal.suffixes().contains(".image.tt0")
    {
        let cpu_image_tt0 = cpu
            .get(".image.tt0")
            .image
            .get()
            .expect("read CPU image.tt0");
        let metal_image_tt0 = metal
            .get(".image.tt0")
            .image
            .get()
            .expect("read Metal image.tt0");
        let cpu_residual_tt0 = cpu
            .get(".residual.tt0")
            .image
            .get()
            .expect("read CPU residual.tt0");
        let pos_max = cpu_residual_tt0
            .iter()
            .copied()
            .filter(|v| v.is_finite() && *v > 0.0)
            .fold(0.0_f64, |m, v| m.max(f64::from(v)));
        let threshold = 0.1 * pos_max;
        Some((cpu_image_tt0, metal_image_tt0, threshold))
    } else {
        None
    };
    for suffix in cpu.suffixes() {
        let metal_mask = metal
            .get(&suffix)
            .image
            .get_mask()
            .expect("read Metal mask");
        let cpu_mask = cpu.get(&suffix).image.get_mask().expect("read CPU mask");
        if suffix.starts_with(".alpha")
            && let Some((cpu_t0, metal_t0, threshold)) = &alpha_band
            && *threshold > 0.0
            && let (Some(metal_arr), Some(cpu_arr)) = (&metal_mask, &cpu_mask)
        {
            assert_eq!(
                metal_arr.shape(),
                cpu_arr.shape(),
                "{suffix} validity shape"
            );
            // `.alpha` and `.alpha.error` are cut at `0.1 * positive_max(residual.tt0)`
            // (`taylor/mod.rs`), so a pixel right on that threshold may flip by a few ULPs.
            let margin = ALPHA_TOLERANCE * threshold;
            for (idx, (((m, c), &ct_val), &mt_val)) in metal_arr
                .iter()
                .zip(cpu_arr.iter())
                .zip(cpu_t0.iter())
                .zip(metal_t0.iter())
                .enumerate()
            {
                if m != c {
                    let ct = f64::from(ct_val);
                    let mt = f64::from(mt_val);
                    assert!(
                        (ct - threshold).abs() <= margin && (mt - threshold).abs() <= margin,
                        "{suffix} validity mismatch away from cut at flat {idx}: \
                         metal={m} ({mt:e}) cpu={c} ({ct:e}) threshold={threshold:e}"
                    );
                }
            }
            continue;
        }
        assert_eq!(metal_mask, cpu_mask, "{suffix} validity");
    }
}

#[test]
fn metal_awp2_cleans_in_image_fields_like_cpu() {
    let (_, observation, mut controls) = super::awp2::awp2_fields();
    controls["field"] = json!("0,1,2");
    controls["niter"] = json!(30);
    compare_aw_clean(&observation, controls, "awp2");
}

fn compare_aw_clean(observation: &Observation, controls: Value, label: &str) -> bool {
    let mut gpu_controls = on_metal(controls.clone());
    gpu_controls["gridprecision"] = json!("f32");
    let outcome = observation.try_image(&format!("metal-{label}"), gpu_controls);
    if no_device(&outcome) {
        return false;
    }
    let (gpu, metal) = outcome.expect("Metal AW");
    let (host, cpu) = observation.image(&format!("cpu-{label}"), controls);
    assert!(gpu.actual_minor_iterations > 0);
    assert_eq!(gpu.actual_minor_iterations, host.actual_minor_iterations);
    assert_eq!(gpu.major_cycles, host.major_cycles);
    assert_products_agree(&metal, &cpu, label);
    assert_masks_agree(&metal, &cpu);
    true
}

/// Two windows give prediction and gridding different cells under
/// conjbeams. The host cache limit is independent of the Metal store.
#[test]
fn metal_aw_matches_cpu_for_mfs_and_cube() {
    use super::aw_projection::{cached_clean, surface_text, two_window_setup};
    let observation = Observation::synthesise_setup(two_window_setup(), &[("point", POINT)]);
    let surface = observation.scratch("evla.surface");
    std::fs::write(&surface, surface_text()).expect("write EVLA surface");
    for cube in [false, true] {
        let label = if cube { "aw-cube" } else { "aw-mfs" };
        let cache = observation.scratch(&format!("{label}-cf"));
        let mut controls = cached_clean("0,1", &cache, &surface);
        controls["cf_resident_mb"] = json!(8);
        if cube {
            controls["specmode"] = json!("cube");
            controls["nchan"] = json!(2);
            controls["start"] = json!("1.4GHz");
            controls["width"] = json!("200MHz");
            controls["interpolation"] = json!("nearest");
        }
        if !compare_aw_clean(&observation, controls, label) {
            return;
        }
    }
}

/// #787: the mosaic gridder on Metal, MFS and a two-channel cube, matches
/// the CPU route product by product, `.weight` and `.pb` included. The
/// weight image is summed by contribution before it is gridded (#792), so
/// Metal's f32 grid keeps its precision.
#[test]
fn metal_mosaics_match_the_cpu() {
    for cube in [false, true] {
        let (observation, controls) = super::mosaic::mosaic_run(cube);
        let label = if cube { "mosaic-cube" } else { "mosaic-mfs" };
        let mut probe = controls.clone();
        probe["niter"] = json!(0);
        if no_device(&observation.try_image(&format!("probe-{label}"), on_metal(probe))) {
            return;
        }
        let (_, metal) = observation.image(&format!("metal-{label}"), on_metal(controls.clone()));
        let (_, cpu) = observation.image(&format!("cpu-{label}"), controls);
        assert_products_agree(&metal, &cpu, label);
    }
}

/// #841 Phase 6b: a non-square image of non-square cells on Metal matches
/// the CPU route product by product.
#[test]
fn metal_non_square_image_matches_the_cpu() {
    let (observation, controls) = super::non_square::non_square_run();
    let mut probe = controls.clone();
    probe["niter"] = json!(0);
    if no_device(&observation.try_image("probe-non-square", on_metal(probe))) {
        return;
    }
    let (_, metal) = observation.image("metal-non-square", on_metal(controls.clone()));
    let (_, cpu) = observation.image("cpu-non-square", controls);
    assert_products_agree(&metal, &cpu, "non-square");
}

#[test]
fn metal_w_projection_matches_cpu_through_clean() {
    let observation = Observation::synthesise(&[("point", POINT)]);
    let controls = json!({
        "gridder": "wproject",
        "wprojplanes": 16,
        "weighting": "natural",
        "deconvolver": "hogbom",
        "niter": 500,
        "threshold": "0.005Jy",
    });
    let result = observation.try_image("metal-w", on_metal(controls.clone()));
    if no_device(&result) {
        return;
    }
    let (_, metal) = result.expect("Metal W projection");
    let (_, cpu) = observation.image("cpu-w", controls);
    assert_products_agree(&metal, &cpu, "W projection");
}

#[test]
fn metal_standard_mfs_hogbom_recovers_the_analytic_sky_like_the_cpu() {
    let controls = json!({
        "weighting": "natural",
        "deconvolver": "hogbom",
        "niter": 500,
        "threshold": "0.005Jy",
    });
    let probe = Observation::synthesise(&[("point", POINT)]);
    if no_device(&probe.try_image("probe", on_metal(json!({ "niter": 0 })))) {
        return;
    }
    let (observation, _, metal) =
        assert_recovers_the_point("metal-standard-mfs-hogbom", on_metal(controls.clone()));
    let (_, cpu) = observation.image("cpu-standard-mfs-hogbom", controls);
    assert_products_agree(&metal, &cpu, "standard MFS Hogbom");
}

#[test]
fn metal_cubes_with_native_and_coarse_output_channels_match_the_cpu() {
    let observation = Observation::synthesise_band(16, &[("point", POINT)]);
    for (label, controls) in [
        (
            "native",
            json!({
                "specmode": "cube",
                "channel_count": 16,
                "weighting": "briggs",
                "robust": 0.5,
                "perchanweightdensity": true,
                "deconvolver": "hogbom",
                "niter": 200,
                "threshold": "0.01Jy",
            }),
        ),
        (
            "coarse",
            json!({
                "specmode": "cube",
                "channel_count": 8,
                "width": "2",
                "weighting": "natural",
                "deconvolver": "hogbom",
                "niter": 200,
                "threshold": "0.01Jy",
            }),
        ),
    ] {
        let metal =
            observation.try_image(&format!("metal-cube-{label}"), on_metal(controls.clone()));
        if no_device(&metal) {
            return;
        }
        let (_, metal) = metal.expect("Metal cube");
        let (_, cpu) = observation.image(&format!("cpu-cube-{label}"), controls);
        assert_products_agree(&metal, &cpu, &format!("{label} cube"));
    }
}

/// Two Taylor terms on Metal: `backend = auto` sends MT-MFS to the GPU.
#[test]
fn metal_mtmfs_matches_the_cpu() {
    let observation = Observation::synthesise_band(8, &[("point", POINT)]);
    let controls = json!({
        "weighting": "natural",
        "deconvolver": "mtmfs",
        "nterms": 2,
        "niter": 200,
        "threshold": "0.01Jy",
    });
    let metal = observation.try_image("metal-mtmfs", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (_, metal) = metal.expect("Metal MT-MFS");
    let (_, cpu) = observation.image("cpu-mtmfs", controls);
    assert_products_agree(&metal, &cpu, "MT-MFS");
}

/// Facets on Metal, each facet a pass domain of its own (#664):
/// `backend = auto` sends faceted standard imaging to the GPU.
#[test]
fn metal_facets_match_the_cpu() {
    let observation = Observation::synthesise(&[("point", POINT)]);
    let controls = json!({
        "weighting": "natural",
        "deconvolver": "hogbom",
        "niter": 500,
        "threshold": "0.005Jy",
        "facets": 2,
    });
    let metal = observation.try_image("metal-facets", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (_, metal) = metal.expect("Metal facets");
    let (_, cpu) = observation.image("cpu-facets", controls);
    assert_products_agree(&metal, &cpu, "facets");
}

#[test]
fn metal_full_stokes_hogbom_matches_the_cpu() {
    use super::fixture::Setup;
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    if !cfg!(target_os = "macos") {
        return;
    }
    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(2),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.2, 0.3, 0.4],
        },
        &[("point", POINT)],
    );
    let controls = json!({
        "stokes": "IQUV", "weighting": "natural", "deconvolver": "hogbom",
        "niter": 500, "threshold": "0.005Jy",
    });
    let metal = observation.try_image("metal-iquv", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal IQUV");
    let (cpu_run, cpu) = observation.image("cpu-iquv", controls);
    assert_eq!(metal_run.planes, [1, 1, 4]);
    assert_eq!(cpu_run.planes, metal_run.planes);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert!(
        cpu.get(".sumwt")
            .channel_values()
            .iter()
            .all(|weight| *weight > 0.0)
    );
    assert_products_agree(&metal, &cpu, "full Stokes");
    assert_masks_agree(&metal, &cpu);
}

#[test]
fn metal_outlier_hogbom_matches_the_cpu_in_both_domains() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let observation = Observation::synthesise(&[("point", POINT)]);
    let run = |label: &str, backend: &str| {
        let definition = observation.scratch(&format!("{label}.txt"));
        let outlier = observation.scratch(&format!("{label}-outlier"));
        std::fs::write(
            &definition,
            format!("imagename={}\nimsize=128\nphasecenter=J2000 18h00m00s -23d00m10s\nusemask=user\nmask=circle[[64pix,64pix],57pix]\n", outlier.display()),
        ).expect("outlier definition");
        observation.try_image(
            label,
            json!({
                "backend": backend, "outlierfile": definition,
                "weighting": "natural", "deconvolver": "hogbom", "niter": 25,
            }),
        )
    };
    let metal = run("metal", "gpu");
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal outlier clean");
    let (cpu_run, cpu) = run("cpu", "cpu").expect("CPU outlier clean");
    assert_eq!(metal_run.planes, [2, 1, 1]);
    assert_eq!(cpu_run.planes, metal_run.planes);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_products_agree(&metal, &cpu, "main field");
    assert_masks_agree(&metal, &cpu);
    for suffix in [".image", ".psf", ".model", ".residual", ".sumwt", ".mask"] {
        let product = |backend| {
            super::fixture::Product::open(
                &observation.scratch(&format!("{backend}-outlier{suffix}")),
            )
        };
        let cpu = product("cpu");
        let metal = product("metal");
        assert_eq!(cpu.pixels.shape(), metal.pixels.shape(), "{suffix}");
        let scale = cpu
            .pixels
            .iter()
            .fold(1.0_f64, |peak, value| peak.max(f64::from(*value).abs()));
        for (&cpu, &metal) in cpu.pixels.iter().zip(metal.pixels.iter()) {
            let limit = if suffix == ".mask" {
                0.0
            } else {
                TOLERANCE * scale
            };
            assert!(
                (f64::from(cpu) - f64::from(metal)).abs() <= limit,
                "outlier {suffix}: {cpu} vs {metal}"
            );
        }
    }
}

#[test]
fn metal_model_column_matches_the_cpu_prediction() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let metal_observation = Observation::synthesise_band(2, &[("point", POINT)]);
    let controls = json!({
        "weighting": "natural", "deconvolver": "hogbom", "niter": 25,
        "savemodel": "modelcolumn",
    });
    let metal = metal_observation.try_image("metal", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal MODEL_DATA");
    let cpu_observation = Observation::synthesise_band(2, &[("point", POINT)]);
    let (cpu_run, cpu) = cpu_observation.image("cpu", controls);
    assert_eq!(cpu_run.visibility_products, metal_run.visibility_products);
    assert!(
        cpu_run
            .visibility_products
            .expect("predicted visibilities")
            .sample_count
            > 0
    );
    assert_products_agree(&metal, &cpu, "MODEL_DATA");
    assert_masks_agree(&metal, &cpu);

    let cpu_samples = cpu_observation.data_and_model();
    let metal_samples = metal_observation.data_and_model();
    assert_eq!(cpu_samples.len(), metal_samples.len());
    assert!(cpu_samples.iter().any(|(_, model)| model.norm() > 0.5));
    for ((data_cpu, model_cpu), (data_metal, model_metal)) in
        cpu_samples.into_iter().zip(metal_samples)
    {
        assert_eq!(data_cpu, data_metal);
        let error = f64::from((model_cpu - model_metal).norm());
        assert!(
            error <= TOLERANCE,
            "MODEL_DATA: {model_cpu} vs {model_metal}"
        );
    }
}

#[test]
fn metal_mosaic_multiscale_briggs_model_column_matches_the_cpu() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let (metal_obs, mut controls) = super::mosaic::mosaic_run(false);
    controls["deconvolver"] = json!("multiscale");
    controls["scales"] = json!([0, 5]);
    controls["smallscalebias"] = json!(0.9);
    controls["weighting"] = json!("briggs");
    controls["robust"] = json!(0.5);
    controls["savemodel"] = json!("modelcolumn");
    controls["niter"] = json!(30);
    let metal = metal_obs.try_image("metal-mosaic-ms-save", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal mosaic multiscale Briggs MODEL_DATA");
    let (cpu_obs, _) = super::mosaic::mosaic_run(false);
    let (cpu_run, cpu) = cpu_obs.image("cpu-mosaic-ms-save", controls);
    assert_eq!(cpu_run.visibility_products, metal_run.visibility_products);
    assert_products_agree(&metal, &cpu, "mosaic multiscale Briggs MODEL_DATA");
    assert_masks_agree(&metal, &cpu);
    let cpu_samples = cpu_obs.data_and_model();
    let metal_samples = metal_obs.data_and_model();
    assert_eq!(cpu_samples.len(), metal_samples.len());
    assert!(cpu_samples.iter().any(|(_, model)| model.norm() > 0.1));
    for ((_, model_cpu), (_, model_metal)) in cpu_samples.into_iter().zip(metal_samples) {
        assert!(
            f64::from((model_cpu - model_metal).norm()) <= TOLERANCE,
            "mosaic MODEL_DATA: {model_cpu} vs {model_metal}"
        );
    }
}

#[test]
fn metal_full_stokes_cube_multiscale_briggs_matches_the_cpu() {
    use super::fixture::Setup;
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    if !cfg!(target_os = "macos") {
        return;
    }
    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(2),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.2, 0.3, 0.4],
        },
        &[("point", POINT)],
    );
    let controls = json!({
        "stokes": "IQUV",
        "specmode": "cube",
        "channel_count": 2,
        "weighting": "briggs",
        "robust": 0.5,
        "deconvolver": "multiscale",
        "scales": [0, 6],
        "niter": 30,
    });
    let metal = observation.try_image("metal-iquv-cube-ms", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal IQUV cube multiscale Briggs");
    let (cpu_run, cpu) = observation.image("cpu-iquv-cube-ms", controls);
    assert_eq!(metal_run.planes, [1, 2, 4]);
    assert_eq!(cpu_run.planes, metal_run.planes);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_products_agree(&metal, &cpu, "IQUV cube multiscale Briggs");
    assert_masks_agree(&metal, &cpu);
}

fn assert_model_data_agree(metal_obs: &Observation, cpu_obs: &Observation, label: &str) {
    let cpu_samples = cpu_obs.data_and_model();
    let metal_samples = metal_obs.data_and_model();
    assert_eq!(
        cpu_samples.len(),
        metal_samples.len(),
        "{label} sample count"
    );
    assert!(
        cpu_samples.iter().any(|(_, model)| model.norm() > 0.1),
        "{label}: predicted MODEL_DATA is empty"
    );
    for ((data_cpu, model_cpu), (data_metal, model_metal)) in
        cpu_samples.into_iter().zip(metal_samples)
    {
        assert_eq!(data_cpu, data_metal, "{label} DATA");
        let error = f64::from((model_cpu - model_metal).norm());
        assert!(
            error <= TOLERANCE,
            "{label} MODEL_DATA: {model_cpu} vs {model_metal} (diff {error:e})"
        );
    }
}

#[test]
fn metal_wproject_mtmfs_model_column_matches_the_cpu() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let metal_obs = Observation::synthesise_band(8, &[("point", POINT)]);
    let controls = json!({
        "gridder": "wproject",
        "wprojplanes": 16,
        "deconvolver": "mtmfs",
        "nterms": 2,
        "weighting": "briggs",
        "robust": 0.5,
        "savemodel": "modelcolumn",
        "niter": 50,
        "threshold": "0.01Jy",
    });
    let metal = metal_obs.try_image("metal-w-mtmfs-save", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal W-projection MT-MFS MODEL_DATA");
    let cpu_obs = Observation::synthesise_band(8, &[("point", POINT)]);
    let (cpu_run, cpu) = cpu_obs.image("cpu-w-mtmfs-save", controls);
    assert!(metal_run.actual_minor_iterations > 0);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_eq!(cpu_run.visibility_products, metal_run.visibility_products);
    assert!(
        cpu_run
            .visibility_products
            .expect("predicted visibilities")
            .sample_count
            > 0
    );
    assert_products_agree(&metal, &cpu, "W-projection MT-MFS MODEL_DATA");
    assert_masks_agree(&metal, &cpu);
    assert_model_data_agree(&metal_obs, &cpu_obs, "W-projection MT-MFS");
}

#[test]
fn metal_stokes_i_mtmfs_model_column_matches_the_cpu() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let metal_obs = Observation::synthesise_band(8, &[("point", POINT)]);
    let controls = json!({
        "gridder": "standard",
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0, 5],
        "weighting": "briggs",
        "robust": 0.5,
        "savemodel": "modelcolumn",
        "niter": 50,
        "threshold": "0.01Jy",
    });
    let metal = metal_obs.try_image("metal-stokes-i-mtmfs-save", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal Stokes I MT-MFS MODEL_DATA");
    let cpu_obs = Observation::synthesise_band(8, &[("point", POINT)]);
    let (cpu_run, cpu) = cpu_obs.image("cpu-stokes-i-mtmfs-save", controls);
    assert!(metal_run.actual_minor_iterations > 0);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_eq!(cpu_run.visibility_products, metal_run.visibility_products);
    assert!(
        cpu_run
            .visibility_products
            .expect("predicted visibilities")
            .sample_count
            > 0
    );
    assert_products_agree(&metal, &cpu, "Stokes I MT-MFS MODEL_DATA");
    assert_masks_agree(&metal, &cpu);
    assert_model_data_agree(&metal_obs, &cpu_obs, "Stokes I MT-MFS");
}

#[test]
fn metal_full_stokes_mtmfs_model_column_matches_the_cpu() {
    use super::fixture::Setup;
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    if !cfg!(target_os = "macos") {
        return;
    }
    let make_obs = || {
        Observation::synthesise_polarized(
            Setup::vla_q_band(8),
            PolarizationSetup {
                basis: PolarizationBasis::Linear,
                correlation_count: 4,
                source_stokes_fractional_quv: [0.2, 0.3, 0.4],
            },
            &[("point", POINT)],
        )
    };
    let metal_obs = make_obs();
    let controls = json!({
        "stokes": "IQUV",
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0, 5],
        "weighting": "briggs",
        "robust": 0.5,
        "savemodel": "modelcolumn",
        "niter": 50,
        "threshold": "0.01Jy",
    });
    let metal = metal_obs.try_image("metal-iquv-mtmfs-save", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal IQUV MT-MFS MODEL_DATA");
    let cpu_obs = make_obs();
    let (cpu_run, cpu) = cpu_obs.image("cpu-iquv-mtmfs-save", controls);
    assert_eq!(metal_run.planes, [1, 1, 4]);
    assert_eq!(cpu_run.planes, metal_run.planes);
    assert!(metal_run.actual_minor_iterations > 0);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_eq!(cpu_run.visibility_products, metal_run.visibility_products);
    assert!(
        cpu_run
            .visibility_products
            .expect("predicted visibilities")
            .sample_count
            > 0
    );
    assert_products_agree(&metal, &cpu, "IQUV MT-MFS MODEL_DATA");
    assert_masks_agree(&metal, &cpu);
    assert_model_data_agree(&metal_obs, &cpu_obs, "IQUV MT-MFS");
}

fn assert_svd22_mtmfs_model_column_matches_cpu(label: &str, component: Component) {
    use super::fixture::{CELL_ARCSEC, Geometry, Setup};
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    if !cfg!(target_os = "macos") {
        return;
    }
    let make_obs = || {
        let mut setup = Setup::vla_q_band(8);
        setup.antennas.truncate(12);
        setup.geometry = Geometry::square(480, CELL_ARCSEC);
        // 22% fractional bandwidth centred around 45 GHz (standard wideband
        // MT-MFS regime so the 2x2 Taylor Hessian is well-conditioned).
        setup.spectral_windows[0].start_frequency_hz = 40.0e9;
        setup.spectral_windows[0].channel_width_hz = 1.25e9;
        Observation::synthesise_polarized(
            setup,
            PolarizationSetup {
                basis: PolarizationBasis::Linear,
                correlation_count: 4,
                source_stokes_fractional_quv: [0.2, 0.3, 0.4],
            },
            &[("point", component)],
        )
    };
    let metal_obs = make_obs();
    let controls = json!({
        "stokes": "IQUV",
        "gridder": "standard",
        "deconvolver": "mtmfs",
        "nterms": 2,
        "scales": [0, 5],
        "weighting": "briggs",
        "robust": 0.5,
        "savemodel": "modelcolumn",
        "cycleniter": 15,
        "niter": 45,
        "threshold": "0.01Jy",
    });
    let metal = metal_obs.try_image(&format!("metal-{label}"), on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal IQUV MT-MFS svd22 MODEL_DATA");
    let cpu_obs = make_obs();
    let (cpu_run, cpu) = cpu_obs.image(&format!("cpu-{label}"), controls);
    assert_eq!(metal_run.planes, [1, 1, 4], "{label}");
    assert_eq!(cpu_run.planes, metal_run.planes, "{label}");
    assert!(metal_run.actual_minor_iterations > 0, "{label}");
    assert!(
        metal_run.major_cycles >= 2,
        "{label}: expected >= 2 major cycles to exercise MC1 svd22 + MC2 FC_SVD22_MODEL, got {}",
        metal_run.major_cycles
    );
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles, "{label}");
    assert_eq!(
        cpu_run.visibility_products, metal_run.visibility_products,
        "{label}"
    );
    assert!(
        cpu_run
            .visibility_products
            .expect("predicted visibilities")
            .sample_count
            > 0,
        "{label}"
    );
    assert_products_agree(&metal, &cpu, &format!("IQUV MT-MFS {label} MODEL_DATA"));
    assert_masks_agree(&metal, &cpu);
    assert_model_data_agree(&metal_obs, &cpu_obs, &format!("IQUV MT-MFS {label}"));
}

/// `>= 480^2` (`imsize = 480`, padded `576^2`) standard Spheroidal full-Stokes
/// MT-MFS multi-major-cycle parity with `savemodel = "modelcolumn"`, exercising
/// default-ON `svd22` (`MC1` `Ilv28`, `MC2+` `Dense{2}` + `FC_SVD22_MODEL`, and
/// `MC9` `predict_and_grid_residual_svd22`) against CPU `f64`.
#[test]
fn metal_full_stokes_mtmfs_svd22_model_column_matches_the_cpu() {
    assert_svd22_mtmfs_model_column_matches_cpu("iquv-mtmfs-svd22-save", POINT);
}

/// #2840: off-axis (`35% R` at `[72, 42]` and `70% R` / `35% FoV` at
/// `[144, 84]` on `480^2`, padded `576^2`) standard Spheroidal `svd22` +
/// `FC_SVD22_MODEL` full-Stokes MT-MFS parity against CPU `f64` (`<= 1e-4` on
/// all products, masks, and every predicted `MODEL_DATA` visibility).
#[test]
fn metal_full_stokes_mtmfs_svd22_off_axis_model_column_matches_the_cpu() {
    for (label, offset_px) in [
        ("iquv-mtmfs-svd22-offaxis-35r", [72, 42]),
        ("iquv-mtmfs-svd22-offaxis-70r", [144, 84]),
    ] {
        assert_svd22_mtmfs_model_column_matches_cpu(label, Component { offset_px, ..POINT });
    }
}

/// #2837: full-Stokes `IQUV` linear-interpolation cube on Metal (4 output
/// channels across 12 native channels, `width = "3"`) exercises Hermitian
/// half-plane gridding and fused 2-plane `LinearCubeResidual` against CPU `f64`.
#[test]
fn metal_full_stokes_linear_interpolation_cube_matches_the_cpu() {
    use super::fixture::Setup;
    use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};

    if !cfg!(target_os = "macos") {
        return;
    }
    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(12),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.25, -0.3, 0.35],
        },
        &[("point", POINT)],
    );
    let controls = json!({
        "stokes": "IQUV",
        "specmode": "cube",
        "channel_count": 4,
        "width": "3",
        "interpolation": "linear",
        "weighting": "briggs",
        "robust": 0.5,
        "deconvolver": "hogbom",
        "cycleniter": 15,
        "niter": 45,
        "threshold": "0.01Jy",
    });
    let metal = observation.try_image("metal-iquv-lincube", on_metal(controls.clone()));
    if no_device(&metal) {
        return;
    }
    let (metal_run, metal) = metal.expect("Metal IQUV linear cube");
    let (cpu_run, cpu) = observation.image("cpu-iquv-lincube", controls);
    assert_eq!(metal_run.planes, [1, 4, 4]);
    assert_eq!(cpu_run.planes, metal_run.planes);
    assert!(metal_run.major_cycles >= 2);
    assert_eq!(cpu_run.major_cycles, metal_run.major_cycles);
    assert_products_agree(&metal, &cpu, "IQUV linear cube");
    assert_masks_agree(&metal, &cpu);
}
