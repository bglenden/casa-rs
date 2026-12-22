// SPDX-License-Identifier: LGPL-3.0-or-later

//! Standard gridder, natural weighting, and Taylor spectral products.

use std::sync::Arc;

use casa_simulation::synthetic::{PolarizationBasis, PolarizationSetup};
use casa_tables::log_table::{CasaLogLayer, CasaPriority, MemorySink};
use serde_json::json;
use tracing_subscriber::layer::SubscriberExt;

use super::fixture::{
    CELL_ARCSEC, Component, Geometry, Observation, ProductContract, Products, Setup, SpectralAxis,
    component_pixel, peak,
};

const CHANNELS: usize = 16;
const POINT: Component = Component {
    offset_px: [24, 16],
    flux_jy: 5.0,
    fwhm_px: None,
    spectral_index: -1.0,
};
/// Ten times the 0.5 mJy thermal noise of the 16-channel band.
const THRESHOLD: &str = "0.005Jy";
/// Above the Q-band PB at the field's corners (0.99974), below it at the
/// point.
const PBLIMIT: f64 = 0.9998;

#[test]
fn mtmfs_two_terms_recover_flux_and_spectral_index() {
    let observation = Observation::synthesise_band(CHANNELS, &[("point", POINT)]);
    let (summary, products) = observation.image(
        "mtmfs",
        json!({
            "weighting": "natural",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "niter": 1000,
            "threshold": THRESHOLD,
            "write_pb": true,
            "pblimit": PBLIMIT,
        }),
    );
    // CASA's MT-MFS set, with `.pb.tt0` alone: no pbcor touches pb.tt1.
    // The pblimit cuts the 3-arcsec field's edge, so the PB is zero and
    // masked there, as `SIImageStore::makePBImage` leaves it.
    observation.assert_product_contract(
        &products,
        &ProductContract {
            inventory: &[
                ".alpha",
                ".alpha.error",
                ".image.tt0",
                ".image.tt1",
                ".mask",
                ".model.tt0",
                ".model.tt1",
                ".pb.tt0",
                ".psf.tt0",
                ".psf.tt1",
                ".psf.tt2",
                ".residual.tt0",
                ".residual.tt1",
                ".sumwt.tt0",
                ".sumwt.tt1",
                ".sumwt.tt2",
            ],
            spectral: SpectralAxis::BandCentre,
            natural: true,
            pblimit: PBLIMIT as f32,
            uncorrected_masks: true,
        },
    );
    let pb = products.get(".pb.tt0").values();
    let zeros = pb.iter().filter(|value| **value == 0.0).count();
    let lowest = pb
        .iter()
        .filter(|value| **value > 0.0)
        .fold(f32::MAX, |low, value| low.min(*value));
    assert!(
        zeros > 0 && zeros < pb.len(),
        "the pblimit cuts the field: {zeros} of {} PB pixels zero, lowest kept {lowest}",
        pb.len()
    );
    let tt0 = products.get(".image.tt0");
    observation.assert_image_wcs(tt0);
    let reference_hz = tt0.channel_frequency_hz(0);
    let pixel = component_pixel(POINT);
    let (peak_jy, peak_pixel, _) = peak(&tt0.pixels);
    let alpha = products.get(".alpha").pixels[pixel];
    let alpha_error = products.get(".alpha.error").pixels[pixel];
    eprintln!(
        "T1 mtmfs: tt0 peak {peak_jy:.5} Jy at {peak_pixel:?}, alpha {alpha:.4} ± \
         {alpha_error:.4}; {} minor iterations, {} major cycles",
        summary.actual_minor_iterations, summary.major_cycles
    );

    // Natural weighting of unit weights: the zeroth moment counts every
    // Stokes I sample.
    assert_eq!(
        f64::from(products.get(".sumwt.tt0").pixels[[0, 0]]),
        observation.stokes_i_samples() as f64
    );
    // tt0 is the flux at the reference frequency, to the clean threshold
    // and the 0.5 mJy noise.
    assert_eq!(peak_pixel, pixel);
    let expected_jy = POINT.flux_at(reference_hz);
    assert!(
        (f64::from(peak_jy) - expected_jy).abs() < 0.01 * expected_jy,
        "tt0 peak {peak_jy} Jy, S(ν_ref) {expected_jy} Jy"
    );
    // The band spans ±2.2% about the reference, so the tt1 noise is about
    // 40 mJy and the spectral-index error about 0.008 for 5 Jy.
    assert!(
        (f64::from(alpha) - POINT.spectral_index).abs() < 0.05,
        "alpha {alpha}, injected {}",
        POINT.spectral_index
    );
    assert!(
        alpha_error.is_finite() && alpha_error < 0.05,
        "alpha error {alpha_error}"
    );
}

/// Keep the parent PB mask on joined Taylor images, including the CASA
/// subimage-copy correction documented in "CASA (C++) bugs.md".
#[test]
fn taylor_facets_keep_the_parent_primary_beam_mask() {
    let observation = Observation::synthesise_band(CHANNELS, &[("point", POINT)]);
    let [natural, briggs] = ["natural", "briggs"].map(|weighting| {
        let (_, products) = observation.image(
            &format!("faceted-taylor-mask-{weighting}"),
            json!({
                "deconvolver": "mtmfs", "nterms": 2, "facets": 2,
                "niter": 0, "write_pb": true, "pblimit": PBLIMIT,
                "weighting": weighting, "robust": 0.5,
            }),
        );
        let pb = products.get(".pb.tt0").mask().expect("PB mask");
        assert!(pb.iter().any(|valid| !valid));
        for name in [".residual.tt0", ".residual.tt1", ".image.tt0", ".image.tt1"] {
            assert_eq!(products.get(name).mask().as_ref(), Some(&pb), "{name}");
        }
        products.get(".sumwt.tt0").pixels.clone()
    });
    // Briggs uses w / (1 + f²D) with positive f² at this robust value.
    // It must lower the facet weights when the selected data occupy density cells.
    assert_eq!(natural.shape(), &[2, 2]);
    assert_eq!(briggs.shape(), natural.shape());
    assert!(natural.iter().zip(&briggs).all(|(n, b)| b <= n));
    assert!(
        natural.iter().zip(&briggs).any(|(n, b)| *b > 0.0 && b < n),
        "a populated facet's Briggs sum must be lower than its natural sum"
    );
}

#[test]
fn mtmfs_three_terms_publish_spectral_curvature_on_alpha_support() {
    let observation = Observation::synthesise_band(CHANNELS, &[("point", POINT)]);
    let (_, products) = observation.image(
        "mtmfs-beta",
        json!({
            "weighting": "natural",
            "deconvolver": "mtmfs",
            "nterms": 3,
            "niter": 20,
            "pbcor": true,
        }),
    );
    let beta = products.get(".beta");
    let alpha = products.get(".alpha");
    let mask = beta.mask().expect("spectral curvature validity mask");
    assert_eq!(mask, alpha.mask().expect("spectral index validity mask"));
    assert_eq!(beta.restoring_beam(), alpha.restoring_beam());
    assert!(products.suffixes().contains(".image.tt2.pbcor"));
    assert!(!products.suffixes().contains(".beta.pbcor"));

    let taylor0 = &products.get(".image.tt0").pixels;
    let taylor2 = &products.get(".image.tt2").pixels;
    let mut nonzero = false;
    for ((((&value, &valid), &index), &image0), &image2) in beta
        .pixels
        .iter()
        .zip(&mask)
        .zip(&alpha.pixels)
        .zip(taylor0)
        .zip(taylor2)
    {
        if valid {
            let expected = f64::from(image2) / f64::from(image0)
                - 0.5 * f64::from(index) * (f64::from(index) - 1.0);
            assert!(
                (f64::from(value) - expected).abs() <= 2.0e-6 * expected.abs().max(1.0),
                "spectral curvature {value}, expected {expected}"
            );
            nonzero |= value.abs() > 1.0e-3;
        } else {
            assert_eq!(value, 0.0);
        }
    }
    assert!(nonzero);
    assert!(mask.iter().any(|valid| !valid));
}

/// `‖a − b‖ / ‖b‖` of product `a` of one run and product `b` of another.
fn nrms(actual: &Products, a: &str, expected: &Products, b: &str) -> f64 {
    let (a, b) = (actual.get(a).values(), expected.get(b).values());
    assert_eq!(a.shape(), b.shape());
    let error: f64 = a
        .iter()
        .zip(&b)
        .map(|(&a, &b)| f64::from(a - b).powi(2))
        .sum();
    let power: f64 = b.iter().map(|&b| f64::from(b).powi(2)).sum();
    (error / power).sqrt()
}

/// CASA's `mtmfs` with `nterms=1` (`test_onefield_mtmfs_nterms1`) is a
/// Taylor family of one term: `.tt0` products and no spectral index
/// (`calculateAlphaBeta` needs two terms). On the point scale alone its
/// minor cycle is Högbom's: one term's Hessian is the PSF's unit peak, so
/// each step takes the residual's peak and subtracts the gain-scaled PSF
/// there, within the cleaner's patch (`findBeamPatch`, 80 pixels), which
/// covers an 80-pixel image. Its major cycle grids what a constant basis
/// grids. So its PSF, sums of weights, PB, model, residual and restored
/// image are Högbom's, and its iterations and major cycles too.
#[test]
fn one_taylor_term_is_hogbom_where_its_patch_covers_the_image() {
    const FLAT: Component = Component {
        offset_px: [9, -6],
        flux_jy: 5.0,
        fwhm_px: None,
        spectral_index: 0.0,
    };
    let observation = Observation::synthesise_setup(
        Setup {
            geometry: Geometry::square(80, CELL_ARCSEC),
            ..Setup::vla_q_band(CHANNELS)
        },
        &[("point", FLAT)],
    );
    let controls = |deconvolver: &str| {
        json!({
            "weighting": "natural",
            "deconvolver": deconvolver,
            "nterms": 1,
            "niter": 1000,
            "threshold": THRESHOLD,
            "write_pb": true,
            "pblimit": 0.2,
        })
    };
    let (taylor_run, taylor) = observation.image("one-term", controls("mtmfs"));
    let (hogbom_run, hogbom) = observation.image("hogbom", controls("hogbom"));
    observation.assert_product_contract(
        &taylor,
        &ProductContract {
            inventory: &[
                ".image.tt0",
                ".mask",
                ".model.tt0",
                ".pb.tt0",
                ".psf.tt0",
                ".residual.tt0",
                ".sumwt.tt0",
            ],
            spectral: SpectralAxis::BandCentre,
            natural: true,
            pblimit: 0.2,
            uncorrected_masks: true,
        },
    );
    eprintln!(
        "T1 one-term mtmfs: {} minor iterations, {} major cycles; Högbom {} and {}",
        taylor_run.actual_minor_iterations,
        taylor_run.major_cycles,
        hogbom_run.actual_minor_iterations,
        hogbom_run.major_cycles
    );
    // Both stop on the threshold, before the iteration budget where
    // Högbom's inclusive loop would take one component more.
    assert!(taylor_run.actual_minor_iterations > 0);
    assert!(hogbom_run.actual_minor_iterations < 1000);
    assert_eq!(
        (taylor_run.actual_minor_iterations, taylor_run.major_cycles),
        (hogbom_run.actual_minor_iterations, hogbom_run.major_cycles)
    );
    for (term, single) in [
        (".psf.tt0", ".psf"),
        (".sumwt.tt0", ".sumwt"),
        (".pb.tt0", ".pb"),
        (".model.tt0", ".model"),
        (".residual.tt0", ".residual"),
        (".image.tt0", ".image"),
    ] {
        let error = nrms(&taylor, term, &hogbom, single);
        assert!(error < 1e-5, "{term} against {single}: {error}");
    }
    assert_eq!(
        taylor.get(".mask").values(),
        hogbom.get(".mask").values(),
        "one CLEAN mask"
    );
    // And the flat spectrum's flux, to the threshold and the noise.
    let (peak_jy, peak_pixel, _) = peak(&taylor.get(".image.tt0").pixels);
    assert_eq!(peak_pixel, observation.geometry().pixel(FLAT));
    assert!(
        (f64::from(peak_jy) - FLAT.flux_jy).abs() < 0.01 * FLAT.flux_jy,
        "tt0 peak {peak_jy} Jy, S {} Jy",
        FLAT.flux_jy
    );
}

/// The `[x, y]` plane of Stokes plane `stokes` of `values`.
fn stokes_plane(values: &ndarray::ArrayD<f32>, stokes: usize) -> ndarray::ArrayD<f32> {
    values.index_axis(ndarray::Axis(2), stokes).to_owned()
}

fn abs_peak(values: &ndarray::ArrayD<f32>) -> f32 {
    values
        .iter()
        .fold(0.0_f32, |peak, value| peak.max(value.abs()))
}

/// The normalized RMS difference of plane `actual` from plane `expected`.
fn plane_nrms(actual: &ndarray::ArrayD<f32>, expected: &ndarray::ArrayD<f32>) -> f64 {
    let (error, power) =
        actual
            .iter()
            .zip(expected)
            .fold((0.0_f64, 0.0_f64), |(error, power), (a, b)| {
                let (a, b) = (f64::from(*a), f64::from(*b));
                (error + (a - b).powi(2), power + b * b)
            });
    (error / power).sqrt()
}

/// CASA's `mtmfs` cleans and restores each Stokes plane as a Taylor family
/// of its own (`SDAlgorithmMSMFS` loops over polarization planes;
/// `test_stokes_mtmfs_Q`, `test_stokes_weighting`). Of parallel-hand data,
/// `stokes='IQUV'` images Stokes I's family as an I-only run does, to
/// rounding, in every term; Q and U have no data, and V is a family of its
/// own. Every Stokes plane of a Taylor term has the first correlation's
/// sum of weights (`MultiTermFTNew` calls `ToStokesSumWt` without
/// coordinates), so Q and U have Stokes I's where a single term's have
/// none. Every plane is restored with its own PSF's beam (all Stokes I's
/// here, as CASA's test checks), and no spectral index is written, as for
/// anything but Stokes I alone (`calculateAlphaBeta` needs
/// `isOnlyStokesI`).
#[test]
fn full_stokes_taylor_families_image_each_stokes_plane_on_its_own() {
    let observation = Observation::synthesise_band(CHANNELS, &[("point", POINT)]);
    let controls = |stokes: &str| {
        json!({
            "weighting": "natural",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "niter": 1000,
            "threshold": THRESHOLD,
            "stokes": stokes,
        })
    };
    let (i_run, i_only) = observation.image("i", controls("I"));
    let (full_run, full) = observation.image("iquv", controls("IQUV"));
    assert!(i_only.suffixes().contains(".alpha"));
    let inventory = full.suffixes();
    assert!(
        !inventory.iter().any(|suffix| suffix.starts_with(".alpha")),
        "{inventory:?}"
    );
    for term in [".sumwt.tt0", ".sumwt.tt1", ".sumwt.tt2"] {
        let sumwt = full.get(term).channel_values();
        assert_eq!(sumwt.len(), 4, "{term}");
        assert_ne!(sumwt[0], 0.0, "{term}");
        assert_eq!(sumwt, [sumwt[0]; 4], "{term}");
        // An I-only run grids both hands on its one plane; the fixture
        // weighs RR and LL alike, so RR's sum is half of theirs.
        assert_eq!(
            2.0 * sumwt[0],
            i_only.get(term).channel_values()[0],
            "{term}"
        );
    }
    for suffix in [
        ".psf.tt0",
        ".psf.tt1",
        ".psf.tt2",
        ".residual.tt0",
        ".residual.tt1",
        ".model.tt0",
        ".model.tt1",
        ".image.tt0",
        ".image.tt1",
    ] {
        let values = full.get(suffix).values();
        let i = stokes_plane(&i_only.get(suffix).values(), 0);
        let (error, power) = stokes_plane(&values, 0).iter().zip(&i).fold(
            (0.0_f64, 0.0_f64),
            |(error, power), (a, b)| {
                let (a, b) = (f64::from(*a), f64::from(*b));
                (error + (a - b).powi(2), power + b * b)
            },
        );
        let nrms = (error / power).sqrt();
        assert!(nrms < 1e-6, "{suffix} Stokes I NRMS {nrms:e}");
        if !suffix.starts_with(".psf") {
            for stokes in [1, 2] {
                assert!(
                    stokes_plane(&values, stokes)
                        .iter()
                        .all(|value| *value == 0.0),
                    "{suffix} Stokes plane {stokes} is empty"
                );
            }
        }
    }
    // Stokes V's family holds the two hands' noise alone, below the
    // threshold: it is formed (its residual is not zero) and cleans nothing.
    assert_eq!(
        full_run.actual_minor_iterations,
        i_run.actual_minor_iterations
    );
    for suffix in [".model.tt0", ".model.tt1"] {
        assert!(
            stokes_plane(&full.get(suffix).values(), 3)
                .iter()
                .all(|value| *value == 0.0),
            "{suffix} Stokes V"
        );
    }
    let v_peak = abs_peak(&stokes_plane(&full.get(".residual.tt0").values(), 3));
    assert!(
        v_peak > 0.0 && v_peak < 0.005,
        "Stokes V residual peak {v_peak}"
    );
    let beams = &full
        .get(".image.tt0")
        .image
        .image_info()
        .expect("image info")
        .beam_set;
    assert_eq!(beams.n_stokes(), 4);
    // Q and U fit the PSF CASA's conversion gives them, Stokes I's: the
    // same beam to rounding.
    let i_beam = i_only.get(".image.tt0").restoring_beam();
    let close = |a: f64, b: f64| (a - b).abs() <= 1e-9 * b.abs().max(1e-12);
    for stokes in 0..4 {
        let beam = beams.beam(0, stokes);
        assert!(
            close(beam.major, i_beam.major)
                && close(beam.minor, i_beam.minor)
                && close(beam.position_angle, i_beam.position_angle),
            "Stokes plane {stokes}'s beam {beam:?}, Stokes I's {i_beam:?}"
        );
    }
}

/// The joined, faceted Taylor product retains each moment separately for
/// every Stokes plane. CASA replicates the Stokes I PSF and the first
/// correlation's sum weights across IQUV.
#[test]
fn full_stokes_taylor_facets_publish_every_moment_on_every_stokes_plane() {
    let observation = Observation::synthesise_band(CHANNELS, &[("point", POINT)]);
    let (_, products) = observation.image(
        "iquv-taylor-facets",
        json!({
            "weighting": "natural", "niter": 0, "stokes": "IQUV",
            "deconvolver": "mtmfs", "nterms": 2, "facets": 2,
        }),
    );
    for term in [".sumwt.tt0", ".sumwt.tt1", ".sumwt.tt2"] {
        let sums = products.get(term).values();
        assert_eq!(sums.shape(), &[2, 2, 4, 1], "{term}");
        let first = stokes_plane(&sums, 0);
        assert!(first.iter().any(|sum| *sum != 0.0), "{term}");
        for stokes in 1..4 {
            assert_eq!(stokes_plane(&sums, stokes), first, "{term} plane {stokes}");
        }
    }
    for term in [".psf.tt0", ".psf.tt1", ".psf.tt2"] {
        let psf = products.get(term).values();
        let first = stokes_plane(&psf, 0);
        assert!(first.iter().any(|value| *value != 0.0), "{term}");
        for stokes in 1..4 {
            assert_eq!(stokes_plane(&psf, stokes), first, "{term} plane {stokes}");
        }
    }
}

/// A polarized Taylor family is imaged on its own Stokes plane. Linear
/// feeds observe the point 40 % circularly polarized, so Stokes V holds
/// 0.4 of Stokes I's flux and spectrum. `stokes='IV'` recovers it on V's
/// plane (index 1) of every term, with Stokes I's PSF the I-only run's and
/// its image the I-only run's to clean's resolution; `stokes='IQUV'` images
/// the same V family on index 3, with Q and U at the noise. A family written to another polarization's plane fails
/// both. With `restoringbeam='common'` the image records one beam for all
/// its planes, as `SDAlgorithmMSMFS::restore` sets one restoring beam.
#[test]
fn a_polarized_taylor_family_is_imaged_on_its_own_stokes_plane() {
    const V_FRACTION: f32 = 0.4;
    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(CHANNELS),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.0, 0.0, f64::from(V_FRACTION)],
        },
        &[("point", POINT)],
    );
    let controls = |stokes: &str, beam: &str| {
        json!({
            "weighting": "natural",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "niter": 1000,
            "threshold": THRESHOLD,
            "stokes": stokes,
            "restoringbeam": beam,
        })
    };
    let (i_run, i_only) = observation.image("i", controls("I", ""));
    let (iv_run, iv) = observation.image("iv", controls("IV", ""));
    let (_, full) = observation.image("iquv", controls("IQUV", "common"));
    // V's family is cleaned too, in the same major cycles. The families
    // share each cycle's iteration control, so Stokes I's agrees with an
    // I-only run's to clean's resolution, not to rounding.
    assert!(iv_run.actual_minor_iterations > i_run.actual_minor_iterations);
    assert_eq!(iv_run.major_cycles, i_run.major_cycles);
    // `stokes="I"` accumulates on the 4-worker Hermitian half-plane (`c2r`),
    // while linear-feed `stokes="IV"` uses the 4-worker full-plane (`c2c`);
    // their Stokes I PSFs match to float rounding (~5.7e-14 max abs on tt0).
    for suffix in [".psf.tt0", ".psf.tt1", ".psf.tt2"] {
        let iv_psf = stokes_plane(&iv.get(suffix).values(), 0);
        let i_psf = stokes_plane(&i_only.get(suffix).values(), 0);
        let nrms = plane_nrms(&iv_psf, &i_psf);
        let max_abs = iv_psf
            .iter()
            .zip(i_psf.iter())
            .fold(0.0_f64, |acc, (&a, &b)| acc.max(f64::from(a - b).abs()));
        assert!(nrms < 1e-6, "{suffix} Stokes I PSF NRMS {nrms:e}");
        assert!(max_abs < 1e-6, "{suffix} Stokes I PSF max_abs {max_abs:e}");
    }
    for suffix in [".image.tt0", ".model.tt0", ".model.tt1"] {
        let i = stokes_plane(&i_only.get(suffix).values(), 0);
        let error = plane_nrms(&stokes_plane(&iv.get(suffix).values(), 0), &i);
        assert!(error < 1e-3, "{suffix} Stokes I NRMS {error:e}");
    }
    let [x, y] = component_pixel(POINT);
    for (suffix, tolerance) in [(".image.tt0", 0.01), (".image.tt1", 0.03)] {
        let i = i_only.get(suffix).values()[&[x, y, 0, 0][..]];
        let v = iv.get(suffix).values()[&[x, y, 1, 0][..]];
        assert!(
            (v / i - V_FRACTION).abs() <= tolerance * V_FRACTION,
            "{suffix}: V {v}, I {i}"
        );
    }
    let values = full.get(".image.tt0").values();
    let v_peak = abs_peak(&stokes_plane(&values, 3));
    for stokes in [1, 2] {
        let peak = abs_peak(&stokes_plane(&values, stokes));
        assert!(
            peak < 0.01 * v_peak,
            "Stokes plane {stokes}: {peak}, V {v_peak}"
        );
    }
    // Q and U clean nothing, so V's family is the IV run's to rounding,
    // restored with the same beam under 'common'.
    for suffix in [
        ".model.tt0",
        ".model.tt1",
        ".residual.tt0",
        ".residual.tt1",
        ".image.tt0",
    ] {
        let error = plane_nrms(
            &stokes_plane(&full.get(suffix).values(), 3),
            &stokes_plane(&iv.get(suffix).values(), 1),
        );
        assert!(error < 1e-6, "{suffix} Stokes V NRMS {error:e}");
    }
    let beams = |products: &Products| {
        products
            .get(".image.tt0")
            .image
            .image_info()
            .expect("image info")
            .beam_set
    };
    assert_eq!(beams(&iv).n_stokes(), 2);
    assert!(beams(&iv).single_beam().is_none());
    assert!(beams(&full).single_beam().is_some());
}

/// W projection recovers the simulated circular polarization in both
/// Taylor terms of one IQUV reconstruction.
#[test]
fn w_projection_recovers_circular_polarization_in_both_taylor_terms() {
    const V_FRACTION: f32 = 0.4;
    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(CHANNELS),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.0, 0.0, f64::from(V_FRACTION)],
        },
        &[("point", POINT)],
    );
    let (summary, products) = observation.image(
        "w-polarized",
        json!({
            "gridder": "wproject",
            "wprojplanes": 16,
            "deconvolver": "mtmfs",
            "nterms": 2,
            "niter": 1000,
            "threshold": THRESHOLD,
            "stokes": "IQUV",
        }),
    );
    assert!(summary.actual_minor_iterations > 0);
    let [x, y] = component_pixel(POINT);
    for (suffix, tolerance) in [(".image.tt0", 0.01), (".image.tt1", 0.03)] {
        let values = products.get(suffix).values();
        let i = values[&[x, y, 0, 0][..]];
        let v = values[&[x, y, 3, 0][..]];
        assert!(
            (v / i - V_FRACTION).abs() <= tolerance * V_FRACTION,
            "{suffix}: V {v}, I {i}"
        );
    }
}

/// Empty cross-hands cannot erase the signed spectral moments of the
/// observed parallel hands. Requesting Q and U leaves the I and V images
/// unchanged, including the dirty first term used by the Taylor solve.
#[test]
fn mosaic_keeps_signed_taylor_moments_with_empty_cross_hands() {
    check_signed_taylor_moments("mosaic");
}

#[test]
fn w_projection_keeps_signed_taylor_moments_with_empty_cross_hands() {
    check_signed_taylor_moments("wproject");
}

fn check_signed_taylor_moments(gridder: &str) {
    let mut setup = super::mosaic::setup();
    setup.geometry = Geometry::square(128, 3.0);
    setup.spectral_windows[0].channel_count = 4;
    let observation = Observation::synthesise_setup(setup, &[("point", POINT)]);
    let controls = |stokes: &str| {
        json!({
            "gridder": gridder,
            "deconvolver": "mtmfs",
            "nterms": 2,
            "niter": 10,
            "reffreq": "55GHz",
            "phasecenter": "1",
            "stokes": stokes,
        })
    };
    let (iv_run, iv) = observation.image("signed-iv", controls("IV"));
    let (full_run, full) = observation.image("signed-iquv", controls("IQUV"));
    assert_eq!(
        iv_run.actual_minor_iterations,
        full_run.actual_minor_iterations
    );
    assert_eq!(iv_run.major_cycles, full_run.major_cycles);

    let sumwt = full.get(".sumwt.tt1").channel_values();
    assert!(sumwt[0] < 0.0);
    assert_eq!(sumwt, [sumwt[0]; 4]);
    let psf = full.get(".psf.tt1").values();
    let i_psf = stokes_plane(&psf, 0);
    assert!(abs_peak(&i_psf) > 0.0);
    for pol in 1..4 {
        assert_eq!(stokes_plane(&psf, pol), i_psf);
    }
    for suffix in [".psf.tt1", ".residual.tt1", ".image.tt0", ".image.tt1"] {
        let full = full.get(suffix).values();
        let iv = iv.get(suffix).values();
        for (full_pol, iv_pol) in [(0, 0), (3, 1)] {
            let expected = stokes_plane(&iv, iv_pol);
            let actual = stokes_plane(&full, full_pol);
            if abs_peak(&expected) == 0.0 {
                assert_eq!(actual, expected, "{suffix} plane {full_pol}");
            } else {
                let error = plane_nrms(&actual, &expected);
                assert!(error < 1e-6, "{suffix} plane {full_pol} NRMS {error:e}");
            }
        }
        if !suffix.starts_with(".psf") {
            for pol in [1, 2] {
                assert_eq!(abs_peak(&stokes_plane(&full, pol)), 0.0);
            }
        }
    }
}

/// An entirely flagged first hand removes every channel under the ordinary
/// Stokes flag rule, even when the other three hands have useful data.
#[test]
fn taylor_imaging_explains_the_fully_flagged_first_correlation() {
    use casa_core::{ArrayValue, Value};
    use casa_ms::MeasurementSet;

    let observation = Observation::synthesise_polarized(
        Setup::vla_q_band(4),
        PolarizationSetup {
            basis: PolarizationBasis::Linear,
            correlation_count: 4,
            source_stokes_fractional_quv: [0.2, 0.3, 0.4],
        },
        &[("point", POINT)],
    );
    let controls = json!({"deconvolver": "mtmfs", "nterms": 2, "stokes": "IQUV"});
    let (_, images) = observation.image("all-hands", controls.clone());
    assert!(abs_peak(&stokes_plane(&images.get(".image.tt0").values(), 0)) > 0.0);

    let change_flags = |correlation: Option<usize>| {
        let mut ms = MeasurementSet::open(observation.measurement_set()).unwrap();
        for row in 0..ms.row_count() {
            let ArrayValue::Bool(mut flags) = ms.flag_column().get(row).unwrap().clone() else {
                panic!("boolean FLAG");
            };
            flags.fill(correlation.is_none());
            if let Some(correlation) = correlation {
                flags
                    .index_axis_mut(ndarray::Axis(0), correlation)
                    .fill(true);
            }
            ms.main_table_mut()
                .cell_accessor_mut(row, "FLAG")
                .unwrap()
                .set(Value::Array(ArrayValue::Bool(flags)))
                .unwrap();
        }
        ms.save().unwrap();
    };
    change_flags(Some(0));
    let error = observation
        .try_image("first-flagged", controls.clone())
        .err()
        .expect("ordinary Stokes imaging must refuse");
    assert!(
        error.contains("first selected correlation XX is fully flagged"),
        "{error}"
    );
    assert!(!observation.scratch("first-flagged.psf.tt0").exists());

    for (name, correlation) in [("last-flagged", Some(3)), ("all-flagged", None)] {
        change_flags(correlation);
        let other = observation
            .try_image(name, controls.clone())
            .err()
            .expect("the joint flag rule rejects every channel");
        assert!(
            other.contains("the major-cycle pass placed no sample"),
            "{other}"
        );
        assert!(!other.contains("first selected correlation"), "{other}");
    }
}

fn assert_mosaic_mtmfs_pbcor_products(
    observation: &Observation,
    products: &Products,
    nterms: usize,
    niter: usize,
    pblimit: f64,
) {
    let mut inventory = vec![
        ".alpha",
        ".alpha.error",
        ".pb.tt0",
        ".pb.tt1",
        ".psf.tt0",
        ".psf.tt1",
        ".psf.tt2",
        ".sumwt.tt0",
        ".sumwt.tt1",
        ".sumwt.tt2",
        ".weight.tt0",
        ".weight.tt1",
        ".weight.tt2",
    ];
    if niter > 0 {
        inventory.push(".mask");
    }
    if nterms > 2 {
        inventory.extend([
            ".beta",
            ".pb.tt2",
            ".psf.tt3",
            ".psf.tt4",
            ".sumwt.tt3",
            ".sumwt.tt4",
            ".weight.tt3",
            ".weight.tt4",
        ]);
    }
    let term_names: Vec<String> = (0..nterms)
        .flat_map(|term| {
            [
                format!(".image.tt{term}"),
                format!(".image.tt{term}.pbcor"),
                format!(".model.tt{term}"),
                format!(".residual.tt{term}"),
            ]
        })
        .collect();
    inventory.extend(term_names.iter().map(String::as_str));

    observation.assert_product_contract(
        products,
        &ProductContract {
            inventory: &inventory,
            spectral: SpectralAxis::BandCentre,
            natural: true,
            pblimit: pblimit.abs() as f32,
            uncorrected_masks: pblimit >= 0.0,
        },
    );
    assert!(!products.suffixes().contains(".alpha.pbcor"));
    assert!(!products.suffixes().contains(".beta.pbcor"));
    for term in 0..nterms {
        let restored = products.get(&format!(".image.tt{term}"));
        let corrected = products.get(&format!(".image.tt{term}.pbcor"));
        assert_eq!(corrected.restoring_beam(), restored.restoring_beam());
        if term > 0 {
            let aux_pb = products.get(&format!(".pb.tt{term}"));
            assert!(aux_pb.values().iter().all(|value| *value == 0.0));
            assert!(aux_pb.mask().is_none());
        }
    }
}

/// #819: CASA 6.7.6.14 `SIImageStoreMultiTerm::pbcor` (CAS-13814) divides
/// every restored Taylor coefficient image by `.pb.tt0` for all telescopes,
/// touches zero-filled auxiliary `.pb.tt1..`, writes neither `.alpha.pbcor`
/// nor `.beta.pbcor`, and logs a warning for standard/mosaic MFS MT-MFS.
#[test]
fn mosaic_mtmfs_pbcor_matches_casa_products_for_alma_and_evla() {
    let mut alma = super::mosaic::setup();
    alma.spectral_windows[0].channel_count = 4;
    alma.spectral_windows[0].channel_width_hz = 4.0e9;
    let alma_obs = Observation::synthesise_setup(
        alma,
        &[
            (
                "centre",
                Component {
                    offset_px: [0, 0],
                    flux_jy: 5.0,
                    fwhm_px: None,
                    spectral_index: -1.0,
                },
            ),
            (
                "east",
                Component {
                    offset_px: [-80, 0],
                    flux_jy: 2.5,
                    fwhm_px: None,
                    spectral_index: -0.5,
                },
            ),
        ],
    );

    let warnings = Arc::new(MemorySink::new(CasaPriority::Warn));
    let subscriber = tracing_subscriber::registry().with(CasaLogLayer::filtered(warnings.clone()));
    let (run, alma2) = tracing::subscriber::with_default(subscriber, || {
        alma_obs.image(
            "alma-mtmfs-pbcor-2",
            json!({
                "weighting": "natural",
                "gridder": "mosaic",
                "deconvolver": "mtmfs",
                "nterms": 2,
                "normtype": "flatnoise",
                "pblimit": 0.2,
                "niter": 20,
                "pbcor": true,
                "field": "0,1,2",
                "phasecenter": "1",
            }),
        )
    });
    assert_eq!(run.actual_minor_iterations, 20);
    let logged = warnings.records().expect("captured warnings");
    assert!(
        logged.iter().any(|record| {
            record
                .message
                .contains("divides each restored Taylor coefficient image by the pb.tt0 image")
                && record
                    .message
                    .contains("does not correct for PB spectral index")
        }),
        "expected CAS-13814 pbcor warning, got {logged:?}"
    );
    assert_mosaic_mtmfs_pbcor_products(&alma_obs, &alma2, 2, 20, 0.2);

    let (_, alma_flatsky) = alma_obs.image(
        "alma-mtmfs-pbcor-flatsky",
        json!({
            "weighting": "natural",
            "gridder": "mosaic",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "normtype": "flatsky",
            "pblimit": -0.2,
            "niter": 0,
            "pbcor": true,
            "field": "0,1,2",
            "phasecenter": "1",
        }),
    );
    assert_mosaic_mtmfs_pbcor_products(&alma_obs, &alma_flatsky, 2, 0, -0.2);

    let (_, alma3) = alma_obs.image(
        "alma-mtmfs-pbcor-3",
        json!({
            "weighting": "natural",
            "gridder": "mosaic",
            "deconvolver": "mtmfs",
            "nterms": 3,
            "normtype": "flatnoise",
            "pblimit": 0.2,
            "niter": 10,
            "pbcor": true,
            "field": "0,1,2",
            "phasecenter": "1",
        }),
    );
    assert_mosaic_mtmfs_pbcor_products(&alma_obs, &alma3, 3, 10, 0.2);

    let mut evla = super::mosaic_evla::evla_setup();
    evla.spectral_windows[0].channel_count = 4;
    evla.spectral_windows[0].channel_width_hz = 0.3e9;
    let evla_obs = Observation::synthesise_setup(
        evla,
        &[
            (
                "centre",
                Component {
                    offset_px: [0, 0],
                    flux_jy: 5.0,
                    fwhm_px: None,
                    spectral_index: -1.0,
                },
            ),
            (
                "east",
                Component {
                    offset_px: [-75, 0],
                    flux_jy: 2.5,
                    fwhm_px: None,
                    spectral_index: -0.5,
                },
            ),
        ],
    );
    let (_, evla2) = evla_obs.image(
        "evla-mtmfs-pbcor-2",
        json!({
            "weighting": "natural",
            "gridder": "mosaic",
            "deconvolver": "mtmfs",
            "nterms": 2,
            "normtype": "flatnoise",
            "pblimit": 0.2,
            "niter": 10,
            "pbcor": true,
            "field": "0,1,2",
            "phasecenter": "1",
        }),
    );
    assert_mosaic_mtmfs_pbcor_products(&evla_obs, &evla2, 2, 10, 0.2);
}
