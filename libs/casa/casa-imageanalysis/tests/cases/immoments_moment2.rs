// SPDX-License-Identifier: LGPL-3.0-or-later
//! Translation invariance and edge-case regressions for immoments moment 2 (#3387).

use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, LinearCoordinate, Projection, ProjectionType,
    SpectralCoordinate,
};
use casa_core::ArrayD;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_imageanalysis::analysis::{
    ImageMomentOptions, ImmomentsRequest, MomentAxis, immoments, make_image_moments,
};
use casa_images::PagedImage;
use ndarray::{IxDyn, ShapeBuilder};
use std::path::Path;

const C_KM_S: f64 = 299_792.458;
const REST_HZ: f64 = 1.0e9;

fn radio_freq_hz(velocity_km_s: f64) -> f64 {
    REST_HZ * (1.0 - velocity_km_s / C_KM_S)
}

fn velocity_km_s(freq_hz: f64) -> f64 {
    C_KM_S * (1.0 - freq_hz / REST_HZ)
}

fn spectral_coords(offset_km_s: f64, dv_km_s: f64) -> CoordinateSystem {
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-1.0e-5, 1.0e-5],
        [0.0, 0.0],
    ));
    let f0 = radio_freq_hz(offset_km_s);
    let df = -REST_HZ * (dv_km_s / C_KM_S);
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        f0,
        df,
        0.0,
        REST_HZ,
    ));
    coords
}

fn tabular_spectral_coords(velocities_km_s: &[f64]) -> CoordinateSystem {
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-1.0e-5, 1.0e-5],
        [0.0, 0.0],
    ));
    let freqs: Vec<f64> = velocities_km_s.iter().copied().map(radio_freq_hz).collect();
    let pixels: Vec<f64> = (0..freqs.len()).map(|i| i as f64).collect();
    coords.add_coordinate(
        SpectralCoordinate::from_tabular(
            FrequencyRef::LSRK,
            pixels,
            freqs.clone(),
            freqs[0],
            freqs.get(1).map_or(0.0, |f1| f1 - freqs[0]),
            0.0,
            REST_HZ,
        )
        .unwrap(),
    );
    coords
}

fn write_cube_f32(
    path: &Path,
    coords: CoordinateSystem,
    shape: [usize; 3],
    values: Vec<f32>,
    mask: Option<Vec<bool>>,
) -> Vec<f64> {
    let mut image = PagedImage::<f32>::create(shape.to_vec(), coords, path).unwrap();
    let data = ArrayD::from_shape_vec(IxDyn(&shape).f(), values).unwrap();
    image.put_slice(&data, &[0, 0, 0]).unwrap();
    if let Some(mask) = mask {
        let mask_arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), mask).unwrap();
        image.put_mask("mask0", &mask_arr).unwrap();
        image.set_default_mask("mask0").unwrap();
    }
    image.set_units("Jy/beam").unwrap();
    let vels = (0..shape[2])
        .map(|k| {
            let world = image.coordinates().to_world(&[0.0, 0.0, k as f64]).unwrap();
            velocity_km_s(world[2])
        })
        .collect();
    image.save().unwrap();
    vels
}

fn centered_weighted_std(values: &[f64], positions: &[f64]) -> Option<f64> {
    let sum: f64 = values.iter().sum();
    if sum == 0.0 {
        return None;
    }
    let mean: f64 = values
        .iter()
        .zip(positions)
        .map(|(v, x)| v * x)
        .sum::<f64>()
        / sum;
    let var = (values
        .iter()
        .zip(positions)
        .map(|(v, x)| {
            let d = x - mean;
            v * d * d
        })
        .sum::<f64>()
        / sum)
        .abs();
    (var > 0.0).then(|| var.sqrt())
}

fn read_single(path: &Path) -> (f32, bool, String) {
    let img = PagedImage::<f32>::open(path).unwrap();
    let data = img.get_slice(&[0, 0, 0], &[1, 1, 1]).unwrap();
    let mask = img.get_mask().unwrap().unwrap();
    (data[[0, 0, 0]], mask[[0, 0, 0]], img.units().to_owned())
}

fn run_moment2_case(
    dir: &Path,
    label: &str,
    coords: CoordinateSystem,
    values: Vec<f32>,
    mask: Option<Vec<bool>>,
    includepix: Option<[f64; 2]>,
    excludepix: Option<[f64; 2]>,
) -> (f32, bool, Vec<f64>) {
    let src = dir.join(format!("{label}.im"));
    let n = values.len();
    let vels = write_cube_f32(&src, coords, [1, 1, n], values, mask);
    let out = dir.join(format!("{label}.m2"));
    immoments(&ImmomentsRequest {
        imagename: src,
        outfile: out.clone(),
        moments: vec![2],
        axis: Some(MomentAxis::Name("spectral".into())),
        includepix,
        excludepix,
        ..ImmomentsRequest::default()
    })
    .unwrap();
    let (val, valid, unit) = read_single(&out);
    assert_eq!(unit, "km/s", "{label}");
    (val, valid, vels)
}

#[test]
fn moment2_is_translation_invariant_across_velocity_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let offsets = [0.0, 10_000.0, 11_621.0];
    let dv = 0.2;

    for offset in offsets {
        let src = dir.path().join(format!("cube_{offset}.im"));
        let vels = write_cube_f32(
            &src,
            spectral_coords(offset, dv),
            [1, 1, 2],
            vec![1.0, 1.0],
            None,
        );
        assert!(
            (vels[0] - offset).abs() < 1e-8 && (vels[1] - (offset + dv)).abs() < 1e-8,
            "unexpected channel velocities at offset {offset}: {vels:?}"
        );
        let expected_std = centered_weighted_std(&[1.0, 1.0], &vels).unwrap();
        assert!((expected_std - 0.1).abs() < 1e-9);

        let out = dir.path().join(format!("mom_{offset}"));
        let summary = immoments(&ImmomentsRequest {
            imagename: src.clone(),
            outfile: out,
            moments: vec![0, 1, 2],
            axis: Some(MomentAxis::Name("spectral".into())),
            ..ImmomentsRequest::default()
        })
        .unwrap();
        assert_eq!(summary.products.len(), 3);

        let (m0, m0_ok, m0_unit) =
            read_single(&dir.path().join(format!("mom_{offset}.integrated")));
        let (m1, m1_ok, m1_unit) =
            read_single(&dir.path().join(format!("mom_{offset}.weighted_coord")));
        let (m2, m2_ok, m2_unit) = read_single(
            &dir.path()
                .join(format!("mom_{offset}.weighted_dispersion_coord")),
        );

        assert!(m0_ok && m1_ok && m2_ok);
        assert_eq!(m0_unit, "Jy/beam.km/s");
        assert_eq!(m1_unit, "km/s");
        assert_eq!(m2_unit, "km/s");
        assert!((m0 - 0.4).abs() < 1e-5, "offset={offset}: m0={m0}");
        assert!(
            (f64::from(m1) - (offset + 0.1)).abs() < 1e-3,
            "offset={offset}: m1={m1}"
        );
        assert!(
            (f64::from(m2) - 0.1).abs() < 1e-6,
            "offset={offset}: expected 0.1 km/s, got {m2} km/s"
        );

        let opened = PagedImage::<f32>::open(&src).unwrap();
        let coords = opened.coordinates().to_record();
        let tool = make_image_moments(
            &opened,
            coords,
            None,
            ImageMomentOptions {
                moments: &[0, 1, 2],
                axis: -1,
                region: None,
                mask: None,
                stretch: false,
                drop: false,
                methods: &[],
                smoothing: (&[-1], &[], &[0.0]),
                inclusion: &[-1.0],
                exclusion: &[-1.0],
                peak_snr: 3.0,
                noise: 0.0,
                doppler: DopplerRef::RADIO,
                destinations: &[],
            },
        )
        .unwrap();
        let tm2 = tool.moments[2].get_slice(&[0, 0, 0], &[1, 1, 1]).unwrap()[[0, 0, 0]];
        let tm2_ok = tool.moments[2].get_mask().unwrap().unwrap()[[0, 0, 0]];
        assert!(tm2_ok);
        assert!(
            (f64::from(tm2) - 0.1).abs() < 1e-6,
            "tool offset={offset}: expected 0.1 km/s, got {tm2} km/s"
        );
        println!("MOM2 offset={offset}: m0={m0} m1={m1} m2={m2} tool_m2={tm2}");
    }
}

#[test]
fn moment2_handles_signed_weights_masks_and_axes() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();

    // Negative-only weights at 10,000 km/s.
    let (v, ok, _) = run_moment2_case(
        d,
        "neg_only",
        spectral_coords(10_000.0, 0.2),
        vec![-1.0, -1.0],
        None,
        None,
        None,
    );
    assert!(
        ok && (f64::from(v) - 0.1).abs() < 1e-6,
        "neg_only: {v} {ok}"
    );

    // Mixed-sign weights with positive variance.
    let (v, ok, vels) = run_moment2_case(
        d,
        "mixed_posvar",
        spectral_coords(10_000.0, 1.0),
        vec![2.0, -1.0, 1.0],
        None,
        None,
        None,
    );
    let exp = centered_weighted_std(&[2.0, -1.0, 1.0], &vels).unwrap();
    assert!(
        ok && (f64::from(v) - exp).abs() < 1e-5,
        "mixed_posvar: {v} vs {exp}"
    );

    // Mixed-sign weights with negative variance preserve CASA's abs(variance) rule.
    let (v, ok, vels) = run_moment2_case(
        d,
        "mixed_negvar",
        spectral_coords(10_000.0, 0.2),
        vec![1.0, -0.5],
        None,
        None,
        None,
    );
    let exp = centered_weighted_std(&[1.0, -0.5], &vels).unwrap();
    assert!(
        ok && (f64::from(v) - exp).abs() < 1e-6,
        "mixed_negvar: {v} vs {exp}"
    );

    // Zero-sum and all-zero weights remain masked.
    for (label, vals) in [("zero_sum", vec![1.0, -1.0]), ("all_zero", vec![0.0, 0.0])] {
        let (v, ok, _) = run_moment2_case(
            d,
            label,
            spectral_coords(10_000.0, 0.2),
            vals,
            None,
            None,
            None,
        );
        assert!(!ok && v == 0.0, "{label}: {v} {ok}");
    }

    // Single valid sample and all-flagged profile remain masked (no spurious rounding width).
    let (v, ok, _) = run_moment2_case(
        d,
        "single_valid",
        spectral_coords(10_000.0, 0.2),
        vec![1.0, 1.0],
        Some(vec![true, false]),
        None,
        None,
    );
    assert!(!ok && v == 0.0, "single_valid: {v} {ok}");

    let (v, ok, _) = run_moment2_case(
        d,
        "all_flagged",
        spectral_coords(10_000.0, 0.2),
        vec![1.0, 1.0],
        Some(vec![false, false]),
        None,
        None,
    );
    assert!(!ok && v == 0.0, "all_flagged: {v} {ok}");

    // Reversed spectral axis at 11,621 km/s.
    let (v, ok, _) = run_moment2_case(
        d,
        "reversed_11621",
        spectral_coords(11_621.0, -0.2),
        vec![1.0, 1.0],
        None,
        None,
        None,
    );
    assert!(
        ok && (f64::from(v) - 0.1).abs() < 1e-6,
        "reversed: {v} {ok}"
    );

    // Even (4) and odd (5) channel counts at 11,621 km/s.
    for (label, vals) in [
        ("even_4", vec![1.0, 3.0, 2.0, 4.0]),
        ("odd_5", vec![0.5, 2.0, 5.0, 1.5, 0.25]),
    ] {
        let (v, ok, vels) = run_moment2_case(
            d,
            label,
            spectral_coords(11_621.0, 0.2),
            vals.clone(),
            None,
            None,
            None,
        );
        let vals_f64: Vec<f64> = vals.into_iter().map(f64::from).collect();
        let exp = centered_weighted_std(&vals_f64, &vels).unwrap();
        assert!(
            ok && (f64::from(v) - exp).abs() < 1e-5,
            "{label}: {v} vs {exp}"
        );
    }
}

#[test]
fn moment2_handles_outliers_clips_nonfinite_and_precision() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();

    // Identical coordinates via zero-increment spectral axis remain masked.
    let (v, ok, _) = run_moment2_case(
        d,
        "identical_coords",
        spectral_coords(11_621.0, 0.0),
        vec![1.0, 2.0],
        None,
        None,
        None,
    );
    assert!(!ok && v == 0.0, "identical_coords: {v} {ok}");

    // Zero-weight distant outlier does not shift origin away from active samples.
    let (v, ok, _) = run_moment2_case(
        d,
        "zero_weight_outlier",
        tabular_spectral_coords(&[1.0e14, 10_000.2, 10_000.0]),
        vec![0.0, 1.0, 1.0],
        None,
        None,
        None,
    );
    assert!(
        ok && (f64::from(v) - 0.1).abs() < 1e-6,
        "zero_weight_outlier: {v} {ok}"
    );

    let (v, ok, vels) = run_moment2_case(
        d,
        "tiny_noise_far",
        tabular_spectral_coords(&[0.0, 10_000.0, 10_000.2]),
        vec![1.0e-6, 1.0, 1.0],
        None,
        None,
        None,
    );
    let exp = centered_weighted_std(&[f64::from(1.0e-6_f32), 1.0, 1.0], &vels).unwrap();
    assert!(
        ok && (f64::from(v) - exp).abs() < 1e-5,
        "tiny_noise_far: {v} vs {exp}"
    );

    // includepix and excludepix keep only the two equal high-offset samples.
    let (v, ok, _) = run_moment2_case(
        d,
        "includepix",
        spectral_coords(10_000.0, 0.2),
        vec![0.1, 2.0, 2.0],
        None,
        Some([1.0, 3.0]),
        None,
    );
    assert!(
        ok && (f64::from(v) - 0.1).abs() < 1e-6,
        "includepix: {v} {ok}"
    );

    let (v, ok, _) = run_moment2_case(
        d,
        "excludepix",
        spectral_coords(10_000.0, 0.2),
        vec![2.0, 0.5, 2.0],
        None,
        None,
        Some([0.0, 1.0]),
    );
    assert!(
        ok && (f64::from(v) - 0.2).abs() < 1e-6,
        "excludepix: {v} {ok}"
    );

    // Nonfinite samples mask moment 2 cleanly.
    for (label, vals) in [
        ("nan_sample", vec![1.0, f32::NAN, 1.0]),
        ("inf_sample", vec![1.0, f32::INFINITY, 1.0]),
    ] {
        let (v, ok, _) = run_moment2_case(
            d,
            label,
            spectral_coords(10_000.0, 0.2),
            vals,
            None,
            None,
            None,
        );
        assert!(!ok, "{label}: expected masked, got {v}");
    }

    // Float64 image path.
    let f64_src = d.join("f64_11621.im");
    let f64_out = d.join("f64_11621.m2");
    let mut img64 =
        PagedImage::<f64>::create(vec![1, 1, 2], spectral_coords(11_621.0, 0.2), &f64_src).unwrap();
    img64
        .put_slice(
            &ArrayD::from_shape_vec(IxDyn(&[1, 1, 2]).f(), vec![1.0_f64, 1.0_f64]).unwrap(),
            &[0, 0, 0],
        )
        .unwrap();
    img64.save().unwrap();
    immoments(&ImmomentsRequest {
        imagename: f64_src,
        outfile: f64_out.clone(),
        moments: vec![2],
        axis: Some(MomentAxis::Name("spectral".into())),
        ..ImmomentsRequest::default()
    })
    .unwrap();
    let (v, ok, _) = read_single(&f64_out);
    assert!(ok && (f64::from(v) - 0.1).abs() < 1e-6, "f64: {v} {ok}");

    // Sub-f32 variance whose square root is a normal f32 stays unmasked and exact.
    let mut lin_coords = CoordinateSystem::new();
    lin_coords.add_coordinate(
        LinearCoordinate::new(1, vec!["X".into()], vec!["u".into()])
            .with_reference_value(vec![0.0])
            .with_increment(vec![1.0e-25])
            .with_reference_pixel(vec![0.0]),
    );
    let lin_src = d.join("sub_f32_var.im");
    let lin_out = d.join("sub_f32_var.m2");
    let mut lin_img = PagedImage::<f32>::create(vec![2], lin_coords, &lin_src).unwrap();
    lin_img
        .put_slice(
            &ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![1.0_f32, 1.0_f32]).unwrap(),
            &[0],
        )
        .unwrap();
    lin_img.save().unwrap();
    immoments(&ImmomentsRequest {
        imagename: lin_src,
        outfile: lin_out.clone(),
        moments: vec![2],
        axis: Some(MomentAxis::Index(0)),
        ..ImmomentsRequest::default()
    })
    .unwrap();
    let (v, ok, _) = read_single_1d(&lin_out);
    assert!(
        ok && (v - 0.5e-25_f32).abs() < 1e-30,
        "sub_f32_var: {v:e} {ok}"
    );
}

fn read_single_1d(path: &Path) -> (f32, bool, String) {
    let img = PagedImage::<f32>::open(path).unwrap();
    let data = img.get_slice(&[0], &[1]).unwrap();
    let mask = img.get_mask().unwrap().unwrap();
    (data[[0]], mask[[0]], img.units().to_owned())
}
