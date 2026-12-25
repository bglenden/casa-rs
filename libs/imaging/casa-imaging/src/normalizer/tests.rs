// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for modular synthesis normalization across multi-term, faceted,
//! cube/multi-polarization, and 4D/5D density stores, including failure
//! atomicity, cleanup, and memory-bound verification.

use super::*;
use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, LinearCoordinate, Projection, ProjectionType,
    SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{ArrayD, ArrayValue, RecordValue, ScalarValue, Value};
use casa_images::PagedImage;
use ndarray::IxDyn;
use std::path::Path;
use tempfile::TempDir;

fn coords_4d(stokes: Vec<StokesType>) -> CoordinateSystem {
    let mut cs = CoordinateSystem::new();
    cs.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [
            -10.0_f64.to_radians() / 3600.0,
            10.0_f64.to_radians() / 3600.0,
        ],
        [8.0, 8.0],
    ));
    cs.add_coordinate(StokesCoordinate::new(stokes));
    cs.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.415e9,
        1.0e6,
        0.0,
        1.415e9,
    ));
    cs
}

fn coords_5d() -> CoordinateSystem {
    let mut cs = coords_4d(vec![StokesType::I]);
    cs.add_coordinate(LinearCoordinate::new(
        1,
        vec!["FIELD_ORDER".to_string()],
        vec![String::new()],
    ));
    cs
}

fn write_image(path: &Path, data: &ArrayD<f32>, cs: &CoordinateSystem, misc: Option<RecordValue>) {
    let mut img = PagedImage::<f32>::create(data.shape().to_vec(), cs.clone(), path).unwrap();
    if let Some(info) = misc {
        img.set_misc_info(info).unwrap();
    }
    img.put_slice(data, &vec![0; data.ndim()]).unwrap();
    img.save().unwrap();
}

fn read_pixels(path: &Path) -> ArrayD<f32> {
    PagedImage::<f32>::open(path).unwrap().get().unwrap()
}

fn gaussian_psf_plane(
    nx: usize,
    ny: usize,
    cx: f32,
    cy: f32,
    sigma2: f32,
    amp: f32,
) -> ArrayD<f32> {
    ArrayD::from_shape_fn(IxDyn(&[nx, ny, 1, 1]), |idx| {
        let dx = idx[0] as f32 - cx;
        let dy = idx[1] as f32 - cy;
        amp * (-(dx * dx + dy * dy) / sigma2).exp()
    })
}

fn sumwt_misc(weighted: bool) -> RecordValue {
    let mut rec = RecordValue::default();
    rec.upsert("useweightimage", Value::Scalar(ScalarValue::Bool(weighted)));
    rec
}

fn f32_vec(vals: &[f32]) -> Value {
    Value::Array(ArrayValue::Float32(
        ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).unwrap(),
    ))
}

#[test]
fn multiterm_gather_normalize_and_zero_weight_guard() {
    let dir = TempDir::new().unwrap();
    let cs = coords_4d(vec![StokesType::I]);
    let nx = 16;
    let psf0 = gaussian_psf_plane(nx, nx, 8.0, 8.0, 5.0, 4.0);

    // Build two unequal partitions (1:2) without creating full images beforehand.
    let mut parts = Vec::new();
    for (idx, factor) in [(0usize, 1.0_f32), (1usize, 2.0_f32)] {
        let p = dir.path().join(format!("part{idx}"));
        for (t, scale) in [(0, 1.0_f32), (1, 0.5), (2, 0.25)] {
            write_image(
                &dir.path().join(format!("part{idx}.psf.tt{t}")),
                &psf0.mapv(|v| v * scale * factor),
                &cs,
                None,
            );
            write_image(
                &dir.path().join(format!("part{idx}.sumwt.tt{t}")),
                &ArrayD::from_elem(IxDyn(&[1, 1, 1, 1]), 2.0 * (t as f32 + 1.0) * factor),
                &cs,
                Some(sumwt_misc(true)),
            );
            let mut wt = ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 4.0 * factor);
            for y in 0..nx {
                wt[[0, y, 0, 0]] = 0.0;
                wt[[1, y, 0, 0]] = 0.25 * factor; // pb=0.25, pb^2=0.0625
                wt[[2, y, 0, 0]] = 0.96 * factor; // pb=0.49 > 0.25, pb^2=0.24 < 0.25
                wt[[3, y, 0, 0]] = 1.44 * factor; // pb=0.6, pb^2=0.36 > 0.25
            }
            write_image(
                &dir.path().join(format!("part{idx}.weight.tt{t}")),
                &wt.mapv(|v| v * (t as f32 + 1.0)),
                &cs,
                None,
            );
        }
        for t in 0..2 {
            write_image(
                &dir.path().join(format!("part{idx}.residual.tt{t}")),
                &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), (8.0 + 4.0 * t as f32) * factor),
                &cs,
                None,
            );
            write_image(
                &dir.path().join(format!("part{idx}.model.tt{t}")),
                &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 0.0),
                &cs,
                None,
            );
        }
        parts.push(p);
    }

    let full = dir.path().join("full");
    let store = Store {
        prefix: full.clone(),
        parts: parts.clone(),
        kind: StoreKind::MultiTerm { terms: 2 },
        facets: 1,
        single_dish: false,
    };
    let params = Parameters {
        limit: 0.25,
        cutoff: 0.35,
        mode: ProductNormalization::FlatSky,
    };

    // Full images are created atomically from parts on first gather.
    store.gather(Gather::Psf).unwrap();
    store.gather(Gather::Residual).unwrap();
    store.normalize(params, Operation::Weight).unwrap();
    store.normalize(params, Operation::Psf).unwrap();
    store.normalize(params, Operation::Beam).unwrap();
    store.normalize(params, Operation::Residual(false)).unwrap();

    // Verify weight.tt0 normalized by sumwt.tt0 (= 6.0), weight.tt1 untouched (CASA parity).
    let w0 = read_pixels(&dir.path().join("full.weight.tt0"));
    let w1 = read_pixels(&dir.path().join("full.weight.tt1"));
    assert!((w0[[5, 5, 0, 0]] - 2.0).abs() < 1e-6);
    assert!((w1[[5, 5, 0, 0]] - 24.0).abs() < 1e-6);

    // PSF terms normalized by psf.tt0 peak; beam attached to psf.tt0 only.
    for (t, expected_max) in [(0, 1.0_f32), (1, 0.5), (2, 0.25)] {
        let p = PagedImage::<f32>::open(dir.path().join(format!("full.psf.tt{t}"))).unwrap();
        let max_val = p.get().unwrap().iter().copied().fold(0.0_f32, f32::max);
        assert!((max_val - expected_max).abs() < 1e-6);
        assert_eq!(p.stored_restoring_beam().unwrap().is_some(), t == 0);
    }

    // Multi-term flat-sky cutoff uses |pblimit| * pbmax^2 (pb > sqrt(0.25) = 0.5).
    let res0 = read_pixels(&dir.path().join("full.residual.tt0"));
    assert_eq!(res0[[0, 0, 0, 0]], 0.0);
    assert_eq!(res0[[1, 0, 0, 0]], 0.0);
    assert_eq!(res0[[2, 0, 0, 0]], 0.0); // pb = 0.5, weight/pbmax^2 = 0.25 == pblimit -> 0
    assert!(res0[[3, 0, 0, 0]] > 0.0); // pb = 0.6, weight/pbmax^2 = 0.36 > 0.25

    // Scatter multi-term model to partitions.
    for t in 0..2 {
        write_image(
            &dir.path().join(format!("full.model.tt{t}")),
            &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 2.0 + t as f32),
            &cs,
            None,
        );
    }
    store.scatter(false).unwrap();
    for idx in 0..2 {
        for t in 0..2 {
            let m = read_pixels(&dir.path().join(format!("part{idx}.model.tt{t}")));
            assert_eq!(m[[4, 4, 0, 0]], 2.0 + t as f32);
        }
    }

    // Zero-weight multi-term model conversion must not produce NaN (guards CASA bug).
    let mut w0_img =
        crate::synthesis_store::open_path(&dir.path().join("full.weight.tt0"), true).unwrap();
    w0_img
        .put_slice(&ArrayD::zeros(IxDyn(&[nx, nx, 1, 1])), &[0; 4])
        .unwrap();
    w0_img.save().unwrap();
    drop(w0_img);

    let fn_params = Parameters {
        mode: ProductNormalization::FlatNoise,
        ..params
    };
    store.normalize(fn_params, Operation::Divide).unwrap();
    store.normalize(fn_params, Operation::Multiply).unwrap();
    for t in 0..2 {
        let m = read_pixels(&dir.path().join(format!("full.model.tt{t}")));
        assert!(m.iter().all(|v| v.is_finite()));
        assert_eq!(m[[4, 4, 0, 0]], 2.0 + t as f32);
    }
}

#[test]
fn faceted_normalization_centers_psf_and_scales_per_facet() {
    let dir = TempDir::new().unwrap();
    let cs = coords_4d(vec![StokesType::I]);
    let nx = 16;
    let mut psf = ArrayD::<f32>::zeros(IxDyn(&[nx, nx, 1, 1]));
    let f0 = gaussian_psf_plane(8, 8, 4.0, 4.0, 3.0, 4.0);
    for x in 0..8 {
        for y in 0..8 {
            psf[[x, y, 0, 0]] = f0[[x, y, 0, 0]];
        }
    }
    psf[[12, 12, 0, 0]] = 99.0; // outside facet 0; must be zeroed
    write_image(&dir.path().join("fc.psf"), &psf, &cs, None);

    let sw = ArrayD::from_shape_vec(IxDyn(&[2, 2, 1, 1]), vec![2.0, 4.0, 8.0, 16.0]).unwrap();
    write_image(
        &dir.path().join("fc.sumwt"),
        &sw,
        &cs,
        Some(sumwt_misc(true)),
    );

    let mut wt = ArrayD::<f32>::ones(IxDyn(&[nx, nx, 1, 1]));
    for x in 0..nx {
        for y in 0..nx {
            wt[[x, y, 0, 0]] = match (x >= 8, y >= 8) {
                (false, false) => 4.0,
                (true, false) => 16.0,
                (false, true) => 1.0,
                (true, true) => 9.0,
            };
        }
    }
    wt[[0, 0, 0, 0]] = 0.0;
    write_image(&dir.path().join("fc.weight"), &wt, &cs, None);
    write_image(
        &dir.path().join("fc.residual"),
        &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 32.0),
        &cs,
        None,
    );
    write_image(
        &dir.path().join("fc.model"),
        &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 4.0),
        &cs,
        None,
    );
    write_image(
        &dir.path().join("fc.pb"),
        &ArrayD::from_elem(IxDyn(&[nx, nx, 1, 1]), 1.0),
        &cs,
        None,
    );

    let store = Store {
        prefix: dir.path().join("fc"),
        parts: Vec::new(),
        kind: StoreKind::Single,
        facets: 2,
        single_dish: false,
    };
    let params = Parameters {
        limit: 0.25,
        cutoff: 0.35,
        mode: ProductNormalization::FlatNoise,
    };
    store.normalize(params, Operation::Weight).unwrap();
    store.normalize(params, Operation::Psf).unwrap();
    store.normalize(params, Operation::Beam).unwrap();
    store.normalize(params, Operation::Residual(false)).unwrap();
    store.normalize(params, Operation::Divide).unwrap();

    // Weight divided globally by sumwt[0,0] = 2.0.
    let w = read_pixels(&dir.path().join("fc.weight"));
    assert_eq!(
        [
            w[[4, 4, 0, 0]],
            w[[12, 4, 0, 0]],
            w[[4, 12, 0, 0]],
            w[[12, 12, 0, 0]]
        ],
        [2.0, 8.0, 0.5, 4.5]
    );
    // PSF peak moved from (4,4) to center (8,8), corners zeroed.
    let p = read_pixels(&dir.path().join("fc.psf"));
    assert!((p[[8, 8, 0, 0]] - 1.0).abs() < 1e-6);
    assert_eq!(p[[0, 0, 0, 0]], 0.0);
    assert_eq!(p[[12, 12, 0, 0]], 0.0);
    // Global PB normalization across facets.
    let pb = read_pixels(&dir.path().join("fc.pb"));
    assert!((pb[[4, 4, 0, 0]] - 0.5).abs() < 1e-6);
    assert!((pb[[12, 4, 0, 0]] - 1.0).abs() < 1e-6);
    assert_eq!(pb[[4, 12, 0, 0]], 0.0); // sqrt(0.5/8) = 0.25 <= 0.25
    assert!((pb[[12, 12, 0, 0]] - 0.75).abs() < 1e-6);
    // Per-facet sumwt and per-facet pbmax on residual.
    let res = read_pixels(&dir.path().join("fc.residual"));
    assert!((res[[4, 4, 0, 0]] - 8.0).abs() < 1e-5);
    assert!((res[[12, 4, 0, 0]] - 0.5).abs() < 1e-5);
    assert!((res[[4, 12, 0, 0]] - 16.0).abs() < 1e-5);
    assert!((res[[12, 12, 0, 0]] - (4.0 / 9.0)).abs() < 1e-5);
    // Per-facet model divide zeroes pixel (0,0) where weight==0.
    let model = read_pixels(&dir.path().join("fc.model"));
    assert_eq!(model[[0, 0, 0, 0]], 0.0);
    assert!((model[[4, 4, 0, 0]] - 4.0).abs() < 1e-5);
}

#[test]
fn cube_multipol_beamset_masks_and_zero_channel_handling() {
    let dir = TempDir::new().unwrap();
    let cs = coords_4d(vec![StokesType::I, StokesType::Q]);
    let (nx, npol, nchan) = (16, 2, 3);
    let mut psf = ArrayD::<f32>::zeros(IxDyn(&[nx, nx, npol, nchan]));
    for (pol, chan, sig, amp) in [
        (0, 0, 5.0, 4.0),
        (1, 0, 3.0, 2.0),
        (0, 2, 8.0, 6.0),
        (1, 2, 6.0, 8.0),
    ] {
        let plane = gaussian_psf_plane(nx, nx, 8.0, 8.0, sig, amp);
        for x in 0..nx {
            for y in 0..nx {
                psf[[x, y, pol, chan]] = plane[[x, y, 0, 0]];
            }
        }
    }
    write_image(&dir.path().join("cb.psf"), &psf, &cs, None);

    let mut sw = ArrayD::<f32>::zeros(IxDyn(&[1, 1, npol, nchan]));
    sw[[0, 0, 0, 0]] = 4.0;
    sw[[0, 0, 1, 0]] = 2.0;
    sw[[0, 0, 0, 2]] = 8.0;
    sw[[0, 0, 1, 2]] = 16.0;
    write_image(
        &dir.path().join("cb.sumwt"),
        &sw,
        &cs,
        Some(sumwt_misc(true)),
    );

    let mut wt = ArrayD::<f32>::ones(IxDyn(&[nx, nx, npol, nchan]));
    for x in 0..nx {
        for y in 0..nx {
            for pol in 0..npol {
                wt[[x, y, pol, 1]] = 0.0; // zero-coverage channel 1
            }
        }
    }
    for y in 0..nx {
        for pol in 0..npol {
            for chan in 0..nchan {
                wt[[0, y, pol, chan]] = 0.0;
            }
        }
    }
    write_image(&dir.path().join("cb.weight"), &wt, &cs, None);
    write_image(
        &dir.path().join("cb.residual"),
        &ArrayD::from_elem(IxDyn(&[nx, nx, npol, nchan]), 16.0),
        &cs,
        None,
    );
    write_image(
        &dir.path().join("cb.pb"),
        &ArrayD::from_elem(IxDyn(&[nx, nx, npol, nchan]), 1.0),
        &cs,
        None,
    );

    let store = Store::single(dir.path().join("cb"));
    let params = Parameters {
        limit: 0.25,
        cutoff: 0.35,
        mode: ProductNormalization::FlatNoise,
    };
    store.normalize(params, Operation::Weight).unwrap();
    store.normalize(params, Operation::Psf).unwrap();
    store.normalize(params, Operation::Beam).unwrap();
    store.normalize(params, Operation::Residual(false)).unwrap();

    let psf_img = PagedImage::<f32>::open(dir.path().join("cb.psf")).unwrap();
    let beams = psf_img.image_info().unwrap().beam_set;
    assert_eq!(beams.shape(), (3, 2));
    // Blank channel 1 took max-area beam (channel 2, pol 0).
    assert_eq!(beams.beam(1, 0), beams.beam(2, 0));
    assert_eq!(beams.beam(1, 1), beams.beam(2, 0));

    let res_img = PagedImage::<f32>::open(dir.path().join("cb.residual")).unwrap();
    let res = res_img.get().unwrap();
    assert!((res[[5, 5, 0, 0]] - 16.0).abs() < 1e-4);
    assert_eq!(res[[5, 5, 0, 1]], 0.0);
    assert!((res[[5, 5, 1, 2]] - 16.0).abs() < 1e-4);
    let mask = res_img.get_mask().unwrap().expect("copied mask0");
    assert!(!mask[[0, 0, 0, 0]]);
    assert!(mask[[5, 5, 0, 0]]);
    // Channel 1 preserved initial PB=1.0 (> 0.25) when weight==0 (CASA behavior).
    assert!(mask[[0, 0, 0, 1]]);
}

#[test]
fn five_dim_tapered_and_per_channel_density_gather_scatter_and_cleanup() {
    let dir = TempDir::new().unwrap();
    let cs5 = coords_5d();
    let mut rec0 = RecordValue::default();
    rec0.upsert("d2", f32_vec(&[1.0, 1.0]));
    rec0.upsert("f2", f32_vec(&[2.0, 5.0]));
    rec0.upsert("key0", Value::Scalar(ScalarValue::String("0_0".into())));
    rec0.upsert("val0", Value::Scalar(ScalarValue::Int32(0)));
    rec0.upsert("multimapsize", Value::Scalar(ScalarValue::UInt32(1)));
    rec0.upsert("numfield", Value::Scalar(ScalarValue::Int32(2)));
    rec0.upsert("dofilter", Value::Scalar(ScalarValue::Bool(true)));
    rec0.upsert("rbmaj", Value::Scalar(ScalarValue::Float64(1.25)));
    rec0.upsert("rbmin", Value::Scalar(ScalarValue::Float64(0.75)));
    rec0.upsert("cospa", Value::Scalar(ScalarValue::Float64(0.8)));
    rec0.upsert("sinpa", Value::Scalar(ScalarValue::Float64(0.6)));

    let mut rec1 = rec0.clone();
    rec1.upsert("f2", f32_vec(&[6.0, 9.0]));
    rec1.upsert("key0", Value::Scalar(ScalarValue::String("0_1".into())));
    rec1.upsert("val0", Value::Scalar(ScalarValue::Int32(1)));

    let mut p0 = ArrayD::<f32>::zeros(IxDyn(&[8, 8, 1, 1, 2]));
    let mut p1 = ArrayD::<f32>::zeros(IxDyn(&[8, 8, 1, 1, 2]));
    for x in 0..8 {
        for y in 0..8 {
            p0[[x, y, 0, 0, 0]] = 3.0;
            p0[[x, y, 0, 0, 1]] = 2.0;
            p1[[x, y, 0, 0, 0]] = 1.0;
            p1[[x, y, 0, 0, 1]] = 0.0;
        }
    }
    write_image(&dir.path().join("p0.gridwt"), &p0, &cs5, Some(rec0));
    write_image(&dir.path().join("p1.gridwt"), &p1, &cs5, Some(rec1));

    // Full .gridwt does not exist yet: gather creates it atomically without requiring .psf.
    let store = Store {
        prefix: dir.path().join("full"),
        parts: vec![dir.path().join("p0"), dir.path().join("p1")],
        kind: StoreKind::Single,
        facets: 1,
        single_dish: false,
    };
    store.gather(Gather::Density).unwrap();
    let full_img = PagedImage::<f32>::open(dir.path().join("full.gridwt")).unwrap();
    let arr = full_img.get().unwrap();
    assert_eq!(arr.shape(), &[8, 8, 1, 1, 2]);
    assert_eq!(arr[[0, 0, 0, 0, 0]], 4.0);
    assert_eq!(arr[[0, 0, 0, 0, 1]], 2.0);
    let info = full_img.misc_info();
    let Some(Value::Array(ArrayValue::Float32(f2))) = info.get("f2") else {
        panic!("missing f2");
    };
    assert!((f2[[0]] - 1.5).abs() < 1e-6); // (2*9 + 6*1) / 16
    assert!((f2[[1]] - 5.0).abs() < 1e-6); // (5*4 + 9*0) / 4
    assert_eq!(
        info.get("multimapsize"),
        Some(&Value::Scalar(ScalarValue::UInt32(2)))
    );
    assert_eq!(
        info.get("dofilter"),
        Some(&Value::Scalar(ScalarValue::Bool(true)))
    );
    drop(full_img);

    let returned = store.scatter(true).unwrap();
    assert!(returned.ends_with("full.gridwt"));
    assert_eq!(
        read_pixels(&dir.path().join("p1.gridwt"))[[0, 0, 0, 0, 0]],
        4.0
    );
    assert_eq!(
        read_pixels(&dir.path().join("p1.gridwt"))[[0, 0, 0, 0, 1]],
        2.0
    );

    // Invalid NaN in p1 while full does not exist must clean up .normalizer-* staging dirs.
    let fail_dir = TempDir::new().unwrap();
    p1[[3, 3, 0, 0, 1]] = f32::NAN;
    write_image(&fail_dir.path().join("p0.gridwt"), &p0, &cs5, None);
    write_image(&fail_dir.path().join("p1.gridwt"), &p1, &cs5, None);
    let fail_store = Store {
        prefix: fail_dir.path().join("full"),
        parts: vec![fail_dir.path().join("p0"), fail_dir.path().join("p1")],
        kind: StoreKind::Single,
        facets: 1,
        single_dish: false,
    };
    assert!(fail_store.gather(Gather::Density).is_err());
    assert!(!fail_dir.path().join("full.gridwt").exists());
    let leftovers: Vec<_> = std::fs::read_dir(fail_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(".normalizer-"))
        .collect();
    assert!(leftovers.is_empty(), "leftover staging dirs: {leftovers:?}");
}

#[test]
fn per_channel_density_recomputes_each_channel_independently() {
    let dir = TempDir::new().unwrap();
    let cs4 = coords_4d(vec![StokesType::I]);
    let mut rec0 = RecordValue::default();
    rec0.upsert("d2", f32_vec(&[1.0, 1.0, 0.5]));
    rec0.upsert("f2", f32_vec(&[2.0, 4.0, 0.25]));
    rec0.upsert("key0", Value::Scalar(ScalarValue::String("0_0".into())));
    rec0.upsert("val0", Value::Scalar(ScalarValue::Int32(0)));
    rec0.upsert("multimapsize", Value::Scalar(ScalarValue::UInt32(1)));

    let mut rec1 = rec0.clone();
    rec1.upsert("f2", f32_vec(&[6.0, 8.0, 0.25]));

    let mut p0 = ArrayD::<f32>::zeros(IxDyn(&[4, 4, 1, 3]));
    let mut p1 = ArrayD::<f32>::zeros(IxDyn(&[4, 4, 1, 3]));
    for x in 0..4 {
        for y in 0..4 {
            p0[[x, y, 0, 0]] = 3.0;
            p1[[x, y, 0, 0]] = 1.0;
            // chan 1 zero coverage in both parts -> f2[1] == 0.0
            // chan 2 briggsabs (d2 = 0.5 != 1) -> f2[2] stays 0.25
            p0[[x, y, 0, 2]] = 2.0;
            p1[[x, y, 0, 2]] = 2.0;
        }
    }
    write_image(&dir.path().join("p0.gridwt"), &p0, &cs4, Some(rec0));
    write_image(&dir.path().join("p1.gridwt"), &p1, &cs4, Some(rec1));
    let store = Store {
        prefix: dir.path().join("full"),
        parts: vec![dir.path().join("p0"), dir.path().join("p1")],
        kind: StoreKind::Single,
        facets: 1,
        single_dish: false,
    };
    store.gather(Gather::Density).unwrap();
    let full = PagedImage::<f32>::open(dir.path().join("full.gridwt")).unwrap();
    let info = full.misc_info();
    let Some(Value::Array(ArrayValue::Float32(f2))) = info.get("f2") else {
        panic!("missing f2");
    };
    assert!((f2[[0]] - 1.5).abs() < 1e-6);
    assert_eq!(f2[[1]], 0.0);
    assert_eq!(f2[[2]], 0.25);
}

#[test]
fn non_divisible_facets_and_zero_terms_are_rejected_cleanly() {
    let dir = TempDir::new().unwrap();
    let cs = coords_4d(vec![StokesType::I]);
    write_image(
        &dir.path().join("bad.psf"),
        &ArrayD::ones(IxDyn(&[15, 15, 1, 1])),
        &cs,
        None,
    );
    let bad_facets = Store {
        prefix: dir.path().join("bad"),
        parts: Vec::new(),
        kind: StoreKind::Single,
        facets: 2,
        single_dish: false,
    };
    let params = Parameters {
        limit: 0.2,
        cutoff: 0.35,
        mode: ProductNormalization::FlatNoise,
    };
    assert!(bad_facets.normalize(params, Operation::Psf).is_err());

    let zero_terms = Store {
        prefix: dir.path().join("bad"),
        parts: Vec::new(),
        kind: StoreKind::MultiTerm { terms: 0 },
        facets: 1,
        single_dish: false,
    };
    assert!(zero_terms.normalize(params, Operation::Psf).is_err());
}

#[test]
fn density_accumulator_retained_bytes_stays_constant_across_grid_sizes() {
    use crate::synthesis_density::{DensityInfo, DensitySum};

    let mut rec = RecordValue::default();
    rec.upsert("d2", f32_vec(&[1.0; 4]));
    rec.upsert("f2", f32_vec(&[2.0; 4]));
    for i in 0..4 {
        rec.upsert(
            format!("key{i}"),
            Value::Scalar(ScalarValue::String(format!("0_{i}"))),
        );
        rec.upsert(format!("val{i}"), Value::Scalar(ScalarValue::Int32(i)));
    }
    rec.upsert("multimapsize", Value::Scalar(ScalarValue::UInt32(4)));
    let info = DensityInfo::parse(&rec, 1, 4).unwrap();

    let mut small = DensitySum::new(info.clone(), 1, 4).unwrap();
    let mut large = DensitySum::new(info.clone(), 1, 4).unwrap();
    let small_plane = ArrayD::from_elem(IxDyn(&[8, 8, 1, 1, 1]), 1.0_f32);
    let large_plane = ArrayD::from_elem(IxDyn(&[256, 256, 1, 1, 1]), 1.0_f32);
    for slot in 0..4 {
        small.add_plane(info.as_ref(), slot, &small_plane).unwrap();
        small.add_sum_plane(slot, &small_plane);
        large.add_plane(info.as_ref(), slot, &large_plane).unwrap();
        large.add_sum_plane(slot, &large_plane);
    }
    // 1024x more pixels per plane must not grow retained accumulator capacity.
    assert_eq!(small.retained_bytes(), large.retained_bytes());
    assert!(
        large.retained_bytes() <= 1024,
        "unexpected retained bytes: {}",
        large.retained_bytes()
    );
}
