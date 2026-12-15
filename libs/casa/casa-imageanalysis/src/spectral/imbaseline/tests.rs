// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for native `imbaseline`.

use super::*;
use casa_coordinates::{
    CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    StokesCoordinate, StokesType,
};
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use ndarray::{IxDyn, ShapeBuilder};

fn make_test_cube(path: &Path, shape: [usize; 4], fill: impl Fn(usize, usize, usize) -> f32) {
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-1e-4, 1e-4],
        [shape[0] as f64 / 2.0, shape[1] as f64 / 2.0],
    ));
    coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.42e9,
        1e6,
        0.0,
        1.42e9,
    ));
    let mut img = PagedImage::<f32>::create(shape.to_vec(), coords, path).unwrap();
    let data = ArrayD::from_shape_fn(IxDyn(&shape).f(), |idx| fill(idx[0], idx[1], idx[3]));
    img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
    img.set_units("K").unwrap();
    img.save().unwrap();
}

#[test]
fn imbaseline_recovers_polynomial_and_continuum_cube() {
    let dir = tempfile::tempdir().unwrap();
    let pid = std::process::id();
    let input = dir.path().join(format!("cube_{pid}.im"));
    let linefile = dir.path().join("cube_bs.im");
    let csv = dir.path().join("bl.csv");
    make_test_cube(&input, [4, 4, 1, 24], |_x, _y, c| {
        let noise = (((c * 7 + 3) % 5) as f32 - 2.0) * 0.04;
        let baseline = 2.0 + 0.0005 * c as f32 + noise;
        let line = if (10..=12).contains(&c) { 10.0 } else { 0.0 };
        baseline + line
    });
    let outcome = imbaseline(&ImbaselineRequest {
        imagename: input.clone(),
        linefile: linefile.clone(),
        output_cont: true,
        bloutput: csv.to_string_lossy().into_owned(),
        maskmode: "auto".into(),
        minwidth: 2,
        avg_limit: 4,
        thresh: 4.0,
        blfunc: "poly".into(),
        order: 1,
        dirkernel: "gaussian".into(),
        major: "20arcsec".into(),
        minor: "10arcsec".into(),
        pa: "0deg".into(),
        spkernel: "boxcar".into(),
        kwidth: 3,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(outcome.spectra, 16);
    assert_eq!(outcome.fitted, 16);
    assert!(csv.exists());
    let line_img = PagedImage::<f32>::open(&linefile).unwrap();
    let line_data = line_img.get().unwrap();
    for c in 2..9 {
        assert!(line_data[[1, 1, 0, c]].abs() < 0.12);
    }
    assert!((line_data[[1, 1, 0, 11]] - 10.0).abs() < 0.15);
    let cont_path = outcome.contfile.expect("contfile created");
    assert!(cont_path.exists());
    let _ = std::fs::remove_dir_all(cont_path);
}

#[test]
fn imbaseline_supports_cspline_sinusoid_and_variable() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("var.im");
    make_test_cube(&input, [2, 2, 1, 20], |x, y, c| {
        1.5 + 0.05 * c as f32 + 0.1 * (x + y) as f32
    });
    for func in ["chebyshev", "cspline"] {
        let out = dir.path().join(format!("{func}.im"));
        let res = imbaseline(&ImbaselineRequest {
            imagename: input.clone(),
            linefile: out.clone(),
            blfunc: func.into(),
            order: 1,
            npiece: 2,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(res.fitted, 4);
        let data = PagedImage::<f32>::open(&out).unwrap().get().unwrap();
        assert!(data.iter().all(|v| v.abs() < 1e-3));
    }

    let sin_in = dir.path().join("sin_in.im");
    make_test_cube(&sin_in, [2, 2, 1, 20], |_x, _y, c| {
        let phase = 2.0 * std::f32::consts::PI * (c as f32) / 19.0;
        1.5 + 0.4 * phase.cos()
    });
    let sin_out = dir.path().join("sinusoid.im");
    let sin_res = imbaseline(&ImbaselineRequest {
        imagename: sin_in,
        linefile: sin_out.clone(),
        blfunc: "sinusoid".into(),
        applyfft: false,
        addwn: vec![0, 1],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(sin_res.fitted, 4);
    let sin_data = PagedImage::<f32>::open(&sin_out).unwrap().get().unwrap();
    assert!(sin_data.iter().all(|v| v.abs() < 1e-3));

    let blparam = dir.path().join("blparam.txt");
    std::fs::write(
        &blparam,
        "0,0,,0,3.0,false,,,,,poly,1,\n1,0,0~19,0,3.0,false,,,,,chebyshev,1,\n2,0,,0,3.0,true,5.0,1,1,4,poly,1,\n",
    )
    .unwrap();
    let var_out = dir.path().join("var_out.im");
    let res = imbaseline(&ImbaselineRequest {
        imagename: input,
        linefile: var_out.clone(),
        blfunc: "variable".into(),
        blparam: blparam.to_string_lossy().into_owned(),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(res.fitted, 3);
    let data = PagedImage::<f32>::open(&var_out).unwrap().get().unwrap();
    assert!(data[[0, 0, 0, 5]].abs() < 1e-5);
    assert!(data[[0, 1, 0, 5]].abs() < 1e-5);
    assert!(data[[1, 0, 0, 5]].abs() < 1e-5);
}

#[test]
fn imbaseline_caches_applyfft_sinusoid_and_gaussian_spectral_smoothing() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("fft_sin.im");
    let linefile = dir.path().join("fft_sin_bs.im");
    let csv = dir.path().join("fft_sin.csv");
    make_test_cube(&input, [4, 4, 1, 160], |_x, _y, c| {
        let phase = 2.0 * std::f32::consts::PI * 3.0 * (c as f32) / 159.0;
        let baseline = 2.0 + 1.5 * phase.cos();
        let line = if (78..=82).contains(&c) { 12.0 } else { 0.0 };
        baseline + line
    });
    let outcome = imbaseline(&ImbaselineRequest {
        imagename: input,
        linefile: linefile.clone(),
        output_cont: true,
        bloutput: csv.to_string_lossy().into_owned(),
        maskmode: "list".into(),
        chans: "0~70;90~159".into(),
        blfunc: "sinusoid".into(),
        applyfft: true,
        fftthresh: "top2".into(),
        addwn: vec![0],
        spkernel: "gaussian".into(),
        kwidth: 3,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(outcome.fitted, 16);
    let csv_txt = std::fs::read_to_string(&csv).unwrap();
    assert!(csv_txt.contains("sinusoid,0;3,"), "{csv_txt}");
    let out = PagedImage::<f32>::open(&linefile).unwrap().get().unwrap();
    for c in 10..65 {
        assert!(
            out[[1, 1, 0, c]].abs() < 0.05,
            "chan {c}: {}",
            out[[1, 1, 0, c]]
        );
    }
    assert!((out[[1, 1, 0, 80]] - 12.0).abs() < 2.0);
    if let Some(cont) = outcome.contfile {
        let _ = std::fs::remove_dir_all(cont);
    }
}
