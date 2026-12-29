// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration tests for `fix_scan` (`sdfixscan`) Pressed-out and Basket-Weaving modes.

use std::f64::consts::PI;
use std::path::{Path, PathBuf};

use casa_imageanalysis::tool::AttachedImage;
use casa_imageanalysis::tool::create::{PixelArrayInput, create_from_array};
use casa_imageanalysis::tool::masks::mask_handler_casa;
use casa_imageanalysis::tool::metadata::{brightness_unit, set_brightness_unit};
use casa_imageanalysis::tool::no_external_open;
use casa_imageanalysis::tool::ops_edit::put_region;
use casa_imageanalysis::tool::pixels::{ChunkData, read_chunk_casa};
use casa_imageanalysis::{
    ExportFitsRequest, ImstatOutcome, ImstatRequest, exportfits, imhead, imstat,
};
use casa_singledish::{FixScanMode, FixScanPressedOut, FixScanSize, SingleDishFixScan, fix_scan};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use tempfile::tempdir;

fn make_image(path: &Path, data: ArrayD<f32>, mask: Option<ArrayD<bool>>, unit: &str) -> PathBuf {
    let path_str = path.to_string_lossy().into_owned();
    let (attached, _) = create_from_array(
        &path_str,
        PixelArrayInput::Float(data),
        None,
        false,
        true,
        false,
        false,
        &no_external_open,
    )
    .expect("create test image");
    if !unit.is_empty() {
        set_brightness_unit(&attached, unit, false).expect("set brightness unit");
    }
    if let Some(m) = mask {
        put_region(&attached, None, Some(&m), None, false, false, false, None).expect("set mask");
    }
    path.to_path_buf()
}

fn read_all_f64(path: &Path) -> (Vec<usize>, Vec<f64>) {
    let attached = AttachedImage::open(path).unwrap();
    let ChunkData::Floats { shape, values } =
        read_chunk_casa(&attached, &[], &[], &[], &[], false, false).unwrap()
    else {
        panic!("expected float chunk");
    };
    (shape, values)
}

fn read_all_mask(path: &Path) -> Vec<bool> {
    let attached = AttachedImage::open(path).unwrap();
    let ChunkData::Bools { values, .. } =
        read_chunk_casa(&attached, &[], &[], &[], &[], false, true).unwrap()
    else {
        panic!("expected bool mask chunk");
    };
    values
}

fn gaussian_2d(nx: usize, ny: usize, cx: f64, cy: f64, sigma: f64, amp: f32) -> ArrayD<f32> {
    ArrayD::from_shape_fn(IxDyn(&[nx, ny]).f(), |idx| {
        let dx = idx[0] as f64 - cx;
        let dy = idx[1] as f64 - cy;
        amp * (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp() as f32
    })
}

#[test]
fn sdfixscan_validates_parameters_and_overwrite_safety() {
    let dir = tempdir().unwrap();
    let im1 = make_image(
        &dir.path().join("im1.im"),
        gaussian_2d(16, 16, 8.0, 8.0, 2.0, 1.0),
        None,
        "K",
    );
    let im2 = make_image(
        &dir.path().join("im2.im"),
        gaussian_2d(16, 16, 8.0, 8.0, 2.0, 1.0),
        None,
        "K",
    );
    let existing = make_image(
        &dir.path().join("existing.im"),
        gaussian_2d(16, 16, 8.0, 8.0, 2.0, 5.0),
        None,
        "K",
    );

    let default_pressed = FixScanMode::PressedOut(FixScanPressedOut {
        numpoly: 2,
        beamsize: FixScanSize::Numeric(10.0),
        smoothsize: FixScanSize::Numeric(2.0),
    });

    // Wrong input/direction counts for PressedOut
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1, &im2],
            mode: default_pressed.clone(),
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: default_pressed.clone(),
            direction: &[],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );
    // Inclined direction in PressedOut rejected
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: default_pressed.clone(),
            direction: &[45.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );
    // Zero beamsize with numeric smoothsize rejected; unitless smoothsize string rejected
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: FixScanMode::PressedOut(FixScanPressedOut {
                numpoly: 2,
                beamsize: FixScanSize::Numeric(0.0),
                smoothsize: FixScanSize::Numeric(2.0),
            }),
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: FixScanMode::PressedOut(FixScanPressedOut {
                numpoly: 2,
                beamsize: FixScanSize::Numeric(0.0),
                smoothsize: FixScanSize::Quantity("20".into()),
            }),
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );

    // BasketWeaving validation: <2 inputs, <2 directions, mismatched shapes
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: FixScanMode::BasketWeaving {
                maskwidth: vec![5.0],
            },
            direction: &[0.0, 90.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1, &im2],
            mode: FixScanMode::BasketWeaving {
                maskwidth: vec![5.0],
            },
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &dir.path().join("o.im"),
            overwrite: false,
        })
        .is_err()
    );

    // Overwrite=false and aliasing input rejected; existing image stays intact
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: default_pressed.clone(),
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &existing,
            overwrite: false,
        })
        .is_err()
    );
    assert!(
        fix_scan(&SingleDishFixScan {
            infiles: &[&im1],
            mode: default_pressed,
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &im1,
            overwrite: true,
        })
        .is_err()
    );
    let (_, ex_vals) = read_all_f64(&existing);
    assert!((ex_vals.iter().copied().fold(0.0_f64, f64::max) - 5.0).abs() < 1e-4);
}

#[test]
fn sdfixscan_pressed_out_recovers_2d_3d_4d_fits_and_thresholds() {
    let dir = tempdir().unwrap();
    let (nx, ny) = (64usize, 64usize);
    let source = gaussian_2d(nx, ny, 31.5, 31.5, 2.5, 2.0);
    // Add quadratic scan stripes along x (axis 0) depending on row y
    let mut striped = source.clone();
    for iy in 0..ny {
        let row_amp = 0.2 * (iy as f64 / ny as f64 - 0.5);
        for ix in 0..nx {
            let x = (ix as f64 - 31.5) / 32.0;
            striped[[ix, iy]] += (0.5 + row_amp * x + 0.3 * x * x) as f32;
        }
    }

    let in_2d = make_image(&dir.path().join("in2d.im"), striped.clone(), None, "K");
    let out_2d = dir.path().join("out2d.im");
    let report = fix_scan(&SingleDishFixScan {
        infiles: &[&in_2d],
        mode: FixScanMode::PressedOut(FixScanPressedOut {
            numpoly: 2,
            beamsize: FixScanSize::Numeric(0.0),
            smoothsize: FixScanSize::Quantity("20arcsec".into()),
        }),
        direction: &[0.0],
        tmax: 0.7,
        tmin: -0.7,
        outfile: &out_2d,
        overwrite: false,
    })
    .unwrap();
    assert_eq!(report.shape, vec![nx, ny]);
    let out_attached = AttachedImage::open(&out_2d).unwrap();
    assert_eq!(brightness_unit(&out_attached), "K");
    drop(out_attached);

    // Check thresholded peak survived near 2.0 and background stripes flattened
    let ImstatOutcome::Global(stats) = imstat(&ImstatRequest {
        imagename: out_2d.clone(),
        ..Default::default()
    })
    .unwrap() else {
        panic!("expected global stats");
    };
    assert_eq!(stats.npts as usize, nx * ny);
    assert!(
        (stats.max - 1.871_128).abs() < 1e-4,
        "unexpected max: {}",
        stats.max
    );
    assert!(
        (stats.min - (-0.033_132)).abs() < 1e-4,
        "unexpected min: {}",
        stats.min
    );
    assert!(
        (stats.rms - 0.134_254).abs() < 1e-4,
        "unexpected rms: {}",
        stats.rms
    );

    // Pure quadratic background without source recovers zero stripes to floating-point precision
    let mut pure_stripe = ArrayD::zeros(IxDyn(&[nx, ny]).f());
    for iy in 0..ny {
        let row_amp = 0.2 * (iy as f64 / ny as f64 - 0.5);
        for ix in 0..nx {
            let x = (ix as f64 - 31.5) / 32.0;
            pure_stripe[[ix, iy]] = (0.5 + row_amp * x + 0.3 * x * x) as f32;
        }
    }
    let in_pure = make_image(&dir.path().join("in_pure.im"), pure_stripe, None, "K");
    let out_pure = dir.path().join("out_pure.im");
    fix_scan(&SingleDishFixScan {
        infiles: &[&in_pure],
        mode: FixScanMode::PressedOut(FixScanPressedOut {
            numpoly: 2,
            beamsize: FixScanSize::Numeric(0.0),
            smoothsize: FixScanSize::Quantity("20arcsec".into()),
        }),
        direction: &[0.0],
        tmax: 0.0,
        tmin: 0.0,
        outfile: &out_pure,
        overwrite: false,
    })
    .unwrap();
    let (_, pure_vals) = read_all_f64(&out_pure);
    let max_resid = pure_vals.iter().map(|v| v.abs()).fold(0.0_f64, f64::max);
    assert!(
        max_resid < 1e-5,
        "quadratic stripe residual too large: {max_resid}"
    );

    // Verify vertical scan (direction=90.0) on 4D image and FITS input with overwrite=true
    let mut data_4d = ArrayD::zeros(IxDyn(&[nx, ny, 2, 2]).f());
    for ic in 0..2 {
        for is in 0..2 {
            for ix in 0..nx {
                for iy in 0..ny {
                    let y = (iy as f64 - 31.5) / 32.0;
                    let stripe = (0.3 + 0.3 * (ix as f64 / nx as f64) * y + 0.2 * y * y) as f32;
                    data_4d[[ix, iy, ic, is]] = source[[ix, iy]] * (ic + 1) as f32 + stripe;
                }
            }
        }
    }
    let in_4d = make_image(&dir.path().join("in4d.im"), data_4d, None, "Jy/beam");
    let in_fits = dir.path().join("in4d.fits");
    exportfits(&ExportFitsRequest {
        imagename: in_4d,
        fitsimage: in_fits.clone(),
        overwrite: true,
        ..Default::default()
    })
    .unwrap();

    // Pre-create out_2d overwrite test on 4D FITS input
    let out_4d = dir.path().join("out4d.im");
    let _ = make_image(&out_4d, ArrayD::zeros(IxDyn(&[4, 4]).f()), None, "K");
    let rep_4d = fix_scan(&SingleDishFixScan {
        infiles: &[&in_fits],
        mode: FixScanMode::PressedOut(FixScanPressedOut {
            numpoly: 2,
            beamsize: FixScanSize::Quantity("1arcmin".into()),
            smoothsize: FixScanSize::Numeric(2.0),
        }),
        direction: &[90.0],
        tmax: 0.9,
        tmin: -0.9,
        outfile: &out_4d,
        overwrite: true,
    })
    .unwrap();
    assert_eq!(rep_4d.shape, vec![nx, ny, 2, 2]);
    let ImstatOutcome::Global(stats_4d) = imstat(&ImstatRequest {
        imagename: out_4d,
        ..Default::default()
    })
    .unwrap() else {
        panic!("expected global stats");
    };
    assert!(
        (stats_4d.max - 3.788_717_5).abs() < 1e-4,
        "unexpected 4D max: {}",
        stats_4d.max
    );
    assert!(
        (stats_4d.min - (-0.051_055_5)).abs() < 1e-4,
        "unexpected 4D min: {}",
        stats_4d.min
    );
    assert!(
        (stats_4d.rms - 0.213_808_3).abs() < 1e-4,
        "unexpected 4D rms: {}",
        stats_4d.rms
    );
    assert!(
        (stats_4d.sum - 427.466_255).abs() < 1e-2,
        "unexpected 4D sum: {}",
        stats_4d.sum
    );

    // Disjoint per-row masks where no x is unmasked across all y (crashes CASA; succeeds cleanly here)
    let mut dis_data = ArrayD::from_elem(IxDyn(&[8, 8]).f(), 2.0_f32);
    let mut dis_mask = ArrayD::from_elem(IxDyn(&[8, 8]).f(), true);
    for iy in 0..8 {
        for ix in 0..8 {
            if (iy < 4 && ix < 4) || (iy >= 4 && ix >= 4) {
                dis_mask[[ix, iy]] = false;
                dis_data[[ix, iy]] = 999.0;
            }
        }
    }
    let in_dis = make_image(&dir.path().join("in_dis.im"), dis_data, Some(dis_mask), "K");
    let out_dis = dir.path().join("out_dis.im");
    fix_scan(&SingleDishFixScan {
        infiles: &[&in_dis],
        mode: FixScanMode::PressedOut(FixScanPressedOut {
            numpoly: 1,
            beamsize: FixScanSize::Numeric(10.0),
            smoothsize: FixScanSize::Numeric(2.0),
        }),
        direction: &[0.0],
        tmax: 0.0,
        tmin: 0.0,
        outfile: &out_dis,
        overwrite: false,
    })
    .unwrap();
    let ImstatOutcome::Global(stats_dis) = imstat(&ImstatRequest {
        imagename: out_dis,
        ..Default::default()
    })
    .unwrap() else {
        panic!("expected global stats");
    };
    assert_eq!(stats_dis.npts as usize, 32);
    assert!(stats_dis.max.abs() < 1e-5 && stats_dis.min.abs() < 1e-5);
}

#[test]
fn sdfixscan_basket_weaving_removes_orthogonal_and_inclined_stripes_and_merges_masks() {
    let dir = tempdir().unwrap();
    let (nx, ny) = (64usize, 64usize);
    let signal = gaussian_2d(nx, ny, 31.5, 31.5, 3.0, 2.0);

    // Image 0: scanned horizontally (0 deg) -> vertical column-constant-per-row error along x
    // Image 1: scanned vertically (90 deg) -> row-constant-per-column error along y
    let mut scan0 = signal.clone();
    let mut scan1 = signal.clone();
    for ix in 0..nx {
        for iy in 0..ny {
            let s0 = 0.4 * (2.0 * PI * 3.0 * iy as f64 / ny as f64).sin();
            let s1 = 0.4 * (2.0 * PI * 3.0 * ix as f64 / nx as f64).cos();
            scan0[[ix, iy]] += s0 as f32;
            scan1[[ix, iy]] += s1 as f32;
        }
    }

    // Mask pixel (0, 0) in BOTH inputs, and pixel (1, 0) ONLY in input 0.
    let mut m0 = ArrayD::from_elem(IxDyn(&[nx, ny]).f(), true);
    let mut m1 = ArrayD::from_elem(IxDyn(&[nx, ny]).f(), true);
    m0[[0, 0]] = false;
    m1[[0, 0]] = false;
    m0[[1, 0]] = false;

    let im0 = make_image(&dir.path().join("bw0.im"), scan0, Some(m0), "K");
    let im1 = make_image(&dir.path().join("bw1.im"), scan1, Some(m1), "K");
    let out_bw = dir.path().join("bw_out.im");

    let rep = fix_scan(&SingleDishFixScan {
        infiles: &[&im0, &im1],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![15.0],
        },
        direction: &[0.0, 90.0],
        tmax: 0.0,
        tmin: 0.0,
        outfile: &out_bw,
        overwrite: false,
    })
    .unwrap();
    assert_eq!(rep.shape, vec![nx, ny]);

    let hdr = imhead(&out_bw).unwrap();
    assert_eq!(hdr.default_mask.as_deref(), Some("basketweaving"));

    let out_mask = read_all_mask(&out_bw);
    // (0, 0) masked in both => false; (1, 0) valid in im1 => true
    assert!(!out_mask[0]);
    assert!(out_mask[1]);

    // Compare output RMS error against true signal (outside masked (0, 0))
    let (_, out_vals) = read_all_f64(&out_bw);
    let mut sq_err = 0.0_f64;
    let mut count = 0usize;
    for iy in 0..ny {
        for ix in 0..nx {
            let k = iy * nx + ix;
            if ix == 0 && iy == 0 {
                continue;
            }
            let diff = out_vals[k] - f64::from(signal[[ix, iy]]);
            sq_err += diff * diff;
            count += 1;
        }
    }
    let rms_err = (sq_err / count as f64).sqrt();
    assert!(
        rms_err < 0.02,
        "basket-weaving residual RMS too large: {rms_err}"
    );

    // 3D multi-file non-orthogonal direction + threshold test (also verifies 3D works where CASA crashes)
    let mut cube0 = ArrayD::zeros(IxDyn(&[nx, ny, 2]).f());
    let mut cube1 = ArrayD::zeros(IxDyn(&[nx, ny, 2]).f());
    for ic in 0..2 {
        for ix in 0..nx {
            for iy in 0..ny {
                let s = signal[[ix, iy]] * (ic + 1) as f32;
                cube0[[ix, iy, ic]] = s;
                cube1[[ix, iy, ic]] = s;
            }
        }
    }
    let c0 = make_image(&dir.path().join("c0.im"), cube0, None, "K");
    let c1 = make_image(&dir.path().join("c1.im"), cube1, None, "K");
    let out_3d = dir.path().join("bw_3d.im");
    let rep_3d = fix_scan(&SingleDishFixScan {
        infiles: &[&c0, &c1, &c0, &c1],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![5.0, 10.0],
        },
        direction: &[30.0, 120.0],
        tmax: 1.5,
        tmin: -1.5,
        outfile: &out_3d,
        overwrite: false,
    })
    .unwrap();
    assert_eq!(rep_3d.shape, vec![nx, ny, 2]);
    let ImstatOutcome::Global(stats_3d) = imstat(&ImstatRequest {
        imagename: out_3d,
        ..Default::default()
    })
    .unwrap() else {
        panic!("expected global stats");
    };
    assert!(
        (stats_3d.max - 3.890_418).abs() < 1e-4,
        "unexpected 3D bw max: {}",
        stats_3d.max
    );
    assert!(
        (stats_3d.rms - 0.262_734).abs() < 1e-4,
        "unexpected 3D bw rms: {}",
        stats_3d.rms
    );
    assert!(
        (stats_3d.sum - 339.292_006).abs() < 1e-2,
        "unexpected 3D bw sum: {}",
        stats_3d.sum
    );
}

#[test]
fn sdfixscan_basket_weaving_handles_named_sprious_and_preexisting_basketweaving_masks() {
    let dir = tempdir().unwrap();
    let (nx, ny) = (128usize, 128usize);
    let signal = gaussian_2d(nx, ny, 63.5, 63.5, 4.5, 1.0);
    let mut scan0 = signal.clone();
    let mut scan1 = signal.clone();
    for ix in 0..nx {
        for iy in 0..ny {
            scan0[[ix, iy]] += (0.05 * (2.0 * PI * 3.0 * iy as f64 / ny as f64).sin()) as f32;
            scan1[[ix, iy]] += (0.05 * (2.0 * PI * 3.0 * ix as f64 / nx as f64).cos()) as f32;
        }
    }

    // Mirror test202: two 4D images each carrying a non-"mask0" default mask named "sprious".
    let mut m0 = ArrayD::from_elem(IxDyn(&[nx, ny, 1, 1]).f(), true);
    let mut m1 = ArrayD::from_elem(IxDyn(&[nx, ny, 1, 1]).f(), true);
    for ix in 10..20 {
        for iy in 10..20 {
            m0[[ix, iy, 0, 0]] = false;
            scan0[[ix, iy]] = 100.0;
        }
    }
    for ix in 15..25 {
        for iy in 15..25 {
            m1[[ix, iy, 0, 0]] = false;
            scan1[[ix, iy]] = 100.0;
        }
    }
    let scan0_4d = scan0
        .insert_axis(ndarray::Axis(2))
        .insert_axis(ndarray::Axis(3));
    let scan1_4d = scan1
        .insert_axis(ndarray::Axis(2))
        .insert_axis(ndarray::Axis(3));
    let im0 = make_image(&dir.path().join("sp0.im"), scan0_4d, Some(m0), "K");
    let im1 = make_image(&dir.path().join("sp1.im"), scan1_4d, Some(m1), "K");
    for im in [&im0, &im1] {
        let attached = AttachedImage::open(im).unwrap();
        mask_handler_casa(
            &attached,
            "rename",
            &["mask0".into(), "sprious".into()],
            false,
        )
        .unwrap();
        mask_handler_casa(&attached, "set", &["sprious".into()], false).unwrap();
        assert_eq!(imhead(im).unwrap().default_mask.as_deref(), Some("sprious"));
    }

    let out_bw = dir.path().join("sp_bw_out.im");
    let rep = fix_scan(&SingleDishFixScan {
        infiles: &[&im0, &im1],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![20.0],
        },
        direction: &[0.0, 90.0],
        tmax: 0.0,
        tmin: 0.0,
        outfile: &out_bw,
        overwrite: false,
    })
    .unwrap();
    assert_eq!(rep.shape, vec![nx, ny, 1, 1]);
    assert_eq!(
        imhead(&out_bw).unwrap().default_mask.as_deref(),
        Some("basketweaving")
    );

    let out_attached = AttachedImage::open(&out_bw).unwrap();
    assert_eq!(
        mask_handler_casa(&out_attached, "get", &[], false).unwrap(),
        vec!["mask0", "basketweaving"]
    );
    // CASA keeps the first image's original validity alongside the OR mask.
    mask_handler_casa(&out_attached, "set", &["mask0".into()], false).unwrap();
    assert_eq!(read_all_mask(&out_bw), read_all_mask(&im0));
    mask_handler_casa(&out_attached, "set", &["basketweaving".into()], false).unwrap();
    drop(out_attached);

    let out_mask = read_all_mask(&out_bw);
    let valid_count = out_mask.iter().filter(|&&v| v).count();
    assert_eq!(valid_count, nx * ny - 25);
    for iy in 0..ny {
        for ix in 0..nx {
            let expected = !((15..20).contains(&ix) && (15..20).contains(&iy));
            assert_eq!(
                out_mask[iy * nx + ix],
                expected,
                "mask mismatch at ({ix}, {iy})"
            );
        }
    }

    // Re-running on an input that already carries default mask "basketweaving" must also succeed.
    let out_bw2 = dir.path().join("sp_bw_out2.im");
    fix_scan(&SingleDishFixScan {
        infiles: &[&out_bw, &im1],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![20.0],
        },
        direction: &[0.0, 90.0],
        tmax: 0.0,
        tmin: 0.0,
        outfile: &out_bw2,
        overwrite: false,
    })
    .unwrap();
    assert_eq!(
        imhead(&out_bw2).unwrap().default_mask.as_deref(),
        Some("basketweaving")
    );
}

#[test]
fn sdfixscan_keeps_basket_masks_separate_across_channels_and_stokes() {
    let dir = tempdir().unwrap();
    let shape = IxDyn(&[9, 6, 2, 3]);
    let mut left = ArrayD::from_elem(shape.clone().f(), true);
    let mut right = left.clone();
    left[[2, 4, 0, 1]] = false;
    right[[2, 4, 0, 1]] = false;
    left[[7, 3, 1, 2]] = false;
    right[[5, 1, 1, 0]] = false;
    let a = make_image(
        &dir.path().join("a.im"),
        ArrayD::from_elem(shape.clone().f(), 4.0),
        Some(left.clone()),
        "K",
    );
    let b = make_image(
        &dir.path().join("b.im"),
        ArrayD::from_elem(shape.f(), 10.0),
        Some(right.clone()),
        "K",
    );
    let out = dir.path().join("merged.im");
    fix_scan(&SingleDishFixScan {
        infiles: &[&a, &b],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![0.],
        },
        direction: &[0., 90.],
        tmin: 0.,
        tmax: 8.,
        outfile: &out,
        overwrite: false,
    })
    .unwrap();
    let (_, pixels) = read_all_f64(&out);
    let mask = read_all_mask(&out);
    for (index, &a_valid) in left.indexed_iter() {
        let b_valid = right[&index];
        let [x, y, p, c] = [index[0], index[1], index[2], index[3]];
        let i = x + 9 * (y + 6 * (p + 2 * c));
        // Zero-width masks give equal Fourier weights. Values above tmax
        // are restored as their contribution to the two-image mean.
        let expected = 2. * f64::from(a_valid) + 5. * f64::from(b_valid);
        assert!((pixels[i] - expected).abs() < 1e-6);
        assert_eq!(mask[i], a_valid || b_valid);
    }
}

#[test]
fn sdfixscan_combines_opposite_diagonal_modes_on_a_rectangular_grid() {
    let dir = tempdir().unwrap();
    let shape = IxDyn(&[8, 5]);
    let phase = |x: usize, y: usize| 2. * PI * (x as f64 / 8. + y as f64 / 5.);
    let a = make_image(
        &dir.path().join("a.im"),
        ArrayD::from_shape_fn(shape.clone().f(), |i| {
            (2. + phase(i[0], i[1]).cos() + phase(i[0], 5 - i[1]).cos()) as f32
        }),
        None,
        "K",
    );
    let b = make_image(
        &dir.path().join("b.im"),
        ArrayD::from_elem(shape.f(), 4.),
        None,
        "K",
    );
    let out = dir.path().join("merged.im");
    fix_scan(&SingleDishFixScan {
        infiles: &[&a, &b],
        mode: FixScanMode::BasketWeaving {
            maskwidth: vec![40.],
        },
        direction: &[45., 135.],
        tmin: 0.,
        tmax: 0.,
        outfile: &out,
        overwrite: false,
    })
    .unwrap();
    // DC is the mean. The taper radius 0.2 sqrt(40) is below sqrt(2),
    // so scan A contributes (1,1) and its conjugate, scan B the other pair.
    // CASA's 1e-7 floor allows a small leak from each suppressed mode.
    let (_, pixels) = read_all_f64(&out);
    for (i, &pixel) in pixels.iter().enumerate() {
        let expected = 3. + phase(i % 8, i / 8).cos();
        assert!(
            (pixel - expected).abs() < 1e-6,
            "at {i}: {pixel} != {expected}"
        );
    }
}

#[test]
fn sdfixscan_pressed_out_numpoly_zero_matches_f32_model_quantization_across_dims() {
    let dir = tempdir().unwrap();
    let (nx, ny) = (128usize, 128usize);
    let mut data_2d = gaussian_2d(nx, ny, 63.5, 63.5, 4.25, 0.8);
    // Add deterministic scan stripes and small pseudo-noise so per-column means cancel near zero.
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    for iy in 0..ny {
        let stripe = 0.05 * (2.0 * PI * iy as f64 / 17.0).sin() + 0.02 * (iy as f64 / 128.0 - 0.5);
        for ix in 0..nx {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let unit = ((state >> 33) as f64) / ((1_u64 << 31) as f64) - 0.5;
            data_2d[[ix, iy]] += (stripe + 0.02 * unit) as f32;
        }
    }

    let mut expected_f32 = Vec::with_capacity(nx * ny);
    for iy in 0..ny {
        let sum: f64 = (0..nx).map(|ix| f64::from(data_2d[[ix, iy]])).sum();
        let mean_f32 = (sum / nx as f64) as f32;
        for ix in 0..nx {
            expected_f32.push(data_2d[[ix, iy]] - mean_f32);
        }
    }
    let expected_sum: f64 = expected_f32.iter().map(|&v| f64::from(v)).sum();

    let data_3d = data_2d.clone().insert_axis(ndarray::Axis(2));
    let data_4d = data_3d.clone().insert_axis(ndarray::Axis(3));
    for (tag, arr) in [("2d", data_2d), ("3d", data_3d), ("4d", data_4d)] {
        let infile = make_image(&dir.path().join(format!("in_{tag}.im")), arr, None, "K");
        let outfile = dir.path().join(format!("out_{tag}.im"));
        fix_scan(&SingleDishFixScan {
            infiles: &[&infile],
            mode: FixScanMode::PressedOut(FixScanPressedOut {
                numpoly: 0,
                beamsize: FixScanSize::Numeric(300.0),
                smoothsize: FixScanSize::Numeric(2.0),
            }),
            direction: &[0.0],
            tmax: 0.0,
            tmin: 0.0,
            outfile: &outfile,
            overwrite: false,
        })
        .unwrap();

        let (_, vals) = read_all_f64(&outfile);
        for iy in 0..ny {
            for ix in 0..nx {
                let got = vals[iy * nx + ix] as f32;
                let exp = expected_f32[iy * nx + ix];
                assert_eq!(
                    got.to_bits(),
                    exp.to_bits(),
                    "{tag} pixel ({ix}, {iy}) differed: got={got} exp={exp}"
                );
            }
        }
        let ImstatOutcome::Global(stats) = imstat(&ImstatRequest {
            imagename: outfile,
            ..Default::default()
        })
        .unwrap() else {
            panic!("expected global stats");
        };
        assert!(
            (stats.sum - expected_sum).abs() < 1e-12,
            "{tag} sum mismatch: {} vs {expected_sum}",
            stats.sum
        );
    }
}
