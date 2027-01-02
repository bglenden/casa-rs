// SPDX-License-Identifier: LGPL-3.0-or-later

//! Polarization analysis (`imagepol` / `po`) and Rotation Measure fitting (`rmfit`).

mod cache;
mod frm;
mod rm;
mod rmfit;
mod sigma;
mod stokes;
mod tool;

pub use frm::FourierRmOptions;
pub use rm::RotationMeasureOptions;
pub use rmfit::{RmfitRequest, RmfitSummary, rmfit};
pub use tool::ImagePolTool;

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, DirectionCoordinate,
        Projection, ProjectionType, SpectralCoordinate, StokesCoordinate, StokesType,
    };
    use casa_core::ArrayD;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_images::Image;
    use ndarray::{IxDyn, ShapeBuilder};

    fn make_synthetic_rm_cube(path: &std::path::Path, rm: f64, pa0_deg: f64) {
        let shape = [4, 4, 4, 20];
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![
            StokesType::I,
            StokesType::Q,
            StokesType::U,
            StokesType::V,
        ]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1e6,
            0.0,
            1_420_405_751.786,
        ));
        let spec_idx = coords.find_coordinate(CoordinateType::Spectral).unwrap();
        let CoordinateModel::Spectral(spec) = coords.coordinate(spec_idx) else {
            unreachable!()
        };
        let mut data = ArrayD::<f32>::zeros(IxDyn(&shape).f());
        let pa0 = pa0_deg.to_radians();
        let c = 299_792_458.0_f64;
        for ch in 0..20 {
            let f = spec.to_world(&[ch as f64]).unwrap()[0];
            let lam = c / f;
            let q = 1.0 / (2.0 * (pa0 + rm * lam * lam)).tan();
            for y in 0..4 {
                for x in 0..4 {
                    data[[x, y, 0, ch]] = 10.0;
                    data[[x, y, 1, ch]] = q as f32;
                    data[[x, y, 2, ch]] = 1.0;
                    data[[x, y, 3, ch]] = 0.0;
                }
            }
        }
        let mut img = Image::create(shape.to_vec(), coords, path).unwrap();
        img.put_slice(&data, &[0; 4]).unwrap();
        img.save().unwrap();
    }

    #[test]
    fn rotation_measure_and_rmfit_recover_exact_rm_and_pa0() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("rm_in.im");
        make_synthetic_rm_cube(&im_path, 9.6, 22.5);

        let rm_out = dir.path().join("rm.im");
        let pa0_out = dir.path().join("pa0.im");
        rmfit(&RmfitRequest {
            imagename: vec![im_path.clone()],
            rm: Some(rm_out.clone()),
            pa0: Some(pa0_out.clone()),
            sigma: 1e-7,
            ..RmfitRequest::default()
        })
        .unwrap();

        let rm_im = Image::open(&rm_out).unwrap();
        assert_eq!(rm_im.shape(), &[4, 4]);
        assert!(
            rm_im
                .coordinates()
                .find_coordinate(CoordinateType::Spectral)
                .is_none()
        );
        assert!(
            rm_im
                .coordinates()
                .find_coordinate(CoordinateType::Stokes)
                .is_none()
        );
        let rm_vals = rm_im.get().unwrap();

        let pa0_im = Image::open(&pa0_out).unwrap();
        assert_eq!(pa0_im.shape(), &[4, 4, 1]);
        assert!(
            pa0_im
                .coordinates()
                .find_coordinate(CoordinateType::Spectral)
                .is_none()
        );
        assert!(
            pa0_im
                .coordinates()
                .find_coordinate(CoordinateType::Stokes)
                .is_some()
        );
        let pa0_vals = pa0_im.get().unwrap();
        assert!(
            (rm_vals[[1, 1]] - 9.6).abs() < 1e-4,
            "got rm {}",
            rm_vals[[1, 1]]
        );
        assert!(
            (pa0_vals[[1, 1, 0]] - 22.5).abs() < 1e-4,
            "got pa0 {}",
            pa0_vals[[1, 1, 0]]
        );
    }

    #[test]
    fn fourier_rotation_measure_and_pol_products_work() {
        let dir = tempfile::tempdir().unwrap();
        let test_im = dir.path().join("test.iquv");
        let mut po = ImagePolTool::new();
        po.imagepol_test_image(&test_im, &[100.0], 15.0, 1e-5, 4, 4, 16, 1.4e9, 128e6)
            .unwrap();

        let frm_amp = dir.path().join("frm_amp.im");
        let frm_pa = dir.path().join("frm_pa.im");
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(frm_amp.clone()),
            pa: Some(frm_pa.clone()),
            ..FourierRmOptions::default()
        })
        .unwrap();
        let amp = Image::open(&frm_amp).unwrap();
        assert_eq!(amp.shape(), &[4, 4, 1, 16]);
        let lin_idx = amp
            .coordinates()
            .find_coordinate(CoordinateType::Linear)
            .unwrap();
        assert_eq!(
            amp.coordinates().coordinate(lin_idx).axis_names(),
            vec!["RotationMeasure"]
        );

        let lpi = po
            .lin_pol_int(false, 10.0, -1.0, None, None, None, false)
            .unwrap();
        assert_eq!(lpi.shape(), &[4, 4, 1, 16]);
        let c_out = dir.path().join("cplx.im");
        po.complex_lin_pol(&c_out).unwrap();
        assert!(c_out.exists());
    }

    fn make_cube_with_spec(
        path: &std::path::Path,
        data: &ArrayD<f32>,
        stokes: Vec<StokesType>,
        spec: SpectralCoordinate,
        mask: Option<&ArrayD<bool>>,
        beams: Option<casa_images::ImageBeamSet>,
    ) {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(stokes));
        coords.add_coordinate(spec);
        let mut img = Image::create(data.shape().to_vec(), coords, path).unwrap();
        img.put_slice(data, &vec![0; data.ndim()]).unwrap();
        if let Some(m) = mask {
            img.make_mask("mask0", true, true).unwrap();
            img.put_mask("mask0", m).unwrap();
        }
        img.set_units("Jy/beam").unwrap();
        if let Some(bs) = beams {
            let info = casa_images::ImageInfo {
                beam_set: bs,
                ..Default::default()
            };
            img.set_image_info(&info).unwrap();
        }
        img.save().unwrap();
    }

    fn read_handle_pixels_and_mask(
        handle: &crate::tool::ImageHandle,
    ) -> (ArrayD<f32>, Option<ArrayD<bool>>) {
        let crate::tool::ImageHandle::Float(s) = handle else {
            panic!("expected float image handle");
        };
        s.with_float_view(|img| Ok::<_, casa_images::ImageError>((img.get()?, img.get_mask()?)))
            .unwrap()
    }

    fn make_rm_unit_cube(
        path: &std::path::Path,
        nf: usize,
        rm: f64,
        pa0_deg: f64,
        f0_hz: f64,
        df_hz: f64,
        unit: &str,
    ) {
        let scale = match unit {
            "Hz" => 1.0,
            "MHz" => 1e6,
            "GHz" => 1e9,
            _ => unreachable!(),
        };
        let spec = SpectralCoordinate::new(
            FrequencyRef::LSRK,
            f0_hz / scale,
            df_hz / scale,
            0.0,
            1_420_405_751.786 / scale,
        )
        .with_unit(unit);
        let mut data = ArrayD::<f32>::zeros(IxDyn(&[2, 2, 4, nf]).f());
        let c = 299_792_458.0_f64;
        for ch in 0..nf {
            let f_hz = f0_hz + ch as f64 * df_hz;
            let lam2 = (c / f_hz).powi(2);
            let ang = 2.0 * (pa0_deg.to_radians() + rm * lam2);
            for y in 0..2 {
                for x in 0..2 {
                    data[[x, y, 0, ch]] = 10.0;
                    data[[x, y, 1, ch]] = ang.cos() as f32;
                    data[[x, y, 2, ch]] = ang.sin() as f32;
                    data[[x, y, 3, ch]] = 0.0;
                }
            }
        }
        make_cube_with_spec(
            path,
            &data,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec,
            None,
            None,
        );
    }

    #[test]
    fn mask_expr_stretch_region_stokes_and_beam_subset_work() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("reg.im");
        let mut data = ArrayD::<f32>::zeros(IxDyn(&[8, 8, 4, 4]).f());
        for ch in 0..4 {
            for y in 0..8 {
                for x in 0..8 {
                    data[[x, y, 0, ch]] = 10.0;
                    data[[x, y, 1, ch]] = 3.0;
                    data[[x, y, 2, ch]] = 4.0;
                    data[[x, y, 3, ch]] = 0.1;
                }
            }
        }
        data[[0, 0, 0, 0]] = 1.0;
        data[[2, 2, 1, 0]] = 6.0;
        data[[2, 2, 2, 0]] = 8.0;
        let beam_grid: Vec<Vec<casa_images::GaussianBeam>> = (0..4)
            .map(|ch| {
                let maj = ((4 + ch) as f64 / 3600.0).to_radians();
                let min = (2.0_f64 / 3600.0).to_radians();
                vec![casa_images::GaussianBeam::new(maj, min, 0.0); 4]
            })
            .collect();
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9);
        make_cube_with_spec(
            &im_path,
            &data,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec.clone(),
            None,
            Some(casa_images::ImageBeamSet::from_grid(beam_grid)),
        );

        let m2d_path = dir.path().join("m2d.im");
        let mut m2d = ArrayD::<f32>::from_elem(IxDyn(&[8, 8, 1, 1]).f(), 1.0);
        m2d[[0, 0, 0, 0]] = 0.0;
        m2d[[2, 3, 0, 0]] = 0.0;
        make_cube_with_spec(&m2d_path, &m2d, vec![StokesType::I], spec, None, None);

        let mut po = ImagePolTool::new();
        po.open_path(&im_path).unwrap();

        // Full-shape mask expression must filter to Q>5 && U>5 -> single pixel [2,2,0,0].
        let expr_full = format!("\"{}\" > 5.0", im_path.display());
        let lpi_m = po
            .lin_pol_int(false, 10.0, -1.0, None, None, Some(&expr_full), false)
            .unwrap();
        let (_, m_full) = read_handle_pixels_and_mask(&lpi_m);
        let valid_full = m_full.unwrap().iter().filter(|&&v| v).count();
        assert_eq!(valid_full, 1);

        // 2D mask requires stretch=true.
        let expr_2d = format!("\"{}\" > 0.5", m2d_path.display());
        assert!(
            po.lin_pol_int(false, 10.0, -1.0, None, None, Some(&expr_2d), false)
                .is_err()
        );
        let lpi_st = po
            .lin_pol_int(false, 10.0, -1.0, None, None, Some(&expr_2d), true)
            .unwrap();
        let (_, m_st) = read_handle_pixels_and_mask(&lpi_st);
        assert_eq!(m_st.unwrap().iter().filter(|&&v| v).count(), 62 * 4);

        // Region channel subsetting must subset multi-beam metadata too.
        let lpi_reg = po
            .lin_pol_int(
                false,
                10.0,
                -1.0,
                None,
                Some("box[[1pix,1pix],[4pix,5pix]], range=[1chan,2chan]"),
                Some(&expr_2d),
                true,
            )
            .unwrap();
        assert_eq!(lpi_reg.shape(), &[4, 5, 1, 2]);
        let info_reg = match &lpi_reg {
            crate::tool::ImageHandle::Float(s) => s.with_float_view(|im| im.image_info()).unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(info_reg.beam_set.n_channels(), 2);
        let (_, m_reg) = read_handle_pixels_and_mask(&lpi_reg);
        let m_reg = m_reg.unwrap();
        assert!(!m_reg[[1, 2, 0, 0]]); // source (2, 3) masked by m2d
        assert!(m_reg[[0, 0, 0, 0]]);

        // Region restricting Stokes must fail cleanly on missing Q/U and succeed on corr=[Q,U].
        assert!(
            po.lin_pol_int(
                false,
                10.0,
                -1.0,
                None,
                Some("box[[1pix,1pix],[4pix,5pix]], corr=[I]"),
                None,
                false,
            )
            .is_err()
        );
        let lpi_qu = po
            .lin_pol_int(
                false,
                10.0,
                -1.0,
                None,
                Some("box[[1pix,1pix],[4pix,5pix]], corr=[Q,U]"),
                None,
                false,
            )
            .unwrap();
        let (v_qu, _) = read_handle_pixels_and_mask(&lpi_qu);
        assert!((v_qu[[1, 1, 0, 0]] - 10.0).abs() < 1e-5);
    }

    #[test]
    fn polygon_region_and_fortran_image_mask_combine_without_transposing() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("poly_mask.im");
        let mut data = ArrayD::<f32>::zeros(IxDyn(&[8, 6, 4, 1]).f());
        for y in 0..6 {
            for x in 0..8 {
                data[[x, y, 0, 0]] = 10.0;
                data[[x, y, 1, 0]] = 3.0;
                data[[x, y, 2, 0]] = 4.0;
            }
        }
        // Asymmetric Fortran-order pixel mask: mask only (x=6, y=1).
        let mut mask = ArrayD::<bool>::from_elem(IxDyn(&[8, 6, 4, 1]).f(), true);
        for s in 0..4 {
            mask[[6, 1, s, 0]] = false;
        }
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9);
        make_cube_with_spec(
            &im_path,
            &data,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec,
            Some(&mask),
            None,
        );
        let mut po = ImagePolTool::new();
        po.open_path(&im_path).unwrap();
        // Triangle covering x in [1..=7], y in [1..=4] (nonrectangular -> C-order membership).
        let lpi = po
            .lin_pol_int(
                false,
                10.0,
                -1.0,
                None,
                Some("poly[[1pix,1pix],[7pix,1pix],[7pix,4pix]]"),
                None,
                false,
            )
            .unwrap();
        let (_, out_mask) = read_handle_pixels_and_mask(&lpi);
        let m = out_mask.unwrap();
        // Source (6, 1) -> local (5, 0) must be false; (7, 1) -> local (6, 0) must be true.
        assert!(!m[[5, 0, 0, 0]]);
        assert!(m[[6, 0, 0, 0]]);
        // Source (1, 4) -> local (0, 3) is outside triangle -> false.
        assert!(!m[[0, 3, 0, 0]]);
    }

    #[test]
    fn frm_handles_ghz_descending_odd_nf_zerolag0_nan_and_empty_outputs() {
        let dir = tempfile::tempdir().unwrap();

        // 1. GHz cube matches CASA cdelt = -424.93946705 rad/m/m.
        let p_ghz = dir.path().join("frm_ghz.im");
        make_rm_unit_cube(&p_ghz, 16, 100.0, 15.0, 1.4e9, 8e6, "GHz");
        let mut po = ImagePolTool::new();
        po.open_path(&p_ghz).unwrap();
        // Empty outputs succeed cleanly without writing files.
        po.fourier_rotation_measure(&FourierRmOptions::default())
            .unwrap();
        let amp_ghz = dir.path().join("amp_ghz.im");
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(amp_ghz.clone()),
            ..FourierRmOptions::default()
        })
        .unwrap();
        let im = Image::open(&amp_ghz).unwrap();
        let lin_idx = im
            .coordinates()
            .find_coordinate(CoordinateType::Linear)
            .unwrap();
        assert!(
            (im.coordinates().coordinate(lin_idx).increment()[0] - (-424.939_467_05)).abs() < 1e-4
        );

        // 2. Descending frequency cube preserves positive RM sign (cdelt > 0, peak world RM > 0).
        let p_desc = dir.path().join("frm_desc.im");
        make_rm_unit_cube(&p_desc, 32, 1500.0, 15.0, 1.4e9, -8e6, "Hz");
        po.open_path(&p_desc).unwrap();
        let amp_desc = dir.path().join("amp_desc.im");
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(amp_desc.clone()),
            ..FourierRmOptions::default()
        })
        .unwrap();
        let im_d = Image::open(&amp_desc).unwrap();
        let lin_d = im_d
            .coordinates()
            .find_coordinate(CoordinateType::Linear)
            .unwrap();
        let cdelt_d = im_d.coordinates().coordinate(lin_d).increment()[0];
        assert!(cdelt_d > 0.0, "expected positive cdelt, got {cdelt_d}");
        let vals = im_d.get().unwrap();
        let pk = (0..32)
            .max_by(|&a, &b| vals[[0, 0, 0, a]].total_cmp(&vals[[0, 0, 0, b]]))
            .unwrap();
        let world_rm = im_d
            .coordinates()
            .coordinate(lin_d)
            .to_world(&[pk as f64])
            .unwrap()[0];
        assert!(
            (world_rm - 1418.37).abs() < 5.0,
            "expected positive RM near +1418, got {world_rm}"
        );

        // 3. Odd channel count nf=15 uses integer crpix = 7.0 (not 7.5).
        let p_odd = dir.path().join("frm_odd.im");
        make_rm_unit_cube(&p_odd, 15, 100.0, 15.0, 1.4e9, 8e6, "Hz");
        po.open_path(&p_odd).unwrap();
        let amp_odd = dir.path().join("amp_odd.im");
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(amp_odd.clone()),
            ..FourierRmOptions::default()
        })
        .unwrap();
        let im_o = Image::open(&amp_odd).unwrap();
        let lin_o = im_o
            .coordinates()
            .find_coordinate(CoordinateType::Linear)
            .unwrap();
        assert_eq!(
            im_o.coordinates().coordinate(lin_o).reference_pixel(),
            vec![7.0]
        );

        // 4. zerolag0 with unmasked NaN channel leaves DC bin near 0 instead of injecting -mean.
        let p_nan = dir.path().join("frm_nan.im");
        let mut d_nan = ArrayD::<f32>::zeros(IxDyn(&[2, 2, 4, 8]).f());
        for ch in 0..8 {
            for y in 0..2 {
                for x in 0..2 {
                    d_nan[[x, y, 0, ch]] = 5.0;
                    d_nan[[x, y, 1, ch]] = 2.0;
                    d_nan[[x, y, 2, ch]] = -3.0;
                }
            }
        }
        d_nan[[0, 0, 1, 2]] = f32::NAN;
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 8e6, 0.0, 1.42e9);
        make_cube_with_spec(
            &p_nan,
            &d_nan,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec,
            None,
            None,
        );
        po.open_path(&p_nan).unwrap();
        let amp_z0 = dir.path().join("amp_z0.im");
        po.fourier_rotation_measure(&FourierRmOptions {
            amp: Some(amp_z0.clone()),
            zerolag0: true,
            ..FourierRmOptions::default()
        })
        .unwrap();
        let az = Image::open(&amp_z0).unwrap().get().unwrap();
        assert!(
            az[[0, 0, 0, 4]].abs() < 1e-4,
            "got DC amp {}",
            az[[0, 0, 0, 4]]
        );
    }

    #[test]
    fn rm_and_rmfit_handle_ghz_validation_negative_freq_and_single_channel_concat() {
        let dir = tempfile::tempdir().unwrap();
        let p_ghz = dir.path().join("rm_ghz.im");
        make_rm_unit_cube(&p_ghz, 16, 9.6, 22.5, 1.4e9, 8e6, "GHz");

        // No outputs must fail in both po.rotation_measure and rmfit.
        let mut po = ImagePolTool::new();
        po.open_path(&p_ghz).unwrap();
        assert!(
            po.rotation_measure(&RotationMeasureOptions::default())
                .is_err()
        );
        assert!(
            rmfit(&RmfitRequest {
                imagename: vec![p_ghz.clone()],
                ..RmfitRequest::default()
            })
            .is_err()
        );

        // Non-finite options and aliased/duplicate outputs must fail.
        let rm_out = dir.path().join("rm_ghz_out.im");
        let pa0_out = dir.path().join("pa0_ghz_out.im");
        for bad in [
            RotationMeasureOptions {
                rm: Some(rm_out.clone()),
                maxpaerr: f64::NAN,
                ..RotationMeasureOptions::default()
            },
            RotationMeasureOptions {
                rm: Some(rm_out.clone()),
                sigma: f64::NAN,
                ..RotationMeasureOptions::default()
            },
            RotationMeasureOptions {
                rm: Some(rm_out.clone()),
                sigma: f64::INFINITY,
                ..RotationMeasureOptions::default()
            },
            RotationMeasureOptions {
                rm: Some(rm_out.clone()),
                rmerr: Some(rm_out.clone()),
                sigma: 1e-4,
                ..RotationMeasureOptions::default()
            },
            RotationMeasureOptions {
                rm: Some(p_ghz.clone()),
                sigma: 1e-4,
                ..RotationMeasureOptions::default()
            },
        ] {
            assert!(po.rotation_measure(&bad).is_err());
        }

        // GHz cube recovers exact RM and PA0.
        po.rotation_measure(&RotationMeasureOptions {
            rm: Some(rm_out.clone()),
            pa0: Some(pa0_out.clone()),
            sigma: 1e-4,
            ..RotationMeasureOptions::default()
        })
        .unwrap();
        let rm_val = Image::open(&rm_out).unwrap().get().unwrap()[[0, 0]];
        let pa0_val = Image::open(&pa0_out).unwrap().get().unwrap()[[0, 0, 0]];
        assert!((rm_val - 9.6).abs() < 1e-3, "got {rm_val}");
        assert!((pa0_val - 22.5).abs() < 1e-2, "got {pa0_val}");

        // Negative frequency axis must fail.
        let p_negf = dir.path().join("negf.im");
        let spec_neg = SpectralCoordinate::new(FrequencyRef::LSRK, -1.4e9, 1e6, 0.0, 1.42e9);
        let d_neg = ArrayD::<f32>::from_elem(IxDyn(&[2, 2, 4, 4]).f(), 1.0);
        make_cube_with_spec(
            &p_negf,
            &d_neg,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec_neg,
            None,
            None,
        );
        po.open_path(&p_negf).unwrap();
        assert!(
            po.rotation_measure(&RotationMeasureOptions {
                rm: Some(dir.path().join("neg_rm.im")),
                sigma: 1e-4,
                ..RotationMeasureOptions::default()
            })
            .is_err()
        );

        // Multi single-channel non-uniform frequency rmfit recovers RM=75, PA0=30.
        let mut ch_paths = Vec::new();
        for (i, freq) in [1.2e9, 1.35e9, 1.48e9, 1.65e9].into_iter().enumerate() {
            let p = dir.path().join(format!("ch_{i}.im"));
            make_rm_unit_cube(&p, 1, 75.0, 30.0, freq, 1e6, "Hz");
            ch_paths.push(p);
        }
        let multi_rm = dir.path().join("multi_rm.im");
        let multi_pa = dir.path().join("multi_pa.im");
        rmfit(&RmfitRequest {
            imagename: ch_paths,
            rm: Some(multi_rm.clone()),
            pa0: Some(multi_pa.clone()),
            sigma: 1e-4,
            rmmax: 100.0,
            ..RmfitRequest::default()
        })
        .unwrap();
        assert!((Image::open(&multi_rm).unwrap().get().unwrap()[[0, 0]] - 75.0).abs() < 1e-2);
        assert!((Image::open(&multi_pa).unwrap().get().unwrap()[[0, 0, 0]] - 30.0).abs() < 5e-2);
    }

    #[test]
    fn sigma_welford_clip_rules_thermal_propagation_and_depolratio() {
        let dir = tempfile::tempdir().unwrap();
        // Large DC offset (1e8 +/- 8.0) destroys naive sumsq - sum*mean, but Welford/Chan is exact.
        let p_dc = dir.path().join("dc.im");
        let mut d_dc = ArrayD::<f32>::zeros(IxDyn(&[16, 16, 4, 1]).f());
        for y in 0..16 {
            for x in 0..16 {
                let sign = if (x + y) % 2 == 0 { 8.0_f32 } else { -8.0_f32 };
                let idx = (y * 16 + x) as f32;
                let u_step = -1.0 + 2.0 * idx / 255.0;
                d_dc[[x, y, 0, 0]] = 1.0e8_f32 + sign;
                d_dc[[x, y, 1, 0]] = 5.0 + 0.2 * u_step;
                d_dc[[x, y, 2, 0]] = -3.0 + 0.4 * u_step;
                d_dc[[x, y, 3, 0]] = 0.1 * u_step;
            }
        }
        d_dc[[0, 0, 1, 0]] = 50.0; // outlier in Q
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9);
        make_cube_with_spec(
            &p_dc,
            &d_dc,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec.clone(),
            None,
            None,
        );
        let mut po = ImagePolTool::new();
        po.open_path(&p_dc).unwrap();
        let sig_i = po.sigma_stokes_i(10.0).unwrap();
        let expected_dc_sd = (256.0_f64 * 64.0 / 255.0).sqrt();
        assert!(
            (sig_i - expected_dc_sd).abs() < 1e-6,
            "expected {expected_dc_sd}, got {sig_i}"
        );

        // clip=0 defaults to 10.0; negative clip uses abs(clip); cross-Stokes clip switch is not stale.
        assert!((po.sigma_stokes_q(0.0).unwrap() - po.sigma_stokes_q(10.0).unwrap()).abs() < 1e-12);
        let u10 = po.sigma_stokes_u(10.0).unwrap();
        let _q1 = po.sigma_stokes_q(1.0).unwrap();
        let u1 = po.sigma_stokes_u(1.0).unwrap();
        let um1 = po.sigma_stokes_u(-1.0).unwrap();
        assert!(
            u1 < 0.7 * u10,
            "expected clipped u1 < u10, got u1={u1} u10={u10}"
        );
        assert!((u1 - um1).abs() < 1e-12);
        assert!(po.sigma_stokes_u(f64::NAN).is_err());
        assert!(po.sigma_lin_pol_int(10.0, f64::NAN).is_err());
        assert!(po.sigma_lin_pol_int(10.0, f64::INFINITY).is_err());

        // sigmafraclinpol uses 0.5*(sigQ+sigU) (NOT bright Stokes I variance); sigmafractotpol uses sigV.
        let p_th = dir.path().join("thermal.im");
        let mut d_th = ArrayD::<f32>::zeros(IxDyn(&[16, 16, 4, 1]).f());
        for y in 0..16 {
            for x in 0..16 {
                let t = -1.0 + 2.0 * (y * 16 + x) as f32 / 255.0;
                d_th[[x, y, 0, 0]] = 100.0 + 500.0 * t.abs(); // huge Stokes-I source variation
                d_th[[x, y, 1, 0]] = 3.0 + 0.2 * t;
                d_th[[x, y, 2, 0]] = 4.0 + 0.4 * t;
                d_th[[x, y, 3, 0]] = 0.1 * t;
            }
        }
        // Pixel (0, 0) has Q=U=0, I=600 -> exact finite error sig/I (no 0/0 masking).
        d_th[[0, 0, 1, 0]] = 0.0;
        d_th[[0, 0, 2, 0]] = 0.0;
        make_cube_with_spec(
            &p_th,
            &d_th,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec,
            None,
            None,
        );
        po.open_path(&p_th).unwrap();
        let sig_qu = po.sigma_lin_pol_int(10.0, -1.0).unwrap();
        let sig_v = po.sigma(10.0).unwrap();
        let sflp = po.sigma_frac_lin_pol(10.0, -1.0, None).unwrap();
        let (sflp_v, sflp_m) = read_handle_pixels_and_mask(&sflp);
        let i_pix = f64::from(d_th[[5, 5, 0, 0]]);
        let p_pix = f64::from(d_th[[5, 5, 1, 0]]).hypot(f64::from(d_th[[5, 5, 2, 0]]));
        let want_sflp = (sig_qu / i_pix) * (1.0 + (p_pix / i_pix).powi(2)).sqrt();
        assert!((f64::from(sflp_v[[5, 5, 0, 0]]) - want_sflp).abs() < 1e-6);
        // Zero-pol pixel (0,0) has finite error sig_qu / I and mask=true.
        let i0 = f64::from(d_th[[0, 0, 0, 0]]);
        assert!((f64::from(sflp_v[[0, 0, 0, 0]]) - sig_qu / i0).abs() < 1e-6);
        assert!(sflp_m.as_ref().is_none_or(|m| m[[0, 0, 0, 0]]));

        let sftp = po.sigma_frac_tot_pol(10.0, -1.0, None).unwrap();
        let (sftp_v, _) = read_handle_pixels_and_mask(&sftp);
        let pt_pix = (p_pix * p_pix + f64::from(d_th[[5, 5, 3, 0]]).powi(2)).sqrt();
        let want_sftp = (sig_v / i_pix) * (1.0 + (pt_pix / i_pix).powi(2)).sqrt();
        assert!((f64::from(sftp_v[[5, 5, 0, 0]]) - want_sftp).abs() < 1e-6);

        // sigmalinpolint with explicit sigma>0 still rejects unequal beams across Q/U.
        let p_neq = dir.path().join("neq.im");
        let b1 = casa_images::GaussianBeam::new(4e-4, 2e-4, 0.0);
        let b2 = casa_images::GaussianBeam::new(5e-4, 2e-4, 0.0);
        make_cube_with_spec(
            &p_neq,
            &d_th,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9),
            None,
            Some(casa_images::ImageBeamSet::from_grid(vec![vec![
                b1, b1, b2, b1,
            ]])),
        );
        po.open_path(&p_neq).unwrap();
        assert!(po.sigma_lin_pol_int(10.0, 0.5).is_err());

        // depolratio(debias=false) does not fail when auto-sigma is impossible (1-pixel cube).
        let p_1px = dir.path().join("onepx.im");
        let mut d1 = ArrayD::<f32>::zeros(IxDyn(&[1, 1, 4, 1]).f());
        d1[[0, 0, 0, 0]] = 10.0;
        d1[[0, 0, 1, 0]] = 3.0;
        d1[[0, 0, 2, 0]] = 4.0;
        make_cube_with_spec(
            &p_1px,
            &d1,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9),
            None,
            None,
        );
        po.open_path(&p_1px).unwrap();
        let dr = po.depol_ratio(&p_1px, false, 10.0, -1.0, None).unwrap();
        let (dr_v, _) = read_handle_pixels_and_mask(&dr);
        assert!((dr_v[[0, 0, 0, 0]] - 1.0).abs() < 1e-6);
    }

    #[test]
    fn debias_threshold_overflow_nan_vonly_makecomplex_open_pol_and_cache() {
        let dir = tempfile::tempdir().unwrap();
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9);

        // 1. Exact p==sigma threshold, large-amplitude f64 hypot, NaN masking.
        let p_edge = dir.path().join("edge.im");
        let mut d = ArrayD::<f32>::zeros(IxDyn(&[4, 1, 4, 1]).f());
        // [0]: p=1.0 == sigma=1.0 -> valid 0.0; [1]: p=0.5 < 1.0 -> masked; [2]: 3e20,4e20; [3]: NaN
        d[[0, 0, 0, 0]] = 10.0;
        d[[0, 0, 1, 0]] = -1.0;
        d[[1, 0, 0, 0]] = 10.0;
        d[[1, 0, 1, 0]] = 0.3;
        d[[1, 0, 2, 0]] = 0.4;
        d[[2, 0, 0, 0]] = 1e21;
        d[[2, 0, 1, 0]] = 3e20;
        d[[2, 0, 2, 0]] = 4e20;
        d[[3, 0, 0, 0]] = 10.0;
        d[[3, 0, 1, 0]] = f32::NAN;
        d[[3, 0, 2, 0]] = 1.0;
        make_cube_with_spec(
            &p_edge,
            &d,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec.clone(),
            None,
            None,
        );
        let mut po = ImagePolTool::new();
        po.open_path(&p_edge).unwrap();
        let lpi_deb = po
            .lin_pol_int(true, 10.0, 1.0, None, None, None, false)
            .unwrap();
        let (v, m) = read_handle_pixels_and_mask(&lpi_deb);
        let m = m.unwrap();
        assert_eq!(v[[0, 0, 0, 0]], 0.0);
        assert!(m[[0, 0, 0, 0]], "p == sigma must stay unmasked");
        assert!(!m[[1, 0, 0, 0]], "p < sigma must be masked");
        assert!((v[[2, 0, 0, 0]] - 5e20_f32).abs() / 5e20_f32 < 1e-5);
        assert!(m[[2, 0, 0, 0]]);
        assert!(!m[[3, 0, 0, 0]], "NaN pixel must be masked");

        let lpi_raw = po
            .lin_pol_int(false, 10.0, -1.0, None, None, None, false)
            .unwrap();
        let (vr, mr) = read_handle_pixels_and_mask(&lpi_raw);
        assert!((vr[[2, 0, 0, 0]] - 5e20_f32).abs() / 5e20_f32 < 1e-5);
        assert!(!mr.unwrap()[[3, 0, 0, 0]]);

        let lppa = po.lin_pol_pos_ang(None, None, None, false).unwrap();
        let (_, m_pa) = read_handle_pixels_and_mask(&lppa);
        assert!(!m_pa.unwrap()[[3, 0, 0, 0]]);

        // 2. I+V and V-only total polarization.
        let p_iv = dir.path().join("iv.im");
        let mut d_iv = ArrayD::<f32>::zeros(IxDyn(&[4, 1, 2, 1]).f());
        for x in 0..4 {
            d_iv[[x, 0, 0, 0]] = 10.0;
            d_iv[[x, 0, 1, 0]] = (x as f32 + 1.0) * 3.0;
        }
        make_cube_with_spec(
            &p_iv,
            &d_iv,
            vec![StokesType::I, StokesType::V],
            spec.clone(),
            None,
            None,
        );
        po.open_path(&p_iv).unwrap();
        let tpi_iv = po
            .tot_pol_int(true, 10.0, 1.0, None, None, None, false)
            .unwrap();
        let (vt, _) = read_handle_pixels_and_mask(&tpi_iv);
        assert!((vt[[0, 0, 0, 0]] - 8.0_f32.sqrt()).abs() < 1e-5);
        let ftp_iv = po.frac_tot_pol(false, 10.0, 1.0, None).unwrap();
        let (vft, _) = read_handle_pixels_and_mask(&ftp_iv);
        assert!((vft[[0, 0, 0, 0]] - 0.3).abs() < 1e-6);
        assert!(po.sigma_frac_tot_pol(10.0, 1.0, None).is_ok());
        assert!(po.sigma_tot_pol_int(10.0, 1.0).is_ok());

        // 3. po.open rejects I-only and I+Q; po.pol requires exact codes.
        let p_i = dir.path().join("ionly.im");
        make_cube_with_spec(
            &p_i,
            &ArrayD::<f32>::ones(IxDyn(&[2, 2, 1, 1]).f()),
            vec![StokesType::I],
            spec.clone(),
            None,
            None,
        );
        assert!(po.open_path(&p_i).is_err());
        let p_iq = dir.path().join("iq.im");
        make_cube_with_spec(
            &p_iq,
            &ArrayD::<f32>::ones(IxDyn(&[2, 2, 2, 1]).f()),
            vec![StokesType::I, StokesType::Q],
            spec.clone(),
            None,
            None,
        );
        assert!(po.open_path(&p_iq).is_err());

        po.open_path(&p_edge).unwrap();
        assert!(po.pol("flpi", false, 10.0, -1.0, None).is_err());
        assert!(po.pol("linpolint", false, 10.0, -1.0, None).is_err());
        assert!(po.pol("LPI", false, 10.0, -1.0, None).is_ok());

        // 4. makecomplex validation & Stokes Plinear output.
        let q_p = dir.path().join("mc_q.im");
        let u_p = dir.path().join("mc_u.im");
        let a_p = dir.path().join("mc_amp.im");
        let pa_p = dir.path().join("mc_pa.im");
        let i_p = dir.path().join("mc_i.im");
        po.stokes_q(Some(&q_p)).unwrap();
        po.stokes_u(Some(&u_p)).unwrap();
        po.stokes_i(Some(&i_p)).unwrap();
        po.lin_pol_int(false, 10.0, -1.0, Some(&a_p), None, None, false)
            .unwrap();
        po.lin_pol_pos_ang(Some(&pa_p), None, None, false).unwrap();

        assert!(
            ImagePolTool::make_complex(
                &dir.path().join("bad_both.im"),
                Some(&q_p),
                Some(&u_p),
                Some(&a_p),
                Some(&pa_p),
            )
            .is_err()
        );
        assert!(
            ImagePolTool::make_complex(
                &dir.path().join("bad_ii.im"),
                Some(&i_p),
                Some(&i_p),
                None,
                None,
            )
            .is_err()
        );
        assert!(
            ImagePolTool::make_complex(
                &dir.path().join("bad_phase.im"),
                None,
                None,
                Some(&a_p),
                Some(&i_p),
            )
            .is_err()
        );
        let c_ri = dir.path().join("mc_ri.im");
        ImagePolTool::make_complex(&c_ri, Some(&q_p), Some(&u_p), None, None).unwrap();
        let c_h = crate::tool::ImageHandle::open(&c_ri).unwrap();
        let s_idx = c_h
            .coordinates()
            .find_coordinate(CoordinateType::Stokes)
            .unwrap();
        let CoordinateModel::Stokes(sc) = c_h.coordinates().coordinate(s_idx) else {
            unreachable!()
        };
        assert_eq!(sc.stokes(), &[StokesType::Plinear]);
        // po.open rejects Complex32 images immediately.
        assert!(po.open_path(&c_ri).is_err());

        // 5. Safe overwrite of regular file, reject input aliasing, cache invalidation, testimage validation.
        let reg_file = dir.path().join("existing_file");
        std::fs::write(&reg_file, b"placeholder").unwrap();
        po.stokes_q(Some(&reg_file)).unwrap();
        assert!(reg_file.is_dir());
        assert!(po.stokes_q(Some(&p_edge)).is_err());

        // Modify Q pixel on disk while po is open and verify cache invalidates.
        let (q_before, _) = read_handle_pixels_and_mask(&po.stokes_q(None).unwrap());
        assert_eq!(q_before[[0, 0, 0, 0]], -1.0);
        {
            let mut updated = d.clone();
            updated[[0, 0, 1, 0]] = 7.0;
            let mut im = Image::open(&p_edge).unwrap();
            im.put_slice(&updated, &[0, 0, 0, 0]).unwrap();
            im.save().unwrap();
            // Ensure distinct mtime/size even on coarse filesystems by touching mask/data.
            std::thread::sleep(std::time::Duration::from_millis(20));
            let mut im2 = Image::open(&p_edge).unwrap();
            im2.put_slice(&updated, &[0, 0, 0, 0]).unwrap();
            im2.save().unwrap();
        }
        let (q_after, _) = read_handle_pixels_and_mask(&po.stokes_q(None).unwrap());
        assert_eq!(q_after[[0, 0, 0, 0]], 7.0);

        assert!(
            po.imagepol_test_image(
                &dir.path().join("bad_bw.im"),
                &[10.0],
                0.0,
                0.0,
                2,
                2,
                4,
                1.0e8,
                3.0e8,
            )
            .is_err()
        );
        assert!(
            po.imagepol_test_image(
                std::path::Path::new(""),
                &[10.0],
                0.0,
                0.0,
                2,
                2,
                4,
                1.4e9,
                1e8,
            )
            .is_err()
        );
    }

    #[test]
    fn sigma_depol_ratio_uses_thermal_noise_and_rm_rejects_no_spatial_axes() {
        let dir = tempfile::tempdir().unwrap();
        let spec = SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9);
        let p1 = dir.path().join("dep_th1.im");
        let p2 = dir.path().join("dep_th2.im");
        let mut d1 = ArrayD::<f32>::zeros(IxDyn(&[16, 16, 4, 1]).f());
        let mut d2 = ArrayD::<f32>::zeros(IxDyn(&[16, 16, 4, 1]).f());
        for y in 0..16 {
            for x in 0..16 {
                let t = -1.0 + 2.0 * (y * 16 + x) as f32 / 255.0;
                d1[[x, y, 0, 0]] = 100.0 + 500.0 * t.abs();
                d1[[x, y, 1, 0]] = 3.0 + 0.2 * t;
                d1[[x, y, 2, 0]] = 4.0 + 0.4 * t;
                d1[[x, y, 3, 0]] = 0.1 * t;
                d2[[x, y, 0, 0]] = 200.0 + 800.0 * t.abs();
                d2[[x, y, 1, 0]] = 6.0 + 0.3 * t;
                d2[[x, y, 2, 0]] = 8.0 + 0.5 * t;
                d2[[x, y, 3, 0]] = 0.15 * t;
            }
        }
        make_cube_with_spec(
            &p1,
            &d1,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec.clone(),
            None,
            None,
        );
        make_cube_with_spec(
            &p2,
            &d2,
            vec![StokesType::I, StokesType::Q, StokesType::U, StokesType::V],
            spec.clone(),
            None,
            None,
        );
        let mut po1 = ImagePolTool::new();
        po1.open_path(&p1).unwrap();
        let mut po2 = ImagePolTool::new();
        po2.open_path(&p2).unwrap();
        let s1 = po1.sigma_lin_pol_int(10.0, -1.0).unwrap();
        let s2 = po2.sigma_lin_pol_int(10.0, -1.0).unwrap();
        let sdr = po1.sigma_depol_ratio(&p2, false, 10.0, -1.0, None).unwrap();
        let (sdr_v, _) = read_handle_pixels_and_mask(&sdr);
        let (i1, q1, u1) = (
            f64::from(d1[[5, 5, 0, 0]]),
            f64::from(d1[[5, 5, 1, 0]]),
            f64::from(d1[[5, 5, 2, 0]]),
        );
        let (i2, q2, u2) = (
            f64::from(d2[[5, 5, 0, 0]]),
            f64::from(d2[[5, 5, 1, 0]]),
            f64::from(d2[[5, 5, 2, 0]]),
        );
        let (p1n, p2n) = (q1.hypot(u1), q2.hypot(u2));
        let (m1, m2) = (p1n / i1, p2n / i2);
        let sm1 = (s1 / i1) * (1.0 + m1 * m1).sqrt();
        let sm2 = (s2 / i2) * (1.0 + m2 * m2).sqrt();
        let r = m1 / m2;
        let want = sm1.hypot(r * sm2) / m2;
        assert!((f64::from(sdr_v[[5, 5, 0, 0]]) - want).abs() < 1e-6);

        // 2D [Stokes, Spectral] image with no spatial axes must error cleanly in rotation_measure.
        let p_2d = dir.path().join("stokes_spec_2d.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(StokesCoordinate::new(vec![
            StokesType::I,
            StokesType::Q,
            StokesType::U,
            StokesType::V,
        ]));
        coords.add_coordinate(spec);
        let mut img = Image::create(vec![4, 8], coords, &p_2d).unwrap();
        img.put_slice(&ArrayD::<f32>::ones(IxDyn(&[4, 8]).f()), &[0, 0])
            .unwrap();
        img.save().unwrap();
        let mut po2d = ImagePolTool::new();
        po2d.open_path(&p_2d).unwrap();
        assert!(
            po2d.rotation_measure(&RotationMeasureOptions {
                rm: Some(dir.path().join("rm2d.im")),
                sigma: 1e-4,
                ..RotationMeasureOptions::default()
            })
            .is_err()
        );
    }
}
