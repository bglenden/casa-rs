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
}
