// SPDX-License-Identifier: LGPL-3.0-or-later

mod laws;
mod major_cycle;
mod mem_laws;
mod model_lifecycle;

#[test]
fn rotated_beam_fits_use_the_trial_gradient_and_retry_a_singular_orientation() {
    // A rotated elliptical Gaussian with the MG0414 line cube's approximate
    // widths. casacore NonLinearFitLM on the oversampled lobe agrees with
    // the first fit at a starting PA of 1 radian. For the second, the first
    // solve is singular and StokesImageUtil retries at 1 + pi/10 (CAS-13515).
    let arcsec = std::f64::consts::PI / 648_000.0;
    for (degrees, major, minor, angle) in [
        (-28.0_f64, 13.311_832, 4.443_684, -28.010_418),
        (-37.0_f64, 13.313_650, 4.443_329, -37.005_826),
    ] {
        let (s, c) = degrees.to_radians().sin_cos();
        let mut psf = Vec::with_capacity(64 * 64);
        for x in -32..32 {
            for y in -32..32 {
                let (x, y) = (f64::from(x), f64::from(y));
                let u = (-x * s + y * c) / 13.33;
                let v = (x * c + y * s) / 4.439;
                psf.push((-4.0 * std::f64::consts::LN_2 * (u * u + v * v)).exp() as f32);
            }
        }
        let beam =
            casa_imaging_deconvolution::fit_restoring_beam(&psf, [64, 64], [-arcsec, arcsec], 0.35)
                .expect("elliptical beam");
        assert!(
            (beam.major_fwhm_rad() / arcsec - major).abs() < 1e-5,
            "{beam:?}"
        );
        assert!(
            (beam.minor_fwhm_rad() / arcsec - minor).abs() < 1e-5,
            "{beam:?}"
        );
        assert!(
            (beam.position_angle_rad().to_degrees() - angle).abs() < 1e-5,
            "{beam:?}"
        );
    }
}

#[test]
fn t48_fits_the_nine_samples_at_the_requested_cutoff() {
    // CASA 6.7.6.14 T48 dirty PSF, x and y 247..266, x-major
    // float32. The 19-square patch covers the first fit window.
    let core = include_bytes!("fixtures/t48-psf-core.f32le");
    let mut psf = vec![0.0; 64 * 64];
    for (index, bytes) in core.as_chunks::<4>().0.iter().enumerate() {
        let x = 23 + index / 19;
        let y = 23 + index % 19;
        psf[x * 64 + y] = f32::from_le_bytes(*bytes);
    }
    let arcsec = std::f64::consts::PI / 648_000.0;
    let cell = [arcsec; 2];
    let beam = casa_imaging_deconvolution::fit_restoring_beam(&psf, [64, 64], cell, 0.35)
        .expect("T48 beam");
    assert!(
        (beam.major_fwhm_rad() / arcsec - 7.718_821).abs() < 1e-5,
        "{beam:?}"
    );
    assert!((beam.minor_fwhm_rad() / arcsec - 0.889_205).abs() < 1e-5);
    assert!((beam.position_angle_rad().to_degrees() - 27.795_010).abs() < 1e-5);
}

#[test]
fn restoring_beam_deconvolution_preserves_axis_aligned_covariance() {
    use casa_imaging_deconvolution::RestoringBeam;
    let source = RestoringBeam::new(4.0e-6, 2.0e-6, 0.1).unwrap();
    let target = RestoringBeam::new(5.0e-6, 3.0e-6, 0.1).unwrap();
    let smoothing = target
        .deconvolving_beam(source)
        .expect("deconvolution")
        .expect("nonzero smoothing beam");
    assert!(
        (source.major_fwhm_rad().hypot(smoothing.major_fwhm_rad()) - target.major_fwhm_rad()).abs()
            < 1.0e-15
    );
    assert!(
        (source.minor_fwhm_rad().hypot(smoothing.minor_fwhm_rad()) - target.minor_fwhm_rad()).abs()
            < 1.0e-15
    );
}
