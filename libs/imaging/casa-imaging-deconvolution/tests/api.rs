// SPDX-License-Identifier: LGPL-3.0-or-later

mod laws;
mod major_cycle;
mod mem_laws;
mod model_lifecycle;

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
