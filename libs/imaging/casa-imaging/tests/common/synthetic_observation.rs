// SPDX-License-Identifier: LGPL-3.0-or-later
//! A synthetic observation of a point and a Gaussian, which the admission
//! and worker-fit laws image.

use std::path::{Path, PathBuf};

use casa_simulation::synthetic::{
    AnalyticComponent, AnalyticSpectrum, Field, ObservationRequest, SkyModel, SpectralSetup,
    generate, tutorial_vla_a_antennas,
};

/// Cell of every image of the observation; the natural beam spans about
/// four.
pub const CELL_ARCSEC: f64 = 0.012;

/// A point and a Gaussian observed by a short VLA-A Q-band track in
/// `channels` 128 MHz channels.
pub fn observation(root: &Path, channels: usize) -> PathBuf {
    observation_as(root, channels, "VLA")
}

/// [`observation`] recorded as `telescope`'s, the ALMA one with 12 m dishes
/// on the VLA-A pads: the mosaic gridder's beams are ALMA's.
pub fn observation_as(root: &Path, channels: usize, telescope: &str) -> PathBuf {
    synthesise(root, channels, telescope, false, 1, 1)
}

/// [`observation_as`] across `fields` pointings clustered around its phase
/// centre (#1085).
#[allow(
    dead_code,
    reason = "not every law that shares this fixture reads multiple fields"
)]
pub fn multi_field_observation_as(
    root: &Path,
    channels: usize,
    fields: usize,
    telescope: &str,
) -> PathBuf {
    synthesise(root, channels, telescope, false, 1, fields)
}

/// [`observation_as`] with a `POINTING` row per antenna and integration,
/// towards its one field at the same phase centre, so `usepointing` finds
/// every time covered.
#[allow(
    dead_code,
    reason = "not every law that shares this fixture reads pointing"
)]
pub fn pointed_observation_as(root: &Path, channels: usize, telescope: &str) -> PathBuf {
    synthesise(root, channels, telescope, true, 1, 1)
}

/// [`observation`] with a second window of as many channels, starting where
/// the first ends.
#[allow(
    dead_code,
    reason = "not every law that shares this fixture reads two windows"
)]
pub fn two_window_observation(root: &Path, channels: usize) -> PathBuf {
    synthesise(root, channels, "VLA", false, 2, 1)
}

fn synthesise(
    root: &Path,
    channels: usize,
    telescope: &str,
    pointed: bool,
    windows: usize,
    fields: usize,
) -> PathBuf {
    assert!(
        fields >= 1,
        "synthetic observation requires at least one field"
    );
    let suffix = if fields > 1 {
        format!("-{fields}f")
    } else {
        String::new()
    };
    let measurement_set = root.join(format!("admission-{telescope}{suffix}.ms"));
    let mut antennas = tutorial_vla_a_antennas();
    if telescope == "ALMA" {
        for antenna in &mut antennas {
            antenna.dish_diameter_m = 12.0;
        }
    }
    let mut request =
        ObservationRequest::vla_ppdisk(root.join("unused.fits"), &measurement_set, antennas);
    request.telescope_name = telescope.to_string();
    let cell_rad = (CELL_ARCSEC / 3_600.0_f64).to_radians();
    if fields > 1 {
        let [ra0, dec0] = request.phase_center_rad;
        request.fields = (0..fields)
            .map(|i| {
                let offset = (i as f64 - (fields - 1) as f64 / 2.0) * 10.0 * cell_rad;
                Field {
                    name: format!("field-{i}"),
                    phase_center_rad: [ra0 + offset, dec0 + 0.5 * offset],
                }
            })
            .collect();
    } else if pointed {
        request.fields = vec![Field {
            name: request.field_name.clone(),
            phase_center_rad: request.phase_center_rad,
        }];
    }
    request.duration_seconds = 600.0;
    request.integration_seconds = 60.0;
    request.spectral_windows = (0..windows)
        .map(|window| SpectralSetup {
            name: format!("admission-{window}"),
            start_frequency_hz: 44.0e9 + (window * channels) as f64 * 128.0e6,
            channel_width_hz: 128.0e6,
            channel_count: channels,
        })
        .collect();
    let spectrum = |flux_jy: f64, spectral_index: f64| AnalyticSpectrum {
        flux_jy,
        spectral_index,
        reference_frequency_hz: Some(44.2e9),
        line_peak_jy: 0.0,
        line_center_fraction: 0.5,
        line_sigma_fraction: 0.1,
        absorption_peak_jy: 0.0,
        absorption_center_fraction: 0.5,
        absorption_sigma_fraction: 0.1,
    };
    request.model = Some(SkyModel::AnalyticComponents {
        path: None,
        schema_version: Some(1),
        name: Some("admission".to_string()),
        components: vec![
            AnalyticComponent::Point {
                name: Some("point".to_string()),
                l_rad: -20.0 * cell_rad,
                m_rad: 12.0 * cell_rad,
                spectrum: spectrum(1.0, -0.7),
            },
            AnalyticComponent::Gaussian {
                name: Some("gaussian".to_string()),
                l_rad: 30.0 * cell_rad,
                m_rad: -25.0 * cell_rad,
                major_fwhm_rad: 8.0 * cell_rad,
                minor_fwhm_rad: 8.0 * cell_rad,
                position_angle_rad: 0.0,
                spectrum: spectrum(0.5, 0.0),
            },
        ],
    });
    generate(&request).expect("synthesise the admission MS");
    measurement_set
}
