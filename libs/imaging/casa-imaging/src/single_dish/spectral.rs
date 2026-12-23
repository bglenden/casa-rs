// SPDX-License-Identifier: LGPL-3.0-or-later
//! Spectral axis construction, Doppler frame tracking, channel resampling, and
//! Stokes selection for single-dish (`tsdimaging`) imaging.
//!
//! Mirrors CASA's `SynthesisParamsImage::getImFreq`, `FTMachine::matchChannel`,
//! `FTMachine::matchPol`, `FTMachine::setSpectralFlag`, and
//! `FTMachine::interpolateFrequencyTogrid` (`TransformMachines2/FTMachine.cc`).

use std::ops::Range;
use std::sync::Arc;

use casa_coordinates::{Coordinate, DirectionCoordinate, SpectralCoordinate, StokesType};
use casa_core::Correlation;
use casa_core::measures::MeasuresProvider;
use casa_core::measures::direction::MDirection;
use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::epoch::MEpoch;
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_core::quanta::{Quantity, Unit};
use casa_imaging_singledish::FlagMerge;
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::{
    CubeAxisConfig, CubeAxisValue, CubeInterpolation, CubeSpecMode, CubeSpectralSetup,
    RegridQuantity, RegridRequest, casa_data_channel_frequencies, combine_spectral_windows,
};
use casa_observation::{Catalogue, FieldId, PartitionEntry, PartitionId};
use serde_json::Value;

use super::{TotalPowerError, failure};

/// Single-dish spectral axis definition mode (`tsdimaging` `mode` parameter).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SpectralMode {
    /// Channel-index gridding (`mode='channel'`).
    #[default]
    Channel,
    /// Frequency-spaced gridding (`mode='frequency'`).
    Frequency,
    /// Velocity-spaced gridding (`mode='velocity'`).
    Velocity,
}

impl SpectralMode {
    /// Parse CASA's `mode` string (`"channel"`, `"frequency"`, `"velocity"`).
    ///
    /// # Errors
    /// Unknown spectral gridding mode.
    pub fn parse(text: &str) -> Result<Self, TotalPowerError> {
        match text.trim().to_ascii_lowercase().as_str() {
            "" | "channel" => Ok(Self::Channel),
            "frequency" => Ok(Self::Frequency),
            "velocity" => Ok(Self::Velocity),
            other => Err(failure(format!(
                "unsupported spectral mode {other:?}; expected channel, frequency or velocity"
            ))),
        }
    }
}

/// Spectral regridding specification resolved from CASA `tsdimaging` parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct SpectralGridSpec {
    /// Spectral gridding mode (`channel`, `frequency`, `velocity`).
    pub mode: SpectralMode,
    /// Requested output frame; `None` selects CASA's default (`LSRK` for `cube`).
    pub outframe: Option<FrequencyRef>,
    /// Velocity definition (`RADIO`, `Z` for optical, `BETA` for relativistic/true).
    pub veltype: DopplerRef,
    /// Optional start value (channel index, frequency in Hz, or velocity in m/s).
    pub start: Option<CubeAxisValue>,
    /// Optional channel width (channel count, frequency in Hz, or velocity in m/s).
    pub width: Option<CubeAxisValue>,
    /// Output channel count; `None` derives from the selected band (`nchan=-1`).
    pub nchan: Option<usize>,
    /// Spectral interpolation kernel (`nearest`, `linear`, `cubic`).
    pub interpolation: CubeInterpolation,
    /// Spectral cube mode (`cube` or `cubedata`).
    pub specmode: CubeSpecMode,
}

impl Default for SpectralGridSpec {
    fn default() -> Self {
        Self {
            mode: SpectralMode::Channel,
            outframe: None,
            veltype: DopplerRef::RADIO,
            start: Some(CubeAxisValue::Channel(0)),
            width: Some(CubeAxisValue::Channel(1)),
            nchan: None,
            interpolation: CubeInterpolation::Linear,
            specmode: CubeSpecMode::Cube,
        }
    }
}

/// Output polarization planes and flag-merging policy (`tsdimaging` `stokes`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StokesSelection {
    /// Output polarization planes in axis order.
    pub planes: Vec<StokesType>,
    /// How correlation flags combine per channel (`AnyCorrelation` for `I`).
    pub flag_merge: FlagMerge,
}

impl Default for StokesSelection {
    fn default() -> Self {
        Self::stokes_i()
    }
}

impl StokesSelection {
    /// Standard single-dish Stokes I selection.
    #[must_use]
    pub fn stokes_i() -> Self {
        Self {
            planes: vec![StokesType::I],
            flag_merge: FlagMerge::AnyCorrelation,
        }
    }

    /// Parse CASA `tsdimaging`'s `stokes` selector.
    ///
    /// Supports `""` / `"none"` / `"I"`, `"pseudoI"`, `"XX"`, `"YY"`,
    /// `"XXYY"`, `"RR"`, `"LL"`, and `"RRLL"`.
    ///
    /// # Errors
    /// Unsupported or invalid Stokes selector.
    pub fn parse(text: &str) -> Result<Self, TotalPowerError> {
        let trimmed = text.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("none")
            || trimmed.eq_ignore_ascii_case("I")
        {
            return Ok(Self::stokes_i());
        }
        if trimmed.eq_ignore_ascii_case("pseudoI") {
            return Ok(Self {
                planes: vec![StokesType::I],
                flag_merge: FlagMerge::PerCorrelation,
            });
        }
        let planes = match trimmed.to_ascii_uppercase().as_str() {
            "XX" => vec![StokesType::XX],
            "YY" => vec![StokesType::YY],
            "XXYY" => vec![StokesType::XX, StokesType::YY],
            "RR" => vec![StokesType::RR],
            "LL" => vec![StokesType::LL],
            "RRLL" => vec![StokesType::RR, StokesType::LL],
            _ => {
                return Err(failure(format!(
                    "unsupported single-dish stokes selector {trimmed:?}; expected I, pseudoI, \
                     XX, YY, XXYY, RR, LL or RRLL"
                )));
            }
        };
        Ok(Self {
            planes,
            flag_merge: FlagMerge::PerCorrelation,
        })
    }

    /// Map input MS correlations to output polarization planes (`FTMachine::matchPol`).
    ///
    /// # Errors
    /// Full-Stokes (`>2` correlations), non-parallel hands, or no matching
    /// correlation for the requested output planes.
    pub fn correlation_map(
        &self,
        correlations: &[Correlation],
    ) -> Result<Vec<Option<usize>>, TotalPowerError> {
        if !(1..=2).contains(&correlations.len())
            || correlations.iter().any(|c| {
                !matches!(
                    c,
                    Correlation::XX
                        | Correlation::YY
                        | Correlation::RR
                        | Correlation::LL
                        | Correlation::I
                )
            })
        {
            return Err(failure(
                "single-dish Stokes I imaging requires one or two parallel hands",
            ));
        }
        let mut map = vec![None; correlations.len()];
        let mut found = false;
        for (idx, corr) in correlations.iter().enumerate() {
            let stokes = match corr {
                Correlation::I => StokesType::I,
                Correlation::XX => StokesType::XX,
                Correlation::YY => StokesType::YY,
                Correlation::RR => StokesType::RR,
                Correlation::LL => StokesType::LL,
                _ => continue,
            };
            if let Some(plane) = self.planes.iter().position(|&p| p == stokes) {
                map[idx] = Some(plane);
                found = true;
            }
        }
        if !found && self.planes == [StokesType::I] {
            for (idx, corr) in correlations.iter().enumerate() {
                if matches!(
                    corr,
                    Correlation::XX | Correlation::YY | Correlation::RR | Correlation::LL
                ) {
                    map[idx] = Some(0);
                    found = true;
                }
            }
        }
        if !found {
            return Err(failure(format!(
                "Cannot find polarization map for stokes {:?} from correlations {:?}",
                self.planes, correlations
            )));
        }
        Ok(map)
    }
}

/// Parse CASA's `outframe` string into an optional [`FrequencyRef`].
///
/// Empty text returns `Ok(None)`, meaning CASA's default frame (`LSRK` in cube mode).
///
/// # Errors
/// Unrecognized spectral reference frame.
pub fn parse_outframe(text: &str) -> Result<Option<FrequencyRef>, TotalPowerError> {
    match text.trim().to_ascii_uppercase().as_str() {
        "" => Ok(None),
        "LSRK" => Ok(Some(FrequencyRef::LSRK)),
        "LSRD" => Ok(Some(FrequencyRef::LSRD)),
        "BARY" => Ok(Some(FrequencyRef::BARY)),
        "GEO" => Ok(Some(FrequencyRef::GEO)),
        "TOPO" => Ok(Some(FrequencyRef::TOPO)),
        "GALACTO" => Ok(Some(FrequencyRef::GALACTO)),
        "LGROUP" => Ok(Some(FrequencyRef::LGROUP)),
        "CMB" => Ok(Some(FrequencyRef::CMB)),
        "REST" => Ok(Some(FrequencyRef::REST)),
        other => Err(failure(format!("unsupported outframe {other:?}"))),
    }
}

/// Parse CASA's `veltype` string into a [`DopplerRef`].
///
/// # Errors
/// Unrecognized velocity convention.
pub fn parse_veltype(text: &str) -> Result<DopplerRef, TotalPowerError> {
    match text.trim().to_ascii_lowercase().as_str() {
        "" | "radio" => Ok(DopplerRef::RADIO),
        "optical" | "z" => Ok(DopplerRef::Z),
        "relativistic" | "true" | "beta" => Ok(DopplerRef::BETA),
        other => Err(failure(format!(
            "unsupported veltype {other:?}; expected radio, optical, true or relativistic"
        ))),
    }
}

/// Parse CASA's `interpolation` string into [`CubeInterpolation`].
///
/// # Errors
/// Unrecognized interpolation method.
pub fn parse_interpolation(text: &str) -> Result<CubeInterpolation, TotalPowerError> {
    match text.trim().to_ascii_lowercase().as_str() {
        "" | "linear" => Ok(CubeInterpolation::Linear),
        "nearest" => Ok(CubeInterpolation::Nearest),
        "cubic" => Ok(CubeInterpolation::Cubic),
        other => Err(failure(format!("unsupported interpolation {other:?}"))),
    }
}

/// Parse CASA's `specmode` string into [`CubeSpecMode`].
///
/// # Errors
/// Unsupported or unrecognized `specmode`.
pub fn parse_specmode(text: &str) -> Result<CubeSpecMode, TotalPowerError> {
    match text.trim().to_ascii_lowercase().as_str() {
        "" | "cube" => Ok(CubeSpecMode::Cube),
        "cubedata" => Ok(CubeSpecMode::Cubedata),
        "cubesource" => Err(TotalPowerError::Unsupported {
            behavior: "specmode='cubesource'",
            issue: 938,
        }),
        other => Err(failure(format!("unsupported specmode {other:?}"))),
    }
}

/// Parse `start` or `width` according to CASA `task_tsdimaging._configure_spectral_axis`.
///
/// In `frequency` and `velocity` modes, the task's integer channel defaults
/// (`start=0`, `width=1`) map to `None` (unset), and bare numbers default to
/// `Hz` or `km/s` respectively.
///
/// # Errors
/// Incompatible unit, invalid quantity syntax, or zero width.
pub fn parse_axis_value(
    mode: SpectralMode,
    name: &str,
    value: &Value,
) -> Result<Option<CubeAxisValue>, TotalPowerError> {
    match mode {
        SpectralMode::Channel => parse_channel_axis_value(name, value),
        SpectralMode::Frequency => parse_quantity_axis_value(mode, name, value, "Hz", 1.0),
        SpectralMode::Velocity => parse_quantity_axis_value(mode, name, value, "m/s", 1_000.0),
    }
}

fn parse_channel_axis_value(
    name: &str,
    value: &Value,
) -> Result<Option<CubeAxisValue>, TotalPowerError> {
    if value == "" {
        return Ok(Some(CubeAxisValue::Channel(if name == "width" {
            1
        } else {
            0
        })));
    }
    let parsed = value
        .as_i64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
        .ok_or_else(|| failure(format!("Invalid unit for {name} in mode channel: {value}")))?;
    let channel = i32::try_from(parsed)
        .map_err(|_| failure(format!("{name} channel value {parsed} is out of range")))?;
    if name == "width" && channel == 0 {
        return Err(failure("channel width must not be zero"));
    }
    Ok(Some(CubeAxisValue::Channel(channel)))
}

fn parse_quantity_axis_value(
    mode: SpectralMode,
    name: &str,
    value: &Value,
    target_unit: &str,
    bare_scale: f64,
) -> Result<Option<CubeAxisValue>, TotalPowerError> {
    if let Some(text) = value.as_str() {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        if let Ok(number) = trimmed.parse::<f64>() {
            return make_quantity_axis_value(mode, name, number * bare_scale);
        }
        let q = Quantity::read(trimmed).map_err(|_| {
            failure(format!(
                "Invalid unit for {name} in mode {:?}: {trimmed}",
                mode
            ))
        })?;
        let unit = Unit::new(target_unit).map_err(failure)?;
        if !q.unit().conformant(&unit) {
            return Err(failure(format!(
                "Invalid unit for {name} in mode {:?}: {trimmed}",
                mode
            )));
        }
        let converted = q.get_value_in(&unit).map_err(failure)?;
        return make_quantity_axis_value(mode, name, converted);
    }
    // CASA task_tsdimaging.py treats integer defaults start=0 / width=1 as unset
    // when mode is 'frequency' or 'velocity'.
    if (name == "start" && value.as_i64() == Some(0))
        || (name == "width" && value.as_i64() == Some(1))
    {
        return Ok(None);
    }
    if let Some(number) = value.as_f64() {
        return make_quantity_axis_value(mode, name, number * bare_scale);
    }
    Err(failure(format!(
        "Invalid value for {name} in mode {:?}: {value}",
        mode
    )))
}

fn make_quantity_axis_value(
    mode: SpectralMode,
    name: &str,
    value: f64,
) -> Result<Option<CubeAxisValue>, TotalPowerError> {
    if !value.is_finite() {
        return Err(failure(format!("{name} must be finite")));
    }
    if name == "width" && value == 0.0 {
        return Err(failure("spectral width must not be zero"));
    }
    Ok(Some(match mode {
        SpectralMode::Frequency => CubeAxisValue::FrequencyHz {
            hz: value,
            frame: None,
        },
        SpectralMode::Velocity => CubeAxisValue::VelocityMs {
            ms: value,
            frame: None,
        },
        SpectralMode::Channel => unreachable!("handled by parse_channel_axis_value"),
    }))
}

/// Spectral window axes (frequencies and widths) from one observation.
pub(super) struct WindowAxis {
    pub frequencies_hz: Vec<f64>,
    pub widths_hz: Vec<f64>,
}

/// Compiled output spectral grid ready for both WCS publication and streaming
/// per-timestamp channel resampling.
#[derive(Debug, Clone)]
pub(super) struct ResolvedSpectralAxis {
    pub gridding_centres_hz: Vec<f64>,
    pub gridding_increment_hz: f64,
    pub gridding_widths_hz: Vec<f64>,
    pub tabular: bool,
    pub interpolation: CubeInterpolation,
    pub specmode: CubeSpecMode,
    pub is_identity_native: bool,
    pub native_channel_range: Option<Range<usize>>,
    pub coordinate: SpectralCoordinate,
}

impl ResolvedSpectralAxis {
    /// Number of output spectral channels.
    #[must_use]
    pub fn nchan(&self) -> usize {
        self.gridding_centres_hz.len()
    }

    /// Reference frequency of the first output channel in Hz (for PB kernel setup).
    #[must_use]
    pub fn reference_frequency_hz(&self) -> f64 {
        self.coordinate.reference_value()[0]
    }

    /// Build a native-channel axis directly from `channels` without regridding.
    pub fn from_native_channels(
        catalogue: &Catalogue,
        partitions: &[PartitionId],
        channels: Range<usize>,
        rest_frequency_hz: f64,
    ) -> Result<Self, TotalPowerError> {
        let entry = catalogue.partition(partitions[0]);
        if channels.is_empty() || channels.end > entry.frequencies_hz.len() {
            return Err(failure(
                "channel selection is outside the input spectral window",
            ));
        }
        let frequencies = &entry.frequencies_hz[channels.clone()];
        let widths = &entry.channel_widths_hz[channels.clone()];
        let step = widths[0];
        if frequencies
            .windows(2)
            .any(|v| ((v[1] - v[0]) - step).abs() > step.abs() * 1e-8)
        {
            return Err(failure(
                "nonuniform spectral channels require regridding; see #938",
            ));
        }
        for &id in partitions {
            let current = catalogue.partition(id);
            if current.frequency_frame != entry.frequency_frame
                || current.frequencies_hz != entry.frequencies_hz
            {
                return Err(failure(
                    "spectral regridding between different windows is not implemented; see #938",
                ));
            }
        }
        let coordinate = SpectralCoordinate::new(
            entry.frequency_frame,
            frequencies[0],
            step,
            0.0,
            rest_frequency_hz,
        );
        Ok(Self {
            gridding_centres_hz: frequencies.to_vec(),
            gridding_increment_hz: step,
            gridding_widths_hz: widths.iter().map(|w| w.abs()).collect(),
            tabular: false,
            interpolation: CubeInterpolation::Nearest,
            specmode: CubeSpecMode::Cubedata,
            is_identity_native: true,
            native_channel_range: Some(channels),
            coordinate,
        })
    }

    /// Build CASA's output spectral axis from a [`SpectralGridSpec`].
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        spec: &SpectralGridSpec,
        ref_catalogue: &Catalogue,
        ref_windows: &[WindowAxis],
        ref_source_frame: FrequencyRef,
        anchor_epoch: Option<&MEpoch>,
        anchor_field: FieldId,
        direction: &DirectionCoordinate,
        rest_frequency_hz: f64,
        all_partitions_identical_to_ref: bool,
        has_channel_subselection: bool,
        measures: &Arc<dyn MeasuresProvider>,
    ) -> Result<Self, TotalPowerError> {
        let output_freq_ref = match spec.specmode {
            CubeSpecMode::Cubedata => ref_source_frame,
            CubeSpecMode::Cube => spec.outframe.unwrap_or(FrequencyRef::LSRK),
        };
        let (data_frequencies_hz, data_widths_hz) = match ref_windows {
            [] => return Err(failure("no selected spectral windows")),
            [single] => (single.frequencies_hz.clone(), single.widths_hz.clone()),
            many => {
                let slices: Vec<(&[f64], &[f64])> = many
                    .iter()
                    .map(|w| (w.frequencies_hz.as_slice(), w.widths_hz.as_slice()))
                    .collect();
                combine_spectral_windows(&slices).map_err(failure)?
            }
        };

        if let Some(native) = try_build_identity_native(
            spec,
            &data_frequencies_hz,
            &data_widths_hz,
            ref_windows.len(),
            ref_source_frame,
            output_freq_ref,
            rest_frequency_hz,
            all_partitions_identical_to_ref,
            has_channel_subselection,
        )? {
            return Ok(native);
        }

        let engine =
            MsCalEngine::from_catalogue(ref_catalogue, Arc::clone(measures)).map_err(failure)?;
        let anchor_time_mjd_s = anchor_epoch.map_or(0.0, |e| e.value().as_mjd() * 86_400.0);
        let center = direction.reference_value();
        let phase_center = MDirection::from_angles(center[0], center[1], direction.direction_ref());
        let anchor_frame = engine
            .spectral_frame_observatory_direction(anchor_time_mjd_s, phase_center.clone())
            .map_err(failure)?;

        let (output_freqs_hz, output_widths_hz, output_table_hz) =
            if spec.mode != SpectralMode::Channel && spec.start.is_none() && spec.width.is_none() {
                build_unset_quantity_axis(
                    spec,
                    ref_source_frame,
                    output_freq_ref,
                    &data_frequencies_hz,
                    &data_widths_hz,
                    rest_frequency_hz,
                    &anchor_frame,
                )?
            } else {
                let axis_config = CubeAxisConfig {
                    specmode: spec.specmode,
                    outframe: output_freq_ref,
                    veltype: spec.veltype,
                    interpolation: spec.interpolation,
                    rest_frequency_hz: Some(rest_frequency_hz),
                    start: spec.start.clone(),
                    width: spec.width.clone(),
                    selected_band_hz: None,
                };
                let setup = CubeSpectralSetup::for_casa_cube_axis(
                    ref_source_frame,
                    &data_frequencies_hz,
                    &data_widths_hz,
                    spec.nchan,
                    &axis_config,
                    anchor_time_mjd_s,
                    anchor_field.0 as usize,
                    Some(phase_center),
                    &engine,
                )
                .map_err(failure)?;
                (
                    setup.output_channel_frequencies_hz,
                    setup.output_channel_widths_hz,
                    setup.output_channel_table_hz,
                )
            };

        if output_freqs_hz.is_empty() {
            return Err(failure("output spectral axis has zero channels"));
        }
        let non_linear_veltype = matches!(spec.veltype, DopplerRef::Z | DopplerRef::BETA);
        let table_for_wcs = output_table_hz.or_else(|| {
            (non_linear_veltype && output_freqs_hz.len() > 1).then(|| output_freqs_hz.clone())
        });
        let tabular = table_for_wcs.is_some();
        let first_hz = output_freqs_hz[0];
        let increment_hz = if output_freqs_hz.len() > 1 {
            output_freqs_hz[1] - first_hz
        } else {
            let w = output_widths_hz[0];
            if spec.mode == SpectralMode::Velocity
                && !matches!(spec.width, Some(CubeAxisValue::VelocityMs { ms, .. }) if ms < 0.0)
            {
                -w.abs()
            } else {
                w
            }
        };
        if !increment_hz.is_finite() || increment_hz == 0.0 {
            return Err(failure(
                "output spectral increment must be finite and nonzero",
            ));
        }

        let mut coordinate = if let Some(table) = &table_for_wcs {
            let last = table.len() - 1;
            let mean_step = (table[last] - table[0]) / last.max(1) as f64;
            SpectralCoordinate::from_tabular(
                output_freq_ref,
                (0..table.len()).map(|i| i as f64).collect(),
                table.clone(),
                table[0],
                mean_step,
                0.0,
                rest_frequency_hz,
            )
            .map_err(failure)?
        } else {
            SpectralCoordinate::new(
                output_freq_ref,
                first_hz,
                increment_hz,
                0.0,
                rest_frequency_hz,
            )
        };
        if spec.specmode == CubeSpecMode::Cubedata && output_freq_ref != FrequencyRef::REST {
            coordinate = coordinate.with_undefined_frame();
        }

        // CASA FTMachine::initMaps converts the image frequency axis into LSRK
        // at the reference epoch/position/direction for cube-mode gridding.
        let gridding_scale = if spec.specmode == CubeSpecMode::Cube
            && output_freq_ref != FrequencyRef::LSRK
            && output_freq_ref != FrequencyRef::REST
        {
            casa_core::measures::PreparedFrequencyConversion::new(
                output_freq_ref,
                FrequencyRef::LSRK,
                Some(&anchor_frame),
                Some(&anchor_frame),
            )
            .map_err(failure)?
            .convert_hz(1.0)
        } else {
            1.0
        };
        let gridding_centres_hz: Vec<f64> = output_freqs_hz
            .iter()
            .map(|&f| f * gridding_scale)
            .collect();
        let gridding_widths_hz: Vec<f64> = output_widths_hz
            .iter()
            .map(|&w| (w * gridding_scale).abs())
            .collect();
        let gridding_increment_hz = if gridding_centres_hz.len() > 1 {
            gridding_centres_hz[1] - gridding_centres_hz[0]
        } else {
            increment_hz * gridding_scale
        };

        Ok(Self {
            gridding_centres_hz,
            gridding_increment_hz,
            gridding_widths_hz,
            tabular,
            interpolation: spec.interpolation,
            specmode: spec.specmode,
            is_identity_native: false,
            native_channel_range: None,
            coordinate,
        })
    }

    /// Conservative source-channel range needed from `entry` to cover the output
    /// cube across any Earth-observatory Doppler shift (`±5e-4` relative margin
    /// plus a 4-channel halo). Returns `None` if the partition cannot overlap.
    pub fn partition_channel_range(&self, entry: &PartitionEntry) -> Option<Range<usize>> {
        if let Some(range) = &self.native_channel_range {
            return Some(range.clone());
        }
        let freqs = &entry.frequencies_hz;
        if freqs.is_empty() {
            return None;
        }
        let img_min = self
            .gridding_centres_hz
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let img_max = self
            .gridding_centres_hz
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let half_img = self.gridding_increment_hz.abs() * 0.5;
        let max_src_step = entry
            .channel_widths_hz
            .iter()
            .copied()
            .map(f64::abs)
            .fold(0.0_f64, f64::max);
        // Up to ±150 km/s Doppler shift covers Earth orbit + Solar motion + CMB/LGROUP margin.
        let doppler_margin = if self.specmode == CubeSpecMode::Cubedata
            || entry.frequency_frame == FrequencyRef::LSRK
        {
            0.0
        } else {
            img_max.abs() * 2.5e-3
        };
        let lo_hz = img_min - half_img - doppler_margin - 4.0 * max_src_step;
        let hi_hz = img_max + half_img + doppler_margin + 4.0 * max_src_step;

        let mut first = None::<usize>;
        let mut last = None::<usize>;
        for (idx, &f) in freqs.iter().enumerate() {
            if f >= lo_hz && f <= hi_hz {
                first.get_or_insert(idx);
                last = Some(idx);
            }
        }
        let (first, last) = (first?, last?);
        let start = first.saturating_sub(4);
        let end = (last + 5).min(freqs.len());
        Some(start..end)
    }
}

type OutputAxisVectors = (Vec<f64>, Vec<f64>, Option<Vec<f64>>);

/// Native identity fast path: channel mode with step 1, matching frame
/// (no Doppler shift), uniform spacing, and identical partitions.
#[allow(clippy::too_many_arguments)]
fn try_build_identity_native(
    spec: &SpectralGridSpec,
    data_frequencies_hz: &[f64],
    data_widths_hz: &[f64],
    window_count: usize,
    ref_source_frame: FrequencyRef,
    output_freq_ref: FrequencyRef,
    rest_frequency_hz: f64,
    all_partitions_identical_to_ref: bool,
    has_channel_subselection: bool,
) -> Result<Option<ResolvedSpectralAxis>, TotalPowerError> {
    if !(all_partitions_identical_to_ref
        && !has_channel_subselection
        && window_count == 1
        && spec.mode == SpectralMode::Channel
        && spec.veltype == DopplerRef::RADIO
        && output_freq_ref == ref_source_frame
        && spec
            .start
            .as_ref()
            .is_none_or(|v| matches!(v, CubeAxisValue::Channel(c) if *c >= 0))
        && matches!(spec.width, None | Some(CubeAxisValue::Channel(1)))
        && (spec.specmode == CubeSpecMode::Cubedata
            || output_freq_ref == FrequencyRef::LSRK
            || output_freq_ref == FrequencyRef::REST))
    {
        return Ok(None);
    }
    let start = match spec.start {
        Some(CubeAxisValue::Channel(c)) => c as usize,
        _ => 0,
    };
    let end = match spec.nchan {
        None => data_frequencies_hz.len(),
        Some(n) => start
            .checked_add(n)
            .ok_or_else(|| failure("channel selection overflow"))?,
    };
    if start >= end || end > data_frequencies_hz.len() {
        return Ok(None);
    }
    let step = data_widths_hz[start];
    let slice = &data_frequencies_hz[start..end];
    let uniform = slice
        .windows(2)
        .all(|v| ((v[1] - v[0]) - step).abs() <= step.abs() * 1e-8);
    if !uniform {
        return Ok(None);
    }
    let mut coord =
        SpectralCoordinate::new(output_freq_ref, slice[0], step, 0.0, rest_frequency_hz);
    if spec.specmode == CubeSpecMode::Cubedata && output_freq_ref != FrequencyRef::REST {
        coord = coord.with_undefined_frame();
    }
    Ok(Some(ResolvedSpectralAxis {
        gridding_centres_hz: slice.to_vec(),
        gridding_increment_hz: step,
        gridding_widths_hz: data_widths_hz[start..end].iter().map(|w| w.abs()).collect(),
        tabular: false,
        interpolation: spec.interpolation,
        specmode: spec.specmode,
        is_identity_native: true,
        native_channel_range: Some(start..end),
        coordinate: coord,
    }))
}

/// Handle `mode='frequency'` or `mode='velocity'` when both `start` and `width`
/// are unset (empty/`0`/`1` defaults): run CASA's `regridChanBounds` in the
/// requested quantity and enforce CASA's descending-frequency order for velocity.
fn build_unset_quantity_axis(
    spec: &SpectralGridSpec,
    source_frame: FrequencyRef,
    output_frame: FrequencyRef,
    data_frequencies_hz: &[f64],
    data_widths_hz: &[f64],
    rest_frequency_hz: f64,
    anchor_frame: &MeasFrame,
) -> Result<OutputAxisVectors, TotalPowerError> {
    let scale = if spec.specmode == CubeSpecMode::Cubedata || source_frame == output_frame {
        1.0
    } else {
        casa_core::measures::PreparedFrequencyConversion::new(
            source_frame,
            output_frame,
            Some(anchor_frame),
            Some(anchor_frame),
        )
        .map_err(failure)?
        .convert_hz(1.0)
    };
    let trans_freqs: Vec<f64> = data_frequencies_hz.iter().map(|&f| f * scale).collect();
    let trans_widths: Vec<f64> = data_widths_hz.iter().map(|&w| (w * scale).abs()).collect();
    let quantity = match spec.mode {
        SpectralMode::Frequency => RegridQuantity::Frequency,
        SpectralMode::Velocity if spec.veltype == DopplerRef::Z => RegridQuantity::OpticalVelocity,
        SpectralMode::Velocity => RegridQuantity::RadioVelocity,
        SpectralMode::Channel => unreachable!("channel mode uses CubeSpectralSetup"),
    };
    let req = RegridRequest {
        quantity,
        start: None,
        width: None,
        nchan: spec.nchan,
        rest_frequency_hz,
    };
    let mut axis = casa_data_channel_frequencies(&req, &trans_freqs, &trans_widths, usize::MAX)
        .map_err(failure)?;
    let want_descending = spec.mode == SpectralMode::Velocity;
    let is_descending = axis.centres_hz.first() > axis.centres_hz.last();
    if want_descending != is_descending {
        axis.centres_hz.reverse();
        for s in &mut axis.steps_hz {
            *s = -*s;
        }
    }
    let table = (quantity == RegridQuantity::OpticalVelocity).then(|| axis.centres_hz.clone());
    let widths = axis.steps_hz.iter().map(|s| s.abs()).collect();
    Ok((axis.centres_hz, widths, table))
}

/// One resampled spectral tap contributing into an output channel plane.
#[derive(Debug, Clone, Copy)]
pub(super) enum ResampleTap {
    /// Direct sample from one native channel (nearest or exact endpoint match).
    Single { out_ch: usize, src: usize },
    /// Linear interpolation between adjacent native channels `left` and `right`.
    Linear {
        out_ch: usize,
        left: usize,
        right: usize,
        right_factor: f32,
    },
    /// Cubic 4-point Lagrange interpolation with interior bracket `(left, right)`.
    Cubic {
        out_ch: usize,
        indices: [usize; 4],
        weights: [f32; 4],
        left: usize,
        right: usize,
        right_factor: f32,
    },
}

/// Precompiled resampling taps for one unique `(timestamp, field)` in a batch.
#[derive(Debug, Default)]
pub(super) struct TimestampResampler {
    pub taps: Vec<ResampleTap>,
    /// True when CASA bypasses `InterpolateArray1D` (nearest, 1-ch image, or 1-ch MS).
    pub bypassed_interp: bool,
}

impl TimestampResampler {
    /// Compile CASA `FTMachine::matchChannel` + `interpolateFrequencyTogrid`
    /// resampling taps for a native channel spectrum shifted by `doppler_scale`.
    pub fn compile(
        axis: &ResolvedSpectralAxis,
        native_freqs_hz: &[f64],
        doppler_scale: f64,
    ) -> Self {
        let n_in = native_freqs_hz.len();
        let n_out = axis.gridding_centres_hz.len();
        if n_in == 0 || n_out == 0 {
            return Self::default();
        }
        let shifted: Vec<f64> = if (doppler_scale - 1.0).abs() == 0.0 {
            native_freqs_hz.to_vec()
        } else {
            native_freqs_hz.iter().map(|&f| f * doppler_scale).collect()
        };

        // CASA bypasses interpolation for single-channel image, single-channel
        // spectrum, or nearest-neighbour mode (`FTMachine.cc:702`).
        if n_out == 1 || n_in == 1 || axis.interpolation == CubeInterpolation::Nearest {
            let mut taps = Vec::with_capacity(n_in);
            for (src, &f) in shifted.iter().enumerate() {
                if let Some(out_ch) = nearest_output_channel(axis, f) {
                    taps.push(ResampleTap::Single { out_ch, src });
                }
            }
            return Self {
                taps,
                bypassed_interp: true,
            };
        }

        // Build CASA's fine frequency grid (`FTMachine.cc:724-818`).
        let vis_step = shifted[1] - shifted[0];
        let img_step = axis.gridding_increment_hz.abs();
        if !vis_step.is_finite() || vis_step == 0.0 {
            return Self::default();
        }
        let ascending = shifted[n_in - 1] >= shifted[0];
        let (vis_min, vis_max) = if ascending {
            (shifted[0], shifted[n_in - 1])
        } else {
            (shifted[n_in - 1], shifted[0])
        };

        let fine_points = build_fine_grid_points(axis, vis_step, img_step, vis_min, vis_max);
        let mut taps = Vec::with_capacity(fine_points.len());
        for (freq_hz, out_ch) in fine_points {
            if let Some(tap) =
                compile_point_tap(&shifted, ascending, freq_hz, out_ch, axis.interpolation)
            {
                taps.push(tap);
            }
        }
        Self {
            taps,
            bypassed_interp: false,
        }
    }
}

fn nearest_output_channel(axis: &ResolvedSpectralAxis, freq_hz: f64) -> Option<usize> {
    if !freq_hz.is_finite() {
        return None;
    }
    let centres = &axis.gridding_centres_hz;
    if centres.len() == 1 {
        let half = axis.gridding_widths_hz[0] * 0.5;
        return ((freq_hz - centres[0]).abs() <= half).then_some(0);
    }
    if !axis.tabular {
        let c = (freq_hz - centres[0]) / axis.gridding_increment_hz;
        let pixel = (c + 0.5).floor() as isize;
        return (pixel >= 0 && (pixel as usize) < centres.len()).then_some(pixel as usize);
    }
    let (best, best_diff) = centres
        .iter()
        .enumerate()
        .map(|(i, &c)| (i, (c - freq_hz).abs()))
        .min_by(|a, b| a.1.total_cmp(&b.1))?;
    let half = axis.gridding_widths_hz.get(best).copied().unwrap_or(0.0) * 0.5;
    (best_diff <= half).then_some(best)
}

fn build_fine_grid_points(
    axis: &ResolvedSpectralAxis,
    vis_step: f64,
    img_step: f64,
    vis_min: f64,
    vis_max: f64,
) -> Vec<(f64, usize)> {
    let centres = &axis.gridding_centres_hz;
    let width = img_step / vis_step.abs();
    if width <= 1.0 {
        return centres
            .iter()
            .enumerate()
            .filter_map(|(j, &f)| (f >= vis_min && f <= vis_max).then_some((f, j)))
            .collect();
    }
    let per_output = (width.floor() as usize).max(1);
    let fine_abs = img_step / per_output as f64;
    let half_img = img_step * 0.5;

    if !axis.tabular {
        let mut points = Vec::with_capacity(centres.len() * per_output);
        for (j, &centre) in centres.iter().enumerate() {
            if centre + half_img < vis_min || centre - half_img > vis_max {
                continue;
            }
            let lo_edge = centre - half_img;
            for k in 0..per_output {
                let f = if vis_step > 0.0 {
                    lo_edge + (k as f64 + 0.5) * fine_abs
                } else {
                    (centre + half_img) - (k as f64 + 0.5) * fine_abs
                };
                if f >= vis_min && f <= vis_max {
                    points.push((f, j));
                }
            }
        }
        return points;
    }

    // Tabular axis (e.g. optical velocity): match FTMachine.cc:748-806.
    let img_min = centres[0].min(centres[centres.len() - 1]);
    let img_max = centres[0].max(centres[centres.len() - 1]);
    if img_min - half_img > vis_max || img_max + half_img < vis_min {
        return Vec::new();
    }
    let step = fine_abs.copysign(vis_step);
    let start_edge = (half_img - fine_abs * 0.5).copysign(step);
    let first = (if step > 0.0 { img_min } else { img_max }) - start_edge;
    let count = ((img_max - img_min + img_step) / fine_abs).ceil() as usize + 2;
    let mut points = Vec::with_capacity(count);
    for k in 0..count {
        let f = first + k as f64 * step;
        if f < vis_min || f > vis_max {
            continue;
        }
        let mut matched = None;
        for (j, &c) in centres.iter().enumerate() {
            if f >= c - half_img && f < c + half_img {
                matched = Some(j);
            }
        }
        if let Some(j) = matched {
            points.push((f, j));
        }
    }
    points
}

fn compile_point_tap(
    shifted: &[f64],
    ascending: bool,
    freq_hz: f64,
    out_ch: usize,
    interpolation: CubeInterpolation,
) -> Option<ResampleTap> {
    let n = shifted.len();
    // Binary search for bracketing interval [left, left + 1].
    let idx = if ascending {
        if freq_hz < shifted[0] || freq_hz > shifted[n - 1] {
            return None;
        }
        let pos = shifted.partition_point(|&f| f < freq_hz);
        if pos == 0 {
            return Some(ResampleTap::Single { out_ch, src: 0 });
        }
        if pos >= n {
            return Some(ResampleTap::Single { out_ch, src: n - 1 });
        }
        pos - 1
    } else {
        if freq_hz > shifted[0] || freq_hz < shifted[n - 1] {
            return None;
        }
        let pos = shifted.partition_point(|&f| f > freq_hz);
        if pos == 0 {
            return Some(ResampleTap::Single { out_ch, src: 0 });
        }
        if pos >= n {
            return Some(ResampleTap::Single { out_ch, src: n - 1 });
        }
        pos - 1
    };
    let left = idx;
    let right = idx + 1;
    let f0 = shifted[left];
    let f1 = shifted[right];
    let span = f1 - f0;
    if !span.is_finite() || span == 0.0 {
        return Some(ResampleTap::Single { out_ch, src: left });
    }
    let right_factor = (freq_hz - f0) / span;
    if right_factor <= f64::EPSILON {
        return Some(ResampleTap::Single { out_ch, src: left });
    }
    if right_factor >= 1.0 - f64::EPSILON {
        return Some(ResampleTap::Single { out_ch, src: right });
    }
    if interpolation == CubeInterpolation::Cubic && n >= 4 {
        let base = if left == 0 {
            0
        } else if left + 2 >= n {
            n - 4
        } else {
            left - 1
        };
        let indices = [base, base + 1, base + 2, base + 3];
        let xs = indices.map(|i| shifted[i]);
        let mut weights = [0.0_f32; 4];
        for i in 0..4 {
            let mut num = 1.0_f64;
            let mut den = 1.0_f64;
            for j in 0..4 {
                if i != j {
                    num *= freq_hz - xs[j];
                    den *= xs[i] - xs[j];
                }
            }
            weights[i] = (num / den) as f32;
        }
        return Some(ResampleTap::Cubic {
            out_ch,
            indices,
            weights,
            left,
            right,
            right_factor: right_factor as f32,
        });
    }
    Some(ResampleTap::Linear {
        out_ch,
        left,
        right,
        right_factor: right_factor as f32,
    })
}

/// Compute the frequency scale converting `source_frame` -> `LSRK` at `(epoch, field)`.
pub(super) fn row_doppler_scale(
    source_frame: FrequencyRef,
    specmode: CubeSpecMode,
    epoch: &MEpoch,
    field: FieldId,
    engine: &MsCalEngine,
    observatory_position: &MPosition,
    measures: &Arc<dyn MeasuresProvider>,
) -> Result<f64, TotalPowerError> {
    if specmode == CubeSpecMode::Cubedata
        || source_frame == FrequencyRef::LSRK
        || source_frame == FrequencyRef::REST
    {
        return Ok(1.0);
    }
    let time_mjd_s = epoch.value().as_mjd() * 86_400.0;
    let frame = engine
        .spectral_frame_observatory(time_mjd_s, field.0 as usize)
        .unwrap_or_else(|_| {
            MeasFrame::new()
                .with_measures(Arc::clone(measures))
                .with_position(observatory_position.clone())
                .with_epoch(epoch.clone())
        });
    let conv = casa_core::measures::PreparedFrequencyConversion::new(
        source_frame,
        FrequencyRef::LSRK,
        Some(&frame),
        Some(&frame),
    )
    .map_err(failure)?;
    Ok(conv.convert_hz(1.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_modes_frames_veltypes_stokes_and_axis_quantities() {
        assert_eq!(
            SpectralMode::parse("velocity").unwrap(),
            SpectralMode::Velocity
        );
        assert_eq!(
            SpectralMode::parse("FREQUENCY").unwrap(),
            SpectralMode::Frequency
        );
        assert_eq!(
            SpectralMode::parse("channel").unwrap(),
            SpectralMode::Channel
        );
        assert!(SpectralMode::parse("bogus").is_err());

        assert_eq!(parse_outframe("").unwrap(), None);
        assert_eq!(parse_outframe("lsrk").unwrap(), Some(FrequencyRef::LSRK));
        assert_eq!(parse_outframe("BARY").unwrap(), Some(FrequencyRef::BARY));
        assert_eq!(parse_outframe("lsrd").unwrap(), Some(FrequencyRef::LSRD));
        assert_eq!(parse_outframe("topo").unwrap(), Some(FrequencyRef::TOPO));
        assert!(parse_outframe("unknown").is_err());

        assert_eq!(parse_veltype("radio").unwrap(), DopplerRef::RADIO);
        assert_eq!(parse_veltype("optical").unwrap(), DopplerRef::Z);
        assert_eq!(parse_veltype("relativistic").unwrap(), DopplerRef::BETA);
        assert_eq!(parse_veltype("true").unwrap(), DopplerRef::BETA);

        assert_eq!(
            parse_axis_value(SpectralMode::Velocity, "start", &json!("1400km/s")).unwrap(),
            Some(CubeAxisValue::VelocityMs {
                ms: 1_400_000.0,
                frame: None,
            })
        );
        assert_eq!(
            parse_axis_value(SpectralMode::Velocity, "width", &json!("5km/s")).unwrap(),
            Some(CubeAxisValue::VelocityMs {
                ms: 5_000.0,
                frame: None,
            })
        );
        // Integer channel defaults become None in frequency/velocity modes.
        assert_eq!(
            parse_axis_value(SpectralMode::Velocity, "start", &json!(0)).unwrap(),
            None
        );
        assert_eq!(
            parse_axis_value(SpectralMode::Velocity, "width", &json!(1)).unwrap(),
            None
        );
        assert_eq!(
            parse_axis_value(SpectralMode::Frequency, "start", &json!("115GHz")).unwrap(),
            Some(CubeAxisValue::FrequencyHz {
                hz: 115.0e9,
                frame: None,
            })
        );
        assert!(parse_axis_value(SpectralMode::Velocity, "start", &json!("115GHz")).is_err());
        assert!(parse_axis_value(SpectralMode::Frequency, "start", &json!("5km/s")).is_err());

        let s_i = StokesSelection::parse("I").unwrap();
        assert_eq!(s_i, StokesSelection::parse("").unwrap());
        assert_eq!(s_i.flag_merge, FlagMerge::AnyCorrelation);
        assert_eq!(
            s_i.correlation_map(&[Correlation::XX, Correlation::YY])
                .unwrap(),
            vec![Some(0), Some(0)]
        );
        let s_xxyy = StokesSelection::parse("XXYY").unwrap();
        assert_eq!(s_xxyy.flag_merge, FlagMerge::PerCorrelation);
        assert_eq!(
            s_xxyy
                .correlation_map(&[Correlation::XX, Correlation::YY])
                .unwrap(),
            vec![Some(0), Some(1)]
        );
        assert!(
            s_xxyy
                .correlation_map(&[Correlation::RR, Correlation::LL])
                .is_err()
        );
    }
}
