// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) struct RawScatterInput<'a> {
    pub(super) ms: &'a MeasurementSet,
    pub(super) spec: &'a MsPlotSpec,
    pub(super) point_budget: &'a mut PointBudget,
    pub(super) calibration: Option<&'a PlotMsInput<'a>>,
    pub(super) timing_enabled: bool,
    pub(super) scatter_started: Instant,
    pub(super) scatter_timing: VisibilityScatterTiming,
    pub(super) checkpoint_started: Instant,
    pub(super) selected: RawSelection<'a>,
    pub(super) columns: RawColumns<'a>,
}

pub(super) struct RawWeightColumns<'a> {
    pub(super) use_spectral_weights: bool,
    pub(super) project_plotms_columns: bool,
    pub(super) statistics_kinds: Option<plotms_columns::PlotMsWeightKinds>,
    pub(super) scalar_average: bool,
    pub(super) needs_weight_spectrum: bool,
    pub(super) needs_sigma_spectrum: bool,
    pub(super) selected_weight_spectrum: Option<SelectedArrayColumn<'a>>,
    pub(super) channel_weight_kinds: Option<plotms_columns::PlotMsWeightKinds>,
    pub(super) needs_observed_weights: bool,
    pub(super) needs_calibrated_weights: bool,
    pub(super) selected_weights: Option<SelectedArrayColumn<'a>>,
    pub(super) selected_sigmas: Option<SelectedArrayColumn<'a>>,
    pub(super) selected_sigma_spectrum: Option<SelectedArrayColumn<'a>>,
}

pub(super) struct RawScatterConfig<'a, 'b> {
    pub(super) ms: &'a MeasurementSet,
    pub(super) spec: &'a MsPlotSpec,
    pub(super) calibration: Option<&'a PlotMsInput<'a>>,
    pub(super) timing_enabled: bool,
    pub(super) scatter_started: Instant,
    pub(super) selected: &'b RawSelection<'a>,
    pub(super) columns: &'b RawColumns<'a>,
    pub(super) weights: &'b RawWeightColumns<'a>,
    pub(super) chan_freq: Option<&'b ChanFreqColumn<'a>>,
}

pub(super) struct RawScatterState<'a> {
    pub(super) visibility_grids: Vec<ComplexGrid>,
    pub(super) bin_buffers: Vec<plotms_ordinates::BinBuffer>,
    pub(super) ordinate_points: Option<plotms_ordinates::CollapsedPointMask>,
    pub(super) projected_flags: Vec<bool>,
    pub(super) buffer_geometry_value: Option<f64>,
    pub(super) ephemeris: plotms_row_axes::BufferEphemeris,
    pub(super) phase_reference_time: f64,
    pub(super) buffer_start: usize,
    pub(super) contributing_points: usize,
    pub(super) geometry_samples_seen:
        std::collections::BTreeSet<(String, String, &'static str, u64, i32)>,
    pub(super) pointing_values: Vec<[Option<f64>; 2]>,
    pub(super) phase_shift: Option<plotms_phasecenter::PhaseCenterShift<'a>>,
    pub(super) scatter_timing: VisibilityScatterTiming,
    pub(super) point_budget: &'a mut PointBudget,
}

pub(super) struct RawScatterPanels {
    pub(super) panels: RawPanels,
    pub(super) contributing_rows: usize,
}

pub(super) struct RawVisit {
    pub(super) visit_index: usize,
    pub(super) row_slot: usize,
    pub(super) antenna_visit: Option<plotms_row_axes::AntennaVisit>,
    pub(super) flag_row_value: bool,
    pub(super) spw_id: i32,
    pub(super) corr_types: Vec<i32>,
    pub(super) corr_count: usize,
    pub(super) chan_count: usize,
    pub(super) field_id_value: i32,
    pub(super) row_uvw_value: [f64; 3],
    pub(super) weight_values: Vec<f64>,
    pub(super) sigma_values: Vec<f64>,
    pub(super) weight_spectrum_grid: Option<FloatGrid>,
    pub(super) sigma_spectrum_grid: Option<FloatGrid>,
    pub(super) observed_weights: Option<FloatGrid>,
}

pub(super) struct RawRow<'a, 'k> {
    pub(super) visit: RawVisit,
    pub(super) selected_correlations: Vec<(usize, String)>,
    pub(super) channel_bins: Cow<'k, [ChannelBin]>,
    pub(super) flag_plane: Option<FlagPlane<'a>>,
    pub(super) scan_number_value: i32,
    pub(super) antenna1_value: i32,
    pub(super) row_time_value: f64,
    pub(super) row_coordinates: RowCoordinates,
    pub(super) antenna_geometry: Option<f64>,
    pub(super) spectral_context: Option<SpectralContext>,
}

pub(super) struct RawPlotColumnNeeds {
    pub(super) needs_spectral_coordinates: bool,
    pub(super) needs_flag_grid: bool,
    pub(super) needs_weight_values: bool,
    pub(super) needs_sigma_values: bool,
    pub(super) needs_uvw_values: bool,
}

pub(super) struct RawAuxColumns<'a> {
    pub(super) row_axes: Option<plotms_row_axes::RowAxes>,
    pub(super) pointing_coordinates: Option<plotms_pointing::PointingCoordinates<'a>>,
    pub(super) selected_intervals: Vec<f64>,
    pub(super) selected_uvw: Vec<[f64; 3]>,
}

pub(super) struct RawCorrelation<'r> {
    pub(super) correlation_slot: usize,
    pub(super) corr_index: usize,
    pub(super) corr_label: &'r str,
    pub(super) statistics: Option<plotms_columns::ChannelStatistics>,
    pub(super) row_weight: f64,
    pub(super) row_sigma: f64,
    pub(super) panel_key: &'r str,
    pub(super) series_identity: &'r [(usize, MsAxis, String, String, String)],
    pub(super) column_weights: &'r [Option<&'r FloatGrid>],
    pub(super) model_weights: Option<&'r FloatGrid>,
    pub(super) primary_weight_grid: Option<&'r FloatGrid>,
}

pub(super) struct RawBinEvaluation<'r> {
    pub(super) bin: &'r ChannelBin,
    pub(super) flag_samples: &'r [bool],
    pub(super) weight_spectrum_samples: &'r [f64],
    pub(super) sigma_spectrum_samples: &'r [f64],
    pub(super) displayed_flagged: bool,
    pub(super) transformed_channel_weights: bool,
}
