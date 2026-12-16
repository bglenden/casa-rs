// SPDX-License-Identifier: LGPL-3.0-or-later
//! Validate visibility axes before loading rows and prepare only their required geometry.
use super::*;
use plotms_ordinates::PointDimensions;
#[derive(Clone, Copy)]
pub(super) struct Axes {
    pub(super) needs_row_axes: bool,
    pub(super) array_horizontal: bool,
    pub(super) correlation_metadata_panels: bool,
    pub(super) antenna_horizontal: bool,
    pub(super) ephemeris_ordinate: bool,

    pub(super) coordinate_mask: Option<PointDimensions>,
    pub(super) metadata_pair: Option<PointDimensions>,
}
pub(super) struct Geometry {
    pub(super) derived_engine: Option<MsCalEngine>,
    pub(super) buffer_geometry_axis: Option<MsAxis>,
    pub(super) mean_antenna_position: Option<casa_core::measures::MPosition>,
    pub(super) antenna_axes: Option<plotms_row_axes::AntennaAxes>,
    pub(super) geometry_dedup_required: bool,
}
impl Axes {
    pub(super) fn resolve(
        spec: &MsPlotSpec,
        calibration: Option<&PlotMsInput<'_>>,
    ) -> Result<Self, String> {
        let needs_row_axes = plotms_row_axes::requested(spec);
        if needs_row_axes && calibration.is_none() {
            return Err("MeasurementSet row identifier axes require the public plotms task".into());
        }
        let array_horizontal = calibration.is_some_and(|input| input.rows.is_none())
            && spec.y_axes.len() == 1
            && plotms_row_axes::array_horizontal_pair(spec.x_axis, spec.y_axis());
        let correlation_metadata_panels = (array_horizontal
            || (spec.x_axis.uses_uvw()
                && matches!(spec.y_axes.as_slice(), [axis] if axis.uses_uvw())))
            && spec.iteration.iteraxis == Some(MsIterationAxis::Correlation);
        let antenna_horizontal = spec
            .y_axes
            .iter()
            .copied()
            .any(MsAxis::is_antenna_horizontal);
        if antenna_horizontal
            && (calibration.is_none_or(|input| input.rows.is_some())
                || spec.x_axis != MsAxis::Channel
                || spec.y_axes.len() != 1
                || uses_extended_averaging(spec)
                || spec.averaging.avgchannel.is_some_and(|width| width > 1)
                || spec.iteration.iteraxis.is_some())
        {
            return Err(
                "This PlotMS antenna horizontal axis combination is pending (#1032)".into(),
            );
        }
        let ephemeris_ordinate = spec.y_axes.iter().copied().any(MsAxis::is_ephemeris);
        if ephemeris_ordinate
            && (calibration.is_none_or(|input| input.rows.is_some())
                || !matches!(spec.x_axis, MsAxis::Channel | MsAxis::Time)
                || !spec.y_axes.iter().copied().all(MsAxis::is_ephemeris)
                || uses_extended_averaging(spec)
                || spec.averaging.avgchannel.is_some_and(|width| width > 1)
                || spec.iteration.iteraxis.is_some())
        {
            return Err("This PlotMS ephemeris axis combination is pending (#1032)".into());
        }
        // The generic elevation preset uses each row's antenna. Only PlotMS
        // collapses time/elevation to one mean-array position per buffer.
        let coordinate_mask = match calibration {
            None if spec.x_axis == MsAxis::Time && spec.y_axes == [MsAxis::Elevation] => None,
            input => plotms_row_axes::unaveraged_coordinate_mask(
                spec,
                input.is_some_and(|input| input.rows.is_none()),
            )?,
        };
        let metadata_pair = if calibration.is_some_and(|input| input.pointing.is_some()) {
            Some(plotms_ordinates::PointDimensions {
                channel: spec.x_axis.uses_channel_bins()
                    || spec.y_axes.iter().any(|axis| axis.uses_channel_bins())
                    || spec.color_by == MsColorAxis::Channel,
                baseline: true,
            })
        } else if array_horizontal || ephemeris_ordinate {
            Some(plotms_ordinates::PointDimensions {
                channel: spec.x_axis == MsAxis::Channel,
                baseline: false,
            })
        } else if needs_row_axes {
            plotms_row_axes::metadata_pair(spec)
        } else {
            coordinate_mask
        };
        let metadata_pair = metadata_pair.map(|mut dimensions| {
            dimensions.baseline |= matches!(
                spec.iteration.iteraxis,
                Some(MsIterationAxis::Antenna | MsIterationAxis::Baseline)
            );
            dimensions
        });
        if metadata_pair.is_some() && calibration.is_some_and(|input| input.rows.is_some()) {
            return Err(
                "PlotMS metadata-only row identifiers with a callibrary are pending (#1032)".into(),
            );
        }
        Ok(Self {
            needs_row_axes,
            array_horizontal,
            correlation_metadata_panels,
            antenna_horizontal,
            ephemeris_ordinate,
            coordinate_mask,
            metadata_pair,
        })
    }
    pub(super) fn geometry(
        &self,
        ms: &MeasurementSet,
        spec: &MsPlotSpec,
        field_count: usize,
        frequency_conversion: bool,
        use_ordinate_masks: bool,
    ) -> Result<Geometry, String> {
        let Self {
            ephemeris_ordinate,
            antenna_horizontal,
            array_horizontal,
            coordinate_mask,
            ..
        } = *self;
        let derived_engine = if ephemeris_ordinate {
            Some(MsCalEngine::for_ephemeris_scalars(ms).map_err(|error| error.to_string())?)
        } else if antenna_horizontal
            || spec.x_axis.uses_derived_geometry()
            || spec
                .y_axes
                .iter()
                .copied()
                .any(MsAxis::uses_derived_geometry)
            || frequency_conversion
        {
            Some(MsCalEngine::for_calibration(ms).map_err(|error| error.to_string())?)
        } else {
            None
        };
        if ephemeris_ordinate
            && !derived_engine
                .as_ref()
                .is_some_and(|engine| (0..field_count).any(|field_id| engine.field_moves(field_id)))
        {
            return Err("ephemeris data is not available for this MeasurementSet".into());
        }
        let buffer_geometry_axis = if array_horizontal {
            Some(spec.y_axis())
        } else if (coordinate_mask.is_some()
            && [spec.x_axis, spec.y_axis()].contains(&MsAxis::Elevation))
            || plotms_row_axes::uses_mixed_row_geometry(spec)
        {
            Some(MsAxis::Elevation)
        } else {
            None
        };
        let mean_antenna_position = buffer_geometry_axis
            .filter(|axis| axis.uses_derived_geometry())
            .map(|_| plotms_row_axes::mean_antenna_position(ms))
            .transpose()?;
        let antenna_axes = antenna_horizontal
            .then(|| plotms_row_axes::AntennaAxes::read(ms, spec.y_axis()))
            .transpose()?;
        let geometry_dedup_required = !use_ordinate_masks
            && buffer_geometry_axis.is_none()
            && (spec.x_axis.uses_derived_geometry()
                || spec
                    .y_axes
                    .iter()
                    .copied()
                    .any(MsAxis::uses_derived_geometry));
        Ok(Geometry {
            derived_engine,
            buffer_geometry_axis,
            mean_antenna_position,
            antenna_axes,
            geometry_dedup_required,
        })
    }
}
