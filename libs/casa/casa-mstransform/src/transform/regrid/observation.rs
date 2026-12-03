// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reuse the spectral window planner for the observation transform.

use std::sync::Arc;

use casa_core::ArrayValue;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_ms::derived::engine::MsCalEngine;
use casa_observation::{Catalogue, PartitionEntry};
use ndarray::{Array2, Ix2};
use num_complex::Complex32;

use super::{
    Frame, FrameGeometry, GridBudget, Method, MsRegridOptions, MsTransformError, Recent, Window,
    invalid_choice, ms_error,
};

/// One output spectral grid and the projector shared with the casacore task route.
pub(in crate::transform) struct ObservationWindow(Window);

pub(in crate::transform) struct IntegrationProjection<'a> {
    window: &'a Window,
    recent: Option<Recent>,
}

type RegriddedSpectrum = (Array2<Complex32>, Array2<bool>, Array2<f32>);

impl ObservationWindow {
    pub(in crate::transform) fn changes_frame(
        options: &MsRegridOptions,
        entry: &PartitionEntry,
    ) -> bool {
        let target = options.outframe.trim();
        !target.is_empty() && target.parse::<FrequencyRef>().ok() != Some(entry.frequency_frame)
    }

    pub(in crate::transform) fn plan(
        options: &MsRegridOptions,
        entry: &PartitionEntry,
        catalogue: &Catalogue,
        reference: Option<(f64, usize)>,
        bins: &mut Vec<Vec<usize>>,
        budget: &mut GridBudget,
    ) -> Result<Self, MsTransformError> {
        let conversion = if Self::changes_frame(options, entry) {
            Some(fixed_field_frame(options, entry, catalogue, reference)?)
        } else {
            None
        };
        let method = Method::parse(&options.interpolation)
            .ok_or_else(|| invalid_choice("interpolation", &options.interpolation))?;
        let mut window = Window::new(
            (options, None),
            method,
            (
                &entry.frequencies_hz,
                &entry.channel_widths_hz,
                entry.frequency_frame,
            ),
            bins,
            conversion,
            budget,
        )?;
        // Radio velocity is linear in frequency, but CASA computes some
        // widths as differences of rounded channel edges. XRADIO's scalar
        // width can carry that grid to the precision of those edges.
        let axis = &mut window.axis;
        let width = axis.steps_hz[0];
        let largest_hz = axis.centres_hz[0]
            .abs()
            .max(axis.centres_hz[axis.centres_hz.len() - 1].abs())
            + width.abs();
        let rounding = 4.0 * (largest_hz.next_up() - largest_hz);
        if axis
            .steps_hz
            .iter()
            .any(|&other| (other - width).abs() > rounding)
        {
            return Err(MsTransformError::ObservationParameter {
                parameter: "width",
                reason: "the supported MSv4 profile requires one channel width per window".into(),
            });
        }
        axis.steps_hz.fill(width);
        Ok(Self(window))
    }

    pub(in crate::transform) fn frequencies(&self) -> &[f64] {
        &self.0.axis.centres_hz
    }

    pub(in crate::transform) fn signed_widths(&self) -> Vec<f64> {
        self.0.signed_widths(0..self.frequencies().len(), false)
    }

    pub(in crate::transform) fn bandwidth(&self) -> f64 {
        self.0.bandwidth(0..self.frequencies().len())
    }

    pub(in crate::transform) fn frequency_frame(&self) -> FrequencyRef {
        self.0
            .conversion
            .as_ref()
            .map_or(self.0.frame, |frame| frame.metadata_reference)
    }

    pub(in crate::transform) fn integration(
        &self,
        time: f64,
        field: usize,
    ) -> Result<IntegrationProjection<'_>, MsTransformError> {
        Ok(IntegrationProjection {
            window: &self.0,
            recent: self.0.prepare_integration(time, field)?,
        })
    }
}

fn fixed_field_frame(
    options: &MsRegridOptions,
    entry: &PartitionEntry,
    catalogue: &Catalogue,
    reference: Option<(f64, usize)>,
) -> Result<Arc<Frame>, MsTransformError> {
    let refuse = |reason: &str| MsTransformError::ObservationParameter {
        parameter: "outframe",
        reason: format!("{reason} (#2566)"),
    };
    let supported = |frame| {
        matches!(
            frame,
            FrequencyRef::TOPO | FrequencyRef::BARY | FrequencyRef::LSRK
        )
    };
    if !supported(entry.frequency_frame)
        || !options
            .outframe
            .trim()
            .parse::<FrequencyRef>()
            .is_ok_and(supported)
    {
        return Err(refuse(
            "MSv4 frame changes currently support TOPO, BARY, and LSRK",
        ));
    }
    let (time, field) = reference.ok_or_else(|| refuse("no selected reference integration"))?;
    let entry_field = &catalogue.fields[field];
    if entry_field.ephemeris.is_some()
        || !matches!(
            entry_field.phase_centre.refer(),
            DirectionRef::J2000 | DirectionRef::ICRS
        )
    {
        return Err(refuse(
            "changing frames requires a fixed J2000 or ICRS phase centre",
        ));
    }
    if entry.observation.0 != 0 {
        return Err(refuse(
            "changing frames requires the first observing session",
        ));
    }
    let measures = casa_ms::open_measures_runtime().map_err(ms_error)?;
    if catalogue
        .observations
        .first()
        .and_then(|observatory| {
            MPosition::casa_observatory(&observatory.telescope, measures.as_ref())
        })
        .is_none()
    {
        return Err(refuse("changing frames requires a known observatory"));
    }
    let geometry = Arc::new(FrameGeometry {
        engine: MsCalEngine::from_catalogue(catalogue, measures).map_err(ms_error)?,
        field_polynomials: Default::default(),
    });
    Frame::new(options, time, field, &geometry).map(Arc::new)
}

impl IntegrationProjection<'_> {
    pub(in crate::transform) fn spectrum(
        &self,
        values: Array2<Complex32>,
        flags: Array2<bool>,
        weights: Array2<f32>,
    ) -> Result<RegriddedSpectrum, MsTransformError> {
        let projection = self.window.integration_projection(self.recent.as_ref());
        let flags = ArrayValue::Bool(flags.into_dyn());
        let fft_flags = projection.fft_input_flags(&flags).map_err(ms_error)?;
        let values = projection
            .apply(ArrayValue::Complex32(values.into_dyn()), fft_flags.as_ref())
            .map_err(ms_error)?;
        let flags = projection
            .apply(flags, fft_flags.as_ref())
            .map_err(ms_error)?;
        let mut weights = projection
            .apply(ArrayValue::Float32(weights.into_dyn()), fft_flags.as_ref())
            .map_err(ms_error)?;
        if self.window.noise_scale != 1.0 {
            projection
                .scale_noise(&mut weights, false, false)
                .map_err(ms_error)?;
        }
        let (ArrayValue::Complex32(values), ArrayValue::Bool(flags), ArrayValue::Float32(weights)) =
            (values, flags, weights)
        else {
            unreachable!("projection preserves each array's element type");
        };
        Ok((
            values.into_dimensionality::<Ix2>().map_err(ms_error)?,
            flags.into_dimensionality::<Ix2>().map_err(ms_error)?,
            weights.into_dimensionality::<Ix2>().map_err(ms_error)?,
        ))
    }
}
