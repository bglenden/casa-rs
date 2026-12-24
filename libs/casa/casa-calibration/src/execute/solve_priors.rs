// SPDX-License-Identifier: LGPL-3.0-or-later
//! Place prior calibration on the correct side of a solve.

use std::sync::{Arc, Mutex};

use ndarray::{ArrayD, IxDyn};

use super::preview::{PreviewControl, for_each_apply_row_controlled};
use crate::solve::control::SolveControl;

use super::chain::{ApplyChain, has_polarization_matrix, viscal_order};
use super::chunk_batch::{
    ChunkContext, TableStepMeta, apply_packed_row_for_prior, build_step_meta,
};
use super::row_apply::{
    RowScratch, apply_row_all_channels_core, empty_flags, prepare_calwt_weight_spectrum,
};
use super::{
    ApplyExecutionError, ApplyPlan, ArrayValue, Complex32, EvaluatedApplyRow, ExecutionRowInputs,
    FAST_GAIN_RECEPTOR_LIMIT, HashMap, MeasurementSet, OwnedRowBuffers, PreviewWeightSource,
    RowApplyFlags, RowGeometryCache, applies_preview_weights, apply_row,
    complex_visibility_from_float, evaluate_apply_rows, fortran_2d_shape, shared_channel_flags,
    shared_channel_flags_in_place, validate_row_shape,
};
use ndarray::ShapeBuilder;

#[derive(Clone, Copy)]
enum PriorCheckpoint {
    None,
    PriorBatch,
    DeferredPolarization,
}

#[derive(Clone, Copy)]
pub(crate) enum PriorSolveBoundary {
    Accor,
    Baseline,
    Bandpass,
    Delay,
    Gain,
    GainSpline,
    ScalarGain,
    Leakage { parang_terms: usize },
    CrossHand { parang_terms: usize },
    PositionAngle { parang_terms: usize },
}

impl PriorSolveBoundary {
    fn viscal_order(self) -> u8 {
        viscal_order(match self {
            Self::Baseline => "M Mueller",
            Self::Bandpass => "B Jones",
            Self::Delay => "K Jones",
            Self::Accor | Self::Gain | Self::GainSpline => "G Jones",
            Self::ScalarGain => "T Jones",
            Self::Leakage { .. } => "D Jones",
            Self::CrossHand { .. } => "X Jones",
            Self::PositionAngle { .. } => "PosAng Jones",
        })
    }
}

pub(crate) struct PreappliedRows {
    pub(crate) data: Arc<HashMap<usize, EvaluatedApplyRow>>,
    pub(crate) data_prior: Option<SolvePriorApply>,
    pub(crate) model: Option<SolvePriorApply>,
    pub(crate) polarized: bool,
    pub(crate) share_input_flags: bool,
}

impl PreappliedRows {
    pub(crate) fn handles_parang(&self) -> bool {
        self.polarized
            || self
                .data_prior
                .as_ref()
                .is_some_and(SolvePriorApply::applies_parang)
            || self
                .model
                .as_ref()
                .is_some_and(SolvePriorApply::applies_parang)
    }
}

impl From<HashMap<usize, EvaluatedApplyRow>> for PreappliedRows {
    fn from(data: HashMap<usize, EvaluatedApplyRow>) -> Self {
        Self {
            data: Arc::new(data),
            data_prior: None,
            model: None,
            polarized: false,
            share_input_flags: false,
        }
    }
}

pub(crate) enum PriorWeightFactors {
    None,
    Uniform([f32; FAST_GAIN_RECEPTOR_LIMIT]),
    Spectrum(ArrayD<f32>),
}

pub(crate) struct PriorCorrectedRow {
    pub(crate) data: ArrayD<Complex32>,
    pub(crate) flags: ArrayD<bool>,
    pub(crate) weight_factors: PriorWeightFactors,
}

/// Apply priors as the solve reads each selected row.
pub struct SolvePriorApply {
    plan: ApplyPlan,
    chain: ApplyChain,
    step_meta: Vec<TableStepMeta>,
    rows: HashMap<usize, usize>,
    geometry: Mutex<RowGeometryCache>,
    forward: bool,
    calwt: bool,
    share_input_flags: bool,
}

impl SolvePriorApply {
    #[allow(clippy::too_many_arguments)]
    fn new(
        ms: &MeasurementSet,
        plan: ApplyPlan,
        forward: bool,
        share_input_flags: bool,
        parang_terms: usize,
        #[cfg_attr(not(feature = "solve-test-hooks"), allow(unused_variables))]
        checkpoint: PriorCheckpoint,
        control: SolveControl<'_>,
    ) -> Result<Self, ApplyExecutionError> {
        let check = || {
            if control.is_cancelled() {
                Err(ApplyExecutionError::Interrupted)
            } else {
                Ok(())
            }
        };
        check()?;
        let batch_rows = super::staging::APPLY_STREAM_BATCH_ROWS;
        #[cfg(feature = "solve-test-hooks")]
        let batch_rows = if crate::solve_test_hooks::small_batches() {
            16
        } else if crate::solve_test_hooks::is_observing() {
            super::staging::CANCELLABLE_BATCH_ROWS
        } else {
            batch_rows
        };
        let mut rows = HashMap::with_capacity(plan.selected_rows.len());
        for (batch_index, batch) in plan.selected_rows.chunks(batch_rows).enumerate() {
            check()?;
            #[cfg(feature = "solve-test-hooks")]
            match checkpoint {
                PriorCheckpoint::DeferredPolarization => control.observe(
                    crate::solve_test_hooks::Checkpoint::DeferredPriorBatchStarted(batch_index),
                ),
                PriorCheckpoint::PriorBatch => control.observe(
                    crate::solve_test_hooks::Checkpoint::PriorBatchStarted(batch_index),
                ),
                PriorCheckpoint::None => {}
            }
            let start = batch_index * batch_rows;
            rows.extend(
                batch
                    .iter()
                    .enumerate()
                    .map(|(index, row)| (row.row_index, start + index)),
            );
            #[cfg(feature = "solve-test-hooks")]
            match checkpoint {
                PriorCheckpoint::DeferredPolarization => control.observe(
                    crate::solve_test_hooks::Checkpoint::DeferredPriorBatchPrepared(batch_index),
                ),
                PriorCheckpoint::PriorBatch => control.observe(
                    crate::solve_test_hooks::Checkpoint::PriorBatchFinished(batch_index),
                ),
                PriorCheckpoint::None => {}
            }
        }
        check()?;
        let mut chain = ApplyChain::load(ms, &plan, forward)?;
        check()?;
        chain.repeat_parang(parang_terms);
        let calwt = !forward && applies_preview_weights(&plan, &chain);
        let step_meta = build_step_meta(&plan, &chain, false, forward);
        Ok(Self {
            plan,
            chain,
            step_meta,
            rows,
            geometry: Mutex::default(),
            forward,
            calwt,
            share_input_flags,
        })
    }

    pub(crate) fn table_count(&self) -> usize {
        self.chain.tables.len()
    }

    pub(crate) fn applies_parang(&self) -> bool {
        self.plan.parang
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn correct_packed(
        &self,
        row: usize,
        correlations: &[i32],
        shape: [usize; 2],
        raw_data: &[Complex32],
        raw_flags: &[bool],
        geometry: &mut RowGeometryCache,
        scratch: &mut RowScratch,
        chunk: &mut ChunkContext,
    ) -> Result<Option<PriorCorrectedRow>, ApplyExecutionError> {
        let Some(&position) = self.rows.get(&row) else {
            return Ok(None);
        };
        let row_plan = &self.plan.selected_rows[position];
        let dim = IxDyn(&shape).f();
        if !super::availability::available(row_plan, &self.plan) {
            return Ok(Some(PriorCorrectedRow {
                data: ArrayD::from_shape_vec(dim.clone(), raw_data.to_vec())
                    .expect("packed prior data shape"),
                flags: ArrayD::from_elem(dim, true),
                weight_factors: if self.forward {
                    PriorWeightFactors::None
                } else if shape[0] <= FAST_GAIN_RECEPTOR_LIMIT {
                    PriorWeightFactors::Uniform([0.0; FAST_GAIN_RECEPTOR_LIMIT])
                } else {
                    PriorWeightFactors::Spectrum(ArrayD::zeros(IxDyn(&shape).f()))
                },
            }));
        }
        let mut data = ArrayD::from_shape_vec(dim.clone(), raw_data.to_vec())
            .expect("packed prior data shape");
        let mut flags =
            ArrayD::from_shape_vec(dim, raw_flags.to_vec()).expect("packed prior flag shape");
        if self.share_input_flags {
            shared_channel_flags_in_place(&mut flags);
        }
        if !self
            .plan
            .channel_selections
            .contains_key(&row_plan.data_spw_id)
        {
            let propagate_flags = self.plan.apply_mode.writes_flags();
            let data_slice = data
                .as_slice_memory_order_mut()
                .expect("fresh fortran prior data");
            let flag_slice = propagate_flags
                .then(|| flags.as_slice_memory_order_mut())
                .flatten();
            if let Some((_, factors)) = apply_packed_row_for_prior::<false>(
                row_plan,
                correlations,
                data_slice,
                flag_slice,
                self.calwt,
                &self.plan,
                &self.chain,
                &self.step_meta,
                geometry,
                scratch,
                chunk,
            )? {
                return Ok(Some(PriorCorrectedRow {
                    data,
                    flags,
                    weight_factors: factors
                        .map_or(PriorWeightFactors::None, PriorWeightFactors::Uniform),
                }));
            }
        }
        self.apply_owned_fallback(position, correlations, data, flags, geometry)
            .map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn corrupt_packed(
        &self,
        row: usize,
        correlations: &[i32],
        mut model: ArrayD<Complex32>,
        raw_flags: &ArrayD<bool>,
        geometry: &mut RowGeometryCache,
        scratch: &mut RowScratch,
        chunk: &mut ChunkContext,
    ) -> Result<(ArrayD<Complex32>, Option<ArrayD<bool>>), ApplyExecutionError> {
        let Some(&position) = self.rows.get(&row) else {
            return Ok((model, None));
        };
        let row_plan = &self.plan.selected_rows[position];
        if !super::availability::available(row_plan, &self.plan) {
            return Ok((
                model,
                Some(ArrayD::from_elem(raw_flags.raw_dim().f(), true)),
            ));
        }
        let mut flags = raw_flags.clone();
        if !self
            .plan
            .channel_selections
            .contains_key(&row_plan.data_spw_id)
            && fortran_2d_shape(&model).is_some()
            && fortran_2d_shape(&flags).is_some()
        {
            let propagate_flags = self.plan.apply_mode.writes_flags();
            let data_slice = model
                .as_slice_memory_order_mut()
                .expect("checked fortran model");
            let flag_slice = propagate_flags
                .then(|| flags.as_slice_memory_order_mut())
                .flatten();
            if apply_packed_row_for_prior::<true>(
                row_plan,
                correlations,
                data_slice,
                flag_slice,
                false,
                &self.plan,
                &self.chain,
                &self.step_meta,
                geometry,
                scratch,
                chunk,
            )?
            .is_some()
            {
                return Ok((model, Some(flags)));
            }
        }
        let applied = self.apply_owned_fallback(position, correlations, model, flags, geometry)?;
        Ok((applied.data, Some(applied.flags)))
    }

    fn apply_owned_fallback(
        &self,
        position: usize,
        correlations: &[i32],
        data: ArrayD<Complex32>,
        flags: ArrayD<bool>,
        geometry: &mut RowGeometryCache,
    ) -> Result<PriorCorrectedRow, ApplyExecutionError> {
        let row = &self.plan.selected_rows[position];
        if self.plan.channel_selections.contains_key(&row.data_spw_id) {
            let applied = self.apply_with_geometry(
                position,
                correlations,
                &ArrayValue::Complex32(data),
                ArrayValue::Bool(flags),
                geometry,
            )?;
            let ArrayValue::Complex32(data) = applied.corrected_data else {
                unreachable!("apply returns complex data")
            };
            let ArrayValue::Bool(flags) = applied.flags else {
                unreachable!("apply returns bool flags")
            };
            return Ok(PriorCorrectedRow {
                data,
                flags,
                weight_factors: applied
                    .weight_factors
                    .map_or(PriorWeightFactors::None, PriorWeightFactors::Spectrum),
            });
        }
        validate_row_shape(row, &data, Some(&flags), correlations)?;
        let propagate_flags = self.plan.apply_mode.writes_flags();
        let any_calwt = self.calwt;
        if self.chain.steps.is_empty() && !any_calwt {
            return Ok(PriorCorrectedRow {
                data,
                flags,
                weight_factors: PriorWeightFactors::None,
            });
        }
        let weight_spectrum = if any_calwt {
            prepare_calwt_weight_spectrum(&data, correlations.len(), None, None, true, true)?
        } else {
            None
        };
        let (result, unchanged_flags) = apply_row_all_channels_core(
            row,
            OwnedRowBuffers {
                corrected: data,
                flags: if propagate_flags {
                    flags
                } else {
                    empty_flags()
                },
                weight: None,
                weight_spectrum,
                had_flags: propagate_flags,
            },
            None,
            RowApplyFlags {
                correlation_types: correlations,
                channel_grid: None,
                forward_model: self.forward,
                skip_unavailable_terms: false,
                trial: false,
                parang_calwt: false,
                weight_factors_only: self.calwt,
                has_weight_spectrum: self.calwt,
                return_unchanged_flags: true,
            },
            &self.plan,
            &self.chain,
            Some(geometry),
            None,
            None,
            None,
            None,
            Some(&self.step_meta),
            None,
        )?;
        let ArrayValue::Complex32(corrected) = result.corrected_data else {
            unreachable!("apply returns complex data")
        };
        let out_flags = match result.updated_flags.or(unchanged_flags) {
            Some(ArrayValue::Bool(f)) => f,
            _ => empty_flags(),
        };
        let weight_factors = match result.updated_weight_spectrum {
            Some(ArrayValue::Float32(f)) => PriorWeightFactors::Spectrum(f),
            _ => PriorWeightFactors::None,
        };
        Ok(PriorCorrectedRow {
            data: corrected,
            flags: out_flags,
            weight_factors,
        })
    }

    /// Prepares prior calibration for single-dish data using the input MeasurementSet's antenna and
    /// spectral metadata.
    pub fn single_dish(ms: &MeasurementSet, plan: ApplyPlan) -> Result<Self, ApplyExecutionError> {
        let mut priors = Self::new(
            ms,
            plan,
            false,
            false,
            1,
            PriorCheckpoint::None,
            SolveControl::default(),
        )?;
        priors.chain.single_dish_solve = true;
        Ok(priors)
    }

    pub(crate) fn correct_single_dish(
        &self,
        row: usize,
        correlations: &[i32],
        data: &ArrayValue,
        flags: ArrayValue,
    ) -> Result<Option<EvaluatedApplyRow>, ApplyExecutionError> {
        let mut geometry = self.geometry.lock().expect("prior geometry lock");
        let Some(&position) = self.rows.get(&row) else {
            return Ok(None);
        };
        let converted;
        let data = if let ArrayValue::Float32(samples) = data {
            converted = complex_visibility_from_float(samples);
            &converted
        } else {
            data
        };
        self.apply_with_geometry(position, correlations, data, flags, &mut geometry)
            .map(Some)
    }

    pub(crate) fn correct(
        &self,
        row: usize,
        correlations: &[i32],
        data: &ArrayValue,
        flags: &ArrayValue,
    ) -> Result<Option<EvaluatedApplyRow>, ApplyExecutionError> {
        let mut geometry = self.geometry.lock().expect("prior geometry lock");
        self.correct_with_geometry(row, correlations, data, flags, &mut geometry)
    }

    pub(crate) fn correct_with_geometry(
        &self,
        row: usize,
        correlations: &[i32],
        data: &ArrayValue,
        flags: &ArrayValue,
        geometry: &mut RowGeometryCache,
    ) -> Result<Option<EvaluatedApplyRow>, ApplyExecutionError> {
        let Some(&position) = self.rows.get(&row) else {
            return Ok(None);
        };
        let flags = if self.share_input_flags {
            shared_channel_flags(flags).unwrap_or_else(|| flags.clone())
        } else {
            flags.clone()
        };
        let converted;
        let data = if let ArrayValue::Float32(samples) = data {
            converted = complex_visibility_from_float(samples);
            &converted
        } else {
            data
        };
        self.apply_with_geometry(position, correlations, data, flags, geometry)
            .map(Some)
    }

    pub(crate) fn corrupt(
        &self,
        row: usize,
        correlations: &[i32],
        model: ArrayD<Complex32>,
        flags: &ArrayD<bool>,
    ) -> Result<(ArrayD<Complex32>, Option<ArrayD<bool>>), ApplyExecutionError> {
        let mut geometry = self.geometry.lock().expect("prior geometry lock");
        self.corrupt_with_geometry(row, correlations, model, flags, &mut geometry)
    }

    pub(crate) fn corrupt_with_geometry(
        &self,
        row: usize,
        correlations: &[i32],
        model: ArrayD<Complex32>,
        flags: &ArrayD<bool>,
        geometry: &mut RowGeometryCache,
    ) -> Result<(ArrayD<Complex32>, Option<ArrayD<bool>>), ApplyExecutionError> {
        let Some(&position) = self.rows.get(&row) else {
            return Ok((model, None));
        };
        let applied = self.apply_with_geometry(
            position,
            correlations,
            &ArrayValue::Complex32(model),
            ArrayValue::Bool(flags.clone()),
            geometry,
        )?;
        let ArrayValue::Complex32(model) = applied.corrected_data else {
            unreachable!("forward application returns complex visibility data")
        };
        let ArrayValue::Bool(flags) = applied.flags else {
            unreachable!("apply flags are boolean")
        };
        Ok((model, Some(flags)))
    }

    fn apply_with_geometry(
        &self,
        position: usize,
        correlations: &[i32],
        data: &ArrayValue,
        flags: ArrayValue,
        geometry: &mut RowGeometryCache,
    ) -> Result<EvaluatedApplyRow, ApplyExecutionError> {
        let row = &self.plan.selected_rows[position];
        if !super::availability::available(row, &self.plan) {
            let shape = IxDyn(data.shape());
            return Ok(EvaluatedApplyRow {
                corrected_data: data.clone(),
                flags: ArrayValue::Bool(ArrayD::from_elem(shape.clone(), true)),
                model_gains: None,
                weight_factors: (!self.forward).then(|| ArrayD::zeros(shape)),
                plot_weights: None,
            });
        }
        let result = apply_row(
            row,
            ExecutionRowInputs {
                correlation_types: correlations,
                data,
                original_flags: Some(&flags),
                original_weight: None,
                original_weight_spectrum: None,
                has_weight_spectrum: self.calwt,
                preserved_corrected_data: None,
                preserved_weight_spectrum: None,
                channel_grid: None,
                forward_model: self.forward,
                skip_unavailable_terms: false,
                trial: false,
                parang_calwt: false,
                weight_factors_only: self.calwt,
            },
            &self.plan,
            &self.chain,
            Some(geometry),
            None,
            None,
        )?;
        Ok(EvaluatedApplyRow {
            corrected_data: result.corrected_data,
            flags: result.updated_flags.unwrap_or(flags),
            model_gains: None,
            weight_factors: match result.updated_weight_spectrum {
                Some(ArrayValue::Float32(factors)) => Some(factors),
                _ => None,
            },
            plot_weights: None,
        })
    }
}

pub(crate) fn evaluate_solve_priors(
    ms: &MeasurementSet,
    mut plan: ApplyPlan,
    boundary: PriorSolveBoundary,
    share_input_flags: bool,
    control: SolveControl<'_>,
) -> Result<PreappliedRows, ApplyExecutionError> {
    let deferred_pol = matches!(
        boundary,
        PriorSolveBoundary::Leakage { .. }
            | PriorSolveBoundary::CrossHand { .. }
            | PriorSolveBoundary::PositionAngle { .. }
    );
    let streaming = !matches!(boundary, PriorSolveBoundary::GainSpline);
    let parang_terms = match boundary {
        PriorSolveBoundary::Leakage { parang_terms }
        | PriorSolveBoundary::CrossHand { parang_terms }
        | PriorSolveBoundary::PositionAngle { parang_terms } => parang_terms,
        _ => usize::from(plan.parang),
    };
    let linear_parang = plan.parang && super::has_linear_full_pol(ms);
    let polarized = deferred_pol || has_polarization_matrix(&plan) || linear_parang;
    let baseline = plan
        .calibration_tables
        .iter()
        .any(|table| super::baseline::is_subtype(&table.summary.table_subtype));
    let spectral_opacity = plan
        .calibration_tables
        .iter()
        .any(|table| table.summary.table_subtype == "TfOpac");
    let gain_boundary = matches!(
        boundary,
        PriorSolveBoundary::Gain | PriorSolveBoundary::ScalarGain
    );
    let solve_order = boundary.viscal_order();
    // VisEquation::collapse2 corrupts MODEL_DATA with any prior at or after
    // the solved term. Its weights then come from division by that model,
    // regardless of those priors' calwt settings.
    let gain_model_prior = gain_boundary
        && plan
            .calibration_tables
            .iter()
            .any(|table| viscal_order(&table.summary.table_subtype) >= solve_order);
    let type_ordered = polarized
        || baseline
        || spectral_opacity
        || gain_model_prior
        || matches!(
            boundary,
            PriorSolveBoundary::Accor
                | PriorSolveBoundary::Baseline
                | PriorSolveBoundary::GainSpline
        );
    if !type_ordered && gain_boundary {
        let data_prior = (!plan.calibration_tables.is_empty() || plan.parang)
            .then(|| {
                SolvePriorApply::new(
                    ms,
                    plan,
                    false,
                    share_input_flags,
                    parang_terms,
                    PriorCheckpoint::PriorBatch,
                    control,
                )
            })
            .transpose()?;
        return Ok(PreappliedRows {
            data: Arc::new(HashMap::new()),
            data_prior,
            model: None,
            polarized,
            share_input_flags,
        });
    }
    // The measurement equation corrects DATA with earlier terms and corrupts
    // MODEL_DATA with the remaining terms. The channel-dependent opacity
    // then enters the solve weights through the model normalization.
    let (data_tables, mut model_tables): (Vec<_>, Vec<_>) =
        std::mem::take(&mut plan.calibration_tables)
            .into_iter()
            .partition(|table| {
                let subtype = table.summary.table_subtype.as_str();
                if type_ordered {
                    return viscal_order(subtype) < solve_order;
                }
                match subtype {
                    "KAntPos Jones" => true,
                    "B Jones" | "BPOLY" => matches!(boundary, PriorSolveBoundary::Delay),
                    _ => false,
                }
            });
    let forward_parang = type_ordered && plan.parang && viscal_order("P Jones") >= solve_order;
    plan.parang &= !forward_parang;
    plan.calibration_tables = data_tables;
    let has_data_prior = !plan.calibration_tables.is_empty() || plan.parang;
    let first_checkpoint = if deferred_pol {
        PriorCheckpoint::DeferredPolarization
    } else {
        PriorCheckpoint::PriorBatch
    };
    let data_prior = (streaming && has_data_prior)
        .then(|| {
            SolvePriorApply::new(
                ms,
                plan.clone(),
                false,
                share_input_flags,
                parang_terms,
                first_checkpoint,
                control,
            )
        })
        .transpose()?;
    let mut rows = if streaming {
        HashMap::new()
    } else {
        evaluate_apply_rows(ms, &plan, share_input_flags, control)?
    };
    if model_tables.is_empty() && !forward_parang {
        return Ok(PreappliedRows {
            data: Arc::new(rows),
            data_prior,
            model: None,
            polarized,
            share_input_flags,
        });
    }
    for table in &mut model_tables {
        table.calwt = false;
    }
    plan.calibration_tables = model_tables;
    plan.parang = forward_parang;
    // Additive offsets must operate on the actual model, just as matrix terms
    // must. Applying them to unit visibilities cannot represent a gain factor.
    if streaming || polarized || forward_parang || super::additive::in_plan(&plan) {
        let model_checkpoint = if deferred_pol {
            PriorCheckpoint::DeferredPolarization
        } else if has_data_prior {
            PriorCheckpoint::None
        } else {
            PriorCheckpoint::PriorBatch
        };
        return Ok(PreappliedRows {
            data: Arc::new(rows),
            data_prior,
            model: Some(SolvePriorApply::new(
                ms,
                plan,
                true,
                share_input_flags && !gain_boundary,
                parang_terms,
                model_checkpoint,
                control,
            )?),
            polarized,
            share_input_flags,
        });
    }
    for_each_apply_row_controlled(
        ms,
        &plan,
        "DATA",
        true,
        share_input_flags,
        PreviewWeightSource::UnitFactors,
        (None, PreviewControl::Solve(control)),
        |index, row| {
            let data = rows.get_mut(&index).expect("same selection for both sides");
            let ArrayValue::Bool(data_flags) = &mut data.flags else {
                unreachable!("apply flags are boolean")
            };
            let ArrayValue::Bool(model_flags) = row.flags else {
                unreachable!("model calibration flags are boolean")
            };
            data_flags.zip_mut_with(&model_flags, |data, &model| *data |= model);
            let ArrayValue::Complex32(gains) = row.corrected_data else {
                unreachable!("unit visibilities are complex")
            };
            data.model_gains = Some(gains);
        },
    )?;
    Ok(rows.into())
}
