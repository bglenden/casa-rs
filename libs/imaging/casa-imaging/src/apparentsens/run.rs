// SPDX-License-Identifier: LGPL-3.0-or-later

//! Execution engine for CASA's `apparentsens` task.

use std::path::PathBuf;

use casa_imaging_model::{CompileProblemError, ProblemInput, compile, compile_observation};
use casa_imaging_operator::{
    CfKey, DensityUv, Placement, PlaneRange, RowWeights, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BoundedSource, NativeBlock, PassError, SampleContent, WorkerTeams,
};
use casa_imaging_runtime::{Admission, Cancelled, charge_process_caches};
use thiserror::Error;

use crate::imaging::{
    KernelAdmission, ObservationSource, selected_correlations, standard_density_operator,
    weighting, weighting_domain_index,
};
use crate::{ApplicationRuntime, PrepareError, RunContext, TcleanRefusal};

use super::ApparentSensRequest;

const SPEED_OF_LIGHT_M_PER_S: f64 = 299_792_458.0;

/// Failure computing [`apparent_sensitivity`].
#[derive(Debug, Error)]
pub enum ApparentSensError {
    /// Invalid request parameter.
    #[error(transparent)]
    InvalidRequest(#[from] TcleanRefusal),
    /// MeasurementSet or compile preparation failed.
    #[error(transparent)]
    Prepare(#[from] PrepareError),
    /// Compiled problem assembly failed.
    #[error(transparent)]
    Compile(#[from] CompileProblemError),
    /// Native imaging setup or density pass failed.
    #[error("{0}")]
    Native(String),
    /// Memory admission failed.
    #[error(transparent)]
    Admission(#[from] Admission),
    /// Worker pool or pass execution failed.
    #[error(transparent)]
    Pass(#[from] PassError),
    /// Cancelled while computing sensitivity.
    #[error("apparentsens was cancelled")]
    Cancelled,
    /// Selection held no unflagged cross-correlation samples with positive weight.
    #[error("apparentsens found no unflagged cross-correlation samples with positive weight")]
    NoAcceptedSamples,
}

impl From<Cancelled> for ApparentSensError {
    fn from(_: Cancelled) -> Self {
        Self::Cancelled
    }
}

impl From<crate::native::NativeError> for ApparentSensError {
    fn from(error: crate::native::NativeError) -> Self {
        match error {
            crate::native::NativeError::Admission(admission) => Self::Admission(admission),
            crate::native::NativeError::Cancelled(_) => Self::Cancelled,
            crate::native::NativeError::Other(err) => Self::Native(err.to_string()),
        }
    }
}

impl From<crate::imaging::ImagingError> for ApparentSensError {
    fn from(error: crate::imaging::ImagingError) -> Self {
        match error {
            crate::imaging::ImagingError::Admission(admission) => Self::Admission(admission),
            crate::imaging::ImagingError::Cancelled(_) => Self::Cancelled,
            crate::imaging::ImagingError::Pass(pass) => Self::Pass(pass),
            other => Self::Native(other.to_string()),
        }
    }
}

/// Output values produced by [`apparent_sensitivity`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ApparentSensOutcome {
    /// Effective RMS point-source sensitivity (`effSens` in CASA), in Jy/beam
    /// assuming MS weights are `1 / sigma^2`.
    pub eff_sens: f64,
    /// Ratio of effective sensitivity to natural sensitivity (`relToNat` in CASA).
    pub rel_to_nat: f64,
    /// Natural sensitivity (`1 / sqrt(sum_natural_weight)`).
    pub natural_sens: f64,
    /// Total effective imaging weight (`sum(2 * w_img)` over accepted samples).
    pub sum_weight: f64,
    /// Total effective natural weight (`sum(2 * w_unpol)` over accepted samples).
    pub sum_natural_weight: f64,
    /// Sum of `2 * w_img^2 / w_unpol` over accepted samples.
    pub sum_weight_sq_over_nat: f64,
    /// Cross-correlation channel count with unflagged parallel hands and `w_img > 0`.
    pub accepted_samples: u64,
}

/// Compute CASA-compatible apparent point-source sensitivity.
///
/// Supply the host, resource policy and cancellation token in [`RunContext`].
/// A pre-cancelled run returns [`ApparentSensError::Cancelled`] before opening
/// the MeasurementSet.
///
/// # Errors
///
/// Returns [`ApparentSensError`] on invalid parameters, preparation or
/// admission failure, cancellation, or empty accepted samples.
pub fn apparent_sensitivity(
    request: &ApparentSensRequest,
    context: &RunContext,
) -> Result<ApparentSensOutcome, ApparentSensError> {
    if context.cancel.is_cancelled() {
        return Err(ApparentSensError::Cancelled);
    }
    let imaging = request.to_imaging_request()?;
    sensitivity(&imaging, context)
}

pub(crate) fn sensitivity(
    imaging: &crate::ImagingRequest,
    context: &RunContext,
) -> Result<ApparentSensOutcome, ApparentSensError> {
    with_weights(imaging, context, |source, team, npol, generation| {
        measure(source, team, npol, generation, context)
    })
}

pub(crate) fn with_weights<T>(
    imaging: &crate::ImagingRequest,
    context: &RunContext,
    consume: impl FnOnce(
        &mut dyn BoundedSource,
        &casa_imaging_runtime::pass::WorkerTeam,
        usize,
        &WeightingGeneration,
    ) -> Result<T, ApparentSensError>,
) -> Result<T, ApparentSensError> {
    charge_process_caches(&context.host, &context.policy)?;
    let _measures = casa_imaging_runtime::admit(
        &context.host,
        &context.policy,
        &casa_imaging_runtime::Demand {
            phase: "measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )?;

    let prepared = crate::compile::prepare(imaging, context)?;
    let observation = compile_observation(prepared.snapshot).map_err(PrepareError::from)?;
    drop(prepared.survey);
    let problem = compile(ProblemInput::new(
        prepared.specification,
        prepared.geometry,
        observation,
        prepared.model_lifecycle,
    ))?;

    let runtime = ApplicationRuntime {
        density: None,
        host: context.host,
        resource_policy: context.policy,
        backend: BackendChoice::Cpu,
        grid_precision: None,
        ft_padding: None,
        cancel: context.cancel.clone(),
        spill_directory: PathBuf::from("."),
        diagnostics: imaging.diagnostics,
    };
    let route = crate::native::batch_route(
        &problem,
        prepared.observation,
        (false, false, false),
        &runtime,
    )?;
    let mut source = ObservationSource::new(&problem, &route.value, 1, None, false);
    let correlations = selected_correlations(&problem)?;
    let npol = correlations.len();
    if npol == 0 {
        return Err(ApparentSensError::NoAcceptedSamples);
    }

    let domain_idx = weighting_domain_index(&problem);
    let domain = &problem.geometry().domains()[domain_idx];
    let teams = WorkerTeams::new(context.policy.cores(&context.host))?;
    let team = teams.compute();

    let operator = standard_density_operator(
        &problem,
        domain,
        &correlations,
        KernelAdmission {
            host: &context.host,
            policy: &context.policy,
            workers: team.workers(),
        },
    )?;
    let weighting_gen = weighting(
        &problem,
        &operator,
        &mut source,
        team,
        &context.cancel,
        (
            &context.host,
            &context.policy,
            &runtime.spill_directory,
            u64::MAX,
        ),
        imaging.saved_density.as_deref(),
    )?;
    consume(&mut source, team, npol, &weighting_gen.0)
}

fn measure(
    source: &mut dyn BoundedSource,
    team: &casa_imaging_runtime::pass::WorkerTeam,
    npol: usize,
    weighting_gen: &WeightingGeneration,
    context: &RunContext,
) -> Result<ApparentSensOutcome, ApparentSensError> {
    source
        .begin(PlaneRange::new(0, 1), false, SampleContent::FlagsAndWeights)
        .map_err(PassError::Source)?;
    let mut block = NativeBlock::with_layout(source.maximum_block_layout());
    let mut sum_w_nat = 0.0_f64;
    let mut sum_w_img = 0.0_f64;
    let mut sum_w_img2_over_nat = 0.0_f64;
    let mut accepted_samples = 0_u64;
    let untapered_natural = matches!(weighting_gen, WeightingGeneration::Natural { taper: None });

    let briggs_grid = match weighting_gen {
        WeightingGeneration::Density {
            grid,
            robust: Some(_),
            bandwidth: None,
            taper: None,
        } if npol == 4 && grid.shape().total_planes() == 1 => Some(grid),
        _ => None,
    };

    while source
        .fill_with(&mut block, Some(team))
        .map_err(PassError::Source)?
    {
        if context.cancel.is_cancelled() {
            return Err(ApparentSensError::Cancelled);
        }
        for row_idx in 0..block.len() {
            let row = block.row(0, row_idx);
            if row.row_flag || row.context.antennas[0] == row.context.antennas[1] {
                continue;
            }
            let uvw_m = row.context.original_uvw_m.unwrap_or(row.uvw_m);
            // At fixed input weight and density plane, untapered Briggs depends
            // only on the density. Still evaluate the CASA cell for every channel.
            let row_grid = match row.weights {
                RowWeights::Uniform(_) | RowWeights::PerPol(_) => briggs_grid,
                _ => None,
            };
            let mut last_density = None;
            let mut last_weight = 0.0;
            for (ch, &freq_hz) in row.frequencies_hz.iter().enumerate() {
                // CASA tests the same parallel hands that supply the unpolarized weight.
                // Cross-hand flags still participate in the separate density pass.
                let flagged = if npol == 4 {
                    row.flags.get(ch * 4) || row.flags.get(ch * 4 + 3)
                } else {
                    row.flags.channel_any_flagged(npol, ch)
                };
                if flagged {
                    continue;
                }
                let w_unpol = row.weights.unpolarized_channel(npol, ch);
                if !w_unpol.is_finite() || w_unpol <= 0.0 {
                    continue;
                }
                let w_img = if untapered_natural {
                    w_unpol
                } else {
                    let density_uv = DensityUv::casa(uvw_m, freq_hz);
                    let weight = || {
                        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
                        let placement = Placement {
                            u: uvw_m[0] * scale,
                            v: uvw_m[1] * scale,
                            w: 0.0,
                            prediction_w_positive: false,
                            phase: 0.0,
                            plane: 0,
                            spectral: 0.0,
                            cf: CfKey::default(),
                            gradient: [0.0, 0.0],
                        };
                        weighting_gen.imaging_weight(&placement, density_uv, w_unpol)
                    };
                    if let Some(grid) = row_grid {
                        let density = grid.lookup(0, density_uv);
                        if density != last_density {
                            last_weight = weight();
                            last_density = density;
                        }
                        last_weight
                    } else {
                        weight()
                    }
                };
                if !w_img.is_finite() || w_img <= 0.0 {
                    continue;
                }
                let wn = f64::from(w_unpol);
                let wi = f64::from(w_img);
                sum_w_nat += 2.0 * wn;
                sum_w_img += 2.0 * wi;
                sum_w_img2_over_nat += 2.0 * (wi * wi) / wn;
                accepted_samples += 1;
            }
        }
    }

    if accepted_samples == 0 || !(sum_w_img > 0.0 && sum_w_nat > 0.0 && sum_w_img2_over_nat > 0.0) {
        return Err(ApparentSensError::NoAcceptedSamples);
    }
    let eff_sens = sum_w_img2_over_nat.sqrt() / sum_w_img;
    let natural_sens = 1.0 / sum_w_nat.sqrt();
    let rel_to_nat = eff_sens / natural_sens;

    Ok(ApparentSensOutcome {
        eff_sens,
        rel_to_nat,
        natural_sens,
        sum_weight: sum_w_img,
        sum_natural_weight: sum_w_nat,
        sum_weight_sq_over_nat: sum_w_img2_over_nat,
        accepted_samples,
    })
}
