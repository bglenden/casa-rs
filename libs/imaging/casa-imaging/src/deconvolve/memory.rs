// SPDX-License-Identifier: LGPL-3.0-or-later

//! Phase-by-phase memory admission for standalone image-domain `deconvolve` (#3014).

use std::mem::size_of;
use std::path::Path;

use casa_imaging_deconvolution::{
    CycleControls, ImageDomainReconstructionMaskPlans, MajorCycleCompletion, MaskPlanes,
    ModelLifecycle, PlaneShape, Support, coupled_metadata_bytes, refresh_taylor_residuals_bytes,
    resident_bytes_per_cell, resident_channel_normal_bytes,
};
use casa_imaging_model::ModelSample;
use casa_imaging_runtime::{
    Admission, Demand, MinorCycleSetup, OwnerBytes, PsfCache, Reservation, admit_owned,
    free_memory, run_bytes,
};

use crate::RunContext;
use crate::compile::StartModel;
use crate::restart::{Family, MaskInput};

use super::inspect::InspectedImages;
use super::run::DeconvolveError;

/// Admit transient scratch bytes under the run's resource policy.
pub(super) fn admit_scratch(
    context: &RunContext,
    phase: &'static str,
    bytes: u64,
) -> Result<Reservation, Admission> {
    OwnerBytes {
        scratch: bytes,
        ..OwnerBytes::default()
    }
    .admit(&context.host, &context.policy, phase)
}

/// Admit `retained` resident bytes and `transient` scratch bytes together.
pub(super) fn admit_resident_and_scratch(
    context: &RunContext,
    phase: &'static str,
    retained: u64,
    transient: u64,
) -> Result<Reservation, Admission> {
    let total = retained.saturating_add(transient);
    let owners = OwnerBytes {
        taylor_planes: retained,
        scratch: transient,
        ..OwnerBytes::default()
    };
    admit_owned(
        &context.host,
        &context.policy,
        &Demand {
            phase,
            memory: total,
        },
        0,
        owners,
    )
}

/// Bytes held by `residual_masks` (`Vec<Option<Support>>`) and the transient
/// single-plane mask slice read while populating it.
pub(super) fn residual_mask_bytes(
    shape: [usize; 2],
    channels: usize,
    polarizations: usize,
    has_default_mask: bool,
) -> (u64, u64) {
    if !has_default_mask || polarizations != 1 {
        return (0, 0);
    }
    let plane = (shape[0] as u64).saturating_mul(shape[1] as u64);
    let retained =
        (channels as u64).saturating_mul(plane.saturating_add(size_of::<Option<Support>>() as u64));
    (retained, plane)
}

/// Bytes held by cloning `inspected.residual_masks` for minor-cycle preparation.
pub(super) fn residual_masks_clone_bytes(masks: &[Option<Support>]) -> u64 {
    let header = (masks.len() as u64).saturating_mul(size_of::<Option<Support>>() as u64);
    let payload: u64 = masks
        .iter()
        .flatten()
        .map(|support| support.shape().len() as u64)
        .sum();
    header.saturating_add(payload)
}

/// Resident and peak setup byte bounds for standalone `deconvolve`.
#[derive(Clone, Copy, Debug)]
pub(super) struct SetupMemoryPlan {
    /// Bytes held resident from setup completion through product publication:
    /// model generation, normal state, and `start_model_flux` records.
    pub(super) retained_bytes: u64,
    /// Peak bytes held at any stage during initial setup (start-model read,
    /// model initialization, pass-image reading, or normal-state append).
    pub(super) peak_bytes: u64,
}

/// Compute exact resident and setup-peak bounds before allocating cube arrays.
pub(super) fn plan_setup_memory(
    inspected: &InspectedImages,
    model_lifecycle: &ModelLifecycle,
    domain: &crate::compile::PreparedImageDomain,
    start_model: Option<&StartModel>,
    partial_existing_merge: bool,
) -> Result<SetupMemoryPlan, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let cells = checked_mul(nx, ny)?;
    let pols = inspected.polarizations;
    let channels = inspected.channels;
    let (terms, moments, coupled) = match inspected.family {
        Family::Single => (1_usize, 1_usize, channels == 1),
        Family::Taylor { terms } => (terms, 2 * terms - 1, true),
    };
    let data_values = checked_mul(checked_mul(checked_mul(channels, terms)?, pols)?, cells)?;
    let psf_values = checked_mul(checked_mul(checked_mul(channels, moments)?, pols)?, cells)?;
    let image_values = checked_mul(checked_mul(channels, pols)?, cells)?;
    let psf_planes = checked_mul(checked_mul(channels, moments)?, pols)?;
    let channel_planes = checked_mul(channels, pols)?;

    let model_bytes = model_lifecycle.resident_bytes();
    let model_init_window = (cells.min(data_values).min(1 << 16) as u64)
        .checked_mul(size_of::<ModelSample>() as u64)
        .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;
    let start_samples_bytes = if start_model.is_some() {
        bytes_of::<f32>(data_values)?
    } else {
        0
    };
    let start_flux_bytes = if start_model.is_some() {
        bytes_of::<([usize; 3], f64)>(channel_planes)?
    } else {
        0
    };
    let start_seeding_bytes = start_model.map_or(0, StartModel::seeding_bytes);
    let partial_merge_bytes = if partial_existing_merge {
        start_samples_bytes
            .checked_add(bytes_of::<f32>(image_values)?)
            .and_then(|bytes| bytes.checked_add(inspected.read_cache_bytes))
            .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?
    } else {
        0
    };

    let pass_residual = bytes_of::<f32>(data_values)?;
    let pass_psf = bytes_of::<f32>(psf_values)?;
    let pass_sum_weights = bytes_of::<f64>(psf_planes)?
        .checked_mul(2)
        .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;
    let read_meta = bytes_of::<bool>(channel_planes)?
        .checked_mul(2)
        .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;
    let read_slice = bytes_of::<f32>(image_values)?
        .checked_add(inspected.read_cache_bytes)
        .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;

    let normal_bytes = if coupled {
        let payload = (checked_mul(pols, cells)? as u64)
            .checked_mul(resident_bytes_per_cell(terms, moments, true))
            .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;
        payload
            .checked_add(coupled_metadata_bytes(&domain.role, pols, psf_planes))
            .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?
    } else {
        resident_channel_normal_bytes(data_values, psf_planes, false)?
    };

    let retained_bytes = checked_add_all(&[model_bytes, normal_bytes, start_flux_bytes])?;
    let start_read_peak = checked_add_all(&[
        start_seeding_bytes.max(partial_merge_bytes),
        start_flux_bytes,
    ])?;
    let model_init_peak = checked_add_all(&[
        start_samples_bytes,
        start_flux_bytes,
        model_bytes,
        model_init_window,
    ])?;
    let pass_read_peak = checked_add_all(&[
        model_bytes,
        start_flux_bytes,
        pass_residual,
        pass_psf,
        read_slice,
        read_meta,
    ])?;
    let append_peak = checked_add_all(&[
        model_bytes,
        start_flux_bytes,
        normal_bytes,
        pass_residual,
        pass_psf,
        pass_sum_weights,
    ])?;
    let peak_bytes = retained_bytes
        .max(start_read_peak)
        .max(model_init_peak)
        .max(pass_read_peak)
        .max(append_peak);
    Ok(SetupMemoryPlan {
        retained_bytes,
        peak_bytes,
    })
}

/// Additional heap bytes allocated during `apply_minor_updates_and_refresh`
/// beyond the retained state (`setup_charge`) and `minor.results`.
pub(super) fn refresh_extra_bytes(
    inspected: &InspectedImages,
    has_updates: bool,
    fft_threads: usize,
) -> Result<u64, DeconvolveError> {
    let [nx, ny] = inspected.shape;
    let cells = checked_mul(nx, ny)?;
    let pols = inspected.polarizations;
    let channels = inspected.channels;
    let terms = match inspected.family {
        Family::Single => 1_usize,
        Family::Taylor { terms } => terms,
    };
    let data_values = checked_mul(checked_mul(checked_mul(channels, terms)?, pols)?, cells)?;
    let refreshed_residual = bytes_of::<f32>(data_values)?;
    // Both ChannelLocal (`StoredChannelNormalDomain::refresh`) and Coupled
    // (`widen(&images.residual)`) allocate the new dirty/residual array while
    // the previous dirty/residual array and `refreshed_residual` remain live.
    let new_dirty = bytes_of::<f64>(data_values)?
        .checked_mul(2)
        .ok_or(casa_imaging_deconvolution::NormalStateError::ResidencyOverflow)?;
    let taylor_scratch = match inspected.family {
        Family::Single => 0,
        Family::Taylor { terms } => {
            let moments = 2 * terms - 1;
            let deltas = if has_updates {
                bytes_of::<f64>(checked_mul(checked_mul(terms, pols)?, cells)?)?
                    .saturating_add(bytes_of::<Vec<f64>>(checked_mul(terms, pols)?)?)
            } else {
                0
            };
            let orig_r =
                bytes_of::<f64>(checked_mul(terms, cells)?)?
                    .saturating_add(bytes_of::<Vec<f64>>(terms)?);
            let psfs = if has_updates {
                bytes_of::<f64>(checked_mul(moments, cells)?)?
                    .saturating_add(bytes_of::<Vec<f64>>(moments)?)
            } else {
                0
            };
            let refs = if has_updates {
                bytes_of::<&[f64]>(2 * terms + moments)?
            } else {
                0
            };
            let fft_work = if has_updates {
                refresh_taylor_residuals_bytes(PlaneShape::new(nx, ny), terms, fft_threads)
            } else {
                0
            };
            deltas
                .saturating_add(orig_r)
                .saturating_add(psfs)
                .saturating_add(refs)
                .saturating_add(fft_work)
        }
    };
    checked_add_all(&[refreshed_residual, new_dirty.max(taylor_scratch)])
}

fn checked_mul(left: usize, right: usize) -> Result<usize, DeconvolveError> {
    left.checked_mul(right)
        .ok_or_else(|| casa_imaging_deconvolution::NormalStateError::ResidencyOverflow.into())
}

fn bytes_of<T>(count: usize) -> Result<u64, DeconvolveError> {
    (count as u64)
        .checked_mul(size_of::<T>() as u64)
        .ok_or_else(|| casa_imaging_deconvolution::NormalStateError::ResidencyOverflow.into())
}

fn checked_add_all(parts: &[u64]) -> Result<u64, DeconvolveError> {
    parts.iter().try_fold(0_u64, |acc, &part| {
        acc.checked_add(part)
            .ok_or_else(|| casa_imaging_deconvolution::NormalStateError::ResidencyOverflow.into())
    })
}

/// Admit an existing `.mask` image before reading it and return its support
/// planes together with their retained reservation.
pub(super) fn admit_and_read_existing_mask(
    mask_path: &Path,
    cells: usize,
    context: &RunContext,
) -> Result<(MaskPlanes, Box<[bool]>, Reservation), DeconvolveError> {
    let input = MaskInput::open(mask_path)?;
    let mut charge = admit_scratch(context, "clean mask image", input.reading_bytes())?;
    let (planes, support) = input.read()?;
    charge.retain(MaskInput::retained_bytes(planes, cells));
    Ok((planes, support, charge))
}

/// Preflight the full minor-cycle workspace (including retained end residuals)
/// and admit the base solver workspace without double-reserving the end
/// residuals that `run_minor_cycle` admits incrementally per solved plane.
#[allow(clippy::too_many_arguments)]
pub(super) fn admit_minor_cycle(
    context: &RunContext,
    scientific: &MajorCycleCompletion,
    mask_plans: &ImageDomainReconstructionMaskPlans,
    setup: &MinorCycleSetup<'_>,
    cycle_controls: &CycleControls,
    cache: &PsfCache,
    workers: usize,
    retained_from_prepare: u64,
) -> Result<Reservation, DeconvolveError> {
    let full_needed = run_bytes(
        scientific,
        mask_plans,
        setup,
        cycle_controls,
        cache,
        workers,
    )
    .saturating_sub(retained_from_prepare);
    let available = free_memory(&context.host, &context.policy);
    if full_needed > available {
        return Err(DeconvolveError::Admission(Admission {
            phase: "minor cycle",
            required: full_needed,
            available,
        }));
    }
    let mut base_setup = setup.clone();
    base_setup.retain_end_residual = false;
    let base_needed = run_bytes(
        scientific,
        mask_plans,
        &base_setup,
        cycle_controls,
        cache,
        workers,
    )
    .saturating_sub(retained_from_prepare);
    Ok(admit_scratch(context, "minor cycle", base_needed)?)
}
