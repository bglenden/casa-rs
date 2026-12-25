// SPDX-License-Identifier: LGPL-3.0-or-later

//! Prove that a coordinate-only survey can count the whole MSv4 grid.
//! A finite weight in any native channel and product proves acquisition.
//! The converse requires every channel, even outside the image selection.

use casa_observation::{
    AccessRequest, BatchBuffers, Observation, ReadEvent, ReadExecutor, Traversal, VisibilityBatch,
};

use super::PrepareError;

/// Bind the survey and indicate whether it needs per-sample weight checks.
/// Only probe when weights are the only payload. UVW selections and AW
/// flag checks already inspect individual samples and keep the full read.
/// The probe releases its cursor before the next read, reuses the admitted
/// batch buffers and decode lanes, and retains no occupancy map or epochs.
pub(super) fn bind<'a>(
    observation: &'a dyn Observation,
    request: &AccessRequest,
    buffers: &mut BatchBuffers,
    executor: Option<&dyn ReadExecutor>,
) -> Result<(Traversal<'a>, bool), PrepareError> {
    let roles = request.roles;
    if roles.weights && !roles.flags && !roles.uvw {
        let estimate = observation.estimate(request)?;
        let width = estimate.partitions[0].natural_blocks.channels;
        let probe_width = if width > 0 && width < request.channels.len() {
            width
        } else if request.channels.len() > 1 {
            1
        } else {
            0
        };
        if probe_width > 0 {
            let mut probe = request.clone();
            probe.channels.end = probe.channels.start + probe_width;
            if all_acquired(observation, &probe, buffers, executor)? {
                probe.roles.weights = false;
                probe.channels.end = probe.channels.start + 1;
                return Ok((observation.bind_read(&probe)?, false));
            }
        }
    }
    Ok((observation.bind_read(request)?, roles.weights))
}

fn all_acquired(
    observation: &dyn Observation,
    probe: &AccessRequest,
    buffers: &mut BatchBuffers,
    executor: Option<&dyn ReadExecutor>,
) -> Result<bool, PrepareError> {
    let mut traversal = observation.bind_read(probe)?;
    while let Some(event) = traversal.next_with(buffers, executor)? {
        if let ReadEvent::Batch(batch) = event
            && (0..batch.samples()).any(|sample| stored_padding(&batch, sample))
        {
            // Ambiguous. Restart with all channels before mutating survey facts.
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether sample `sample` of `batch` is padding its store holds: every
/// weight across its native channels not finite. A NaN weight is
/// padding's one mark in both stores, and XRADIO's converter and
/// casa-rs's writer put it on every channel and product of a cell no
/// acquisition filled.
pub(super) fn stored_padding(batch: &VisibilityBatch<'_>, sample: usize) -> bool {
    batch
        .group
        .weights
        .expect("the survey reads a store's own padding's weights")
        .slice(ndarray::s![sample, .., ..])
        .iter()
        .all(|weight| !weight.is_finite())
}
