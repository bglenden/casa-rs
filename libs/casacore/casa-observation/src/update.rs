// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing back: what an update session may write, and the values one
//! delivered batch's samples receive.
//!
//! An update addresses the samples of a batch the same session delivered:
//! the store maps them to its own native units (MAIN rows, Zarr chunks),
//! and a sample with no native address (MSv2 padding) receives nothing. A
//! batch's address ([`BatchAddress`]) outlives its buffers, so a consumer
//! that hands a batch's samples to another thread writes them back without
//! keeping the batch. The targets are declared when the session opens, so
//! the structural preflight (the variable exists, the data groups sharing
//! it are accepted) runs before any payload. Values are checked against the
//! batch before anything is written; a refused write writes nothing of its
//! batch.
//!
//! One updater serves one traversal, written batch for batch in any order,
//! with boolean flags only; the slices of a
//! [`TimeSplit`](crate::TimeSplit) each have their own updater, live at
//! once.

use std::ops::Range;
use std::sync::Arc;

use casa_core::Correlation;
use casa_core::measures::{EpochRef, EpochView, MjdHighPrec};
use ndarray::{ArrayView1, ArrayView3, Axis};
use num_complex::Complex32;

use crate::{Catalogue, ObservationError, PartitionId, VisibilityBatch, WeightRule};

/// A role a session writes, of one data group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WritableRole {
    /// The group's visibilities (MSv2 `DATA`, `CORRECTED_DATA` or
    /// `MODEL_DATA`; MSv4 the group's correlated-data variable).
    Visibilities,
    /// The group's element flags (`FLAG`). Row flags (`FLAG_ROW`) and flag
    /// categories are never written: a flag change cannot clear them.
    Flags,
    /// The group's weights (`WEIGHT`, `WEIGHT_SPECTRUM` or MSv4 `WEIGHT`).
    Weights,
}

/// Whether a target may write a variable other data groups share: data
/// groups commonly share their flags and weights, so writing one group's
/// flags changes every group's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum AliasScope {
    /// Refuse the target when another group shares its variable.
    #[default]
    Refuse,
    /// Write the shared variable, for every group that shares it.
    Accept,
}

/// One thing an update session may write, declared when it opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateTarget {
    /// The data group, by name.
    pub data_group: String,
    /// The role.
    pub role: WritableRole,
    /// Whether the variable may be shared with other groups.
    pub aliases: AliasScope,
    /// Create the group's visibility variable when the store lacks it,
    /// initialized as CASA initializes it: `corrected` from the `base`
    /// group's visibilities (`CORRECTED_DATA` from `DATA`), so what a pass
    /// skips reads as uncorrected; `model` with a unit point source at the
    /// phase centre (1, and 0 in the cross hands), so what a pass skips
    /// reads as CASA's default model. Stores that cannot add a variable
    /// refuse.
    pub create: bool,
}

impl UpdateTarget {
    /// A target that writes `role` of `data_group`, refusing aliases and
    /// creating nothing.
    #[must_use]
    pub fn new(data_group: impl Into<String>, role: WritableRole) -> Self {
        Self {
            data_group: data_group.into(),
            role,
            aliases: AliasScope::Refuse,
            create: false,
        }
    }
}

/// A target as the store resolved it: the native variable it writes and
/// the other groups that share that variable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTarget {
    /// The declared target.
    pub target: UpdateTarget,
    /// The native variable or column written.
    pub variable: String,
    /// The other data groups that read the same variable, which the write
    /// changes too.
    pub aliases: Vec<String>,
    /// Whether the session creates the variable.
    pub created: bool,
}

/// What a store's updates guarantee on failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UpdateGuarantees {
    /// Each physical unit (an MSv4 chunk object) is replaced whole: a
    /// failure or a killed process leaves the old unit or the new one,
    /// never a mixture. Units already replaced stay replaced: there is no
    /// transaction across units.
    pub atomic_units: bool,
    /// Another process is excluded while any of the session's updaters is
    /// live (casacore's write lock on MAIN for MSv2). MSv4 has no
    /// cross-process lock protocol.
    pub cross_process_lock: bool,
}

/// How a weight patch treats channels the native weight shares: an MSv2
/// `WEIGHT` is one value per row and correlation that every channel reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WeightChannels {
    /// Change the delivered channels only. Where the native weight is
    /// shared by channels, this is refused unless the batch delivers every
    /// channel and gives each sample and product one value: the patch must
    /// not change a channel it does not address.
    Delivered,
    /// Change every channel of the partition: the patch gives each sample
    /// and product one value, which every channel takes.
    All,
}

/// The new values of one target for the samples, channels and products of
/// the batch they are written against, each `[sample, channel, product]`.
#[derive(Clone, Copy, Debug)]
pub enum PatchValues<'a> {
    /// Replace the visibilities where `written` holds, or every one when it
    /// is `None`. An element it leaves keeps its stored value, and a
    /// sample it leaves wholly is not touched: a pass that images some of
    /// a batch's samples and channels writes back exactly those.
    Visibilities {
        /// The visibilities.
        values: ArrayView3<'a, Complex32>,
        /// Which elements are written.
        written: Option<ArrayView3<'a, bool>>,
    },
    /// Change element flags: `set` sets and `clear` clears where true;
    /// elements neither names keep their stored flag. A sample may not be
    /// both set and cleared.
    Flags {
        /// Flags to set.
        set: Option<ArrayView3<'a, bool>>,
        /// Flags to clear.
        clear: Option<ArrayView3<'a, bool>>,
    },
    /// Replace the weights.
    Weights {
        /// The weights.
        values: ArrayView3<'a, f32>,
        /// Which channels they change.
        channels: WeightChannels,
    },
}

impl<'a> PatchValues<'a> {
    /// Replace every visibility.
    #[must_use]
    pub fn visibilities(values: ArrayView3<'a, Complex32>) -> Self {
        Self::Visibilities {
            values,
            written: None,
        }
    }

    /// The role these values write.
    #[must_use]
    pub fn role(&self) -> WritableRole {
        match self {
            Self::Visibilities { .. } => WritableRole::Visibilities,
            Self::Flags { .. } => WritableRole::Flags,
            Self::Weights { .. } => WritableRole::Weights,
        }
    }

    /// Whether checking these values needs the batch's payload, not only
    /// its address: clearing a flag or writing a weight must not turn
    /// padding into an acquisition, and an MSv4 store knows its padding
    /// only from the batch's weights ([`Updater::write_at`]).
    #[must_use]
    pub fn needs_payload(&self) -> bool {
        match self {
            Self::Visibilities { .. } => false,
            Self::Flags { clear, .. } => clear.is_some(),
            Self::Weights { .. } => true,
        }
    }

    /// Whether the patch writes anything of `sample`: always for flags and
    /// weights, and for visibilities when `written` holds one of its
    /// elements.
    #[must_use]
    pub fn writes_sample(&self, sample: usize) -> bool {
        match self {
            Self::Visibilities {
                written: Some(written),
                ..
            } => written
                .index_axis(Axis(0), sample)
                .iter()
                .any(|written| *written),
            _ => true,
        }
    }
}

/// Where a delivered batch's samples lie, without its payload: its
/// partition, times, channels and correlation products, and the catalogue
/// and weight rule it was delivered with ([`VisibilityBatch::address`]).
///
/// The address is owned, so it outlives the buffers the batch borrowed: a
/// consumer that packs a batch's samples and hands them to another thread
/// writes them back through [`Updater::write_at`] once those buffers hold
/// the next batch. Only a delivered batch gives one, so an address names
/// samples a store delivered, as a batch does.
#[derive(Clone, Debug)]
pub struct BatchAddress {
    catalogue: Arc<Catalogue>,
    partition: PartitionId,
    time_scale: EpochRef,
    time_origin: MjdHighPrec,
    offsets_s: Vec<f64>,
    first_channel: usize,
    channels: usize,
    correlations: Vec<Correlation>,
    weight_rule: WeightRule,
}

impl VisibilityBatch<'_> {
    /// The batch's address, which outlives its buffers.
    #[must_use]
    pub fn address(&self) -> BatchAddress {
        BatchAddress {
            catalogue: Arc::clone(self.catalogue),
            partition: self.partition,
            time_scale: self.time.reference(),
            time_origin: self.time.origin(),
            offsets_s: self.time.offsets_s().to_vec(),
            first_channel: self.first_channel,
            channels: self.channel_count(),
            correlations: self.correlations.to_vec(),
            weight_rule: self.group.weight_rule,
        }
    }
}

impl BatchAddress {
    /// The catalogue the batch was delivered with: the store's opening that
    /// delivered it.
    #[must_use]
    pub fn catalogue(&self) -> &Arc<Catalogue> {
        &self.catalogue
    }

    /// The partition.
    #[must_use]
    pub fn partition(&self) -> PartitionId {
        self.partition
    }

    /// The batch's times, in the partition's scale and origin.
    #[must_use]
    pub fn time(&self) -> EpochView<'_> {
        EpochView::new(
            self.time_scale,
            self.time_origin,
            ArrayView1::from(self.offsets_s.as_slice()),
        )
    }

    /// Number of times.
    #[must_use]
    pub fn times(&self) -> usize {
        self.offsets_s.len()
    }

    /// Samples per time: the partition's baselines.
    #[must_use]
    pub fn samples_per_time(&self) -> usize {
        self.catalogue.partition(self.partition).baselines.len()
    }

    /// Number of samples.
    #[must_use]
    pub fn samples(&self) -> usize {
        self.times() * self.samples_per_time()
    }

    /// The partition's native channels the batch holds.
    #[must_use]
    pub fn channels(&self) -> Range<usize> {
        self.first_channel..self.first_channel + self.channels
    }

    /// The delivered correlation products, in the partition's order.
    #[must_use]
    pub fn correlations(&self) -> &[Correlation] {
        &self.correlations
    }

    /// What the batch's weights were: stored, or made from the sigmas.
    #[must_use]
    pub fn weight_rule(&self) -> WeightRule {
        self.weight_rule
    }

    /// The shape of every patch array: `[samples, channels, correlations]`.
    #[must_use]
    pub fn shape(&self) -> [usize; 3] {
        [self.samples(), self.channels, self.correlations.len()]
    }
}

/// What an updater wrote, for the evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpdateReport {
    /// Batches written.
    pub batches: usize,
    /// Samples given a native address and written.
    pub samples: usize,
    /// Samples with no native address (MSv2 padding): nothing was written
    /// for them.
    pub unaddressed: usize,
    /// Native units written: MSv2 cells, MSv4 chunk objects.
    pub units_written: usize,
    /// Native units read back to merge a change into what they hold: an
    /// MSv2 cell a patch covers only partly, an MSv4 chunk a flush covers
    /// only partly. A unit a patch supplies whole is never read.
    pub units_read: usize,
    /// The most bytes the updater holds between batches: MSv4, one
    /// chunk-row of times of each target variable over the channel chunks
    /// the traversal reaches (every channel for weights); MSv2, none.
    pub held_bytes: usize,
}

/// Writes one traversal's batches back to its store.
///
/// An updater is bound to a traversal and to some of its session's
/// targets (`casa_ms::observation_io::UpdateSession::updater`); each call
/// gives the values of those targets, in that order, for one delivered
/// batch. It takes the traversal's batches in any order, and any of them:
/// the times it is not given keep what they hold, as the elements and
/// samples a visibility patch leaves do.
///
/// Only [`Self::finish`] completes an update: an updater dropped without
/// it leaves what it wrote and discards what it held (an MSv4 updater's
/// window of up to one chunk-row of times), and reports neither.
pub trait Updater: Send {
    /// Write `values`, one per bound target, for `batch`'s samples.
    ///
    /// # Errors
    ///
    /// When a value disagrees with its target or the batch, the batch is
    /// not of the traversal (another observation's, other channels, times
    /// outside its selection), or a change is refused (a weight shared by
    /// channels the patch does not address, a flag cleared or a finite
    /// weight written where the store holds padding). Nothing of `batch` is
    /// then written. A storage failure leaves what the store's guarantees
    /// state.
    fn write(
        &mut self,
        batch: &VisibilityBatch<'_>,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError>;

    /// Write `values` for the samples of the delivered batch `address`
    /// names, as [`Self::write`] writes them for the batch, once its
    /// buffers are gone. A change whose check reads the batch's payload
    /// ([`PatchValues::needs_payload`]: a flag cleared, a weight written)
    /// is refused, on every store: an MSv4 store knows its padding only from
    /// the batch's weights.
    ///
    /// # Errors
    ///
    /// As [`Self::write`], and when a value needs the batch's payload.
    fn write_at(
        &mut self,
        address: &BatchAddress,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError>;

    /// Finish: write what is still held and report.
    ///
    /// # Errors
    ///
    /// When storage fails.
    fn finish(self: Box<Self>) -> Result<UpdateReport, ObservationError>;
}

/// Refuse, for [`Updater::write_at`], values whose check needs the batch's
/// payload ([`PatchValues::needs_payload`]).
///
/// # Errors
///
/// [`ObservationError::InvalidRequest`] naming the first such value.
pub fn refuse_payload_checks(values: &[PatchValues<'_>]) -> Result<(), ObservationError> {
    match values.iter().position(PatchValues::needs_payload) {
        Some(index) => Err(ObservationError::InvalidRequest {
            reason: format!(
                "patch value {index} clears flags or writes weights, which must not turn \
                 padding into an acquisition: write it against the batch, whose weights mark \
                 padding, not its address"
            ),
        }),
        None => Ok(()),
    }
}

/// Check `values` against the bound `roles` and the batch at `address`
/// before anything is written: one value per role, in order, each of the
/// batch's shape (a visibility patch's mask too); no sample both set and
/// cleared; and a weight patch for every channel giving each sample and
/// product one value.
///
/// # Errors
///
/// [`ObservationError::InvalidRequest`] naming the first disagreement.
pub fn check_values(
    address: &BatchAddress,
    roles: &[WritableRole],
    values: &[PatchValues<'_>],
) -> Result<(), ObservationError> {
    let refuse = |reason: String| Err(ObservationError::InvalidRequest { reason });
    if values.len() != roles.len() {
        return refuse(format!(
            "{} patch values for {} bound targets",
            values.len(),
            roles.len()
        ));
    }
    let shape = address.shape();
    for (index, (value, role)) in values.iter().zip(roles).enumerate() {
        if value.role() != *role {
            return refuse(format!(
                "patch value {index} writes {:?}; its target is {role:?}",
                value.role()
            ));
        }
        let shapes: [Option<&[usize]>; 2] = match value {
            PatchValues::Visibilities { values, written } => [
                Some(values.shape()),
                written.as_ref().map(|mask| mask.shape()),
            ],
            PatchValues::Flags { set, clear } => [
                set.as_ref().map(|mask| mask.shape()),
                clear.as_ref().map(|mask| mask.shape()),
            ],
            PatchValues::Weights { values, .. } => [Some(values.shape()), None],
        };
        if let Some(wrong) = shapes
            .into_iter()
            .flatten()
            .find(|actual| *actual != shape.as_slice())
        {
            return refuse(format!(
                "patch value {index} has shape {wrong:?}; the batch's is {shape:?}"
            ));
        }
        match value {
            PatchValues::Flags {
                set: Some(set),
                clear: Some(clear),
            } if set.iter().zip(clear).any(|(set, clear)| *set && *clear) => {
                return refuse(format!("patch value {index} both sets and clears a flag"));
            }
            // Weights patched from weights made from the sigmas would write
            // sigmas back as weights, unannounced.
            PatchValues::Weights { .. } if address.weight_rule != WeightRule::Stored => {
                return refuse(format!(
                    "patch value {index} writes weights for a batch whose weights were made \
                     from the sigmas ({:?}); patch weights from a traversal of the stored \
                     weights",
                    address.weight_rule
                ));
            }
            PatchValues::Weights {
                values,
                channels: WeightChannels::All,
            } if !uniform_over_channels(values) => {
                return refuse(format!(
                    "patch value {index} changes every channel's weight but gives a sample's \
                     channels different values"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Whether every sample and product has one value across channels.
#[must_use]
pub fn uniform_over_channels(values: &ArrayView3<'_, f32>) -> bool {
    if values.shape()[1] <= 1 {
        return true;
    }
    values.axis_iter(Axis(0)).all(|sample| {
        let first = sample.index_axis(Axis(0), 0);
        sample.axis_iter(Axis(0)).skip(1).all(|channel| {
            channel
                .iter()
                .zip(&first)
                .all(|(a, b)| a.to_bits() == b.to_bits())
        })
    })
}

#[cfg(test)]
mod tests {
    use ndarray::Array3;

    use super::*;
    use crate::BatchBuffers;
    use crate::buffers::tests::fill;

    fn address(rule: WeightRule) -> BatchAddress {
        let mut buffers = BatchBuffers::default();
        fill(&mut buffers, |header, _| header.weight_rule = rule).expect("fill");
        buffers.batch().expect("batch").address()
    }

    #[test]
    fn uniform_over_channels_handles_empty_single_and_nan_cubes() {
        let zero_ch = Array3::<f32>::zeros([4, 0, 2]);
        assert!(uniform_over_channels(&zero_ch.view()));
        let one_ch = Array3::from_elem([2, 1, 2], 3.0_f32);
        assert!(uniform_over_channels(&one_ch.view()));
        let nan_uniform = Array3::from_elem([2, 3, 2], f32::NAN);
        assert!(uniform_over_channels(&nan_uniform.view()));
        let mut diff = Array3::from_elem([2, 3, 1], 1.0_f32);
        diff[[1, 2, 0]] = 2.0;
        assert!(!uniform_over_channels(&diff.view()));
    }

    #[test]
    fn check_values_and_refuse_payload_checks_enforce_patch_invariants() {
        let addr = address(WeightRule::Stored);
        assert_eq!(addr.shape(), [4, 2, 1]);
        assert_eq!(addr.channels(), 0..2);
        assert_eq!(addr.time().len(), 2);

        let vis = Array3::from_elem([4, 2, 1], Complex32::new(1.0, 0.0));
        let mut written = Array3::from_elem([4, 2, 1], false);
        written[[2, 1, 0]] = true;
        let vis_patch = PatchValues::Visibilities {
            values: vis.view(),
            written: Some(written.view()),
        };
        assert!(!vis_patch.writes_sample(0));
        assert!(vis_patch.writes_sample(2));
        assert!(!vis_patch.needs_payload());
        check_values(&addr, &[WritableRole::Visibilities], &[vis_patch]).expect("valid vis");
        refuse_payload_checks(&[vis_patch]).expect("vis allowed via address");

        let set = Array3::from_elem([4, 2, 1], true);
        let clear = Array3::from_elem([4, 2, 1], true);
        let conflict_flags = PatchValues::Flags {
            set: Some(set.view()),
            clear: Some(clear.view()),
        };
        assert!(refuse_payload_checks(&[conflict_flags]).is_err());
        assert!(check_values(&addr, &[WritableRole::Flags], &[conflict_flags]).is_err());

        let mut weights = Array3::from_elem([4, 2, 1], 1.0_f32);
        weights[[0, 1, 0]] = 2.0;
        let non_uniform = PatchValues::Weights {
            values: weights.view(),
            channels: WeightChannels::All,
        };
        assert!(refuse_payload_checks(&[non_uniform]).is_err());
        assert!(check_values(&addr, &[WritableRole::Weights], &[non_uniform]).is_err());

        let uniform_w = Array3::from_elem([4, 2, 1], 1.0_f32);
        let w_patch = PatchValues::Weights {
            values: uniform_w.view(),
            channels: WeightChannels::All,
        };
        check_values(&addr, &[WritableRole::Weights], &[w_patch]).expect("uniform stored");
        let sigma_addr = address(WeightRule::InverseSigmaSquared);
        assert!(check_values(&sigma_addr, &[WritableRole::Weights], &[w_patch]).is_err());
        assert!(check_values(&addr, &[WritableRole::Flags], &[w_patch]).is_err());
        assert!(check_values(&addr, &[], &[w_patch]).is_err());
    }
}
