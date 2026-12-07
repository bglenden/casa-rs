// SPDX-License-Identifier: LGPL-3.0-or-later

//! Each image domain's mask plan, and the masks a major-cycle boundary
//! materializes from them: a static mask (every pixel, pixel boxes or a
//! reprojected mask image, its planes as CASA expands it), such a mask cut
//! to the primary beam of every channel and polarization at the first
//! boundary, or CASA's automatic mask of every channel and polarization,
//! which evolves from one boundary to the next.

use std::sync::Arc;

use casa_imaging_model::{DirectionCoordinateSpec, ModelSample};

use super::auto_multithresh::{
    AutoMultithreshControls, AutoMultithreshEvidence, auto_multithresh_bytes,
};
use super::auto_planes::{
    AutoMaskEvidence, AutoMaskSource, AutoMaskState, auto_mask_domain, block_beam_bytes,
    channel_blocks,
};
use super::primary_beam::{MaskBeamRead, cut_to_beam, valid_level};
use super::{MaskBox, MaskError, MaskPlanes, ReconstructionMask};
use crate::{FinalNormalState, ModelGeneration, NormalBasis, PsfSummary};

/// Deferred mask construction evaluated at an exact major-cycle boundary.
#[derive(Debug, Clone)]
pub enum ReconstructionMaskPlan {
    /// Admit every model-support pixel.
    FullPlane {
        /// Target model direction coordinate.
        coordinate: DirectionCoordinateSpec,
    },
    /// Admit the union of explicit target-grid boxes.
    Boxes {
        /// Target model direction coordinate.
        coordinate: DirectionCoordinateSpec,
        /// Inclusive target-grid regions.
        boxes: Vec<MaskBox>,
    },
    /// Admit exact target-grid support reprojected from a source mask's WCS.
    Reprojected {
        /// Target model direction coordinate.
        coordinate: DirectionCoordinateSpec,
        /// The planes the support holds, shared along an axis of one.
        planes: MaskPlanes,
        /// Canonical target-grid support produced by exact WCS reprojection,
        /// plane after plane (channel-major), each x-major; every mask
        /// materialized from the plan shares it.
        support: Arc<[bool]>,
    },
    /// A static mask cut to the primary beam at the run's first boundary:
    /// tclean's `usemask='pb'` (every pixel) and a named user mask under a
    /// `pbmask` above zero (`SDMaskHandler::makePBMask`), each kept in
    /// every channel and polarization where that plane's `.pb` exceeds
    /// `level`. It holds a plane per channel and polarization, and the next
    /// boundary keeps the mask it made, as tclean makes it once
    /// (`SynthesisDeconvolver::setupMask`).
    WithinPrimaryBeam {
        /// The static mask the beam cuts: every pixel, boxes or a
        /// reprojected support.
        within: Box<ReconstructionMaskPlan>,
        /// tclean's `pbmask`, in `[0, 1)`: the mask keeps the pixels whose
        /// `.pb` exceeds it.
        level: f64,
    },
    /// Generate CASA auto-multithreshold support of every plane from the
    /// current Normal State.
    AutoMultithresh {
        /// Target model direction coordinate.
        coordinate: DirectionCoordinateSpec,
        /// Thresholding, pruning, smoothing, and growth controls.
        controls: AutoMultithreshControls,
        /// Number of completed major cycles before this boundary.
        completed_major_cycles: usize,
        /// Whether the previous cycle reached its stopping threshold.
        cycle_threshold_reached: bool,
        /// Prior immutable mask generation, when another cycle already ran.
        previous: Option<Box<ReconstructionMask>>,
        /// The channels CASA's channel-stop rule froze
        /// (`SDMaskHandler::skipChannels`); empty before the first boundary.
        stopped_channels: Box<[bool]>,
    },
}

impl ReconstructionMaskPlan {
    /// A static `within` cut to the primary beam at `level`
    /// ([`Self::WithinPrimaryBeam`]).
    ///
    /// # Errors
    ///
    /// [`MaskError::InvalidPrimaryBeamMask`] when `within` is not a static
    /// mask or `level` is not in `[0, 1)`, which tclean refuses for
    /// `pbmask`.
    pub fn within_primary_beam(within: Self, level: f64) -> Result<Self, MaskError> {
        let plan = Self::WithinPrimaryBeam {
            within: Box::new(within),
            level,
        };
        plan.validate()?;
        Ok(plan)
    }

    /// Check a [`Self::WithinPrimaryBeam`] plan: it cuts a static mask at a
    /// level in `[0, 1)`.
    fn validate(&self) -> Result<(), MaskError> {
        match self {
            Self::WithinPrimaryBeam { within, level }
                if !valid_level(*level)
                    || !matches!(
                        **within,
                        Self::FullPlane { .. } | Self::Boxes { .. } | Self::Reprojected { .. }
                    ) =>
            {
                Err(MaskError::InvalidPrimaryBeamMask)
            }
            _ => Ok(()),
        }
    }

    /// Advance live automasking to the next major-cycle boundary from the
    /// mask `current` and its automatic evidence. A mask cut to the primary
    /// beam keeps `current`, whose support it shares.
    #[must_use]
    pub fn next_cycle(
        &self,
        current: &ReconstructionMask,
        evidence: Option<&AutoMaskEvidence>,
        completed_major_cycles: usize,
        cycle_threshold_reached: bool,
    ) -> Self {
        match self {
            Self::AutoMultithresh {
                coordinate,
                controls,
                ..
            } => Self::AutoMultithresh {
                coordinate: *coordinate,
                controls: *controls,
                completed_major_cycles,
                cycle_threshold_reached,
                previous: Some(Box::new(current.clone())),
                stopped_channels: evidence
                    .map(|evidence| evidence.stopped_channels().collect())
                    .unwrap_or_default(),
            },
            Self::WithinPrimaryBeam { .. } => Self::Reprojected {
                coordinate: current.coordinate,
                planes: current.planes,
                support: Arc::clone(&current.support),
            },
            other => other.clone(),
        }
    }

    /// The planes this plan's masks hold for an image of `channels` by
    /// `polarizations` planes: an automatic mask, or one cut to the
    /// primary beam, has one per plane.
    #[must_use]
    pub fn mask_planes(&self, channels: usize, polarizations: usize) -> MaskPlanes {
        match self {
            Self::FullPlane { .. } | Self::Boxes { .. } => MaskPlanes::SHARED,
            Self::Reprojected { planes, .. } => *planes,
            Self::AutoMultithresh { .. } | Self::WithinPrimaryBeam { .. } => {
                MaskPlanes::new(channels, polarizations)
                    .expect("an image has at least one channel and one polarization")
            }
        }
    }

    /// Upper bound on pixels that minor-cycle updates within this mask may
    /// touch on a plane of `shape` (`[nx, ny]`) under Chebyshev dilation of
    /// `radius` pixels (wrapping across image edges when `wrap` is true).
    ///
    /// Full-plane and automatic masks keep all `nx * ny` pixels; static box
    /// and reprojected masks (including when intersected with a primary beam)
    /// return their exact or bounded dilated support area.
    #[must_use]
    pub fn dilated_support_cells(&self, shape: [usize; 2], radius: usize, wrap: bool) -> usize {
        let len = shape[0].saturating_mul(shape[1]);
        if len == 0 {
            return 0;
        }
        match self {
            Self::FullPlane { .. } | Self::AutoMultithresh { .. } => len,
            Self::Boxes { boxes, .. } => dilated_boxes_cells(boxes, shape, radius, wrap),
            Self::WithinPrimaryBeam { within, .. } => {
                within.dilated_support_cells(shape, radius, wrap)
            }
            Self::Reprojected {
                planes, support, ..
            } => {
                let count = planes.count();
                if count == 0 || support.len() != count.saturating_mul(len) {
                    return len;
                }
                support
                    .chunks_exact(len)
                    .map(|plane| dilated_plane_cells(plane, shape, radius, wrap))
                    .max()
                    .unwrap_or(0)
            }
        }
    }

    /// Materialize the mask of domain `domain`, `shape` pixels with
    /// `planes` planes, at this boundary.
    fn materialize<E>(
        &self,
        domain: usize,
        (shape, planes): ([usize; 2], MaskPlanes),
        sources: &MaskSources<'_, E>,
    ) -> Result<(ReconstructionMask, Option<AutoMaskEvidence>), E>
    where
        E: From<MaskError> + Send,
    {
        let mask = match self {
            Self::FullPlane { coordinate } => ReconstructionMask::full_plane(*coordinate, shape)?,
            Self::Boxes { coordinate, boxes } => {
                ReconstructionMask::from_boxes(*coordinate, shape, boxes.iter().copied())?
            }
            Self::Reprojected {
                coordinate,
                planes: held,
                support,
            } => {
                if !held.covers(planes.channels(), planes.polarizations()) {
                    return Err(MaskError::ShapeMismatch.into());
                }
                ReconstructionMask::from_plane_support(
                    *coordinate,
                    shape,
                    *held,
                    Arc::clone(support),
                )?
            }
            Self::WithinPrimaryBeam { within, level } => {
                self.validate()?;
                let static_sources = MaskSources {
                    auto: None,
                    beam: None,
                };
                let (within, _) = within.materialize(domain, (shape, planes), &static_sources)?;
                cut_to_beam(&within, (domain, planes), *level, sources.beam)?
            }
            Self::AutoMultithresh {
                coordinate,
                controls,
                completed_major_cycles,
                cycle_threshold_reached,
                previous,
                stopped_channels,
            } => {
                let source = sources.auto.ok_or(MaskError::InvalidBeamArea)?;
                let state = AutoMaskState {
                    coordinate: *coordinate,
                    controls,
                    completed_major_cycles: *completed_major_cycles,
                    threshold_reached: *cycle_threshold_reached,
                    previous: previous.as_deref(),
                    stopped_channels,
                };
                let (mask, evidence) = auto_mask_domain(&state, domain, shape, planes, source)?;
                return Ok((mask, Some(evidence)));
            }
        };
        Ok((mask, None))
    }
}

/// What a boundary's masks read of its planes from the owner of the minor
/// cycle: the planes an automatic mask is made from, and each plane's
/// `.pb`, which a mask cut to the primary beam reads.
pub struct MaskSources<'a, E> {
    /// The planes of an automatic mask; required by one.
    pub auto: Option<&'a AutoMaskSource<'a, E>>,
    /// Each plane's pixels above a `.pb` level; required by a mask cut to
    /// the primary beam ([`ReconstructionMaskPlan::WithinPrimaryBeam`]).
    pub beam: Option<&'a MaskBeamRead<'a, E>>,
}

impl<E> Default for MaskSources<'_, E> {
    fn default() -> Self {
        Self {
            auto: None,
            beam: None,
        }
    }
}

/// Canonical per-image-domain mask plans for one shared reconstruction cycle.
///
/// Plan ordinal is the compiled image-domain ordinal. Construction rejects an
/// empty collection; materialization checks the domain count and shapes
/// against the Normal State.
#[derive(Debug, Clone)]
pub struct ImageDomainReconstructionMaskPlans {
    plans: Box<[ReconstructionMaskPlan]>,
    /// Major cycles completed before the boundary these plans are for.
    completed_major_cycles: usize,
}

/// The clean mask tclean's robust noise estimate (`fastnoise=False`)
/// leaves out of one plane's statistics at a boundary
/// (`SDMaskHandler::calcRobustImageStatistics`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoiseMaskExclusion<'a> {
    /// No mask yet: Chauvenet statistics of the valid pixels. tclean's
    /// first noise estimate reads the mask image before it is filled.
    Unmasked,
    /// The plane's clean mask, in canonical x-major order: the classical
    /// statistics outside it, or Chauvenet's when it is empty or `full`.
    Mask {
        /// The plane's support.
        support: &'a [bool],
        /// Whether the mask covers the whole first plane CASA's statistics
        /// read it from: the automatic mask's channel block, or else the
        /// plane itself.
        full: bool,
    },
    /// A plane whose automatic mask stopped evolving: tclean records its
    /// statistics as zero.
    Stopped,
}

/// Immutable per-image-domain masks of one shared cycle.
#[derive(Debug, Clone)]
pub struct ImageDomainReconstructionMasks {
    masks: Box<[ReconstructionMask]>,
}

/// Materialized domain masks and their optional auto-mask evidence.
#[derive(Debug, Clone)]
pub struct ImageDomainMaskMaterialization {
    masks: ImageDomainReconstructionMasks,
    auto_mask_evidence: Box<[Option<AutoMaskEvidence>]>,
}

/// Exact spatial-support generation consumed by one reconstruction cycle.
#[derive(Debug, Clone)]
pub enum ReconstructionMaskSet {
    /// One support used by a scalar, cube, or Taylor solve.
    Shared(Box<ReconstructionMask>),
    /// One canonical support for every compiled image domain.
    Domains(ImageDomainReconstructionMasks),
}

impl ReconstructionMaskSet {
    /// Return the primary support.
    #[must_use]
    pub const fn primary(&self) -> &ReconstructionMask {
        match self {
            Self::Shared(mask) => mask,
            Self::Domains(masks) => masks.primary(),
        }
    }

    /// Return canonical image-domain supports when this is a multi-chart cycle.
    #[must_use]
    pub const fn domains(&self) -> Option<&ImageDomainReconstructionMasks> {
        match self {
            Self::Domains(masks) => Some(masks),
            Self::Shared(_) => None,
        }
    }
}

/// The channel and polarization planes of `normal`: a Taylor family's
/// terms share one plane per polarization.
fn normal_planes(normal: &FinalNormalState) -> MaskPlanes {
    let channels = if normal.basis() == NormalBasis::Taylor {
        1
    } else {
        normal.channel_count()
    };
    MaskPlanes::new(channels, normal.polarization_count())
        .expect("a normal state has at least one channel and one polarization")
}

impl ImageDomainReconstructionMaskPlans {
    /// Adopt one non-empty plan for each image domain in compiled order.
    ///
    /// # Errors
    ///
    /// No plan, or a mask cut to the primary beam that does not cut a
    /// static mask at a level in `[0, 1)`.
    pub fn new(plans: impl IntoIterator<Item = ReconstructionMaskPlan>) -> Result<Self, MaskError> {
        let plans = plans.into_iter().collect::<Vec<_>>().into_boxed_slice();
        if plans.is_empty() {
            return Err(MaskError::DomainCardinalityMismatch);
        }
        for plan in &plans {
            plan.validate()?;
        }
        Ok(Self {
            plans,
            completed_major_cycles: 0,
        })
    }

    /// Return the number of canonical domain plans.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.plans.len()
    }

    /// Return whether no domain plans are present (always false for valid values).
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.plans.is_empty()
    }

    /// Major cycles completed before the boundary these plans are for: zero
    /// at a run's first boundary, before any minor cycle (CASA's `iterdone`
    /// of 0).
    #[must_use]
    pub const fn completed_major_cycles(&self) -> usize {
        self.completed_major_cycles
    }

    /// Borrow the primary-domain plan.
    #[must_use]
    pub const fn primary(&self) -> &ReconstructionMaskPlan {
        &self.plans[0]
    }

    /// Borrow one domain's plan by canonical domain ordinal.
    #[must_use]
    pub fn domain(&self, ordinal: usize) -> Option<&ReconstructionMaskPlan> {
        self.plans.get(ordinal)
    }

    /// Whether `ordinal`'s mask is CASA's automatic mask.
    #[must_use]
    pub fn domain_is_automatic(&self, ordinal: usize) -> bool {
        matches!(
            self.plans.get(ordinal),
            Some(ReconstructionMaskPlan::AutoMultithresh { .. })
        )
    }

    /// Whether some domain's mask is CASA's automatic mask.
    #[must_use]
    pub fn automatic(&self) -> bool {
        self.plans
            .iter()
            .any(|plan| matches!(plan, ReconstructionMaskPlan::AutoMultithresh { .. }))
    }

    /// Whether some domain's mask is cut to the primary beam at this
    /// boundary, so that [`Self::materialize`] reads its planes' `.pb`.
    #[must_use]
    pub fn reads_primary_beam(&self) -> bool {
        self.plans
            .iter()
            .any(|plan| matches!(plan, ReconstructionMaskPlan::WithinPrimaryBeam { .. }))
    }

    /// Advance every domain plan to the next shared major-cycle boundary
    /// from the masks `current` and their automatic `evidence`, both in
    /// domain order.
    pub fn next_cycle(
        &self,
        current: &ImageDomainReconstructionMasks,
        evidence: &[Option<AutoMaskEvidence>],
        completed_major_cycles: usize,
        cycle_threshold_reached: bool,
    ) -> Result<Self, MaskError> {
        if self.plans.len() != current.len() || self.plans.len() != evidence.len() {
            return Err(MaskError::DomainCardinalityMismatch);
        }
        let plans =
            self.plans
                .iter()
                .zip(current.iter())
                .zip(evidence)
                .map(|((plan, mask), evidence)| {
                    plan.next_cycle(
                        mask,
                        evidence.as_ref(),
                        completed_major_cycles,
                        cycle_threshold_reached,
                    )
                });
        let mut next = Self::new(plans)?;
        next.completed_major_cycles = completed_major_cycles;
        Ok(next)
    }

    /// What tclean's robust noise estimate leaves out of the statistics of
    /// domain `ordinal`'s plane `channel` and `polarization` at this
    /// boundary, `current` being the masks materialized for it: an
    /// automatic mask's inherited support, or a static mask once the first
    /// boundary has passed.
    #[must_use]
    pub fn noise_exclusion<'a>(
        &'a self,
        ordinal: usize,
        (channel, polarization): (usize, usize),
        current: &'a ImageDomainReconstructionMasks,
    ) -> NoiseMaskExclusion<'a> {
        if let Some(exclusion) = self.automatic_noise_exclusion(ordinal, (channel, polarization)) {
            return exclusion;
        }
        if self.completed_major_cycles == 0 {
            return NoiseMaskExclusion::Unmasked;
        }
        current
            .get(ordinal)
            .and_then(|mask| mask.plane(channel, polarization))
            .map_or(NoiseMaskExclusion::Unmasked, |support| {
                NoiseMaskExclusion::Mask {
                    support,
                    full: support.iter().all(|set| *set),
                }
            })
    }

    /// The inherited-mask exclusion for an automatic plane, available as
    /// its new mask is formed. `None` denotes a non-automatic domain.
    #[must_use]
    pub fn automatic_noise_exclusion(
        &self,
        ordinal: usize,
        (channel, polarization): (usize, usize),
    ) -> Option<NoiseMaskExclusion<'_>> {
        match self.plans.get(ordinal)? {
            ReconstructionMaskPlan::AutoMultithresh {
                stopped_channels, ..
            } if stopped_channels.get(channel).copied().unwrap_or(false) => {
                Some(NoiseMaskExclusion::Stopped)
            }
            ReconstructionMaskPlan::AutoMultithresh { previous, .. } => Some(
                previous
                    .as_deref()
                    .and_then(|mask| {
                        let support = mask.plane(channel, polarization)?;
                        let first = channel_blocks(mask.planes().channels(), mask.shape())
                            .into_iter()
                            .find(|block| block.contains(&channel))
                            .map_or(0, |block| block.start);
                        Some(NoiseMaskExclusion::Mask {
                            support,
                            full: mask
                                .plane(first, 0)
                                .is_some_and(|plane| plane.iter().all(|set| *set)),
                        })
                    })
                    .unwrap_or(NoiseMaskExclusion::Unmasked),
            ),
            _ => None,
        }
    }

    /// Heap bytes the masks materialized from these plans hold against
    /// domains of the shapes `domain_shape` gives by ordinal, with
    /// `channels` by `polarizations` planes: each domain's support, one
    /// per plane its plan holds ([`ReconstructionMaskPlan::mask_planes`]),
    /// and an automatic mask's summary row per plane.
    #[must_use]
    pub fn mask_bytes_for(
        &self,
        domain_shape: impl Fn(usize) -> Option<[usize; 2]>,
        (channels, polarizations): (usize, usize),
    ) -> u64 {
        // The returned masks and evidence also hold their domain entries,
        // and each Arc support owns its strong and weak counters.
        let containers = self.plans.len() as u64
            * (size_of::<ReconstructionMask>()
                + size_of::<Option<AutoMaskEvidence>>()
                + 2 * size_of::<usize>()) as u64;
        containers
            + self
                .plans
                .iter()
                .enumerate()
                .map(|(ordinal, plan)| {
                    let cells =
                        domain_shape(ordinal).map_or(0, |[width, height]| (width * height) as u64);
                    let planes = plan.mask_planes(channels, polarizations).count() as u64;
                    let rows = match plan {
                        ReconstructionMaskPlan::AutoMultithresh { .. } => {
                            planes * size_of::<AutoMultithreshEvidence>() as u64
                        }
                        _ => 0,
                    };
                    cells * planes * size_of::<bool>() as u64 + rows
                })
                .sum::<u64>()
    }

    /// Upper bound on pixels that minor-cycle updates within domain `domain`'s
    /// mask may touch on a plane of `shape` (`[nx, ny]`) under Chebyshev
    /// dilation of `radius` pixels (wrapping across edges when `wrap` is true).
    #[must_use]
    pub fn domain_dilated_support_cells(
        &self,
        domain: usize,
        shape: [usize; 2],
        radius: usize,
        wrap: bool,
    ) -> usize {
        self.plans.get(domain).map_or_else(
            || shape[0].saturating_mul(shape[1]),
            |plan| plan.dilated_support_cells(shape, radius, wrap),
        )
    }

    /// Maximum [`Self::domain_dilated_support_cells`] over domains for which
    /// `domain_shape` returns `Some(shape)`.
    #[must_use]
    pub fn max_dilated_support_cells_for(
        &self,
        domain_shape: impl Fn(usize) -> Option<[usize; 2]>,
        radius: usize,
        wrap: bool,
    ) -> usize {
        self.plans
            .iter()
            .enumerate()
            .filter_map(|(ordinal, plan)| {
                domain_shape(ordinal).map(|shape| plan.dilated_support_cells(shape, radius, wrap))
            })
            .max()
            .unwrap_or(0)
    }

    /// Heap bytes [`Self::materialize`] holds at most against `normal`
    /// with `workers` channels masked at once.
    #[must_use]
    pub fn materialize_bytes(&self, normal: &FinalNormalState, workers: usize) -> u64 {
        let planes = normal_planes(normal);
        self.materialize_bytes_for(
            |ordinal| normal.domain_shape(ordinal),
            (planes.channels(), planes.polarizations()),
            workers,
        )
    }

    /// [`Self::materialize_bytes`] against image domains of the shapes
    /// `domain_shape` gives by ordinal, with `channels` by `polarizations`
    /// planes: what a run plans before its first major cycle forms the
    /// Normal State (#737). Each domain's new masks
    /// ([`Self::mask_bytes_for`]) and, at most, one domain's working
    /// memory. For an automatic mask, on each of the `workers` channels
    /// masked at once, what one plane's mask holds
    /// ([`auto_multithresh_bytes`]), the plane's read (as `Complex64`) and
    /// the model support it reads, and the channel's new supports; and every
    /// plane's PSF measurements, which the mask lists. For a mask cut to the
    /// primary beam, the static plane it cuts and one plane's beam pixels;
    /// the owner charges what it forms a beam plane from.
    #[must_use]
    pub fn materialize_bytes_for(
        &self,
        domain_shape: impl Fn(usize) -> Option<[usize; 2]>,
        (channels, polarizations): (usize, usize),
        workers: usize,
    ) -> u64 {
        let working = self
            .plans
            .iter()
            .enumerate()
            .map(|(ordinal, plan)| {
                let Some(shape) = domain_shape(ordinal) else {
                    return 0;
                };
                let cells = (shape[0] * shape[1]) as u64;
                match plan {
                    ReconstructionMaskPlan::AutoMultithresh { .. } => {}
                    ReconstructionMaskPlan::WithinPrimaryBeam { .. } => {
                        return 2 * cells * size_of::<bool>() as u64;
                    }
                    _ => return 0,
                }
                let read = size_of::<num_complex::Complex64>() as u64
                    + size_of::<ModelSample>() as u64
                    + polarizations as u64 * size_of::<bool>() as u64;
                // Every plane's PSF measurements and the empty plane a mask
                // inherits before the first boundary, beside the workers'.
                let measurements = (channels * polarizations) as u64
                    * size_of::<Option<PsfSummary>>() as u64
                    + cells * size_of::<bool>() as u64;
                measurements
                    + block_beam_bytes(channels, polarizations, shape)
                    + workers.min(channels).max(1) as u64
                        * (auto_multithresh_bytes(shape) + cells * read)
            })
            .max()
            .unwrap_or(0);
        self.mask_bytes_for(&domain_shape, (channels, polarizations)) + working
    }

    /// Materialize every domain's mask against one shared Normal State;
    /// `sources` reads the planes an automatic mask is made from and the
    /// `.pb` a mask cut to the primary beam reads, each required by such a
    /// mask. Channels of an automatic mask are masked side by side on the
    /// current rayon pool.
    ///
    /// # Errors
    ///
    /// A plan does not fit the state, a static mask is invalid, the
    /// automatic mask fails or cannot read a plane, or a mask cut to the
    /// primary beam has no `.pb` to read ([`MaskError::NoPrimaryBeam`]).
    pub fn materialize<E>(
        &self,
        base: &ModelGeneration,
        normal: &FinalNormalState,
        sources: &MaskSources<'_, E>,
    ) -> Result<ImageDomainMaskMaterialization, E>
    where
        E: From<MaskError> + Send,
    {
        if self.plans.len() != normal.domain_count()
            || self.plans.len() != base.shape().domains().len()
        {
            return Err(MaskError::DomainCardinalityMismatch.into());
        }
        let planes = normal_planes(normal);
        let mut masks = Vec::with_capacity(self.plans.len());
        let mut evidence = Vec::with_capacity(self.plans.len());
        for (ordinal, plan) in self.plans.iter().enumerate() {
            let shape = normal
                .domain_shape(ordinal)
                .ok_or(MaskError::DomainCardinalityMismatch)?;
            let (mask, auto_evidence) = plan.materialize(ordinal, (shape, planes), sources)?;
            masks.push(mask);
            evidence.push(auto_evidence);
        }
        Ok(ImageDomainMaskMaterialization {
            masks: ImageDomainReconstructionMasks::new(masks)?,
            auto_mask_evidence: evidence.into_boxed_slice(),
        })
    }
}

impl ImageDomainMaskMaterialization {
    /// Release the canonical masks and matching evidence in domain order.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ImageDomainReconstructionMasks,
        Box<[Option<AutoMaskEvidence>]>,
    ) {
        (self.masks, self.auto_mask_evidence)
    }
}

impl ImageDomainReconstructionMasks {
    fn new(masks: impl IntoIterator<Item = ReconstructionMask>) -> Result<Self, MaskError> {
        let masks = masks.into_iter().collect::<Vec<_>>().into_boxed_slice();
        if masks.is_empty() {
            return Err(MaskError::DomainCardinalityMismatch);
        }
        Ok(Self { masks })
    }

    /// Return the canonical domain count.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.masks.len()
    }

    /// Return whether no domain supports are present (always false for valid values).
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.masks.is_empty()
    }

    /// Borrow the primary-domain support.
    #[must_use]
    pub const fn primary(&self) -> &ReconstructionMask {
        &self.masks[0]
    }

    /// Borrow one support by canonical domain ordinal.
    #[must_use]
    pub fn get(&self, domain_ordinal: usize) -> Option<&ReconstructionMask> {
        self.masks.get(domain_ordinal)
    }

    /// Iterate supports in canonical domain order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &ReconstructionMask> {
        self.masks.iter()
    }
}

fn dilated_boxes_cells(boxes: &[MaskBox], shape: [usize; 2], radius: usize, wrap: bool) -> usize {
    let [nx, ny] = shape;
    if nx == 0 || ny == 0 {
        return 0;
    }
    let upper = shape.map(|length| i64::try_from(length - 1).unwrap_or(i64::MAX));
    let mut total = 0_usize;
    for region in boxes {
        let blc = region.blc().map(|value| value.max(0));
        let trc = [region.trc()[0].min(upper[0]), region.trc()[1].min(upper[1])];
        if blc[0] > trc[0] || blc[1] > trc[1] {
            continue;
        }
        let [x0, y0] = blc.map(|value| usize::try_from(value).expect("clipped pixel index"));
        let [x1, y1] = trc.map(|value| usize::try_from(value).expect("clipped pixel index"));
        let (w, h) = if wrap {
            (
                (x1 - x0 + 1)
                    .saturating_add(radius.saturating_mul(2))
                    .min(nx),
                (y1 - y0 + 1)
                    .saturating_add(radius.saturating_mul(2))
                    .min(ny),
            )
        } else {
            (
                x1.saturating_add(radius).min(nx - 1) - x0.saturating_sub(radius) + 1,
                y1.saturating_add(radius).min(ny - 1) - y0.saturating_sub(radius) + 1,
            )
        };
        total = total.saturating_add(w.saturating_mul(h));
    }
    total.min(nx.saturating_mul(ny))
}

fn dilated_plane_cells(plane: &[bool], [nx, ny]: [usize; 2], radius: usize, wrap: bool) -> usize {
    let len = nx.saturating_mul(ny);
    if len == 0 {
        return 0;
    }
    if radius == 0 {
        return plane.iter().filter(|&&set| set).count();
    }
    if radius >= nx.saturating_sub(1) && radius >= ny.saturating_sub(1) {
        return if plane.iter().any(|&set| set) { len } else { 0 };
    }
    let mut col_hits = vec![0_u32; ny];
    if wrap && radius.saturating_mul(2).saturating_add(1) >= nx {
        for x in 0..nx {
            add_column(&mut col_hits, &plane[x * ny..(x + 1) * ny]);
        }
        return count_dilated_column(&col_hits, radius, true).saturating_mul(nx);
    }
    if wrap {
        for x in (nx - radius..nx).chain(0..=radius) {
            add_column(&mut col_hits, &plane[x * ny..(x + 1) * ny]);
        }
    } else {
        for x in 0..=radius.min(nx - 1) {
            add_column(&mut col_hits, &plane[x * ny..(x + 1) * ny]);
        }
    }
    let mut total = 0_usize;
    for x in 0..nx {
        total = total.saturating_add(count_dilated_column(&col_hits, radius, wrap));
        if x + 1 == nx {
            break;
        }
        if wrap {
            let sub_x = (x + nx - radius) % nx;
            let add_x = (x + radius + 1) % nx;
            sub_column(&mut col_hits, &plane[sub_x * ny..(sub_x + 1) * ny]);
            add_column(&mut col_hits, &plane[add_x * ny..(add_x + 1) * ny]);
        } else {
            if let Some(sub_x) = x.checked_sub(radius) {
                sub_column(&mut col_hits, &plane[sub_x * ny..(sub_x + 1) * ny]);
            }
            let add_x = x + radius + 1;
            if add_x < nx {
                add_column(&mut col_hits, &plane[add_x * ny..(add_x + 1) * ny]);
            }
        }
    }
    total
}

fn add_column(col_hits: &mut [u32], column: &[bool]) {
    for (hit, &set) in col_hits.iter_mut().zip(column) {
        *hit += u32::from(set);
    }
}

fn sub_column(col_hits: &mut [u32], column: &[bool]) {
    for (hit, &set) in col_hits.iter_mut().zip(column) {
        *hit -= u32::from(set);
    }
}

fn count_dilated_column(col_hits: &[u32], radius: usize, wrap: bool) -> usize {
    let ny = col_hits.len();
    if ny == 0 {
        return 0;
    }
    if wrap && radius.saturating_mul(2).saturating_add(1) >= ny {
        return if col_hits.iter().any(|&hits| hits > 0) {
            ny
        } else {
            0
        };
    }
    let mut win_hits = 0_usize;
    if wrap {
        for &hits in &col_hits[ny - radius..ny] {
            win_hits += usize::from(hits > 0);
        }
        for &hits in &col_hits[..=radius] {
            win_hits += usize::from(hits > 0);
        }
    } else {
        for &hits in &col_hits[..=radius.min(ny - 1)] {
            win_hits += usize::from(hits > 0);
        }
    }
    let mut count = 0_usize;
    for y in 0..ny {
        if win_hits > 0 {
            count += 1;
        }
        if y + 1 == ny {
            break;
        }
        if wrap {
            win_hits -= usize::from(col_hits[(y + ny - radius) % ny] > 0);
            win_hits += usize::from(col_hits[(y + radius + 1) % ny] > 0);
        } else {
            if let Some(sub_y) = y.checked_sub(radius) {
                win_hits -= usize::from(col_hits[sub_y] > 0);
            }
            let add_y = y + radius + 1;
            if add_y < ny {
                win_hits += usize::from(col_hits[add_y] > 0);
            }
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MaskPlaneKey;
    use casa_imaging_model::{DirectionFrame, Projection, SkyDirection};

    fn grid() -> DirectionCoordinateSpec {
        DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
            [1.0, 1.0],
            [-1.0e-4, 1.0e-4],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 90.0],
        )
    }

    fn controls() -> AutoMultithreshControls {
        AutoMultithreshControls {
            sidelobe_factor: 3.0,
            noise_factor: 5.0,
            low_noise_factor: 1.5,
            negative_factor: 0.0,
            minimum_beam_fraction: 0.3,
            smooth_factor: 1.0,
            cut_threshold: 0.01,
            grow_iterations: 75,
            grow_prune: true,
            minimum_percent_change: -1.0,
            noise: crate::NoiseEstimate::Fast,
            verbose: false,
        }
    }

    fn same(left: &ReconstructionMask, right: &[bool]) -> bool {
        std::ptr::eq(left.support().as_ptr(), right.as_ptr())
    }

    /// A generation of masks is held once, whoever holds it: the plan the
    /// next boundary evolves from, the run's outcome (a clone) and the
    /// minor cycle share its support, and a static plan's masks share the
    /// plan's. Each holder once copied a cube's every plane.
    #[test]
    fn every_holder_shares_a_generation_of_masks() {
        let planes = MaskPlanes::new(3, 2).unwrap();
        let used =
            ReconstructionMask::from_plane_support(grid(), [2, 2], planes, vec![true; 24]).unwrap();
        let masks = ImageDomainReconstructionMasks::new([used]).unwrap();
        let plans =
            ImageDomainReconstructionMaskPlans::new([ReconstructionMaskPlan::AutoMultithresh {
                coordinate: grid(),
                controls: controls(),
                completed_major_cycles: 0,
                cycle_threshold_reached: false,
                previous: None,
                stopped_channels: Box::new([]),
            }])
            .unwrap();
        let next = plans.next_cycle(&masks, &[None], 1, false).unwrap();
        let ReconstructionMaskPlan::AutoMultithresh {
            previous: Some(previous),
            ..
        } = next.primary()
        else {
            panic!("the next boundary evolves from the masks used");
        };
        assert!(same(previous, masks.primary().support()));
        let outcome = masks.clone();
        assert!(same(outcome.primary(), masks.primary().support()));

        let support: Arc<[bool]> = vec![true, false, false, true].into();
        let plan = ReconstructionMaskPlan::Reprojected {
            coordinate: grid(),
            planes: MaskPlanes::SHARED,
            support: Arc::clone(&support),
        };
        let (made, _) = plan
            .materialize::<MaskError>(0, ([2, 2], planes), &MaskSources::default())
            .unwrap();
        assert!(same(&made, &support));
        assert!(same(&made.clone(), &support));
    }

    /// A mask cut to the primary beam cuts a static mask at a `pbmask` in
    /// `[0, 1)`, holds a plane per channel and polarization, and is kept by
    /// the next boundary, which shares its support (tclean makes it once).
    #[test]
    fn a_mask_cut_to_the_beam_is_made_once_and_kept() {
        let full = || ReconstructionMaskPlan::FullPlane { coordinate: grid() };
        let auto = ReconstructionMaskPlan::AutoMultithresh {
            coordinate: grid(),
            controls: controls(),
            completed_major_cycles: 0,
            cycle_threshold_reached: false,
            previous: None,
            stopped_channels: Box::new([]),
        };
        for (within, level) in [(full(), 1.0), (full(), -0.1), (auto, 0.2)] {
            assert_eq!(
                ReconstructionMaskPlan::within_primary_beam(within, level).unwrap_err(),
                MaskError::InvalidPrimaryBeamMask
            );
        }
        let plan = ReconstructionMaskPlan::within_primary_beam(full(), 0.2).unwrap();
        let planes = MaskPlanes::new(3, 2).unwrap();
        assert_eq!(plan.mask_planes(3, 2), planes);
        let beam = |key: MaskPlaneKey, _: f32| {
            Ok::<_, MaskError>(Some(vec![key.channel == 1, true, false, true]))
        };
        let sources = MaskSources {
            auto: None,
            beam: Some(&beam),
        };
        let (made, _) = plan
            .materialize::<MaskError>(0, ([2, 2], planes), &sources)
            .unwrap();
        assert_eq!(made.plane(1, 1).unwrap(), [true, true, false, true]);
        assert_eq!(made.plane(2, 0).unwrap(), [false, true, false, true]);
        let next = plan.next_cycle(&made, None, 1, false);
        let (kept, _) = next
            .materialize::<MaskError>(0, ([2, 2], planes), &MaskSources::default())
            .unwrap();
        assert!(same(&kept, made.support()));
        // Without a `.pb`, tclean's makePBMask refuses the mask.
        assert_eq!(
            plan.materialize::<MaskError>(0, ([2, 2], planes), &MaskSources::default())
                .unwrap_err(),
            MaskError::NoPrimaryBeam
        );
    }

    fn brute_force_dilated(
        plane: &[bool],
        [nx, ny]: [usize; 2],
        radius: usize,
        wrap: bool,
    ) -> usize {
        let mut out = vec![false; nx * ny];
        for x in 0..nx {
            for y in 0..ny {
                if !plane[x * ny + y] {
                    continue;
                }
                for dx in -(radius as isize)..=(radius as isize) {
                    for dy in -(radius as isize)..=(radius as isize) {
                        let tx = x as isize + dx;
                        let ty = y as isize + dy;
                        let (cx, cy) = if wrap {
                            (
                                tx.rem_euclid(nx as isize) as usize,
                                ty.rem_euclid(ny as isize) as usize,
                            )
                        } else if (0..nx as isize).contains(&tx) && (0..ny as isize).contains(&ty) {
                            (tx as usize, ty as usize)
                        } else {
                            continue;
                        };
                        out[cx * ny + cy] = true;
                    }
                }
            }
        }
        out.into_iter().filter(|&b| b).count()
    }

    #[test]
    fn dilated_support_cells_bounds_static_and_beam_cut_masks_accurately() {
        let shape = [20, 16];
        let full = ReconstructionMaskPlan::FullPlane { coordinate: grid() };
        assert_eq!(full.dilated_support_cells(shape, 5, false), 320);

        let auto = ReconstructionMaskPlan::AutoMultithresh {
            coordinate: grid(),
            controls: controls(),
            completed_major_cycles: 0,
            cycle_threshold_reached: false,
            previous: None,
            stopped_channels: Box::new([]),
        };
        assert_eq!(auto.dilated_support_cells(shape, 5, false), 320);

        // Single box in interior, edge-clipped box, and out-of-bounds box.
        let inner = ReconstructionMaskPlan::Boxes {
            coordinate: grid(),
            boxes: vec![MaskBox::new([8, 6], [9, 7]).unwrap()],
        };
        assert_eq!(inner.dilated_support_cells(shape, 2, false), 6 * 6);
        let edge = ReconstructionMaskPlan::Boxes {
            coordinate: grid(),
            boxes: vec![MaskBox::new([0, 0], [1, 1]).unwrap()],
        };
        assert_eq!(edge.dilated_support_cells(shape, 2, false), 4 * 4);
        assert_eq!(edge.dilated_support_cells(shape, 2, true), 6 * 6);
        let outside = ReconstructionMaskPlan::Boxes {
            coordinate: grid(),
            boxes: vec![MaskBox::new([25, 25], [30, 30]).unwrap()],
        };
        assert_eq!(outside.dilated_support_cells(shape, 4, true), 0);

        // Brute-force parity across wrap=false/true, empty, edge, multi-plane, and large radius.
        let mut p0 = vec![false; 20 * 16];
        p0[2] = true; // corner/edge [0, 2]
        p0[10 * 16 + 8] = true;
        let mut p1 = vec![false; 20 * 16];
        p1[19 * 16 + 15] = true;
        let planes = MaskPlanes::new(2, 1).unwrap();
        let mut support = p0.clone();
        support.extend_from_slice(&p1);
        let reproj = ReconstructionMaskPlan::Reprojected {
            coordinate: grid(),
            planes,
            support: support.into(),
        };
        for wrap in [false, true] {
            for radius in [0, 1, 3, 7, 12, 25] {
                let expected = brute_force_dilated(&p0, shape, radius, wrap)
                    .max(brute_force_dilated(&p1, shape, radius, wrap));
                assert_eq!(
                    reproj.dilated_support_cells(shape, radius, wrap),
                    expected,
                    "wrap={wrap} radius={radius}"
                );
            }
        }

        // WithinPrimaryBeam monotonicity against cycle 2 Reprojected subset.
        let beam_cut = ReconstructionMaskPlan::within_primary_beam(inner.clone(), 0.2).unwrap();
        let (made, _) = beam_cut
            .materialize::<MaskError>(
                0,
                (shape, MaskPlanes::new(1, 1).unwrap()),
                &MaskSources {
                    auto: None,
                    beam: Some(&|_, _| {
                        let mut pb = vec![false; 20 * 16];
                        pb[8 * 16 + 6] = true;
                        Ok(Some(pb))
                    }),
                },
            )
            .unwrap();
        let cycle2 = beam_cut.next_cycle(&made, None, 1, false);
        assert!(
            cycle2.dilated_support_cells(shape, 3, true)
                <= beam_cut.dilated_support_cells(shape, 3, true)
        );

        let plans = ImageDomainReconstructionMaskPlans::new([inner, outside]).unwrap();
        assert_eq!(plans.domain_dilated_support_cells(0, shape, 2, false), 36);
        assert_eq!(plans.domain_dilated_support_cells(1, shape, 2, false), 0);
        assert_eq!(plans.domain_dilated_support_cells(2, shape, 2, false), 320);
        assert_eq!(
            plans.max_dilated_support_cells_for(|d| (d < 2).then_some(shape), 2, false),
            36
        );
    }
}
