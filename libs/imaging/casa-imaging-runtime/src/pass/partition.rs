// SPDX-License-Identifier: LGPL-3.0-or-later
//! How a pass splits accumulation across workers and planes across waves.

use std::ops::Range;

use casa_imaging_deconvolution::resident_bytes_per_cell;
use casa_imaging_operator::{
    Basis, CpuBackend, GridPrecision, MeasurementOperator, ModeSet, Placement, PlaneRange, Tile,
    grid_planning_bytes, half_plane_planning_bytes,
};

use super::{BackendChoice, BlockShape, PassDomain};

/// The gridding work of one placement besides its taps, in taps, which
/// region strips are balanced on: each placement adds its kernel's taps
/// and this to its anchor row's work (`Router::owner_and_work`).
///
/// A placement costs more than its taps in proportion. Most of the excess
/// is in the tap loops themselves: each spread and gather call sets up the
/// sample's pointing ramp, and the short rows of a small support cost
/// about twice as much per tap as long ones. The routing and residual
/// work outside the loops is about 2% of a B3 residual pass (#449).
/// Kernels of every size meet in a pass: AW and W-projection supports grow
/// with `|w|`, so short baselines near the uv centre bring many small
/// kernels and long ones a few large ones. Strips balanced on taps alone
/// then give the centre's owner several times the placements, and it
/// takes longest.
///
/// The value is fitted to the region owners of B3's residual passes on
/// the M4's CPU backend in `f64` (#449): busy time
/// `a · taps + b · placements`, with `a` about 7.6 ns per tap and `b`
/// about 1.3 µs per placement, from owners holding equal taps and 1.07,
/// 3.63 and 1.73 million placements. The fit predicts the third owner to
/// 1%. With every AW cell kept resident it still balances them to 5%. It
/// is a property of the tap loops, not of the problem: a cheaper
/// small-support path would lower it, so refit it when they change. Metal
/// region passes use it too, unmeasured; any positive value is nearer
/// their cost than none wherever kernel sizes vary. A constant with one
/// kernel size throughout (the spheroidal or a mosaic's) scales every
/// row's work alike and moves no strip boundary, since
/// [`Partition::regions_balanced`] compares the work exactly.
pub const PLACEMENT_WORK: u64 = 170;

/// One placement's sum into its owner's weight-image table (`WeightSums`,
/// #787), in the units of a placement's taps and [`PLACEMENT_WORK`] (about
/// 7.6 ns a tap). It is a key compare and an add per correlation when the
/// placement's group is the last one's, and a hash lookup otherwise, as on
/// a Taylor basis, whose spectral factor changes each channel. Each group
/// the table grids is charged a kernel stamp on top
/// ([`ModeWork`](super::ModeWork)).
pub const WEIGHT_SUM_WORK: u64 = 1;

/// One placement's work for a kernel of half-support `[h_x, h_y]`: its taps
/// `(2·h_x + 1)(2·h_y + 1)` plus [`PLACEMENT_WORK`]. Routing and the
/// row-work pass both count with it, so their totals cannot drift apart.
pub(super) fn placement_work([hx, hy]: [u16; 2]) -> u64 {
    (2 * u64::from(hx) + 1) * (2 * u64::from(hy) + 1) + PLACEMENT_WORK
}

/// Whether `backend` accumulates or degrids `operator` on a Hermitian half-plane
/// grid in `modes`.
pub(super) fn domain_uses_half_plane(
    operator: &MeasurementOperator,
    modes: ModeSet,
    _backend: BackendChoice,
) -> bool {
    operator.supports_half_plane(modes)
}

/// Grid tile accumulated by `region`: `region.tile` on full planes, or the
/// half-plane strip extended to row `ny` when `region` holds the top strip so
/// reflected boundary anchors (`y = 0` reflected to `ny`) land inside the tile.
pub(super) fn region_tile(
    operator: &MeasurementOperator,
    region: &Region,
    halo: usize,
    half_plane: bool,
) -> Tile {
    if !half_plane {
        return region.tile;
    }
    let grid_shape = operator.geometry().grid_shape();
    let ny = grid_shape[1];
    let halo_x = usize::from(operator.cf().max_half_support()[0]);
    let first = region.rows.start.saturating_sub(halo);
    let last = if region.rows.end == ny {
        ny + 1
    } else {
        (region.rows.end + halo).min(ny + 1)
    };
    Tile::half_plane_rows(grid_shape, halo_x, first, last)
}

/// How one pass divides an image domain's grid accumulation among owners
/// (one per worker).
#[derive(Clone, Debug, PartialEq)]
pub enum Partition {
    /// Each owner accumulates a disjoint contiguous range of each wave's
    /// planes. Nothing is merged, so the result does not depend on the owner
    /// count.
    Planes {
        /// Number of owners.
        owners: usize,
    },
    /// Each owner accumulates the samples whose anchor row lies in its
    /// region, on a tile of the region plus `halo` rows; tiles are added in
    /// region order before the transform.
    Regions {
        /// The owners' regions, top to bottom.
        regions: Vec<Region>,
        /// Rows each tile extends past its region: the kernel set's largest
        /// half support along `y`.
        halo: usize,
    },
}

/// One owner of a [`Partition::Regions`] pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region {
    /// Anchor rows (grid `y`) owned.
    pub rows: Range<usize>,
    /// The accumulated window: the owned rows plus the halo, clipped to the grid.
    pub tile: Tile,
}

impl Partition {
    /// `owners` horizontal strips of `operator`'s grid of near-equal height,
    /// each with the kernel set's largest half support
    /// ([`casa_imaging_operator::ConvolutionFunctionSet::max_half_support`])
    /// as a halo on both sides, so every routed sample's support lies in its
    /// tile.
    #[must_use]
    pub fn regions(operator: &MeasurementOperator, owners: usize) -> Self {
        let [_, ny] = operator.geometry().grid_shape();
        let owners = owners.clamp(1, ny);
        let bounds = (0..=owners)
            .map(|owner| owner * ny / owners)
            .collect::<Vec<_>>();
        Self::from_bounds(operator, &bounds)
    }

    /// `owners` horizontal strips of `operator`'s grid holding near-equal
    /// shares of `row_work`, the gridding work of each anchor row that an
    /// earlier pass measured ([`super::PassSummary::row_work`]), each with
    /// [`Self::regions`]' halo. A uv grid's samples gather towards its
    /// centre, so strips of equal height leave most of the work to the
    /// middle owners (#736). Each strip keeps at least one row. Work that
    /// does not cover the grid, or holds none, gives [`Self::regions`].
    /// Boundaries are found in exact integer arithmetic, so work scaled by
    /// one factor throughout cuts the same strips (#774 review).
    #[must_use]
    pub fn regions_balanced(
        operator: &MeasurementOperator,
        owners: usize,
        row_work: &[u64],
    ) -> Self {
        let [_, ny] = operator.geometry().grid_shape();
        let total = row_work.iter().map(|&work| u128::from(work)).sum::<u128>();
        if row_work.len() != ny || total == 0 {
            return Self::regions(operator, owners);
        }
        let owners = owners.clamp(1, ny);
        // `before[r]`: the work of the rows above row `r`.
        let before = std::iter::once(0)
            .chain(row_work.iter().scan(0_u128, |sum, &work| {
                *sum += u128::from(work);
                Some(*sum)
            }))
            .collect::<Vec<_>>();
        let mut bounds = Vec::with_capacity(owners + 1);
        bounds.push(0);
        for owner in 1..owners {
            // The first row whose work above reaches `owner / owners` of the
            // total, compared exactly, `work · owners < total · owner`, so
            // that scaling every row's work moves no boundary (#774 review).
            let (share, owners_wide) = (total * owner as u128, owners as u128);
            let row = before.partition_point(|&work| work * owners_wide < share);
            let previous = *bounds.last().expect("the first bound");
            bounds.push(row.clamp(previous + 1, ny - (owners - owner)));
        }
        bounds.push(ny);
        Self::from_bounds(operator, &bounds)
    }

    /// `owners` strips of `operator`'s grid whose tiles hold the most rows
    /// of any cut into that many strips, each with [`Self::regions`]' halo.
    /// A cut's tiles hold the grid's rows and, at each boundary between
    /// strips, the halo on both sides as far as the grid's edges allow; so
    /// the boundaries here are the ones nearest the grid's centre. A charge
    /// made at these strips bounds a pass on the strips
    /// [`Self::regions_balanced`] later cuts for as many owners, from work
    /// not yet measured (#737).
    #[must_use]
    pub fn regions_widest(operator: &MeasurementOperator, owners: usize) -> Self {
        let [_, ny] = operator.geometry().grid_shape();
        let inner = owners.clamp(1, ny) - 1;
        let first = (ny - inner).div_ceil(2);
        let bounds = std::iter::once(0)
            .chain(first..first + inner)
            .chain(std::iter::once(ny))
            .collect::<Vec<_>>();
        Self::from_bounds(operator, &bounds)
    }

    /// Strips between consecutive `bounds` (rows `bounds[k]..bounds[k+1]`
    /// for owner `k`), with the kernel set's largest half support as halo.
    fn from_bounds(operator: &MeasurementOperator, bounds: &[usize]) -> Self {
        let [nx, ny] = operator.geometry().grid_shape();
        let halo = usize::from(operator.cf().max_half_support()[1]);
        Self::Regions {
            regions: bounds
                .windows(2)
                .map(|pair| {
                    let rows = pair[0]..pair[1];
                    let first = rows.start.saturating_sub(halo);
                    let last = (rows.end + halo).min(ny);
                    Region {
                        tile: Tile {
                            origin: [0, first],
                            shape: [nx, last - first],
                        },
                        rows,
                    }
                })
                .collect(),
            halo,
        }
    }

    /// Number of owners.
    #[must_use]
    pub fn owners(&self) -> usize {
        match self {
            Self::Planes { owners } => *owners,
            Self::Regions { regions, .. } => regions.len(),
        }
    }

    /// Whether the grid's rows are split among several region owners: the
    /// one case that measures its gridding work by anchor row
    /// ([`super::PassSummary::row_work`], [`super::run_row_work_pass`]) and
    /// takes larger chunks ([`WaveDemand::plan_chunks`]). A lone
    /// region owner and plane owners do neither (#736).
    #[must_use]
    pub fn splits_rows(&self) -> bool {
        matches!(self, Self::Regions { regions, .. } if regions.len() > 1)
    }
}

/// How many planes a pass holds at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residency {
    /// Every plane in one traversal.
    All,
    /// Consecutive waves of at most `planes_per_wave` planes, one source
    /// traversal each.
    Waves {
        /// Planes per wave; positive.
        planes_per_wave: u32,
    },
}

/// How much optional Metal `M = 22` Spheroidal SVD device memory (`svd_lo +
/// 32 MiB hi_hash` and `FC_SVD22_MODEL`) a pass admits within `OwnerBytes`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MetalSvdAdmission {
    /// Decline `svd22` and `FC_SVD22_MODEL` pre-dispatch (`0` extra SVD bytes).
    None,
    /// Admit `svd22` grid accumulators (`svd_lo + 32 MiB hi_hash + table`)
    /// without pre-convolving `FC_SVD22_MODEL`.
    GridOnly,
    /// Admit both `svd22` grid accumulators and `FC_SVD22_MODEL` when eligible.
    #[default]
    GridAndModel,
}

/// What one wave of a pass holds in memory, for [`Residency::plan`].
#[derive(Clone, Copy)]
pub struct WaveDemand<'a> {
    /// The pass's image domains; they share one plane axis.
    pub domains: &'a [PassDomain<'a>],
    /// Modes accumulated.
    pub modes: ModeSet,
    /// Whether the pass subtracts a model.
    pub with_model: bool,
    /// The widest spacing between adjacent selected native channels, which
    /// sizes a wave's model halo
    /// ([`casa_imaging_operator::SpectralResampler::model_halo`]).
    pub native_spacing_hz: f64,
    /// Workers transforming planes at once.
    pub workers: usize,
    /// Where the owners grid.
    pub backend: BackendChoice,
    /// The layout of the source's rows ([`super::BoundedSource::maximum_block`]).
    pub block: BlockShape,
    /// Placements a row chunk takes at once ([`super::CHUNK_PLACEMENTS`],
    /// or [`Self::plan_chunks`]).
    pub chunk_placements: usize,
    /// Sets of row chunks the wave places into
    /// ([`super::MajorCyclePass::chunk_sets`]): 1, or [`Self::plan_chunks`].
    pub chunk_sets: usize,
    /// Whether the pass writes model predictions through a
    /// [`super::VisibilitySink`], which reuses native predictions for
    /// [`casa_imaging_operator::Work::NativeResidualGrid`] when `with_model`.
    pub writes_predictions: bool,
    /// Bytes per channel to assemble the images of this wave before appending.
    pub stitched_bytes_per_channel: u64,
}

impl WaveDemand<'_> {
    /// Planes on each image domain's axis.
    #[must_use]
    pub fn planes(&self) -> u32 {
        self.domains
            .first()
            .map_or(0, |domain| domain.operator.basis().planes())
    }

    /// Bytes a wave of `planes` planes holds: the largest of its four
    /// sequential stages (#738, #728):
    ///
    /// 1. **Preparing models** (when `with_model`): every domain's prepared
    ///    model grids for the wave's planes and its model halo on each side,
    ///    beside the worst domain's temporary model images, channel-local
    ///    sample plane, and model FFT workspace/planning scratch.
    /// 2. **Gridding**: every domain's prepared model grids (and on Metal their
    ///    device copy), each owner's tiles, half-plane or Metal kernel/ring
    ///    scratch, weight-image tables, row-work histograms, and the row
    ///    chunks and prediction scratch (eligible single-domain Metal
    ///    linear-cube passes bypass `BlockPrediction`, `NativeSource`, and
    ///    `DeviceNativeCells`, charging their `LinearCubePair` chunk sidecar
    ///    sidecar instead); eligible single-domain direct/nearest Metal
    ///    `savemodel` passes double-buffer `direct_predictions` and retain one
    ///    pending `NativeBlock` (`+prediction_bytes(block) + block.bytes()`
    ///    over `source_block_bytes`). `Wave::finish_gridding` completes
    ///    prediction and frees chunks, prediction scratch, weight tables, and
    ///    prepared model grids before finishing begins.
    /// 3. **Finishing** (domain by domain, releasing each domain's owners
    ///    before transforming its accumulator): for domain `i`, previously
    ///    finished domains' `f32` images plus remaining domains' owner tiles
    ///    and scratch, row-work histograms, and the larger of domain `i`'s
    ///    merging (all owner tiles + merged host accumulator + owner scratch
    ///    when `regions.len() > 1`) and transforming (the merged or lone
    ///    accumulator + domain `i`'s `f32` images + FFT transforms and
    ///    planning scratch).
    /// 4. **Appending**: row-work histograms, every domain's `f32` images, the
    ///    copy appended into resident normal state plus resident normal state
    ///    ([`resident_bytes_per_cell`]), and any facet stitching per channel.
    ///
    /// On Metal the accumulators are device memory and cost what a host one
    /// does. What grows with the source's block is the source's
    /// ([`super::source_block_bytes`]).
    #[must_use]
    pub fn bytes(&self, planes: u32) -> u64 {
        self.bytes_with_svd(planes, MetalSvdAdmission::GridAndModel)
    }

    /// Bytes a wave of `planes` planes holds under an explicit Metal `svd22`
    /// admission tier (`svd`).
    #[must_use]
    pub fn bytes_with_svd(&self, planes: u32, svd: MetalSvdAdmission) -> u64 {
        self.owners_with_svd(planes, svd).total()
    }

    /// Largest [`MetalSvdAdmission`] tier whose [`Self::bytes_with_svd`] fits
    /// `budget` (`MetalSvdAdmission::None` on CPU passes).
    #[must_use]
    pub fn plan_metal_svd(&self, planes: u32, budget: u64) -> MetalSvdAdmission {
        if self.backend != BackendChoice::Metal {
            return MetalSvdAdmission::None;
        }
        if self.bytes_with_svd(planes, MetalSvdAdmission::GridAndModel) <= budget {
            MetalSvdAdmission::GridAndModel
        } else if self.bytes_with_svd(planes, MetalSvdAdmission::GridOnly) <= budget {
            MetalSvdAdmission::GridOnly
        } else {
            MetalSvdAdmission::None
        }
    }

    /// Charge the owners of the largest simultaneous stage. Sequential
    /// stages reuse one admission, so their individual maxima cannot be added.
    #[must_use]
    pub fn owners(&self, planes: u32) -> crate::OwnerBytes {
        self.owners_with_svd(planes, MetalSvdAdmission::GridAndModel)
    }

    /// Charge the owners of the largest simultaneous stage under an explicit
    /// Metal `svd22` admission tier (`svd`).
    #[must_use]
    pub fn owners_with_svd(&self, planes: u32, svd: MetalSvdAdmission) -> crate::OwnerBytes {
        use crate::OwnerBytes;
        let per_domain = self
            .domains
            .iter()
            .map(|domain| self.domain_demand(domain, planes, svd))
            .collect::<Vec<_>>();
        let row_work_all: u64 = per_domain.iter().map(|d| d.row_work).sum();
        let preparing = OwnerBytes {
            grids: per_domain.iter().map(|d| d.models).sum(),
            scratch: per_domain
                .iter()
                .map(|d| d.model_prepare_scratch)
                .max()
                .unwrap_or(0),
            ..Default::default()
        };
        let sets = if super::pipelines_owners(self.domains, self.backend, self.with_model) {
            self.chunk_sets.max(1)
        } else {
            1
        };
        let pipeline = if sets > 1 {
            let total_owners: usize = self
                .domains
                .iter()
                .map(|domain| domain.partition.owners())
                .sum();
            super::wave::pipeline_bytes(sets, total_owners)
        } else {
            0
        };
        let chunks = sets as u64
            * super::wave::chunk_bytes(
                self.domains,
                self.backend,
                self.block,
                self.workers,
                self.modes,
                planes,
                self.with_model,
                self.writes_predictions,
                self.native_spacing_hz,
                self.chunk_placements,
            )
            + pipeline;
        let mut tiles: u64 = per_domain.iter().map(|d| d.tiles + d.extra).sum();
        let mut workers: u64 = per_domain.iter().map(|d| d.owner_scratch).sum();
        let direct_metal_savemodel = super::wave::uses_direct_metal_predict_and_residual(
            self.domains,
            self.backend,
            self.modes.data,
            self.with_model,
            self.writes_predictions,
        );
        // Double-buffered direct Metal savemodel holds a 2nd `DeviceNativeCells`
        // (the 1st is in `source_block_bytes`) plus 1 retained pending
        // `NativeBlock` (the stream's 2 base slots are in `source_block_bytes`).
        let direct_savemodel_bytes = if direct_metal_savemodel {
            super::wave::prediction_bytes(self.block) + self.block.bytes()
        } else {
            0
        };
        let gridding = OwnerBytes {
            workers: workers + row_work_all,
            grids: tiles
                + preparing.grids
                + per_domain
                    .iter()
                    .map(|d| d.svd_model + d.weight_sums)
                    .sum::<u64>(),
            visibilities: chunks + direct_savemodel_bytes,
            ..Default::default()
        };
        let mut peak = preparing;
        let mut consider = |stage: OwnerBytes| {
            if stage.total() > peak.total() {
                peak = stage;
            }
        };
        consider(gridding);
        let mut finished_images = 0;
        for d in &per_domain {
            tiles -= d.tiles + d.extra;
            workers -= d.owner_scratch;
            let merging = d.finish_merging_domain > d.finish_transforming_domain;
            let stage = d.finish_merging_domain.max(d.finish_transforming_domain);
            let scratch = if merging { 0 } else { d.transforms };
            let local_workers = if merging || d.keep_transform_workers {
                d.owner_scratch
            } else {
                0
            };
            let images = if merging { 0 } else { d.images };
            consider(OwnerBytes {
                workers: row_work_all + workers + local_workers,
                grids: tiles + (stage - scratch - images - local_workers),
                taylor_planes: finished_images + images,
                scratch,
                ..Default::default()
            });
            finished_images += d.images;
        }
        consider(OwnerBytes {
            workers: row_work_all,
            taylor_planes: 2 * finished_images + per_domain.iter().map(|d| d.normal).sum::<u64>(),
            scratch: self.stitched_bytes_per_channel * u64::from(planes),
            ..Default::default()
        });
        peak
    }

    /// Placements a row chunk of a wave of `planes` planes takes, and the
    /// sets of chunks it places into, the first whose [`Self::bytes`] fit
    /// `budget`:
    /// - when the owners can pipeline ([`super::MajorCyclePass::chunk_sets`])
    ///   and the pass writes no visibilities (`sink`, which keeps a pass on
    ///   one set), two sets of chunks of each of `REGION_CHUNK_PLACEMENTS`
    ///   and then of [`super::CHUNK_PLACEMENTS`], largest first. A second
    ///   set lets each owner go on to the next slice. On B3 two sets beat
    ///   one set of the largest chunks even at a quarter of its chunk size
    ///   (#784). Whether two sets also beat one set of twice their size at
    ///   the same memory is not measured (#786);
    /// - when a domain is split among several region owners, one set of
    ///   each of `REGION_CHUNK_PLACEMENTS`, largest first, since the owners
    ///   share larger slices more evenly (#736);
    /// - otherwise, or when none fits, one set of
    ///   [`super::CHUNK_PLACEMENTS`]. A pass that fits with one set of the
    ///   default chunks therefore never fails for want of more.
    #[must_use]
    pub fn plan_chunks(&self, planes: u32, budget: u64, sink: bool) -> (usize, usize) {
        self.plan_chunks_with_svd(planes, budget, sink, MetalSvdAdmission::GridAndModel)
    }

    /// As [`Self::plan_chunks`], evaluating wave bytes under `svd`.
    #[must_use]
    pub fn plan_chunks_with_svd(
        &self,
        planes: u32,
        budget: u64,
        sink: bool,
        svd: MetalSvdAdmission,
    ) -> (usize, usize) {
        let default = (super::CHUNK_PLACEMENTS, 1);
        if !self
            .domains
            .iter()
            .any(|domain| domain.partition.splits_rows())
        {
            return default;
        }
        let pipelined = (!sink
            && super::pipelines_owners(self.domains, self.backend, self.with_model))
        .then(|| {
            super::REGION_CHUNK_PLACEMENTS
                .into_iter()
                .chain(std::iter::once(super::CHUNK_PLACEMENTS))
                .map(|placements| (placements, 2))
        })
        .into_iter()
        .flatten();
        pipelined
            .chain(
                super::REGION_CHUNK_PLACEMENTS
                    .into_iter()
                    .map(|placements| (placements, 1)),
            )
            .find(|&(chunk_placements, chunk_sets)| {
                WaveDemand {
                    chunk_placements,
                    chunk_sets,
                    ..*self
                }
                .bytes_with_svd(planes, svd)
                    <= budget
            })
            .unwrap_or(default)
    }

    /// Actual initial Metal `svd22` grid bytes (`svd_lo + 32 MiB hi_hash + table`)
    /// and pre-convolved `FC_SVD22_MODEL` bytes for `domain` over `planes` planes
    /// under `svd`.
    fn domain_svd_bytes(
        &self,
        domain: &PassDomain<'_>,
        planes: u32,
        acc_half_plane: bool,
        model_half_plane: bool,
        svd: MetalSvdAdmission,
    ) -> (u64, u64) {
        if self.backend != BackendChoice::Metal || svd == MetalSvdAdmission::None || planes == 0 {
            return (0, 0);
        }
        let operator = domain.operator;
        let cf = operator.cf();
        let tuning = casa_imaging_metal::MetalTuning::default();
        let model_layout = (self.with_model && svd == MetalSvdAdmission::GridAndModel).then(|| {
            let model_planes = planes
                .saturating_add(2 * domain.resampler.model_halo(self.native_spacing_hz))
                .min(self.planes());
            let range = PlaneRange::new(0, model_planes);
            if model_half_plane {
                operator.accumulator_layout_half_plane(range, None, ModeSet::DATA)
            } else {
                operator.accumulator_layout(range, None, ModeSet::DATA)
            }
        });
        let mut svd_grid = 0_u64;
        let mut svd_model = 0_u64;
        let mut charge_owner = |range: PlaneRange, tile: Option<Tile>| {
            let layout = if acc_half_plane {
                operator.accumulator_layout_half_plane(range, tile, self.modes)
            } else {
                operator.accumulator_layout(range, tile, self.modes)
            };
            svd_grid =
                svd_grid.saturating_add(casa_imaging_metal::svd22_extra_bytes(cf, &layout, tuning));
            if let Some(ml) = model_layout.as_ref() {
                svd_model = svd_model.max(casa_imaging_metal::svd22_model_extra_bytes(
                    cf, &layout, ml, tuning,
                ));
            }
        };
        match &domain.partition {
            Partition::Planes { owners } => {
                let p = planes as usize;
                let effective = (*owners).clamp(1, p);
                for owner in 0..effective {
                    let start = (owner * p / effective) as u32;
                    let end = ((owner + 1) * p / effective) as u32;
                    charge_owner(PlaneRange::new(start, end), None);
                }
            }
            Partition::Regions { regions, halo } => {
                let range = PlaneRange::new(0, planes);
                for region in regions {
                    charge_owner(
                        range,
                        Some(region_tile(operator, region, *halo, acc_half_plane)),
                    );
                }
            }
        }
        (svd_grid, svd_model)
    }

    /// What `domain` holds at each stage of a wave of `planes` planes
    /// ([`Self::bytes`]).
    fn domain_demand(
        &self,
        domain: &PassDomain<'_>,
        planes: u32,
        svd: MetalSvdAdmission,
    ) -> DomainDemand {
        let operator = domain.operator;
        let precision = operator.precision();
        let one = PlaneRange::single(0);
        let planes_u64 = u64::from(planes);
        let acc_half_plane = domain_uses_half_plane(operator, self.modes, self.backend);
        let model_half_plane = domain_uses_half_plane(operator, ModeSet::DATA, self.backend);
        let acc_layout = |tile: Option<Tile>| {
            if acc_half_plane {
                operator.accumulator_layout_half_plane(one, tile, self.modes)
            } else {
                operator.accumulator_layout(one, tile, self.modes)
            }
        };
        let layout_bytes = |tile: Option<Tile>| acc_layout(tile).bytes(precision) as u64;
        // Host f32 corrections belong to gridding owners and merged host accumulators.
        let cpu_extra = |tile: Option<Tile>| {
            casa_imaging_operator::GridAccumulator::cpu_correction_bytes(
                acc_layout(tile).cells() as u64,
                precision,
            )
        };
        let owner_layout = |tile: Option<Tile>| {
            layout_bytes(tile)
                + if self.backend == BackendChoice::Metal {
                    0
                } else {
                    cpu_extra(tile)
                }
        };
        let (svd_grid, svd_model) =
            self.domain_svd_bytes(domain, planes, acc_half_plane, model_half_plane, svd);
        let extra = if self.backend == BackendChoice::Metal {
            let extra = |tile| {
                let layout = acc_layout(tile);
                casa_imaging_metal::accumulator_extra_bytes(layout.cells() as u64)
                    + casa_imaging_metal::fold_state_bytes(&layout)
            };
            (match &domain.partition {
                Partition::Planes { .. } => extra(None),
                Partition::Regions { regions, halo } => regions
                    .iter()
                    .map(|region| extra(Some(region_tile(operator, region, *halo, acc_half_plane))))
                    .sum(),
            }) * planes_u64
                + svd_grid
        } else {
            0
        };
        let [width, height] = operator.geometry().image().shape;
        let image_cells = (width * height) as u64;
        let grid_cells = operator.geometry().cells();
        let gpols = operator.polarization().grid_pols() as u64;
        let basis = operator.basis();
        let pols = operator.polarization().requested().len() as u64;
        // The weight image has the PSF's terms (`AccumulatorLayout`).
        let terms = (basis.data_terms()
            + if self.modes.psf { basis.psf_terms() } else { 0 }
            + if self.modes.weight {
                basis.psf_terms()
            } else {
                0
            }) as u64;
        let images = terms * pols * image_cells * size_of::<f32>() as u64 * planes_u64;
        let normal = normal_bytes(operator, self.modes.psf) * planes_u64;
        let complex_bytes = match precision {
            GridPrecision::F32 => 8_u64,
            GridPrecision::F64 => 16_u64,
        };
        let [nx, ny] = operator.geometry().grid_shape();
        let half_cells = ((nx / 2 + 1) * ny) as u64;
        let effective_plane_owners = |owners: usize| owners.clamp(1, (planes as usize).max(1));
        let transforms = if acc_half_plane {
            let at_once = match &domain.partition {
                Partition::Planes { owners } if effective_plane_owners(*owners) > 1 => {
                    effective_plane_owners(*owners).min(self.workers)
                }
                Partition::Planes { .. } | Partition::Regions { .. } => {
                    self.workers.min((terms * planes_u64) as usize).max(1)
                }
            } as u64;
            let accum_planes = if gpols > 1 { pols.min(gpols) } else { 0 };
            let plane_transform = half_cells * complex_bytes + accum_planes * image_cells * 8;
            half_plane_planning_bytes([nx, ny]) + at_once * plane_transform
        } else {
            grid_planning_bytes(grid_cells)
        };

        let owner_scratch = if self.backend == BackendChoice::Metal {
            let npol = operator.polarization().correlations().len();
            domain.partition.owners() as u64 * casa_imaging_metal::ring_bytes(npol)
                + casa_imaging_metal::kernel_bytes(operator.cf())
        } else if self.backend == BackendChoice::Cpu
            && (acc_half_plane || (self.with_model && model_half_plane))
        {
            domain.partition.owners() as u64 * CpuBackend::half_plane_scratch_bytes(operator.cf())
        } else {
            0
        };

        let keep_transform_workers = match &domain.partition {
            Partition::Planes { owners } => effective_plane_owners(*owners) > 1,
            Partition::Regions { .. } => false,
        };
        let accumulator = owner_layout(None) * planes_u64;
        let (tiles, finish_merging_domain, finish_transforming_domain) = match &domain.partition {
            Partition::Planes { .. } => (
                accumulator,
                0,
                accumulator
                    + extra
                    + if keep_transform_workers {
                        owner_scratch
                    } else {
                        0
                    }
                    + images
                    + transforms,
            ),
            Partition::Regions { regions, halo } => {
                let tiles = regions
                    .iter()
                    .map(|region| {
                        owner_layout(Some(region_tile(operator, region, *halo, acc_half_plane)))
                    })
                    .sum::<u64>()
                    * planes_u64;
                if regions.len() > 1 {
                    // Region merges always create a host accumulator, including Metal.
                    let merged = (layout_bytes(None) + cpu_extra(None)) * planes_u64;
                    let merging = tiles + merged;
                    (
                        tiles,
                        merging + extra + owner_scratch,
                        merged + images + transforms,
                    )
                } else {
                    (tiles, 0, accumulator + extra + images + transforms)
                }
            }
        };

        let (models, model_prepare_scratch) =
            self.domain_model_demand(domain, planes, model_half_plane, half_cells, complex_bytes);

        let row_work = if domain.partition.splits_rows() {
            (operator.geometry().grid_shape()[1] * size_of::<u64>()) as u64
        } else {
            0
        };
        let weight_sums = if self.modes.weight {
            let holders = match &domain.partition {
                Partition::Planes { owners } => *owners,
                Partition::Regions { .. } => 1,
            };
            holders as u64
                * super::wave::weight_sums_bytes(operator.polarization().correlations().len())
        } else {
            0
        };

        DomainDemand {
            transforms,
            keep_transform_workers,
            row_work,
            models,
            svd_model,
            model_prepare_scratch,
            owner_scratch,
            weight_sums,
            tiles,
            extra,
            images,
            normal,
            finish_merging_domain,
            finish_transforming_domain,
        }
    }

    /// Prepared model grids and temporary model-preparation scratch for `domain`.
    fn domain_model_demand(
        &self,
        domain: &PassDomain<'_>,
        planes: u32,
        model_half_plane: bool,
        half_cells: u64,
        complex_bytes: u64,
    ) -> (u64, u64) {
        if !self.with_model {
            return (0, 0);
        }
        let operator = domain.operator;
        let precision = operator.precision();
        let one = PlaneRange::single(0);
        let [width, height] = operator.geometry().image().shape;
        let image_cells = (width * height) as u64;
        let [nx, ny] = operator.geometry().grid_shape();
        let gpols = operator.polarization().grid_pols() as u64;
        let basis = operator.basis();
        let pols = operator.polarization().requested().len() as u64;
        let model_planes = planes
            .saturating_add(2 * domain.resampler.model_halo(self.native_spacing_hz))
            .min(self.planes());
        let copies = if self.backend == BackendChoice::Metal {
            2
        } else {
            1
        };
        let model_bytes = if model_half_plane {
            operator.accumulator_layout_half_plane(one, None, ModeSet::DATA)
        } else {
            operator.accumulator_layout(one, None, ModeSet::DATA)
        }
        .bytes(precision) as u64;
        let sample_read = if matches!(basis, Basis::ChannelLocal { .. }) {
            image_cells * size_of::<casa_imaging_model::ModelSample>() as u64
        } else {
            0
        };
        let model_images = basis.data_terms() as u64
            * pols
            * image_cells
            * size_of::<f32>() as u64
            * u64::from(model_planes)
            + sample_read;
        let model_fft = if model_half_plane {
            let model_blocks = (model_planes as usize)
                .saturating_mul(basis.data_terms())
                .saturating_mul(gpols as usize);
            let model_lanes = self.workers.min(model_blocks).max(1) as u64;
            model_lanes * half_cells * complex_bytes + half_plane_planning_bytes([nx, ny])
        } else {
            grid_planning_bytes(operator.geometry().cells())
        };
        (
            copies * model_bytes * u64::from(model_planes),
            model_images + model_fft,
        )
    }

    /// Bytes the normal state a run keeps resident between its passes
    /// holds, over every image domain: one plane's state with the PSF and
    /// sensitivity of the first pass, which a refresh keeps (`normal_bytes`).
    #[must_use]
    pub fn resident_normal_bytes(&self) -> u64 {
        self.domains
            .iter()
            .map(|domain| normal_bytes(domain.operator, true))
            .sum()
    }
}

/// Bytes one plane of `operator`'s normal state holds resident, with the
/// PSF's moments and sensitivity when `psf`, at its stored size
/// ([`resident_bytes_per_cell`]); none for a channel-local state, which is
/// paged under its cube cache's charge.
fn normal_bytes(operator: &MeasurementOperator, psf: bool) -> u64 {
    let basis = operator.basis();
    if matches!(basis, Basis::ChannelLocal { .. }) {
        return 0;
    }
    let [width, height] = operator.geometry().image().shape;
    operator.polarization().requested().len() as u64
        * (width * height) as u64
        * resident_bytes_per_cell(basis.data_terms(), basis.psf_terms(), psf)
}

/// Per-domain byte contributions across a wave's four sequential stages
/// ([`WaveDemand::bytes`]).
#[derive(Clone, Copy)]
struct DomainDemand {
    transforms: u64,
    keep_transform_workers: bool,
    row_work: u64,
    models: u64,
    svd_model: u64,
    model_prepare_scratch: u64,
    owner_scratch: u64,
    weight_sums: u64,
    tiles: u64,
    extra: u64,
    images: u64,
    normal: u64,
    finish_merging_domain: u64,
    finish_transforming_domain: u64,
}

impl Residency {
    /// The fewest waves whose [`WaveDemand::bytes`] fit `budget`: every
    /// plane when they fit, otherwise the largest wave that does and at
    /// least one plane. Whether a wave fits at all is the admission of its
    /// bytes ([`crate::admit`]).
    #[must_use]
    pub fn plan(demand: &WaveDemand<'_>, budget: u64) -> Self {
        let planes = demand.planes();
        if planes <= 1 || demand.bytes(planes) <= budget {
            return Self::All;
        }
        if demand.bytes(1) > budget {
            return Self::Waves { planes_per_wave: 1 };
        }
        // `bytes` grows with the wave: the largest fitting wave lies in
        // `[fits, too_many)`.
        let (mut fits, mut too_many) = (1, planes);
        while too_many - fits > 1 {
            let middle = fits + (too_many - fits) / 2;
            if demand.bytes(middle) <= budget {
                fits = middle;
            } else {
                too_many = middle;
            }
        }
        Self::Waves {
            planes_per_wave: fits,
        }
    }

    /// The plane ranges of the waves over `planes` planes.
    #[must_use]
    pub fn waves(self, planes: u32) -> Vec<PlaneRange> {
        let step = match self {
            Self::All => planes.max(1),
            Self::Waves { planes_per_wave } => {
                assert!(planes_per_wave > 0, "a wave holds at least one plane");
                planes_per_wave
            }
        };
        (0..planes)
            .step_by(step as usize)
            .map(|start| PlaneRange::new(start, (start + step).min(planes)))
            .collect()
    }
}

/// The owner of each placement within one wave.
pub(super) enum Router {
    /// `starts[k]` is owner `k`'s first plane; owner ranges are contiguous.
    Planes { starts: Vec<u32> },
    /// `owner_of_row[y]` owns anchor row `y`; tiles extend `halo` rows.
    Regions {
        owner_of_row: Vec<u16>,
        halo: usize,
        half_plane: bool,
    },
}

impl Router {
    pub(super) fn new(partition: &Partition, wave: PlaneRange, half_plane: bool) -> Self {
        match partition {
            Partition::Planes { owners } => {
                let planes = wave.len();
                let owners = (*owners).clamp(1, planes.max(1));
                Self::Planes {
                    starts: (0..owners)
                        .map(|owner| wave.start + (owner * planes / owners) as u32)
                        .collect(),
                }
            }
            Partition::Regions { regions, halo } => {
                let rows = regions.last().map_or(0, |region| region.rows.end);
                let mut owner_of_row = vec![0; rows];
                for (owner, region) in regions.iter().enumerate() {
                    owner_of_row[region.rows.clone()].fill(owner as u16);
                }
                Self::Regions {
                    owner_of_row,
                    halo: *halo,
                    half_plane,
                }
            }
        }
    }

    /// Number of owners in this wave.
    pub(super) fn owners(&self) -> usize {
        match self {
            Self::Planes { starts } => starts.len(),
            Self::Regions { owner_of_row, .. } => {
                owner_of_row.last().map_or(1, |owner| *owner as usize + 1)
            }
        }
    }

    /// The one owner that grids the weight image when the grid is split
    /// into regions: the owner of the centre row, where `Mode::Weight`
    /// places every sample's `FT[PB²]` taps. `None` when every owner holds
    /// whole planes and grids its own samples' weights.
    ///
    /// However narrow its strip (#783), this owner's tile holds the whole
    /// weight kernel at the origin. The regions' halo is the set's
    /// `max_half_support`, which covers the weight cells: the AW catalog
    /// folds their headers into it, and a mosaic window builds its imaging
    /// and weight cells at one support.
    pub(super) fn weight_owner(&self) -> Option<usize> {
        match self {
            Self::Planes { .. } => None,
            Self::Regions { owner_of_row, .. } => {
                Some(usize::from(owner_of_row[owner_of_row.len() / 2]))
            }
        }
    }

    /// Plane range and tile owner `owner` accumulates in `wave`.
    pub(super) fn target(
        &self,
        operator: &MeasurementOperator,
        partition: &Partition,
        wave: PlaneRange,
        owner: usize,
    ) -> (PlaneRange, Option<Tile>) {
        match (self, partition) {
            (Self::Planes { starts }, _) => {
                let end = starts.get(owner + 1).copied().unwrap_or(wave.end);
                (PlaneRange::new(starts[owner], end), None)
            }
            (
                Self::Regions {
                    halo, half_plane, ..
                },
                Partition::Regions { regions, .. },
            ) => (
                wave,
                Some(region_tile(operator, &regions[owner], *halo, *half_plane)),
            ),
            (Self::Regions { .. }, Partition::Planes { .. }) => {
                unreachable!("router built from this partition")
            }
        }
    }

    /// Owner of one placement and, with region owners, its anchor row and
    /// gridding work ([`placement_work`]), which
    /// [`Partition::regions_balanced`] balances;
    /// the placement lies on the wave and fits or reaches the grid, as the
    /// set's `GridEdge` asks. The kernel's
    /// support and oversampling come from the set's metadata, so routing
    /// lends no taps and takes no lock (#744).
    pub(super) fn owner_and_work(
        &self,
        operator: &MeasurementOperator,
        placement: &Placement,
    ) -> (usize, Option<(usize, u64)>) {
        match self {
            Self::Planes { starts } => (
                starts.partition_point(|start| *start <= placement.plane) - 1,
                None,
            ),
            Self::Regions {
                owner_of_row,
                halo,
                half_plane,
            } => {
                let cf = operator.cf();
                let [hx, hy] = cf.gridding_half_support(placement.cf);
                debug_assert!(
                    usize::from(hy) <= *halo,
                    "a kernel cell's support exceeds the regions' halo"
                );
                let anchor = operator.geometry().locate(
                    placement.u,
                    placement.v,
                    cf.gridding_oversampling(placement.cf),
                );
                // A clipped support's anchor can lie off the grid
                // (`GridEdge::Clipped`); the owner of the nearest row holds
                // every row of it that is on the grid.
                let row = if *half_plane {
                    operator.half_plane_anchor_row(anchor)
                } else {
                    anchor.y.clamp(0, owner_of_row.len() as i64 - 1) as usize
                };
                (
                    usize::from(owner_of_row[row]),
                    Some((row, placement_work([hx, hy]))),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        Basis, GridGeometry, GridPadding, GridPrecision, ImageExtent, PaddingFactor,
        PolarizationRouting, Spheroidal,
    };

    fn spheroidal_operator() -> MeasurementOperator {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [64, 64],
                increment_rad: [-1.0e-5, 1.0e-5],
                reference_pixel: [32, 32],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
        let polarization = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("routing");
        let cf = Spheroidal::new(&geometry, &polarization);
        MeasurementOperator::new(
            geometry,
            Basis::Constant,
            polarization,
            Box::new(cf),
            GridPrecision::F64,
        )
    }

    fn rows_of(partition: &Partition) -> Vec<Range<usize>> {
        let Partition::Regions { regions, .. } = partition else {
            panic!("regions");
        };
        regions.iter().map(|region| region.rows.clone()).collect()
    }

    /// Work gathered at the grid's centre, as uv samples are: equal-height
    /// strips give the middle owner nearly all of it, balanced strips give
    /// each owner its share to within one row's work. The strips still
    /// cover the grid once, each with at least one row and the kernel halo.
    #[test]
    fn balanced_regions_share_centre_heavy_work() {
        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        let centre = ny as f64 / 2.0;
        let row_work = (0..ny)
            .map(|row| {
                let offset = (row as f64 - centre) / (ny as f64 / 16.0);
                (1.0e6 * (-offset * offset).exp()) as u64
            })
            .collect::<Vec<_>>();
        let total = row_work.iter().sum::<u64>();
        let largest = *row_work.iter().max().expect("rows");
        let share = |rows: &Range<usize>| row_work[rows.clone()].iter().sum::<u64>();
        let equal = rows_of(&Partition::regions(&operator, 3));
        assert!(
            share(&equal[1]) > total * 9 / 10,
            "the middle strip holds the work"
        );
        let balanced = Partition::regions_balanced(&operator, 3, &row_work);
        let rows = rows_of(&balanced);
        assert_eq!(rows.first().expect("a strip").start, 0);
        assert_eq!(rows.last().expect("a strip").end, ny);
        for pair in rows.windows(2) {
            assert_eq!(pair[0].end, pair[1].start);
        }
        for strip in &rows {
            assert!(!strip.is_empty());
            assert!(
                share(strip).abs_diff(total / 3) <= largest,
                "strip {strip:?} holds {} of {total}",
                share(strip)
            );
        }
        let Partition::Regions { regions, halo } = balanced else {
            panic!("regions");
        };
        assert_eq!(halo, 3);
        for region in &regions {
            assert_eq!(
                region.tile.origin[1],
                region.rows.start.saturating_sub(halo)
            );
            assert_eq!(
                region.tile.origin[1] + region.tile.shape[1],
                (region.rows.end + halo).min(ny)
            );
        }
    }

    /// #737: the widest strips hold the most tile rows of any cut into as
    /// many strips, so a charge at them bounds the balanced strips a pass
    /// cuts later. Strips shorter than the halo lose rows at the grid's
    /// edges: there equal strips hold fewer than a balanced cut of
    /// centre-heavy work.
    #[test]
    fn the_widest_regions_hold_the_most_rows_of_any_cut() {
        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        let rows = |partition: &Partition| {
            let Partition::Regions { regions, .. } = partition else {
                panic!("regions");
            };
            regions
                .iter()
                .map(|region| region.tile.shape[1])
                .sum::<usize>()
        };
        let most = (1..ny)
            .flat_map(|a| (a + 1..ny).map(move |b| [0, a, b, ny]))
            .map(|bounds| rows(&Partition::from_bounds(&operator, &bounds)))
            .max();
        assert_eq!(Some(rows(&Partition::regions_widest(&operator, 3))), most);

        let owners = ny / 2;
        let widest = rows(&Partition::regions_widest(&operator, owners));
        let centre = ny as f64 / 2.0;
        let centre_heavy = (0..ny)
            .map(|row| {
                let offset = (row as f64 - centre) / (ny as f64 / 16.0);
                (1.0e6 * (-offset * offset).exp()) as u64
            })
            .collect::<Vec<_>>();
        let balanced = rows(&Partition::regions_balanced(
            &operator,
            owners,
            &centre_heavy,
        ));
        assert!(rows(&Partition::regions(&operator, owners)) < balanced);
        assert!(balanced <= widest);
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..64 {
            let work = (0..ny)
                .map(|_| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    state >> 40
                })
                .collect::<Vec<_>>();
            for owners in [1, 2, 3, 7, owners, ny] {
                let balanced = rows(&Partition::regions_balanced(&operator, owners, &work));
                assert!(balanced <= rows(&Partition::regions_widest(&operator, owners)));
            }
        }
    }

    /// Without usable work, or with work on one row, the strips stay valid:
    /// equal strips for no work or the wrong length, and one row at least
    /// per strip when all the work is on one row.
    #[test]
    fn balanced_regions_fall_back_and_keep_every_strip() {
        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        let equal = rows_of(&Partition::regions(&operator, 4));
        assert_eq!(
            rows_of(&Partition::regions_balanced(&operator, 4, &[])),
            equal
        );
        assert_eq!(
            rows_of(&Partition::regions_balanced(&operator, 4, &vec![0; ny])),
            equal
        );
        let mut one_row = vec![0; ny];
        one_row[ny / 2] = 100;
        let rows = rows_of(&Partition::regions_balanced(&operator, 4, &one_row));
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|strip| !strip.is_empty()));
        assert_eq!(rows.last().expect("a strip").end, ny);
        let mut last_row = vec![0; ny];
        last_row[ny - 1] = 100;
        let rows = rows_of(&Partition::regions_balanced(&operator, 4, &last_row));
        assert!(rows.iter().all(|strip| !strip.is_empty()));
    }

    #[test]
    fn regions_cover_the_grid_once_with_the_kernel_halo() {
        let operator = spheroidal_operator();
        let Partition::Regions { regions, halo } = Partition::regions(&operator, 3) else {
            panic!("regions");
        };
        assert_eq!(halo, 3, "the spheroidal kernel's half support");
        let ny = operator.geometry().grid_shape()[1];
        assert_eq!(regions.first().unwrap().rows.start, 0);
        assert_eq!(regions.last().unwrap().rows.end, ny);
        for pair in regions.windows(2) {
            assert_eq!(pair[0].rows.end, pair[1].rows.start);
        }
        for region in &regions {
            assert!(region.tile.origin[1] + halo <= region.rows.start.max(halo));
            assert!(region.tile.origin[1] + region.tile.shape[1] <= ny);
            assert!(region.tile.origin[1] + region.tile.shape[1] >= region.rows.end.min(ny - halo));
        }
    }

    #[test]
    fn waves_cover_the_planes_in_order() {
        assert_eq!(
            Residency::Waves { planes_per_wave: 3 }.waves(7),
            vec![
                PlaneRange::new(0, 3),
                PlaneRange::new(3, 6),
                PlaneRange::new(6, 7)
            ]
        );
        assert_eq!(Residency::All.waves(5), vec![PlaneRange::new(0, 5)]);
    }

    /// #774 review: scaling every row's work by one factor, as one kernel
    /// size throughout does with or without [`PLACEMENT_WORK`], moves no
    /// strip boundary, even with many owners over a sparse histogram (one
    /// 7 × 7 placement on each of rows 16 to 66, the reviewer's case).
    #[test]
    fn scaled_work_cuts_the_same_strips() {
        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        assert!(ny > 66, "the sparse rows fit the grid");
        let sparse = |per: u64| {
            (0..ny)
                .map(|row| if (16..=66).contains(&row) { per } else { 0 })
                .collect::<Vec<_>>()
        };
        for owners in [2, 3, 7, 16, 32, 49, 50] {
            let taps = rows_of(&Partition::regions_balanced(&operator, owners, &sparse(49)));
            let worked = rows_of(&Partition::regions_balanced(
                &operator,
                owners,
                &sparse(49 + PLACEMENT_WORK),
            ));
            assert_eq!(taps, worked, "{owners} owners over {ny} rows");
        }
    }

    /// #449 decision 3: a pass that grids the weight image places every
    /// sample's weight taps at the uv origin, which the centre row's owner
    /// grids ([`Router::weight_owner`]). With that work on the centre row
    /// ([`crate::pass::ModeWork::weighed`]), balanced strips narrow the
    /// centre owner's to its share. Here, with as much weight work as data
    /// and PSF work each, its strip is the centre row alone, and every
    /// owner's work comes within one row's of an equal share. Equal data
    /// strips would have left it twice the others'. A pass without the
    /// weight mode, or without weight work, cuts the data's own strips.
    #[test]
    fn a_weight_pass_narrows_the_centre_owner_by_the_weight_image() {
        use casa_imaging_operator::ModeSet;

        use crate::pass::ModeWork;

        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        assert!(ny.is_multiple_of(2), "the centre row halves the grid");
        let rows = vec![10_u64; ny];
        let data = 10 * ny as u64;
        let work = ModeWork {
            data,
            psf: data,
            weight: data,
        };
        let first = ModeSet {
            data: true,
            psf: true,
            weight: true,
        };
        let weighed = work
            .weighed(&rows, first)
            .expect("a pass that grids the weight image");
        let partition = Partition::regions_balanced(&operator, 3, &weighed);
        let strips = rows_of(&partition);
        let router = Router::new(&partition, PlaneRange::single(0), false);
        assert_eq!(
            router.weight_owner(),
            Some(1),
            "the middle strip holds the centre row"
        );
        assert_eq!(strips[1], ny / 2..ny / 2 + 1, "the centre row alone");
        let total = weighed.iter().sum::<u64>();
        for (owner, strip) in strips.iter().enumerate() {
            let held = strip.clone().map(|row| weighed[row]).sum::<u64>();
            assert!(
                held.abs_diff(total / 3) <= 20,
                "owner {owner} holds {held} of {total}"
            );
        }
        // Equal data strips leave the centre owner its third and the weight.
        let equal = rows_of(&Partition::regions_balanced(&operator, 3, &rows));
        let centre = equal[1].len() as u64 * 20 + data;
        assert!(centre > 2 * equal[0].len() as u64 * 20, "twice the others'");
        // Without the weight mode or its work, the data's strips.
        let refresh = ModeSet {
            psf: false,
            weight: false,
            ..first
        };
        assert_eq!(work.weighed(&rows, refresh), None);
        let weightless = ModeWork { weight: 0, ..work };
        assert_eq!(weightless.weighed(&rows, first), None);
    }

    /// #449: a placement's work is its kernel's taps and [`PLACEMENT_WORK`],
    /// at its anchor row; so of two rows with equal taps, the one with more
    /// placements carries more work, and balanced strips give it fewer
    /// rows. Plane owners carry no row work.
    #[test]
    fn a_placement_works_its_taps_and_its_own_cost() {
        let operator = spheroidal_operator();
        let ny = operator.geometry().grid_shape()[1];
        let partition = Partition::regions(&operator, 2);
        let router = Router::new(&partition, PlaneRange::single(0), false);
        let placement = Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            prediction_w_positive: false,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: casa_imaging_operator::CfKey::default(),
            gradient: [0.0, 0.0],
        };
        let (_, work) = router.owner_and_work(&operator, &placement);
        let oversampling = operator.cf().gridding_oversampling(placement.cf);
        let anchor = operator.geometry().locate(0.0, 0.0, oversampling).y as usize;
        assert_eq!(work, Some((anchor, 49 + PLACEMENT_WORK)));
        let planes = Router::new(
            &Partition::Planes { owners: 2 },
            PlaneRange::single(0),
            false,
        );
        assert_eq!(planes.owner_and_work(&operator, &placement).1, None);

        // Below the centre, rows of one large kernel's taps per placement;
        // above it, rows of as many taps over many small placements.
        let (large, small) = (49 * 40, 49);
        let row_work = (0..ny)
            .map(|row| {
                if row < ny / 2 {
                    large + PLACEMENT_WORK
                } else {
                    40 * (small + PLACEMENT_WORK)
                }
            })
            .collect::<Vec<_>>();
        let rows = rows_of(&Partition::regions_balanced(&operator, 2, &row_work));
        assert!(
            rows[0].len() > rows[1].len(),
            "the strip of many placements is the shorter: {rows:?}"
        );
    }
}
