// SPDX-License-Identifier: LGPL-3.0-or-later
//! Clark CLEAN, as CASA's `SDAlgorithmClarkClean2` runs
//! `ClarkCleanLatModel::solve` (`synthesis/MeasurementEquations`).

use crate::Error;
use crate::plane::PlaneShape;
use crate::psf::ClarkPatch;
use crate::refresh::LinearRefresh;
use crate::solver::{Candidate, Delta, MinorCycleView, Next, Solver, StepEnd};

/// Clark's major cycles per step (`setMaxNumberMajorCycles(10)`).
const MAJOR_CYCLES: usize = 10;

/// Clark's point CLEAN on one plane.
///
/// Each Clark cycle builds the active list of supported pixels above
/// `max(threshold, peak × exterior sidelobe × factor)`, cleans it with
/// subtraction inside the PSF patch only, and then refreshes the whole
/// residual exactly ([`LinearRefresh`]). A step ends after ten Clark cycles
/// or when the peak reaches the threshold; its peak residual is the active
/// list's last maximum, as CASA reports it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClarkPolarized<const N: usize>;

/// The single-polarization Clark solver.
pub type Clark = ClarkPolarized<1>;

/// PSF-dependent linear refreshes prepared once per PSF for [`ClarkPolarized`].
pub struct ClarkPrepared<const N: usize = 1> {
    shape: PlaneShape,
    peak: usize,
    refresh: Vec<LinearRefresh>,
}

impl<const N: usize> ClarkPrepared<N> {
    /// Heap bytes retained by this prepared Clark refresh set.
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        clark_prepared_bytes::<N>(self.shape)
    }
}

const fn clark_prepared_bytes<const N: usize>(shape: PlaneShape) -> u64 {
    N as u64 * LinearRefresh::centred_bytes(shape) + (N * size_of::<LinearRefresh>()) as u64
}

impl<const N: usize> ClarkPolarized<N> {
    /// Construct a Clark CLEAN solver.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

/// An active pixel: its `[x, y]`, kept rather than its storage index because
/// every component's subtraction needs each pixel's offset from it.
struct Active<const N: usize> {
    pixel: [u32; 2],
    value: [f64; N],
}

/// CASA's `ABSMAXF`, `ABSMAX2F` and `ABSMAX4F` ranking.
fn magnitude<const N: usize>(value: &[f64; N]) -> f64 {
    match N {
        1 => value[0].abs(),
        2 => (value[0] + value[1]).abs().max((value[0] - value[1]).abs()),
        4 => (value[0] + (value[1] * value[1] + value[2] * value[2] + value[3] * value[3]).sqrt())
            .abs(),
        _ => unreachable!("CASA Clark supports one, two or four polarizations"),
    }
}

/// Active pixels per block of [`ClarkState`]'s block maxima.
const BLOCK: usize = 64;

/// The largest magnitude of each [`BLOCK`] of `active`, NaN ignored.
fn block_maxima<const N: usize>(active: &[Active<N>], blocks: &mut Vec<f64>) {
    let needed = active.len().div_ceil(BLOCK);
    if blocks.capacity() < needed {
        *blocks = Vec::new();
        blocks.reserve_exact(needed);
    } else {
        blocks.clear();
    }
    blocks.extend(active.chunks(BLOCK).map(largest_magnitude));
}

/// Recompute the blocks of `blocks` that hold any of `active[range]`.
fn refresh_blocks<const N: usize>(
    active: &[Active<N>],
    blocks: &mut [f64],
    range: std::ops::Range<usize>,
) {
    if range.is_empty() {
        return;
    }
    for block in range.start / BLOCK..=(range.end - 1) / BLOCK {
        let end = ((block + 1) * BLOCK).min(active.len());
        blocks[block] = largest_magnitude(&active[block * BLOCK..end]);
    }
}

fn largest_magnitude<const N: usize>(pixels: &[Active<N>]) -> f64 {
    pixels.iter().fold(0.0_f64, |largest, pixel| {
        largest.max(magnitude(&pixel.value))
    })
}

/// ABSMAXF: the first pixel of largest magnitude in list order, as a scan
/// that keeps the first pixel unless a later one is strictly larger finds
/// it (so a NaN first pixel is the peak, and a later NaN never is). It runs
/// once per component, so it reads the blocks' maxima (`blocks`, kept by
/// [`block_maxima`] and [`refresh_blocks`]) and then only the first block
/// that holds the largest.
fn first_largest<'a, const N: usize>(
    active: &'a [Active<N>],
    blocks: &[f64],
) -> Option<&'a Active<N>> {
    let first = active.first()?;
    if magnitude(&first.value).is_nan() {
        return Some(first);
    }
    let largest = blocks
        .iter()
        .fold(0.0_f64, |largest, &block| largest.max(block));
    let block = blocks
        .iter()
        .position(|&block| block == largest)
        .unwrap_or(0);
    active[block * BLOCK..]
        .iter()
        .take(BLOCK)
        .find(|pixel| magnitude(&pixel.value) == largest)
        .or(Some(first))
}

/// Working state of one Clark step.
pub struct ClarkState<const N: usize = 1> {
    shape: PlaneShape,
    psf_peak: [usize; 2],
    patch: ClarkPatch,
    threshold: f64,
    factor: f64,
    max_residual: f64,
    flux_limit: f64,
    iteration_flux_limit: f64,
    fac: f64,
    fmn: f64,
    cycle_iterations: usize,
    maximum_cycle_iterations: usize,
    cycles: usize,
    step_components: usize,
    active: Vec<Active<N>>,
    /// Values of the component selected by `next`.
    selected: [f64; N],
    /// The largest magnitude of each [`BLOCK`] of `active`.
    blocks: Vec<f64>,
}

impl<const N: usize> Solver for ClarkPolarized<N> {
    type Prepared = ClarkPrepared<N>;
    type State = ClarkState<N>;

    fn runs_with_empty_support(&self) -> bool {
        N > 1
    }

    fn prepare(&self, view: &MinorCycleView<'_>) -> Result<ClarkPrepared<N>, Error> {
        let shape = view.shape;
        // `LatConvEquation` takes the PSF at the plane's centre, whatever its
        // peak (`ClarkCleanLatModel::solve`).
        let [x, y] = shape.centre();
        let peak = shape.index(x, y);
        assert!(matches!(N, 1 | 2 | 4));
        let mut refresh = Vec::with_capacity(N);
        for _ in 0..N {
            refresh.push(LinearRefresh::new(&view.psf[0], shape, peak)?);
        }
        Ok(ClarkPrepared {
            shape,
            peak,
            refresh,
        })
    }

    fn prepared_matches(&self, prepared: &ClarkPrepared<N>, view: &MinorCycleView<'_>) -> bool {
        let [x, y] = view.shape.centre();
        let peak = view.shape.index(x, y);
        prepared.shape == view.shape
            && prepared.peak == peak
            && prepared.refresh.len() == N
            && prepared
                .refresh
                .iter()
                .all(|refresh| refresh.serves(view.shape, peak))
    }

    fn prepared_bytes(&self, shape: PlaneShape, _terms: usize) -> u64 {
        clark_prepared_bytes::<N>(shape)
    }

    fn initialize(
        &self,
        prepared: &mut ClarkPrepared<N>,
        view: &MinorCycleView<'_>,
        residual: &[Vec<f64>],
        threshold: f64,
    ) -> Result<ClarkState<N>, Error> {
        let shape = view.shape;
        let [x, y] = shape.centre();
        let peak = shape.index(x, y);
        assert_eq!(residual.len(), N);
        assert!(matches!(N, 1 | 2 | 4));
        for refresh in &mut prepared.refresh {
            refresh.clear();
        }
        let patch = view.summary.clark();
        // A PSF whose sidelobes outside the patch are large gets short Clark
        // cycles (ClarkCleanLatModel::solve).
        let maximum_cycle_iterations = if patch.exterior_sidelobe > 0.5 {
            5
        } else if patch.exterior_sidelobe > 0.35 {
            50
        } else {
            usize::MAX
        };
        let max_residual = (0..shape.len())
            .filter(|&index| view.support.as_slice()[index])
            .map(|index| magnitude(&std::array::from_fn::<_, N, _>(|p| residual[p][index])))
            .fold(0.0_f64, f64::max);
        let mut state = ClarkState {
            shape,
            psf_peak: shape.pixel(peak),
            patch,
            threshold,
            factor: 1.0 / 3.0,
            max_residual,
            flux_limit: 0.0,
            iteration_flux_limit: 0.0,
            fac: 0.0,
            fmn: 0.0,
            cycle_iterations: 0,
            maximum_cycle_iterations,
            cycles: 0,
            step_components: 0,
            active: Vec::new(),
            selected: [0.0; N],
            blocks: Vec::new(),
        };
        state.begin(residual, view);
        Ok(state)
    }

    fn next(
        &self,
        prepared: &mut ClarkPrepared<N>,
        state: &mut ClarkState<N>,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
    ) -> Result<Next, Error> {
        loop {
            let peak = first_largest(&state.active, &state.blocks);
            debug_assert_eq!(
                peak.map(|pixel| pixel.pixel),
                {
                    let mut fresh = Vec::new();
                    block_maxima(&state.active, &mut fresh);
                    first_largest(&state.active, &fresh).map(|pixel| pixel.pixel)
                },
                "the block maxima are current"
            );
            if state.cycle_iterations < state.maximum_cycle_iterations
                && let Some(pixel) = peak
                && magnitude(&pixel.value) > state.iteration_flux_limit
            {
                if pixel.value.iter().any(|value| !value.is_finite()) {
                    return Err(Error::NonFinite);
                }
                let index = state
                    .shape
                    .index(pixel.pixel[0] as usize, pixel.pixel[1] as usize);
                state.selected = pixel.value;
                return Ok(Next::Clean(Candidate::Pixel {
                    index,
                    scale: 0,
                    strength: state.selected[0],
                }));
            }
            if state.cycle_iterations == 0 {
                return Ok(Next::Stop);
            }
            state.refresh_pending(&mut prepared.refresh, residual, view)?;
            if state.max_residual <= state.threshold || state.cycles >= MAJOR_CYCLES {
                return Ok(Next::Stop);
            }
            state.begin(residual, view);
        }
    }

    fn component_fluxes(
        &self,
        state: &Self::State,
        _: Candidate,
        gain: f64,
        fluxes: &mut Vec<f64>,
    ) {
        fluxes.extend(state.selected.iter().map(|value| gain * value));
    }

    fn reported_flux(&self, fluxes: &[f64]) -> f64 {
        fluxes.iter().sum()
    }

    fn accept(
        &self,
        prepared: &mut ClarkPrepared<N>,
        state: &mut ClarkState<N>,
        view: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
        candidate: Candidate,
        gain: f64,
        delta: &mut Delta,
    ) -> Result<(), Error> {
        let Candidate::Pixel { index, .. } = candidate;
        let fluxes = state.selected.map(|value| gain * value);
        for (p, &flux) in fluxes.iter().enumerate() {
            delta.add(p, index, flux);
            prepared.refresh[p].add(index, flux);
        }
        let shape = state.shape;
        let [px, py] = shape.pixel(index);
        let patch = state.patch;
        let psf = &view.psf[0];
        // The list runs x outer, so the pixels whose x lies in the patch
        // are one run of it; only they can change.
        debug_assert!(
            state
                .active
                .windows(2)
                .all(|pair| pair[0].pixel[0] <= pair[1].pixel[0]),
            "the active list runs x outer (`begin`'s order)"
        );
        let first_x = px as isize - patch.radius[0] as isize;
        let end_x = px as isize + (patch.size[0] - patch.radius[0]) as isize;
        let start = state
            .active
            .partition_point(|pixel| (pixel.pixel[0] as isize) < first_x);
        let end = state
            .active
            .partition_point(|pixel| (pixel.pixel[0] as isize) < end_x);
        for pixel in &mut state.active[start..end] {
            let [tx, ty] = pixel.pixel;
            let relative = [tx as isize - px as isize, ty as isize - py as isize];
            if relative[0] < -(patch.radius[0] as isize)
                || relative[0] >= (patch.size[0] - patch.radius[0]) as isize
                || relative[1] < -(patch.radius[1] as isize)
                || relative[1] >= (patch.size[1] - patch.radius[1]) as isize
            {
                continue;
            }
            let source = [
                state.psf_peak[0] as isize + relative[0],
                state.psf_peak[1] as isize + relative[1],
            ];
            if source[0] < 0
                || source[1] < 0
                || source[0] >= shape.nx as isize
                || source[1] >= shape.ny as isize
            {
                continue;
            }
            let response = psf[shape.index(source[0] as usize, source[1] as usize)];
            for (value, flux) in pixel.value.iter_mut().zip(fluxes) {
                *value -= flux * response;
            }
        }
        refresh_blocks(&state.active, &mut state.blocks, start..end);
        state.cycle_iterations += 1;
        state.step_components += 1;
        state.fmn += state.fac / state.step_components as f64;
        state.iteration_flux_limit = if state.flux_limit > 0.0 {
            (state.flux_limit * state.fmn).max(state.threshold)
        } else {
            // Without an exterior sidelobe the flux limit is 0, CASA's
            // `Fac = absRes / fluxLimit` (speedup −1) is infinite and its
            // iteration limit `max(0 · ∞, threshold)` is NaN, so the Clark
            // cycle ends after one component.
            f64::INFINITY
        };
        Ok(())
    }

    fn finalize(
        &self,
        prepared: &mut ClarkPrepared<N>,
        mut state: ClarkState<N>,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        _: &Delta,
    ) -> Result<StepEnd, Error> {
        if state.cycle_iterations > 0 {
            state.refresh_pending(&mut prepared.refresh, residual, view)?;
        }
        Ok(StepEnd {
            peak: state.max_residual,
            refreshes: state.cycles,
        })
    }

    /// The prepared refresh set plus per-step working state.
    fn working_bytes(&self, shape: PlaneShape, terms: usize) -> u64 {
        self.prepared_bytes(shape, terms) + self.working_bytes_prepared(shape, terms)
    }

    /// The active list, which grows to at most every pixel (an upper bound,
    /// since the list holds only the supported pixels above the cycle's flux
    /// limit), its block maxima, and the sparse refresh scratch list.
    fn working_bytes_prepared(&self, shape: PlaneShape, _terms: usize) -> u64 {
        let pixels = shape.len().next_power_of_two();
        let active = pixels * size_of::<Active<N>>();
        let blocks = pixels.div_ceil(BLOCK).next_power_of_two() * size_of::<f64>();
        (active + blocks) as u64 + LinearRefresh::SPARSE_SCRATCH_BYTES
    }

    /// A point component.
    fn component_cells(&self, _shape: PlaneShape) -> usize {
        1
    }
}

impl<const N: usize> ClarkState<N> {
    /// Start a Clark cycle: the flux limit from the exterior sidelobe and
    /// the active list of supported pixels above it.
    fn begin(&mut self, residual: &[Vec<f64>], view: &MinorCycleView<'_>) {
        self.flux_limit = self.max_residual * self.patch.exterior_sidelobe * self.factor;
        if self.factor > 1.0 {
            self.flux_limit = self.flux_limit.min(0.95 * self.max_residual);
        }
        let cutoff = self.flux_limit.max(self.threshold);
        // GETBIMF: supported pixels at or above the cutoff, x outer and y
        // inner, which is storage order. (CASA lists a tiled residual tile
        // by tile; a plane in one tile is listed in this order.)
        let count = view
            .support
            .as_slice()
            .iter()
            .enumerate()
            .filter(|&(index, &supported)| {
                if !supported {
                    return false;
                }
                let value: [f64; N] = std::array::from_fn(|p| residual[p][index]);
                magnitude(&value) >= cutoff
            })
            .count();
        if self.active.capacity() < count {
            self.active = Vec::new();
            self.active.reserve_exact(count);
        } else {
            self.active.clear();
        }
        for (index, &supported) in view.support.as_slice().iter().enumerate() {
            let value = std::array::from_fn(|p| residual[p][index]);
            if supported && magnitude(&value) >= cutoff {
                let [x, y] = self.shape.pixel(index);
                self.active.push(Active {
                    pixel: [x as u32, y as u32],
                    value,
                });
            }
        }
        block_maxima(&self.active, &mut self.blocks);
        let peak = self
            .blocks
            .iter()
            .fold(0.0_f64, |best, &block| best.max(block));
        // `pow(fluxLimit / absRes, speedup)` with CASA's speedup of −1.
        self.fac = if self.flux_limit > 0.0 {
            peak / self.flux_limit
        } else {
            0.0
        };
        self.fmn = 0.0;
        self.iteration_flux_limit = cutoff;
        self.cycle_iterations = 0;
    }

    /// End a Clark cycle: refresh the residual exactly and widen the next
    /// cycle's flux limit when the peak grew.
    fn refresh_pending(
        &mut self,
        refresh: &mut [LinearRefresh],
        residual: &mut [Vec<f64>],
        view: &MinorCycleView<'_>,
    ) -> Result<(), Error> {
        let previous = self.max_residual;
        self.max_residual = self
            .active
            .iter()
            .fold(0.0_f64, |peak, pixel| peak.max(magnitude(&pixel.value)));
        for (refresh, plane) in refresh.iter_mut().zip(residual) {
            refresh.refresh(plane, &view.psf[0])?;
        }
        self.cycles += 1;
        self.cycle_iterations = 0;
        if self.max_residual > previous {
            self.factor *= 3.0;
            self.maximum_cycle_iterations = 10;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Active, BLOCK, block_maxima, first_largest, refresh_blocks};

    /// The scan `first_largest` replaces: keep the first pixel unless a
    /// later one is strictly larger.
    fn scan(active: &[Active<1>]) -> Option<&Active<1>> {
        active.iter().fold(None::<&Active<1>>, |best, pixel| {
            if best.is_none_or(|current| pixel.value[0].abs() > current.value[0].abs()) {
                Some(pixel)
            } else {
                best
            }
        })
    }

    /// `first_largest` over block maxima finds the scan's pixel, on lists
    /// spanning several blocks with ties, zeros, infinities and NaN, and
    /// still does after a run of the list changes and only that run's blocks
    /// are refreshed, as `accept` does.
    #[test]
    fn the_first_largest_pixel_is_the_scans() {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        // Few distinct magnitudes, so ties are common, and the edge values.
        let specials = [
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            2.0,
            -2.0,
            1.5,
        ];
        let value = |draw: u64| specials[(draw % specials.len() as u64) as usize];
        let mut blocks = Vec::new();
        let mut multi_block_runs = 0;
        for length in (0..40).chain([BLOCK - 1, BLOCK, BLOCK + 1, 3 * BLOCK + 7]) {
            for _ in 0..200 {
                let mut active = (0..length)
                    .map(|index| Active {
                        pixel: [index as u32, 0],
                        value: [value(next())],
                    })
                    .collect::<Vec<_>>();
                block_maxima(&active, &mut blocks);
                let found = first_largest(&active, &blocks).map(|pixel| pixel.pixel);
                assert_eq!(found, scan(&active).map(|pixel| pixel.pixel));
                if length == 0 {
                    continue;
                }
                // A run of 1 to 2·BLOCK pixels from anywhere, so runs cross
                // block edges.
                let start = (next() % length as u64) as usize;
                let end = (start + 1 + (next() % (2 * BLOCK) as u64) as usize).min(length);
                if start / BLOCK != (end - 1) / BLOCK {
                    multi_block_runs += 1;
                }
                for pixel in &mut active[start..end] {
                    pixel.value = [value(next())];
                }
                refresh_blocks(&active, &mut blocks, start..end);
                let found = first_largest(&active, &blocks).map(|pixel| pixel.pixel);
                assert_eq!(found, scan(&active).map(|pixel| pixel.pixel));
            }
        }
        assert!(
            multi_block_runs > 100,
            "only {multi_block_runs} refreshed runs crossed a block edge"
        );
    }
    /// A joint Clark component uses CASA's polarization vector to choose a
    /// single position and charges one iteration for all of its fluxes.
    #[test]
    fn joint_clark_selects_one_pixel_and_updates_every_polarization() {
        use super::ClarkPolarized;
        use crate::{
            CycleControls, MinorCycleView, PlaneShape, PlaneStatistics, PsfSummary, Support,
            run_plane,
        };
        let shape = PlaneShape::new(64, 64);
        let centre = shape.centre();
        let psf = (0..shape.len())
            .map(|i| {
                let [x, y] = shape.pixel(i);
                let r2 =
                    (x as f64 - centre[0] as f64).powi(2) + (y as f64 - centre[1] as f64).powi(2);
                (-r2 / 8.0).exp()
            })
            .collect::<Vec<_>>();
        let summary = PsfSummary::new(&psf, shape).unwrap();
        let support = Support::full(shape);
        let a = shape.index(20, 20);
        let b = shape.index(40, 40);
        let mut residual = vec![vec![0.0; shape.len()]; 2];
        residual[0][a] = 3.0;
        residual[0][b] = 1.0;
        residual[1][b] = 3.0;
        let statistics = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
        let psfs = vec![psf];
        let view = MinorCycleView {
            shape,
            residual: &residual,
            psf: &psfs,
            summary: &summary,
            support: &support,
        };
        let cycle = CycleControls {
            iterations: 1,
            threshold: 0.0,
            threshold_reached: true,
            gain: 0.17,
            nsigma: 0.0,
        };
        let result = run_plane(&ClarkPolarized::<2>::new(), &view, &cycle, &statistics, 8).unwrap();
        assert_eq!(result.iterations, 1);
        assert_eq!(result.delta.term(0).collect::<Vec<_>>(), vec![(b, 0.17)]);
        assert_eq!(result.delta.term(1).collect::<Vec<_>>(), vec![(b, 0.51)]);
        assert!((result.model_flux - 0.68).abs() < 1e-12);
    }
    /// Four-Stokes Clark uses CASA's signed I plus polarized magnitude,
    /// including when I is negative.
    #[test]
    fn four_stokes_clark_uses_casas_signed_intensity_selection() {
        use super::ClarkPolarized;
        use crate::{
            CycleControls, MinorCycleView, PlaneShape, PlaneStatistics, PsfSummary, Support,
            run_plane,
        };
        let shape = PlaneShape::new(64, 64);
        let [cx, cy] = shape.centre();
        let psf = (0..shape.len())
            .map(|i| {
                let [x, y] = shape.pixel(i);
                let r2 = (x as f64 - cx as f64).powi(2) + (y as f64 - cy as f64).powi(2);
                (-r2 / 8.0).exp()
            })
            .collect::<Vec<_>>();
        let summary = PsfSummary::new(&psf, shape).unwrap();
        let support = Support::full(shape);
        let a = shape.index(20, 20);
        let b = shape.index(40, 40);
        let mut residual = vec![vec![0.0; shape.len()]; 4];
        residual[0][a] = -4.0;
        residual[0][b] = -2.0;
        residual[1][b] = 3.0;
        let statistics = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
        let psfs = vec![psf];
        let view = MinorCycleView {
            shape,
            residual: &residual,
            psf: &psfs,
            summary: &summary,
            support: &support,
        };
        let cycle = CycleControls {
            iterations: 1,
            threshold: 0.0,
            threshold_reached: true,
            gain: 0.17,
            nsigma: 0.0,
        };
        let result = run_plane(&ClarkPolarized::<4>::new(), &view, &cycle, &statistics, 8).unwrap();
        assert_eq!(result.iterations, 1);
        assert_eq!(result.delta.term(0).collect::<Vec<_>>(), vec![(a, -0.68)]);
        assert_eq!(result.delta.term(1).count(), 0);
        assert_eq!(result.delta.term(2).count(), 0);
        assert_eq!(result.delta.term(3).count(), 0);
    }
}
