// SPDX-License-Identifier: LGPL-3.0-or-later
//! The CPU gridding backend: support-generic kernels over both tap layouts
//! with a specialised seven-tap separable path.

mod dense;
mod fused;
pub(crate) mod kernel;
mod simd;

use num_complex::{Complex, Complex32, Complex64};

use crate::accumulator::{
    AccumulatorLayout, CpuGridParts, GridAccumulator, GridPrecision, GridScalar, Mode,
};
use crate::backend::{GridBackend, PreparedModelGrids, Work};
use crate::convolution::{
    CellHold, ConvolutionFunctionSet, GridEdge, HermitianSymmetry, KernelNormalisation, TapLayout,
    TapUse,
};
use crate::edge::{CellBox, Reach};
use crate::error::OperatorError;
use crate::geometry::CellLocation;
use crate::half_plane::{reflect_anchor, reflect_cell_box, reflect_even_location};
use crate::native::{NativeModel, NativeTarget, interpolate_terms, residual_values};
use crate::sample::{Placement, SampleBlock};

/// The CPU implementation of [`GridBackend`].
///
/// Grids are addressed through the shared accumulator layout; each sample
/// is located once with [`GridGeometry::locate`](crate::GridGeometry::locate)
/// and spread or gathered through the Mueller table its `w` sign selects.
/// Under [`KernelNormalisation::KernelSum`] a prediction sums the numerator
/// and the kernel norm over every routed Mueller plane and divides once, as
/// CASA's `AWVisResampler` does, and a zero norm predicts zero; the other
/// rules predict the gathered sum.
#[derive(Debug, Default)]
pub struct CpuBackend {
    powers: Vec<f64>,
    prediction: Vec<Complex64>,
    norms: Vec<Complex64>,
    /// One grid polarization's gathers by Mueller plane, each summed over
    /// the terms, for the visibility polarizations that share them.
    gathered: Vec<(u8, Complex64, Complex64)>,
    residual: Vec<Complex32>,
    /// A block's predictions, or its residual values at native channels.
    batch: Vec<Complex32>,
    /// Reversed dense tap scratch for half-plane reflected asymmetric samples
    /// exceeding [`kernel::REV_TAP_INLINE`].
    rev_taps: Vec<Complex32>,
    /// The gridding's kernel cell.
    hold: CellHold,
    /// The prediction's kernel cell, apart from the gridding's: a residual
    /// reads both for every sample, and one slot would fetch each anew per
    /// sample, a lock and a shared count for every set that pages its cells
    /// (AW), where two let a run of samples of one key fetch once (#449).
    prediction_hold: CellHold,
    /// Reusable step phasors and x-factor tables for the pointing ramp.
    ramp_cache: dense::RampCache,
}

/// Borrowed model and routing data that stays fixed throughout a block.
struct PredictionGrid<'a, T: GridScalar> {
    layout: &'a AccumulatorLayout,
    cells: &'a [Complex<T>],
    terms: std::ops::Range<usize>,
    routes: [&'a [Vec<Option<u8>>]; 2],
    conj_partner: [u8; 4],
    divide: bool,
}

#[inline]
fn mapped_gpol(conj_partner: [u8; 4], gpol: usize, reflect: bool) -> usize {
    if reflect {
        usize::from(conj_partner[gpol])
    } else {
        gpol
    }
}

impl CpuBackend {
    /// A backend with empty scratch buffers.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A backend for predictions of blocks of at most `samples` placements
    /// of `npol` correlations from a model of `terms` Taylor terms, its
    /// buffers allocated once: its per-sample buffers
    /// ([`Self::prediction_sample_bytes`]) and its batch
    /// ([`Self::batch_bytes`]), which such blocks never grow
    /// ([`Work::PredictNative`]).
    #[must_use]
    pub fn for_prediction(npol: usize, terms: usize, samples: usize) -> Self {
        Self {
            powers: Vec::with_capacity(terms),
            prediction: Vec::with_capacity(npol),
            norms: Vec::with_capacity(npol),
            // One gather per Mueller plane a grid polarization routes, at
            // most one per visibility polarization.
            gathered: Vec::with_capacity(npol),
            batch: Vec::with_capacity(samples * npol),
            ..Self::default()
        }
    }

    /// Bytes [`Self::for_prediction`] and the lazy pointing-ramp cache allocate
    /// beside the backend's batch.
    #[must_use]
    pub const fn prediction_sample_bytes(npol: usize, terms: usize) -> u64 {
        (terms * size_of::<f64>()
            + 2 * npol * size_of::<Complex64>()
            + npol * size_of::<(u8, Complex64, Complex64)>()) as u64
            + dense::RAMP_CACHE_BYTES
    }

    /// Heap bytes the reversed-tap buffer may allocate when half-plane
    /// gridding or predicting with an asymmetric dense kernel whose largest
    /// support exceeds `kernel::REV_TAP_INLINE`.
    #[must_use]
    pub fn half_plane_scratch_bytes(cf: &dyn ConvolutionFunctionSet) -> u64 {
        if cf.hermitian_symmetry() != HermitianSymmetry::General {
            return 0;
        }
        let [sx, sy] = cf.max_half_support().map(|half| 2 * usize::from(half) + 1);
        if sx * sy <= kernel::REV_TAP_INLINE {
            0
        } else {
            (sx * sy * size_of::<Complex32>()) as u64
        }
    }

    /// Bytes a gridding call holds while it spreads a placement whose
    /// support `cf` clips to the grid ([`GridEdge::Clipped`]): one block of
    /// the set's largest support in `precision`, freed when the call
    /// returns; none for a set that drops such placements.
    #[must_use]
    pub fn clip_bytes(cf: &dyn ConvolutionFunctionSet, precision: GridPrecision) -> u64 {
        if cf.grid_edge() == GridEdge::Whole {
            return 0;
        }
        let [hx, hy] = cf.max_half_support().map(|half| 2 * usize::from(half) + 1);
        let cell = match precision {
            GridPrecision::F32 => size_of::<Complex<f32>>(),
            GridPrecision::F64 => size_of::<Complex<f64>>(),
        };
        (hx * hy * cell) as u64
    }

    /// Accumulate both `Mode::Data` and `Mode::Psf` in one pass over the
    /// placements, sharing CF tap fetches, locations, reach tests, spectral
    /// powers, pointing ramps, and route walks when both modes share taps,
    /// conjugation, and pointing origin shift.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::WeightKernelUnavailable`] only if a fallback
    /// mode lookup fails; Data and PSF taps are always present.
    pub fn apply_data_and_psf(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        acc: &mut GridAccumulator,
    ) -> Result<(), OperatorError> {
        assert_eq!(
            block.npol,
            cf.mueller().visibility_pols(),
            "block polarizations must match the kernel set routing"
        );
        let result = match acc.precision() {
            GridPrecision::F32 => self
                .grid::<f32, true>(block, cf, Mode::Data, acc)
                .and_then(|()| self.grid::<f32, true>(block, cf, Mode::Psf, acc)),
            GridPrecision::F64 => fused::grid_data_and_psf_f64(self, block, cf, acc),
        };
        self.hold.clear();
        self.prediction_hold.clear();
        result
    }

    /// Bytes the backend keeps after blocks of at most `samples` placements
    /// of `npol` correlations: its batch, which holds a block's native
    /// predictions ([`Work::PredictNative`]) or its residual values at
    /// native channels ([`Work::NativeResidualGrid`]) and is sized to the
    /// largest block it has served.
    #[must_use]
    pub const fn batch_bytes(npol: usize, samples: usize) -> u64 {
        (samples * npol * size_of::<Complex32>()) as u64
    }

    fn grid<T: dense::DenseGridScalar, const COMPENSATED: bool>(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        mode: Mode,
        acc: &mut GridAccumulator,
    ) -> Result<(), OperatorError> {
        let CpuGridParts {
            layout,
            cells,
            correction,
            mut sumwt,
        } = acc.parts_mut::<T>();
        let terms = layout
            .term_range(mode)
            .unwrap_or_else(|| panic!("accumulator holds no {mode:?} terms"));
        let rule = cf.normalisation();
        let Self {
            powers,
            hold,
            ramp_cache,
            rev_taps,
            ..
        } = self;
        // A clipped spread's block, at most `(2h + 1)²` cells of the set's
        // largest half support `h`, allocated only when one is needed.
        let mut scratch = Vec::new();
        for (index, placement) in block.placements.iter().enumerate() {
            let taps = TapUse::Grid(mode)
                .taps(cf, placement.cf, hold)
                .ok_or(OperatorError::WeightKernelUnavailable { key: placement.cf })?;
            let (u, v) = match mode {
                Mode::Weight => (0.0, 0.0),
                Mode::Data | Mode::Psf => (placement.u, placement.v),
            };
            let location = layout.geometry().locate(u, v, taps.oversampling());
            // CASA tests `onGrid` with the support of the cell each mode
            // reads (`AWVisResampler::DataToGrid`), so a PSF gridded with a
            // wider weight cell drops rows the data gridding keeps.
            let reach = Reach::of(
                cf,
                layout.geometry(),
                (mode, placement),
                location,
                (taps.half_support(), taps.oversampling()),
            );
            if reach == Reach::Off {
                continue;
            }
            let (sumwt, clip) = targets(reach, sumwt.as_deref_mut(), &mut scratch);
            spectral_powers(powers, placement.spectral, terms.len());
            spread_sample::<T, COMPENSATED>(
                layout,
                cells,
                correction,
                sumwt,
                cf,
                rule,
                placement,
                &taps,
                location,
                mode,
                &terms,
                powers,
                block.values_of(index),
                block.weights_of(index),
                clip,
                ramp_cache,
                rev_taps,
            );
        }
        Ok(())
    }

    fn predict<T: dense::DenseGridScalar>(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        out: &mut [Complex32],
    ) {
        let npol = block.npol;
        assert_eq!(out.len(), block.len() * npol, "prediction output length");
        let grid = self.prediction_grid::<T>(cf, model, npol);
        for (index, placement) in block.placements.iter().enumerate() {
            self.predict_sample(cf, &grid, placement);
            let phasor = Complex64::from_polar(1.0, -placement.phase);
            for (vpol, target) in out[index * npol..(index + 1) * npol].iter_mut().enumerate() {
                *target = narrow(self.prediction[vpol] * phasor);
            }
        }
    }

    fn residual<T: dense::DenseGridScalar, const COMPENSATED: bool>(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        mut residual_out: Option<&mut [Complex32]>,
    ) {
        let npol = block.npol;
        if let Some(out) = residual_out.as_deref() {
            assert_eq!(out.len(), block.len() * npol, "residual output length");
        }
        let rule = cf.normalisation();
        let CpuGridParts {
            layout,
            cells,
            correction,
            mut sumwt,
        } = acc.parts_mut::<T>();
        let terms = layout
            .term_range(Mode::Data)
            .expect("residual gridding needs the data terms");
        let grid = self.prediction_grid::<T>(cf, model, npol);
        self.residual.resize(npol, Complex32::default());
        // A clipped spread's block, as `grid`'s.
        let mut scratch = Vec::new();
        for (index, placement) in block.placements.iter().enumerate() {
            self.predict_sample(cf, &grid, placement);
            let values = block.values_of(index);
            let weights = block.weights_of(index);
            for vpol in 0..npol {
                let weight = f64::from(weights[vpol]);
                let predicted = self.prediction[vpol] * weight;
                self.residual[vpol] = values[vpol] - narrow(predicted);
            }
            if let Some(out) = residual_out.as_deref_mut() {
                let phasor = Complex64::from_polar(1.0, -placement.phase);
                for vpol in 0..npol {
                    let weight = f64::from(weights[vpol]);
                    out[index * npol + vpol] = if weight == 0.0 {
                        Complex32::default()
                    } else {
                        narrow(widen(self.residual[vpol]) * phasor / weight)
                    };
                }
            }
            let Self {
                powers,
                residual,
                hold,
                ramp_cache,
                rev_taps,
                ..
            } = self;
            let taps = cf.taps(placement.cf, hold);
            let location = layout
                .geometry()
                .locate(placement.u, placement.v, taps.oversampling());
            // A placement reaches the grid (the resampler kept it); a mosaic
            // predicts nothing for one it clips, and grids the residual's
            // taps that fall on the grid.
            let reach = Reach::of(
                cf,
                layout.geometry(),
                (Mode::Data, placement),
                location,
                (taps.half_support(), taps.oversampling()),
            );
            if reach == Reach::Off {
                continue;
            }
            let (sumwt, clip) = targets(reach, sumwt.as_deref_mut(), &mut scratch);
            spectral_powers(powers, placement.spectral, terms.len());
            spread_sample::<T, COMPENSATED>(
                layout,
                cells,
                correction,
                sumwt,
                cf,
                rule,
                placement,
                &taps,
                location,
                Mode::Data,
                &terms,
                powers,
                residual,
                weights,
                clip,
                ramp_cache,
                rev_taps,
            );
        }
    }

    /// Prepare the borrowed model and scratch once for a prediction block.
    fn prediction_grid<'a, T: GridScalar>(
        &mut self,
        cf: &'a dyn ConvolutionFunctionSet,
        model: &'a PreparedModelGrids,
        npol: usize,
    ) -> PredictionGrid<'a, T> {
        let layout = model.layout();
        let divide = cf.normalisation() == KernelNormalisation::KernelSum;
        self.prediction.resize(npol, Complex64::default());
        if divide {
            self.norms.resize(npol, Complex64::default());
        }
        PredictionGrid {
            layout,
            cells: T::cells(model.storage()),
            terms: layout
                .term_range(Mode::Data)
                .expect("model grids hold the data terms"),
            routes: [
                cf.mueller().table(false, true),
                cf.mueller().table(true, true),
            ],
            conj_partner: cf.mueller().conj_partner(),
            divide,
        }
    }

    /// Fill `self.prediction` with the raw prediction `P` per visibility
    /// polarization (no phase-centre phasor) for one placement:
    /// `Σ_t s^t Σ_{gpol,m} Σ conj(tap'_m) · model[t][gpol]`, divided once by
    /// `Σ_{gpol,m} norm_m` under [`KernelNormalisation::KernelSum`]. The
    /// gather of a grid polarization through a Mueller plane depends on
    /// neither visibility polarization, so it is made once and added to
    /// each that the plane routes (both correlations of Stokes I).
    fn predict_sample<T: dense::DenseGridScalar>(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        model: &PredictionGrid<'_, T>,
        placement: &Placement,
    ) {
        let PredictionGrid {
            layout,
            cells,
            terms,
            routes,
            conj_partner,
            divide,
        } = model;
        let Self {
            powers,
            prediction,
            norms,
            gathered,
            prediction_hold,
            ramp_cache,
            rev_taps,
            ..
        } = self;
        prediction.fill(Complex64::default());
        let taps = cf.prediction_taps(placement.cf, prediction_hold);
        let location = layout
            .geometry()
            .locate(placement.u, placement.v, taps.oversampling());
        if !layout.geometry().fits(location, taps.half_support()) {
            // `GridToData` skips a row whose prediction cell overruns the
            // grid; its model visibility stays zero.
            return;
        }
        let w_positive = placement.prediction_w_positive;
        let conjugate = cf.prediction_conjugates(placement.cf, w_positive);
        let origin_shift = u8::from(
            placement.gradient != [0.0; 2] && cf.pointing_origin_shift(placement.cf, false),
        );
        let rotated_pointing = if placement.gradient == [0.; 2] {
            None
        } else {
            cf.prediction_pointing_rotation(placement.cf)
        };
        let shape = layout.geometry().grid_shape();
        let reflect = layout.is_half_plane() && location.x < (shape[0] / 2) as i64;
        let symmetry = cf.hermitian_symmetry();
        debug_assert!(!reflect || rotated_pointing.is_none());
        let (loc_use, conj_use, ramp) = if reflect {
            match symmetry {
                HermitianSymmetry::Even => (
                    reflect_even_location(location, shape, taps.oversampling()),
                    !conjugate,
                    None,
                ),
                HermitianSymmetry::General => (
                    reflect_anchor(location, shape),
                    !conjugate,
                    ramp_cache.prepare_reflected(placement.gradient, location, &taps, origin_shift),
                ),
                HermitianSymmetry::None => {
                    unreachable!("half-plane model grids require Hermitian symmetry")
                }
            }
        } else {
            let ramp = if rotated_pointing.is_none() {
                ramp_cache.prepare(placement.gradient, location, &taps, origin_shift)
            } else {
                None
            };
            (location, conjugate, ramp)
        };
        let max_taps = if reflect && symmetry == HermitianSymmetry::General {
            let [sx, sy] = cf.max_half_support().map(|h| 2 * usize::from(h) + 1);
            sx * sy
        } else {
            0
        };
        let table = routes[usize::from(w_positive)];
        let plane = layout.planes().local(placement.plane);
        spectral_powers(powers, placement.spectral, terms.len());
        if *divide {
            norms.fill(Complex64::default());
        }
        for (gpol, row) in table.iter().enumerate() {
            let src_gpol = mapped_gpol(*conj_partner, gpol, reflect);
            gathered.clear();
            for (vpol, mueller_plane) in row.iter().enumerate() {
                let Some(mueller) = *mueller_plane else {
                    continue;
                };
                let (sum, norm) =
                    if let Some((_, sum, norm)) = gathered.iter().find(|(m, _, _)| *m == mueller) {
                        (*sum, *norm)
                    } else {
                        let (sum, norm) = gather_mueller_terms::<T>(
                            GatherContext {
                                layout,
                                cells,
                                plane,
                                gpol: src_gpol,
                                terms,
                                powers,
                                location,
                                loc_use,
                                taps: &taps,
                                mueller,
                                conjugate,
                                conj_use,
                                ramp,
                                rotated_pointing,
                                gradient: placement.gradient,
                                divide: *divide,
                                reflect,
                                symmetry,
                                max_taps,
                            },
                            rev_taps,
                        );
                        gathered.push((mueller, sum, norm));
                        (sum, norm)
                    };
                if *divide {
                    norms[vpol] += norm;
                }
                prediction[vpol] += sum;
            }
        }
        if *divide {
            for (prediction, norm) in prediction.iter_mut().zip(norms.iter()) {
                *prediction = if *norm == Complex64::default() {
                    Complex64::default()
                } else {
                    *prediction / norm
                };
            }
        }
    }
}

impl GridBackend for CpuBackend {
    fn apply(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError> {
        assert_eq!(
            block.npol,
            cf.mueller().visibility_pols(),
            "block polarizations must match the kernel set routing"
        );
        let result = match work {
            Work::Grid { mode, acc } => match acc.precision() {
                GridPrecision::F32 => self.grid::<f32, true>(block, cf, mode, acc),
                GridPrecision::F64 => self.grid::<f64, false>(block, cf, mode, acc),
            },
            Work::Predict { model, out } => {
                match model.precision() {
                    GridPrecision::F32 => self.predict::<f32>(block, cf, model, out),
                    GridPrecision::F64 => self.predict::<f64>(block, cf, model, out),
                }
                Ok(())
            }
            Work::ResidualGrid {
                model,
                acc,
                residual_out,
            } => {
                assert_eq!(
                    model.precision(),
                    acc.precision(),
                    "model grids and accumulator must share a precision"
                );
                match acc.precision() {
                    GridPrecision::F32 => {
                        self.residual::<f32, true>(block, cf, model, acc, residual_out);
                    }
                    GridPrecision::F64 => {
                        fused::residual_f64(self, block, cf, model, acc, residual_out);
                    }
                }
                Ok(())
            }
            Work::PredictNative {
                grids,
                terms,
                model,
                add,
            } => {
                let NativeTarget::Host { cells, first } = model else {
                    panic!("the CPU backend forms the model in host cells");
                };
                let mut predicted = std::mem::take(&mut self.batch);
                predicted.clear();
                // Exactly the block: the pass charges the largest block's
                // batch ([`CpuBackend::batch_bytes`]).
                predicted.reserve_exact(block.len() * block.npol);
                predicted.resize(block.len() * block.npol, Complex32::default());
                match grids.precision() {
                    GridPrecision::F32 => self.predict::<f32>(block, cf, grids, &mut predicted),
                    GridPrecision::F64 => self.predict::<f64>(block, cf, grids, &mut predicted),
                }
                interpolate_terms(&predicted, block.npol, terms, cells, first, add);
                self.batch = predicted;
                Ok(())
            }
            Work::NativeResidualGrid { model, acc } => self.native_residual(block, cf, model, acc),
        };
        self.hold.clear();
        self.prediction_hold.clear();
        result
    }
}

impl CpuBackend {
    /// [`Work::NativeResidualGrid`]: the block's values less the model at
    /// their native endpoints, gridded as data.
    fn native_residual(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        model: NativeModel<'_>,
        acc: &mut GridAccumulator,
    ) -> Result<(), OperatorError> {
        let NativeModel::Host { cells, first } = model else {
            panic!("the CPU backend reads the model from host cells");
        };
        assert_eq!(
            block.sources.len(),
            block.len(),
            "a native residual block holds every placement's endpoints"
        );
        let npol = block.npol;
        let mut values = std::mem::take(&mut self.batch);
        values.clear();
        values.reserve_exact(block.len() * npol);
        values.resize(block.len() * npol, Complex32::default());
        for (index, (source, out)) in block
            .sources
            .iter()
            .zip(values.chunks_exact_mut(npol))
            .enumerate()
        {
            residual_values(block.values_of(index), source, cells, first, out);
        }
        let residual = SampleBlock {
            values: &values,
            ..*block
        };
        let result = match acc.precision() {
            GridPrecision::F32 => self.grid::<f32, true>(&residual, cf, Mode::Data, acc),
            GridPrecision::F64 => self.grid::<f64, false>(&residual, cf, Mode::Data, acc),
        };
        self.batch = values;
        result
    }
}

struct GatherContext<'a, T: GridScalar> {
    layout: &'a AccumulatorLayout,
    cells: &'a [Complex<T>],
    plane: usize,
    gpol: usize,
    terms: &'a std::ops::Range<usize>,
    powers: &'a [f64],
    location: CellLocation,
    loc_use: CellLocation,
    taps: &'a TapLayout<'a>,
    mueller: u8,
    conjugate: bool,
    conj_use: bool,
    ramp: Option<dense::PreparedRamp<'a>>,
    rotated_pointing: Option<(f64, f64)>,
    gradient: [f32; 2],
    divide: bool,
    reflect: bool,
    symmetry: HermitianSymmetry,
    max_taps: usize,
}

fn gather_mueller_terms<T: dense::DenseGridScalar>(
    ctx: GatherContext<'_, T>,
    rev_taps: &mut Vec<Complex32>,
) -> (Complex64, Complex64) {
    let block_cells = ctx.layout.block_cells();
    let mut norm = if ctx.divide && ctx.rotated_pointing.is_none() {
        kernel::norm(ctx.taps, ctx.location, ctx.mueller, !ctx.conjugate)
    } else {
        Complex64::default()
    };
    let mut sum = Complex64::default();
    if ctx.reflect && ctx.symmetry == HermitianSymmetry::General {
        let TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } = *ctx.taps
        else {
            unreachable!("general Hermitian symmetry uses dense taps");
        };
        let raw = dense::dense_tile(
            data,
            support,
            oversampling,
            mueller_planes,
            ctx.location,
            ctx.mueller,
        );
        let mut inline = [Complex32::default(); kernel::REV_TAP_INLINE];
        let rev = kernel::reverse_taps(raw, ctx.max_taps, &mut inline, rev_taps);
        if ctx.terms.len() == 2 && ctx.powers.len() == 2 {
            let off0 = ctx
                .layout
                .block_offset(ctx.plane, ctx.gpol, ctx.terms.start);
            let off1 = ctx
                .layout
                .block_offset(ctx.plane, ctx.gpol, ctx.terms.start + 1);
            sum = kernel::gather_dense_taps_pair_prepared::<T>(
                &ctx.cells[off0..off0 + block_cells],
                &ctx.cells[off1..off1 + block_cells],
                ctx.layout.tile(),
                ctx.loc_use,
                rev,
                support,
                ctx.conj_use,
                ctx.ramp,
                [ctx.powers[0], ctx.powers[1]],
            );
        } else {
            for (power, term) in ctx.powers.iter().zip(ctx.terms.clone()) {
                let offset = ctx.layout.block_offset(ctx.plane, ctx.gpol, term);
                sum += kernel::gather_dense_taps_prepared::<T>(
                    &ctx.cells[offset..offset + block_cells],
                    ctx.layout.tile(),
                    ctx.loc_use,
                    rev,
                    support,
                    ctx.conj_use,
                    ctx.ramp,
                ) * *power;
            }
        }
        return (sum.conj(), norm);
    }

    if ctx.rotated_pointing.is_none() && ctx.terms.len() == 2 && ctx.powers.len() == 2 {
        let off0 = ctx
            .layout
            .block_offset(ctx.plane, ctx.gpol, ctx.terms.start);
        let off1 = ctx
            .layout
            .block_offset(ctx.plane, ctx.gpol, ctx.terms.start + 1);
        match *ctx.taps {
            TapLayout::Dense { .. } => {
                sum = kernel::gather_pair_prepared::<T>(
                    &ctx.cells[off0..off0 + block_cells],
                    &ctx.cells[off1..off1 + block_cells],
                    ctx.layout.tile(),
                    ctx.loc_use,
                    ctx.taps,
                    ctx.mueller,
                    ctx.conj_use,
                    ctx.ramp,
                    [ctx.powers[0], ctx.powers[1]],
                );
                return (if ctx.reflect { sum.conj() } else { sum }, norm);
            }
            TapLayout::SeparableReal {
                rows, support: 7, ..
            } => {
                sum = kernel::gather_separable_pair_prepared::<T>(
                    &ctx.cells[off0..off0 + block_cells],
                    &ctx.cells[off1..off1 + block_cells],
                    ctx.layout.tile(),
                    ctx.loc_use,
                    rows,
                    [ctx.powers[0], ctx.powers[1]],
                );
                return (if ctx.reflect { sum.conj() } else { sum }, norm);
            }
            _ => {}
        }
    }
    for (power, term) in ctx.powers.iter().zip(ctx.terms.clone()) {
        let offset = ctx.layout.block_offset(ctx.plane, ctx.gpol, term);
        let grid = &ctx.cells[offset..offset + block_cells];
        if let Some(rotation) = ctx.rotated_pointing {
            let (value, kernel_sum) = kernel::gather_rotated_pointing::<T>(
                grid,
                ctx.layout.tile(),
                ctx.location,
                ctx.taps,
                ctx.mueller,
                ctx.conjugate,
                (ctx.gradient, rotation),
            );
            sum += value * *power;
            norm = kernel_sum;
        } else {
            sum += kernel::gather_prepared::<T>(
                grid,
                ctx.layout.tile(),
                ctx.loc_use,
                ctx.taps,
                ctx.mueller,
                ctx.conj_use,
                ctx.ramp,
            ) * *power;
        }
    }
    if ctx.reflect {
        sum = sum.conj();
    }
    (sum, norm)
}

/// Spread one placement's values through every routed (grid pol,
/// visibility pol) pair and term, accumulating `sumwt`, when given, by the
/// set's rule: `W · s^t` times 1, `Re N` or `|N|`.
///
/// The visibility polarizations a grid polarization takes through the same
/// Mueller plane share its taps (both correlations of Stokes I), so their
/// values are summed and spread once; `sumwt` still adds each one's weight.
#[allow(clippy::too_many_arguments)]
fn spread_sample<T: dense::DenseGridScalar, const COMPENSATED: bool>(
    layout: &AccumulatorLayout,
    cells: &mut [Complex<T>],
    correction: &mut [Complex32],
    mut sumwt: Option<&mut [f64]>,
    cf: &dyn ConvolutionFunctionSet,
    rule: KernelNormalisation,
    placement: &Placement,
    taps: &TapLayout<'_>,
    location: CellLocation,
    mode: Mode,
    terms: &std::ops::Range<usize>,
    powers: &[f64],
    values: &[Complex32],
    weights: &[f32],
    mut clip: Option<Clip<'_, T>>,
    ramp_cache: &mut dense::RampCache,
    rev_taps: &mut Vec<Complex32>,
) {
    let w_positive = placement.w > 0.0;
    let conjugate = cf.adjoint_conjugates(placement.cf, mode, w_positive);
    let origin_shift = u8::from(
        placement.gradient != [0.0; 2]
            && cf.pointing_origin_shift(placement.cf, mode != Mode::Data),
    );
    let table = cf.mueller().table(w_positive, false);
    let plane = layout.planes().local(placement.plane);
    // A sectioned set weighs a clipped support by the taps it keeps (using
    // the original unreflected location, cell box and conjugation).
    let kept = match &clip {
        Some((_, cells)) if cf.grid_edge() == GridEdge::Sectioned => Some(*cells),
        _ => None,
    };
    let kernel_sum = |mueller: u8| match kept {
        Some(cells) => kernel::clipped_norm(taps, location, cells, mueller, conjugate),
        None => kernel::norm(taps, location, mueller, conjugate),
    };
    let shape = layout.geometry().grid_shape();
    let reflect = layout.is_half_plane() && location.x < (shape[0] / 2) as i64;
    let symmetry = cf.hermitian_symmetry();
    if reflect && let Some((_, box_cells)) = clip.as_mut() {
        *box_cells = reflect_cell_box(*box_cells, shape);
    }
    let (loc_use, conj_use, ramp) = if reflect {
        match symmetry {
            HermitianSymmetry::Even => (
                reflect_even_location(location, shape, taps.oversampling()),
                !conjugate,
                None,
            ),
            HermitianSymmetry::General => (
                reflect_anchor(location, shape),
                !conjugate,
                ramp_cache.prepare_reflected(placement.gradient, location, taps, origin_shift),
            ),
            HermitianSymmetry::None => {
                unreachable!("half-plane grids require Hermitian symmetry")
            }
        }
    } else {
        (
            location,
            conjugate,
            ramp_cache.prepare(placement.gradient, location, taps, origin_shift),
        )
    };
    let max_taps = if reflect && symmetry == HermitianSymmetry::General {
        let [sx, sy] = cf.max_half_support().map(|h| 2 * usize::from(h) + 1);
        sx * sy
    } else {
        0
    };
    let conj_partner = cf.mueller().conj_partner();
    if !COMPENSATED
        && clip.is_none()
        && let Some(cells_f64) = T::as_f64_slice_mut(cells)
        && fused::try_spread_separable_7_4pol_f64(
            layout,
            cells_f64,
            sumwt.as_deref_mut(),
            rule,
            plane,
            table,
            conj_partner,
            taps,
            location,
            loc_use,
            conjugate,
            kept,
            reflect,
            terms,
            powers,
            values,
            weights,
            mode,
        )
    {
        return;
    }
    for (gpol, row) in table.iter().enumerate() {
        // One value per Mueller plane this grid polarization takes.
        let mut planes = [(0_u8, Complex64::default()); 4];
        let mut used = 0;
        debug_assert!(
            row.len() <= planes.len(),
            "a routing row carries at most four visibility polarizations"
        );
        for (vpol, mueller_plane) in row.iter().enumerate() {
            let Some(mueller) = *mueller_plane else {
                continue;
            };
            let weight = weights[vpol];
            if weight == 0.0 {
                continue;
            }
            let base = widen(match mode {
                Mode::Data => values[vpol],
                Mode::Psf | Mode::Weight => Complex32::new(weight, 0.0),
            });
            match planes[..used].iter_mut().find(|(held, _)| *held == mueller) {
                Some((_, sum)) => *sum += base,
                None => {
                    planes[used] = (mueller, base);
                    used += 1;
                }
            }
            let Some(sumwt) = sumwt.as_deref_mut() else {
                continue;
            };
            let norm = match rule {
                KernelNormalisation::UnitSum => 1.0,
                KernelNormalisation::RealSum => kernel_sum(mueller).re,
                KernelNormalisation::KernelSum => kernel_sum(mueller).norm(),
            };
            for (power, term) in powers.iter().zip(terms.clone()) {
                sumwt[layout.block_index(plane, gpol, term)] += f64::from(weight) * power * norm;
            }
        }
        let dst_gpol = mapped_gpol(conj_partner, gpol, reflect);
        for &(mueller, base) in &planes[..used] {
            let base_use = if reflect { base.conj() } else { base };
            spread_mueller_terms::<T, COMPENSATED>(
                layout,
                cells,
                correction,
                plane,
                dst_gpol,
                terms,
                powers,
                location,
                loc_use,
                taps,
                mueller,
                conj_use,
                ramp,
                base_use,
                clip.as_mut(),
                reflect && symmetry == HermitianSymmetry::General,
                max_taps,
                rev_taps,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spread_mueller_terms<T: dense::DenseGridScalar, const COMPENSATED: bool>(
    layout: &AccumulatorLayout,
    cells: &mut [Complex<T>],
    correction: &mut [Complex32],
    plane: usize,
    gpol: usize,
    terms: &std::ops::Range<usize>,
    powers: &[f64],
    location: CellLocation,
    loc_use: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conj_use: bool,
    ramp: Option<dense::PreparedRamp<'_>>,
    base_use: Complex64,
    mut clip: Option<&mut Clip<'_, T>>,
    reverse_general: bool,
    max_taps: usize,
    rev_taps: &mut Vec<Complex32>,
) {
    let block_cells = layout.block_cells();
    if reverse_general {
        spread_mueller_terms_reversed::<T, COMPENSATED>(
            layout, cells, correction, plane, gpol, terms, powers, location, loc_use, taps,
            mueller, conj_use, ramp, base_use, clip, max_taps, rev_taps,
        );
        return;
    }

    if clip.is_none() && !COMPENSATED && powers.first().copied() == Some(1.0) {
        let off0 = layout.block_offset(plane, gpol, terms.start);
        match (terms.len(), powers.len(), *taps) {
            (2, 2, TapLayout::Dense { .. }) => {
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 1),
                    off0 + block_cells
                );
                let (grid0, grid1) = cells[off0..off0 + 2 * block_cells].split_at_mut(block_cells);
                kernel::spread_pair_prepared::<T>(
                    grid0,
                    grid1,
                    layout.tile(),
                    loc_use,
                    taps,
                    mueller,
                    conj_use,
                    ramp,
                    base_use,
                    powers[1],
                );
                return;
            }
            (3, 3, TapLayout::Dense { .. }) => {
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 1),
                    off0 + block_cells
                );
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 2),
                    off0 + 2 * block_cells
                );
                let (grid0, rest) = cells[off0..off0 + 3 * block_cells].split_at_mut(block_cells);
                let (grid1, grid2) = rest.split_at_mut(block_cells);
                kernel::spread_triple_prepared::<T>(
                    grid0,
                    grid1,
                    grid2,
                    layout.tile(),
                    loc_use,
                    taps,
                    mueller,
                    conj_use,
                    ramp,
                    base_use,
                    [powers[1], powers[2]],
                );
                return;
            }
            (
                2,
                2,
                TapLayout::SeparableReal {
                    rows, support: 7, ..
                },
            ) => {
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 1),
                    off0 + block_cells
                );
                let (grid0, grid1) = cells[off0..off0 + 2 * block_cells].split_at_mut(block_cells);
                kernel::spread_separable_pair_prepared::<T>(
                    grid0,
                    grid1,
                    layout.tile(),
                    loc_use,
                    rows,
                    base_use,
                    powers[1],
                );
                return;
            }
            (
                3,
                3,
                TapLayout::SeparableReal {
                    rows, support: 7, ..
                },
            ) if base_use.im == 0.0 => {
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 1),
                    off0 + block_cells
                );
                debug_assert_eq!(
                    layout.block_offset(plane, gpol, terms.start + 2),
                    off0 + 2 * block_cells
                );
                let (grid0, rest) = cells[off0..off0 + 3 * block_cells].split_at_mut(block_cells);
                let (grid1, grid2) = rest.split_at_mut(block_cells);
                kernel::spread_separable_triple_real_prepared::<T>(
                    grid0,
                    grid1,
                    grid2,
                    layout.tile(),
                    loc_use,
                    rows,
                    base_use.re,
                    [powers[1], powers[2]],
                );
                return;
            }
            _ => {}
        }
    }
    for (power, term) in powers.iter().zip(terms.clone()) {
        let value = Complex::new(
            T::from_f64(base_use.re * power),
            T::from_f64(base_use.im * power),
        );
        let offset = layout.block_offset(plane, gpol, term);
        let grid = &mut cells[offset..offset + block_cells];
        let correction = if COMPENSATED {
            &mut correction[offset..offset + block_cells]
        } else {
            &mut []
        };
        match clip.as_deref_mut() {
            None => kernel::spread_prepared::<T, COMPENSATED>(
                grid,
                correction,
                layout.tile(),
                loc_use,
                taps,
                mueller,
                conj_use,
                ramp,
                value,
            ),
            Some((scratch, box_cells)) => kernel::spread_clipped_prepared::<T, COMPENSATED>(
                grid,
                correction,
                (layout.tile(), *box_cells),
                loc_use,
                taps,
                (mueller, conj_use),
                ramp,
                value,
                scratch,
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spread_mueller_terms_reversed<T: dense::DenseGridScalar, const COMPENSATED: bool>(
    layout: &AccumulatorLayout,
    cells: &mut [Complex<T>],
    correction: &mut [Complex32],
    plane: usize,
    gpol: usize,
    terms: &std::ops::Range<usize>,
    powers: &[f64],
    location: CellLocation,
    loc_use: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conj_use: bool,
    ramp: Option<dense::PreparedRamp<'_>>,
    base_use: Complex64,
    mut clip: Option<&mut Clip<'_, T>>,
    max_taps: usize,
    rev_taps: &mut Vec<Complex32>,
) {
    let block_cells = layout.block_cells();
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!("general Hermitian symmetry uses dense taps");
    };
    let raw = dense::dense_tile(
        data,
        support,
        oversampling,
        mueller_planes,
        location,
        mueller,
    );
    let mut inline = [Complex32::default(); kernel::REV_TAP_INLINE];
    let rev = kernel::reverse_taps(raw, max_taps, &mut inline, rev_taps);
    if clip.is_none() && !COMPENSATED && terms.len() == 2 && powers.len() == 2 && powers[0] == 1.0 {
        let off0 = layout.block_offset(plane, gpol, terms.start);
        debug_assert_eq!(
            layout.block_offset(plane, gpol, terms.start + 1),
            off0 + block_cells
        );
        let (grid0, grid1) = cells[off0..off0 + 2 * block_cells].split_at_mut(block_cells);
        kernel::spread_dense_taps_pair_prepared::<T>(
            grid0,
            grid1,
            layout.tile(),
            loc_use,
            rev,
            support,
            conj_use,
            ramp,
            base_use,
            powers[1],
        );
        return;
    }
    if clip.is_none() && !COMPENSATED && terms.len() == 3 && powers.len() == 3 && powers[0] == 1.0 {
        let off0 = layout.block_offset(plane, gpol, terms.start);
        debug_assert_eq!(
            layout.block_offset(plane, gpol, terms.start + 1),
            off0 + block_cells
        );
        debug_assert_eq!(
            layout.block_offset(plane, gpol, terms.start + 2),
            off0 + 2 * block_cells
        );
        let (grid0, rest) = cells[off0..off0 + 3 * block_cells].split_at_mut(block_cells);
        let (grid1, grid2) = rest.split_at_mut(block_cells);
        kernel::spread_dense_taps_triple_prepared::<T>(
            grid0,
            grid1,
            grid2,
            layout.tile(),
            loc_use,
            rev,
            support,
            conj_use,
            ramp,
            base_use,
            [powers[1], powers[2]],
        );
        return;
    }
    for (power, term) in powers.iter().zip(terms.clone()) {
        let value = Complex::new(
            T::from_f64(base_use.re * power),
            T::from_f64(base_use.im * power),
        );
        let offset = layout.block_offset(plane, gpol, term);
        let grid = &mut cells[offset..offset + block_cells];
        let correction = if COMPENSATED {
            &mut correction[offset..offset + block_cells]
        } else {
            &mut []
        };
        match clip.as_deref_mut() {
            None => kernel::spread_dense_taps_prepared::<T, COMPENSATED>(
                grid,
                correction,
                layout.tile(),
                loc_use,
                rev,
                support,
                conj_use,
                ramp,
                value,
            ),
            Some((scratch, box_cells)) => {
                kernel::spread_clipped_dense_taps_prepared::<T, COMPENSATED>(
                    grid,
                    correction,
                    (layout.tile(), *box_cells),
                    loc_use,
                    rev,
                    support,
                    conj_use,
                    ramp,
                    value,
                    scratch,
                );
            }
        }
    }
}

/// The scratch and cells a clipped spread uses.
type Clip<'a, T> = (&'a mut Vec<Complex<T>>, CellBox);

/// The `sumwt` a placement of `reach` adds to, and the scratch and cells
/// its clipped spread uses.
fn targets<'a, T>(
    reach: Reach,
    sumwt: Option<&'a mut [f64]>,
    scratch: &'a mut Vec<Complex<T>>,
) -> (Option<&'a mut [f64]>, Option<Clip<'a, T>>) {
    match reach {
        Reach::Whole => (sumwt, None),
        Reach::Clipped { cells, weighs } => (sumwt.filter(|_| weighs), Some((scratch, cells))),
        Reach::Off => (None, None),
    }
}

/// `powers[t] = spectral^t` for `t < count`.
fn spectral_powers(powers: &mut Vec<f64>, spectral: f32, count: usize) {
    powers.clear();
    let spectral = f64::from(spectral);
    let mut power = 1.0;
    for _ in 0..count {
        powers.push(power);
        power *= spectral;
    }
}

fn narrow(value: Complex64) -> Complex32 {
    Complex32::new(value.re as f32, value.im as f32)
}

fn widen(value: Complex32) -> Complex64 {
    Complex64::new(f64::from(value.re), f64::from(value.im))
}

#[test]
fn reversed_taps_reuse_initialized_spill_across_support_changes() {
    let mut inline = [Complex32::default(); kernel::REV_TAP_INLINE];
    let mut spill = Vec::new();
    let max_taps = 33 * 33;
    let mut initialized = 0;
    let mut capacity = None;
    for (pass, n) in [256, 289, max_taps, 257, 9, 289].into_iter().enumerate() {
        let src: Vec<_> = (0..n)
            .map(|i| Complex32::new(i as f32, -(pass as f32)))
            .collect();
        let reversed = kernel::reverse_taps(&src, max_taps, &mut inline, &mut spill);
        assert_eq!(reversed.len(), n);
        for (i, tap) in reversed.iter().enumerate() {
            let expected = src[n - 1 - i];
            assert_eq!(tap.re.to_bits(), expected.re.to_bits());
            assert_eq!(tap.im.to_bits(), expected.im.to_bits());
        }
        if n > kernel::REV_TAP_INLINE {
            initialized = initialized.max(n);
            let reserved = spill.capacity();
            assert!(reserved >= max_taps);
            assert_eq!(*capacity.get_or_insert(reserved), reserved);
        }
        assert_eq!(spill.len(), initialized);
    }
}
