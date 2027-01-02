// SPDX-License-Identifier: LGPL-3.0-or-later
//! Antenna-based corruption: CASA's `G` (`sm.setgain`) and `D`
//! (`sm.setleakage`) terms, simulated as CASA's `SolvableVisCal` simulates
//! them and applied by `corrupt` as `VisEquation::collapseForSim` applies
//! them. `sm.settrop`'s `Tf` term shares their solutions and how `corrupt`
//! finds them; its phases are [`super::troposphere`]'s.
//!
//! # What CASA simulates
//!
//! `Simulator::setgain`/`setleakage` build the term through
//! `SolvableVisCal::setSimulate`, which walks the MeasurementSet observed
//! so far in solution chunks and fills one solution per chunk, spectral
//! window and antenna (`CalCorruptor`, `GJonesCorruptor`,
//! `DJonesCorruptor`, measured against CASA 6.7.6, #841 Phase 3):
//! - **G, `mode='fbm'`.** The chunks are the integrations (`setgain`'s
//!   `interval` is not read; its docstring says so). Each antenna and
//!   receptor has an amplitude and a phase screen of fractional Brownian
//!   motion on even slots of 5 s spanning the chunks
//!   (`fBM::initialize`: a power-law spectrum `(k+1)^(-β/2)`, β = 1.1, of
//!   normal amplitudes and uniform phases, transformed to real). A screen
//!   is scaled to the term's scale `s` (`|camp|`, at most 0.9) over its
//!   root-mean-square about its mean, the mean kept; the gain is
//!   `(1 + s·a/rms(a)) · exp(i·π·s·p/rms(p))` (CASA writes π as 3.141592,
//!   2·10⁻⁷ short), and a chunk takes the slot nearest its time.
//! - **G, `mode='random'`.** The chunks are the integrations; each draws
//!   `camp.re·n₁ + i·camp.im·n₂` per antenna and receptor.
//! - **D.** The interval is infinite: one chunk per spectral window,
//!   spanning every scan and field (CASA's table has one solution per
//!   window and antenna). Each takes, per antenna and receptor,
//!   `d = camp.re·n₁ + i·camp.im·n₂ + offset`, the second receptor's
//!   offset with its real part negated.
//!
//! `corrupt` applies a term's solution nearest in time within the row's
//! spectral window (`tInterpType = "nearest"`):
//! - G multiplies each correlation by `g_p[r₁] · conj(g_q[r₂])`, `r₁ r₂`
//!   its receptors, an autocorrelation included;
//! - D is CASA's linearised leakage (`JonesGenLin`): the cross hands
//!   become `XY + d_px·YY + conj(d_qy)·XX` and `YX + d_py·XX +
//!   conj(d_qx)·YY`, the parallel hands are left as they are, and CASA
//!   raises on data without the cross hands.
//!
//! # Where casa-rs differs
//!
//! The draws are casa-rs's, from Philox streams of their own purpose byte
//! (as thermal noise's, [`super`]), so the realisations differ from CASA's
//! and are compared statistically. CASA's defects in the simulation are
//! not followed (`docs/CASA (C++) bugs.md`):
//! - `fBM::initialize` copies a screen's last two or three slots from past
//!   the end of its transform's output, and the screen's normalisation
//!   includes them, so CASA's scale varies from run to run; casa-rs
//!   transforms every slot;
//! - CASA seeds antenna `a`'s second receptor and antenna `a+1`'s first
//!   with the same `seed + a + 1`, so their screens coincide; casa-rs keys
//!   every screen apart;
//! - `random` gains are `1 + camp.re·n₁ + i·camp.im·n₂` in casa-rs; CASA
//!   leaves out the 1, so its gains scatter about zero;
//! - with autocorrelations written, the autocorrelation row resets its
//!   antenna's solution to 1 after the cross rows set it, which leaves the
//!   last antenna with unit gain or a leakage of 1; casa-rs simulates every
//!   antenna;
//! - CASA simulates leakage for the first two spectral windows only and
//!   leaves later windows uncorrupted; casa-rs simulates every window.

mod frequency;
use frequency::FrequencyValues;
pub(crate) use frequency::{applied_frequency, applied_matrices};

use std::ops::Deref;

use casa_calibration::table::{SimulatedSolution, SolutionValues};
use casa_fft::RealFft2;
use casa_imaging_runtime::Reservation;
use casa_numerics::cell_noise::philox4x32_10;
use num_complex::{Complex32, Complex64};

use super::BatchScales;
use super::troposphere::TroposphericPhase;

/// The purpose byte of fractional-Brownian-motion gain screens' streams.
const PURPOSE_GAIN_SCREEN: u32 = 0x02;

/// The purpose byte of leakages' streams.
const PURPOSE_LEAKAGE: u32 = 0x03;

/// The purpose byte of `setgain(mode='random')` gains' streams.
const PURPOSE_RANDOM_GAIN: u32 = 0x04;

/// `GJones::createCorruptor`'s spectral exponent of the screens.
const SCREEN_BETA: f64 = 1.1;

/// The screens' slot width: `max(interval, 5 s)`, the interval being 0 for
/// solutions per integration.
pub(crate) const SCREEN_SLOT_S: f64 = 5.0;

/// The largest gain-fluctuation scale `GJones::createCorruptor` keeps.
pub(crate) const MAXIMUM_GAIN_SCALE: f64 = 0.9;

/// Which CASA calibration type a term is. Within one `corrupt`, CASA
/// corrupts the model from the sky side in: T before D before G.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum JonesKind {
    /// `G Jones`: antenna gains.
    Gain,
    /// A supplied full polarized Jones matrix, between G and D.
    General,
    /// `D`: polarization leakage.
    Leakage,
    /// E/T supplied gains act on the sky side of instrumental leakage.
    SkyGain,
    /// `Tf Jones`: tropospheric phase, per channel
    /// ([`super::troposphere`]).
    Troposphere,
    /// A full sky-side matrix, such as linear-feed ionospheric rotation.
    SkyGeneral,
}

/// A term's values, by block and antenna.
#[derive(Debug, Clone, PartialEq)]
enum JonesValues {
    /// G and D: `[block · antennas + antenna]`, the receptors' values.
    Receptors(Vec<[Complex32; 2]>),
    /// Frequency-dependent applied receptor values, by block and antenna.
    Frequency(FrequencyValues),
    /// Full polarized matrices, with scalar or channel-dependent blocks.
    Matrices(FrequencyValues<4>),
    /// Tf: each block's water-vapour excess per antenna, and each window's
    /// wet phase delay per channel.
    Troposphere(TroposphericPhase),
}

/// One solution of a term: a time in a spectral window, its block of
/// values, and the field it was solved on (the table's FIELD_ID).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Solution {
    pub(crate) time_s: f64,
    /// The block of `JonesTerm::values` it takes.
    block: u32,
    pub(crate) field: u32,
    /// Applied values were evaluated for this session scan. Simulated terms
    /// use `u32::MAX` and retain CASA's window/time-only lookup.
    scan: u32,
}

/// One simulated antenna-based term: per spectral window, its solutions in
/// time order, each a block of one value per antenna and receptor (G, D),
/// or of one water-vapour excess per antenna (Tf).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JonesTerm {
    pub(crate) kind: JonesKind,
    antennas: usize,
    /// `[window]`: solutions ordered by scan context, then time.
    solutions: Vec<Vec<Solution>>,
    values: JonesValues,
}

impl JonesTerm {
    /// The heap the term keeps: its solutions and values, which grow with
    /// the integrations (gains, troposphere) or windows (leakage) times the
    /// antennas, and a tropospheric term's delays, with the channels.
    pub(crate) fn bytes(&self) -> u64 {
        let solution_entries = self.solutions.iter().fold(0_u64, |acc, times| {
            acc.saturating_add((times.capacity() as u64).saturating_mul(SOLUTION_BYTES))
        });
        let value_bytes = match &self.values {
            JonesValues::Receptors(values) => {
                (values.capacity() as u64).saturating_mul(VALUE_BYTES)
            }
            JonesValues::Troposphere(phase) => phase.bytes(),
            JonesValues::Frequency(values) => values.bytes(),
            JonesValues::Matrices(values) => values.bytes(),
        };
        (self.solutions.capacity() as u64)
            .saturating_mul(WINDOW_BYTES)
            .saturating_add(solution_entries)
            .saturating_add(value_bytes)
    }

    /// The receptors' values, `[block · antennas + antenna]`, of a gain or
    /// leakage term.
    #[cfg(test)]
    pub(crate) fn receptor_values(&self) -> &[[Complex32; 2]] {
        match &self.values {
            JonesValues::Receptors(values) => values,
            JonesValues::Frequency(values) => &values.values,
            JonesValues::Troposphere(_) => panic!("a tropospheric term has no receptors' values"),
            JonesValues::Matrices(_) => panic!("a full matrix has four elements"),
        }
    }

    /// Whether the term has a solution in spectral window `window`: CASA
    /// does not corrupt a window it has none for.
    pub(crate) fn covers(&self, window: usize) -> bool {
        self.solutions
            .get(window)
            .is_some_and(|times| !times.is_empty())
    }

    /// The rows of its calibration table: one per solution and antenna.
    pub(crate) fn table_rows(&self) -> u64 {
        let solutions = self
            .solutions
            .iter()
            .fold(0_u64, |acc, times| acc.saturating_add(times.len() as u64));
        solutions.saturating_mul(self.antennas as u64)
    }

    /// The values its calibration table's CPARAMs hold: two receptors' a
    /// row for gains and leakage, a value per channel of the row's window
    /// for the troposphere.
    pub(crate) fn table_values(&self) -> u64 {
        match &self.values {
            JonesValues::Receptors(_) => self.table_rows().saturating_mul(2),
            JonesValues::Frequency(values) => (values.values.len() as u64).saturating_mul(2),
            JonesValues::Matrices(values) => (values.values.len() as u64).saturating_mul(4),
            JonesValues::Troposphere(phase) => {
                self.solutions
                    .iter()
                    .enumerate()
                    .fold(0_u64, |acc, (window, solutions)| {
                        acc.saturating_add(
                            (solutions.len() as u64)
                                .saturating_mul(self.antennas as u64)
                                .saturating_mul(phase.channels(window).unwrap_or(0) as u64),
                        )
                    })
            }
        }
    }

    /// Every solution of each antenna, by window, in time order and by
    /// antenna: the rows of its calibration table, each formed as it is
    /// taken.
    pub(crate) fn table_solutions(&self) -> impl Iterator<Item = SimulatedSolution> + '_ {
        self.solutions
            .iter()
            .enumerate()
            .flat_map(move |(window, solutions)| {
                solutions.iter().flat_map(move |solution| {
                    (0..self.antennas).map(move |antenna| SimulatedSolution {
                        time_s: solution.time_s,
                        field_id: solution.field as i32,
                        spectral_window_id: window as i32,
                        antenna: antenna as i32,
                        values: self.solution_values(window, solution.block as usize, antenna),
                    })
                })
            })
    }

    /// Antenna `antenna`'s CPARAM in block `block` of window `window`.
    fn solution_values(&self, window: usize, block: usize, antenna: usize) -> SolutionValues {
        match &self.values {
            JonesValues::Receptors(values) => {
                SolutionValues::Receptors(values[block * self.antennas + antenna])
            }
            JonesValues::Frequency(_) | JonesValues::Matrices(_) => {
                unreachable!("applied tables are not exported as simulated solutions")
            }
            JonesValues::Troposphere(phase) => {
                let mut phasors =
                    vec![Complex32::new(1.0, 0.0); phase.channels(window).unwrap_or(0)];
                phase.phasors((window, block), (antenna, self.antennas), &mut phasors);
                SolutionValues::Channels(phasors)
            }
        }
    }

    /// The block of the solution nearest `time_s` in `window`, the earlier
    /// of two as near (`CalCorruptor::setCurrTime`).
    pub(crate) fn block_at(&self, window: usize, time_s: f64) -> usize {
        self.block_for_scan(window, time_s, 0)
            .expect("covered spectral window")
    }

    fn block_for_scan(&self, window: usize, time_s: f64, scan: usize) -> Option<usize> {
        let mut times = self.solutions.get(window)?.as_slice();
        if times.first()?.scan != u32::MAX {
            let start = times.partition_point(|solution| (solution.scan as usize) < scan);
            let end = times.partition_point(|solution| (solution.scan as usize) <= scan);
            times = &times[start..end];
        }
        if times.is_empty() {
            return None;
        }
        let after = times.partition_point(|solution| solution.time_s < time_s);
        let nearest = match (after.checked_sub(1), times.get(after)) {
            (Some(before), Some(later)) => {
                if (later.time_s - time_s).abs() < (time_s - times[before].time_s).abs() {
                    after
                } else {
                    before
                }
            }
            (Some(before), None) => before,
            (None, _) => 0,
        };
        Some(times[nearest].block as usize)
    }

    /// The term's antennas.
    pub(crate) fn antennas(&self) -> usize {
        self.antennas
    }

    /// A tropospheric term's phases; `None` for gains and leakage.
    pub(crate) fn tropospheric_phase(&self) -> Option<&TroposphericPhase> {
        match &self.values {
            JonesValues::Receptors(_) | JonesValues::Frequency(_) | JonesValues::Matrices(_) => {
                None
            }
            JonesValues::Troposphere(phase) => Some(phase),
        }
    }

    /// Corrupt `cell`, a row of `antennas` at `time_s` in `window`, whose
    /// correlations have the receptors `receptors`, as CASA's `corrupt`
    /// applies the term. A tropospheric term's antennas' values come from
    /// the batch's `table` ([`BatchScales::phasors`]).
    #[cfg(test)]
    pub(crate) fn apply(
        &self,
        when: (usize, f64, usize),
        antennas: (usize, usize),
        scale: (&[[usize; 2]], &BatchScales),
        cell: &mut [Complex32],
    ) {
        self.apply_channels(when, antennas, scale, 0, cell);
    }

    /// Corrupt a channel slice starting at `first_channel` of one row's cell.
    pub(crate) fn apply_channels(
        &self,
        (window, time_s, scan): (usize, f64, usize),
        (antenna1, antenna2): (usize, usize),
        (receptors, table): (&[[usize; 2]], &BatchScales),
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        if receptors.is_empty() || antenna1 >= self.antennas || antenna2 >= self.antennas {
            return;
        }
        let Some(block) = self.block_for_scan(window, time_s, scan) else {
            return;
        };
        let correlations = receptors.len();
        let values = match &self.values {
            JonesValues::Receptors(values) => values,
            JonesValues::Frequency(values) => {
                values.apply(
                    self.kind,
                    self.antennas,
                    block,
                    (antenna1, antenna2),
                    receptors,
                    first_channel,
                    cell,
                );
                return;
            }
            JonesValues::Matrices(values) => {
                values.apply_matrix(
                    self.antennas,
                    block,
                    (antenna1, antenna2),
                    receptors,
                    first_channel,
                    cell,
                );
                return;
            }
            JonesValues::Troposphere(_) => {
                // A scalar per channel, the same for every correlation.
                let p_all = table.phasors(self, (window, block), antenna1);
                let q_all = table.phasors(self, (window, block), antenna2);
                if first_channel >= p_all.len() || first_channel >= q_all.len() {
                    return;
                }
                let p = &p_all[first_channel..];
                let q = &q_all[first_channel..];
                for ((sample, p), q) in cell.chunks_exact_mut(correlations).zip(p).zip(q) {
                    let factor = *p * q.conj();
                    for value in sample {
                        *value *= factor;
                    }
                }
                return;
            }
        };
        let p = values[block * self.antennas + antenna1];
        let q = values[block * self.antennas + antenna2];
        apply_receptors(self.kind, p, q, receptors, cell);
    }
}

/// A term with the memory admitted for what it keeps. The session's terms
/// and the corruptions recorded with them share it, so the charge lasts as
/// long as the term does (#890 review).
#[derive(Debug)]
pub(crate) struct HeldTerm {
    term: JonesTerm,
    _reservation: Reservation,
}

impl HeldTerm {
    /// `term`, holding `reservation`, which covers what it keeps.
    pub(crate) fn new(term: JonesTerm, reservation: Reservation) -> Self {
        debug_assert!(
            term.bytes() <= reservation.memory(),
            "a term keeps at most what was admitted for it"
        );
        Self {
            term,
            _reservation: reservation,
        }
    }
}

impl Deref for HeldTerm {
    type Target = JonesTerm;

    fn deref(&self) -> &JonesTerm {
        &self.term
    }
}

/// Heap bytes of a window's vector of solutions.
const WINDOW_BYTES: u64 = size_of::<Vec<Solution>>() as u64;
/// Heap bytes of a solution.
const SOLUTION_BYTES: u64 = size_of::<Solution>() as u64;
/// Heap bytes of an antenna's receptors' values in a block.
const VALUE_BYTES: u64 = size_of::<[Complex32; 2]>() as u64;

/// The memory a term is admitted for before it is formed: what the term
/// keeps, and what forming it holds beside that until it is formed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TermBytes {
    pub(crate) kept: u64,
    pub(crate) forming: u64,
}

impl TermBytes {
    /// [`fbm_gains`] for chunks counted `per_window` on `slots` slots: it
    /// keeps the chunks as its solutions and a value per slot and antenna;
    /// forming them holds the screens' transform (FFTW's plans, the plane
    /// it plans on, and the spectrum) and an antenna's screens: both
    /// receptors' gains, and a receptor's amplitude and phase with the
    /// phase's samples (32 bytes a slot).
    pub(crate) fn fbm(per_window: &[usize], slots: usize, antennas: usize) -> Self {
        let spectrum = slots / 2 + 1;
        let transform = if slots >= MINIMUM_SCREEN_SLOTS {
            (casa_fft::owned_plan_bytes([1, slots], 1) as u64)
                .saturating_add(casa_fft::planning_bytes::<f64>(spectrum))
                .saturating_add((spectrum as u64).saturating_mul(size_of::<Complex64>() as u64))
        } else {
            0
        };
        Self {
            kept: solutions_bytes(per_window).saturating_add(
                (slots as u64)
                    .saturating_mul(antennas as u64)
                    .saturating_mul(VALUE_BYTES),
            ),
            forming: transform.saturating_add((slots as u64).saturating_mul(32)),
        }
    }

    /// [`random_gains`] and [`leakages`] for chunks counted `per_window`:
    /// the chunks become the solutions, and each has a value per antenna.
    pub(crate) fn per_chunk(per_window: &[usize], antennas: usize) -> Self {
        let chunks = per_window
            .iter()
            .fold(0_u64, |acc, &count| acc.saturating_add(count as u64));
        Self {
            kept: solutions_bytes(per_window).saturating_add(
                chunks
                    .saturating_mul(antennas as u64)
                    .saturating_mul(VALUE_BYTES),
            ),
            forming: 0,
        }
    }

    /// [`tropospheric`] for chunks counted `per_window` on `slots` slots,
    /// with windows of `channels` channels: it keeps the chunks as its
    /// solutions, an excess per slot and antenna, and each window's delays
    /// ([`TroposphericPhase::bytes_for`]); `forming` is what forming the
    /// excess and delays holds, the caller's.
    pub(crate) fn troposphere(
        (per_window, channels): (&[usize], &[usize]),
        (slots, antennas): (usize, usize),
        forming: u64,
    ) -> Self {
        Self {
            kept: solutions_bytes(per_window)
                .saturating_add(TroposphericPhase::bytes_for(slots, antennas, channels)),
            forming,
        }
    }
}

/// Heap bytes of the solutions of chunks counted `per_window`, in vectors
/// sized to them ([`Chunks::with_capacity`]).
fn solutions_bytes(per_window: &[usize]) -> u64 {
    let total = per_window
        .iter()
        .fold(0_u64, |acc, &count| acc.saturating_add(count as u64));
    (per_window.len() as u64)
        .saturating_mul(WINDOW_BYTES)
        .saturating_add(total.saturating_mul(SOLUTION_BYTES))
}

/// The even slots of a screen of fractional Brownian motion
/// (`CalCorruptor::setEvenSlots`): `count` slots `width_s` wide from
/// `start_s`, slot `i` centred at `start_s + (i + ½)·width_s`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Slots {
    pub(crate) start_s: f64,
    pub(crate) width_s: f64,
    pub(crate) count: usize,
}

impl Slots {
    /// The slots `width_s` wide spanning chunk times `span`: as many as
    /// whole widths fit in it, and one more.
    pub(crate) fn spanning(span: Option<[f64; 2]>, width_s: f64) -> Self {
        let [start, stop] = span.unwrap_or([0.0, 0.0]);
        let count = if width_s.is_finite()
            && width_s > 0.0
            && start.is_finite()
            && stop.is_finite()
            && stop >= start
        {
            (((stop - start) / width_s + 1.0) as usize).max(1)
        } else {
            1
        };
        Self {
            start_s: start,
            width_s,
            count,
        }
    }

    /// The slot nearest `time_s`, the earlier of two as near
    /// (`CalCorruptor::setCurrTime`).
    pub(crate) fn nearest(&self, time_s: f64) -> usize {
        if self.count <= 1 || !(self.width_s.is_finite() && self.width_s > 0.0) {
            return 0;
        }
        let position = (time_s - self.start_s) / self.width_s - 0.5;
        let slot = (position - 0.5).ceil().max(0.0) as usize;
        slot.min(self.count - 1)
    }
}

/// The slots of `setgain(mode='fbm')`'s screens spanning chunk times
/// `span`.
pub(crate) fn screen_slots(span: Option<[f64; 2]>) -> usize {
    Slots::spanning(span, SCREEN_SLOT_S).count
}

/// The fewest slots on which a screen's spectrum (`i < N/2 − 1`) holds at
/// least one non-DC bin; on fewer than six slots only the DC bin exists and
/// the screen is flat (matching `troposphere::FEWEST_SERIES_SLOTS`).
const MINIMUM_SCREEN_SLOTS: usize = 6;

/// The solution chunks of a term: per spectral window, the chunks in time
/// order, each its own block, and how many chunks there are.
#[derive(Debug, Clone, Default)]
pub(crate) struct Chunks {
    /// `[window]`: chunks ordered by scan context, then time once sorted.
    pub(crate) by_window: Vec<Vec<Solution>>,
    pub(crate) count: u32,
}

impl Chunks {
    /// No chunks yet, with room for those counted `per_window`, so the term
    /// that keeps them as its solutions keeps no spare room.
    pub(crate) fn with_capacity(per_window: &[usize]) -> Self {
        Self {
            by_window: per_window
                .iter()
                .map(|&count| Vec::with_capacity(count))
                .collect(),
            count: 0,
        }
    }

    /// Add a chunk at `time_s` in `window`, solved on field `field`.
    pub(crate) fn push(&mut self, window: usize, time_s: f64, field: usize) -> u32 {
        if self.by_window.len() <= window {
            self.by_window.resize_with(window + 1, Vec::new);
        }
        let chunk = self.count;
        self.by_window[window].push(Solution {
            time_s,
            block: chunk,
            field: field as u32,
            scan: u32::MAX,
        });
        self.count += 1;
        chunk
    }

    /// Keep the scan whose observation/scan context produced these values.
    pub(crate) fn push_for_scan(&mut self, window: usize, time_s: f64, field: usize, scan: usize) {
        self.push(window, time_s, field);
        self.by_window[window].last_mut().expect("new chunk").scan = scan as u32;
    }

    /// Each window's chunks in scan/time order, as `corrupt` looks them up;
    /// equal times keep the order they were added in. Sorting in place
    /// holds nothing beside the chunks.
    pub(crate) fn sorted(mut self) -> Self {
        for solutions in &mut self.by_window {
            solutions.sort_unstable_by(|a, b| {
                a.scan
                    .cmp(&b.scan)
                    .then(a.time_s.total_cmp(&b.time_s))
                    .then(a.block.cmp(&b.block))
            });
        }
        self
    }

    /// Each chunk as a solution of the block of the slot nearest its time.
    fn on_slots(self, slots: &Slots) -> Vec<Vec<Solution>> {
        self.by_window
            .into_iter()
            .map(|solutions| {
                solutions
                    .into_iter()
                    .map(|solution| Solution {
                        block: slots.nearest(solution.time_s) as u32,
                        ..solution
                    })
                    .collect()
            })
            .collect()
    }

    /// The earliest and latest chunk times.
    pub(crate) fn span(&self) -> Option<[f64; 2]> {
        self.by_window
            .iter()
            .flatten()
            .map(|solution| solution.time_s)
            .fold(None, |span, time| {
                Some(span.map_or([time, time], |[low, high]: [f64; 2]| {
                    [low.min(time), high.max(time)]
                }))
            })
    }
}

/// A `setgain(mode='fbm')` term of scale `scale` (`|camp|`, at most
/// [`MAXIMUM_GAIN_SCALE`]) for `antennas` antennas, with the solution
/// `chunks` (one per integration), drawn from `seed`'s streams.
pub(crate) fn fbm_gains(seed: i32, scale: f64, antennas: usize, chunks: Chunks) -> JonesTerm {
    let slots = Slots::spanning(chunks.span(), SCREEN_SLOT_S);
    let mut fft = ScreenFft::new(slots.count);
    let key = [seed as u32, PURPOSE_GAIN_SCREEN << 24];
    // `[slot · antennas + antenna]`.
    let mut screens = vec![[Complex32::new(1.0, 0.0); 2]; slots.count * antennas];
    for antenna in 0..antennas {
        let gains = [0_u32, 1].map(|receptor| {
            let counter = |kind: u32| [antenna as u32, receptor | (kind << 8), 0, 0];
            let amplitude = fft.normalised_fbm(key, counter(0), (SCREEN_BETA, scale));
            let phase =
                fft.normalised_fbm(key, counter(1), (SCREEN_BETA, scale * std::f64::consts::PI));
            amplitude
                .iter()
                .zip(&phase)
                .map(|(a, p)| {
                    let gain = Complex64::from_polar(1.0 + a, *p);
                    Complex32::new(gain.re as f32, gain.im as f32)
                })
                .collect::<Vec<_>>()
        });
        for (slot, values) in screens.chunks_exact_mut(antennas).enumerate() {
            values[antenna] = [gains[0][slot], gains[1][slot]];
        }
    }
    JonesTerm {
        kind: JonesKind::Gain,
        antennas,
        solutions: chunks.on_slots(&slots),
        values: JonesValues::Receptors(screens),
    }
}

/// A `settrop` term for `antennas` antennas with the solution `chunks`
/// (one per integration): turbulent modes take the nearest screen slot;
/// the deterministic test ramp keeps each integration's own block.
pub(crate) fn tropospheric(
    antennas: usize,
    (chunks, slots): (Chunks, Option<&Slots>),
    phase: TroposphericPhase,
) -> JonesTerm {
    JonesTerm {
        kind: JonesKind::Troposphere,
        antennas,
        solutions: match slots {
            Some(slots) => chunks.on_slots(slots),
            None => chunks.by_window,
        },
        values: JonesValues::Troposphere(phase),
    }
}

/// A `setleakage` term of `camp` and `offset` for `antennas` antennas, a
/// leakage per chunk (one per spectral window), drawn from `seed`'s
/// streams.
pub(crate) fn leakages(
    seed: i32,
    (camp, offset): (Complex64, Complex64),
    antennas: usize,
    chunks: Chunks,
) -> JonesTerm {
    let mut values = Vec::with_capacity(chunks.count as usize * antennas);
    for chunk in 0..chunks.count {
        for antenna in 0..antennas {
            let draw = |receptor: u32| {
                let [n1, n2] = normal_pair(
                    [seed as u32, PURPOSE_LEAKAGE << 24],
                    [chunk, antenna as u32, receptor, 0],
                );
                let offset = if receptor == 0 {
                    offset
                } else {
                    Complex64::new(-offset.re, offset.im)
                };
                let d = Complex64::new(n1 * camp.re, n2 * camp.im) + offset;
                Complex32::new(d.re as f32, d.im as f32)
            };
            values.push([draw(0), draw(1)]);
        }
    }
    JonesTerm {
        kind: JonesKind::Leakage,
        antennas,
        solutions: chunks.by_window,
        values: JonesValues::Receptors(values),
    }
}

/// A `setgain(mode='random')` term of `camp` for `antennas` antennas: per
/// chunk (one per integration), antenna and receptor, the gain
/// `1 + camp.re·n₁ + i·camp.im·n₂`, drawn from `seed`'s streams. CASA's
/// `GJonesCorruptor::simPar` leaves out the 1, so its gains scatter about
/// zero; casa-rs does not follow it (`docs/CASA (C++) bugs.md`).
pub(crate) fn random_gains(
    seed: i32,
    camp: Complex64,
    antennas: usize,
    chunks: Chunks,
) -> JonesTerm {
    let mut values = Vec::with_capacity(chunks.count as usize * antennas);
    for chunk in 0..chunks.count {
        for antenna in 0..antennas {
            let draw = |receptor: u32| {
                let [n1, n2] = normal_pair(
                    [seed as u32, PURPOSE_RANDOM_GAIN << 24],
                    [chunk, antenna as u32, receptor, 0],
                );
                let gain = Complex64::new(1.0 + n1 * camp.re, n2 * camp.im);
                Complex32::new(gain.re as f32, gain.im as f32)
            };
            values.push([draw(0), draw(1)]);
        }
    }
    JonesTerm {
        kind: JonesKind::Gain,
        antennas,
        solutions: chunks.by_window,
        values: JonesValues::Receptors(values),
    }
}

/// A term of `kind` for `antennas` antennas whose values are given rather
/// than drawn (`sm.setapply`): `values[chunk · antennas + antenna]`, one
/// block per chunk.
pub(crate) fn applied(
    kind: JonesKind,
    antennas: usize,
    chunks: Chunks,
    values: Vec<[Complex32; 2]>,
) -> JonesTerm {
    debug_assert_eq!(values.len(), chunks.count as usize * antennas);
    JonesTerm {
        kind,
        antennas,
        solutions: chunks.by_window,
        values: JonesValues::Receptors(values),
    }
}

/// Two independent standard normal draws from counter `counter` of stream
/// `key`, by Box–Muller in double precision.
pub(super) fn normal_pair(key: [u32; 2], counter: [u32; 4]) -> [f64; 2] {
    let words = philox4x32_10(counter, key);
    let uniform = |high: u32, low: u32| {
        // 53 bits, never 0: (n + 0.5) / 2⁵³.
        let bits = (u64::from(high) << 21) ^ u64::from(low >> 11);
        (bits as f64 + 0.5) / (1_u64 << 53) as f64
    };
    let (u1, u2) = (uniform(words[0], words[1]), uniform(words[2], words[3]));
    let radius = (-2.0 * u1.ln()).sqrt();
    let angle = 2.0 * std::f64::consts::PI * u2;
    [radius * angle.cos(), radius * angle.sin()]
}

/// One uniform draw in [0, 1) from counter `counter` of stream `key`.
pub(super) fn uniform(key: [u32; 2], counter: [u32; 4]) -> f64 {
    let words = philox4x32_10(counter, key);
    let bits = (u64::from(words[0]) << 21) ^ u64::from(words[1] >> 11);
    bits as f64 / (1_u64 << 53) as f64
}

/// The real transform of one screen's length, reused across screens.
pub(super) struct ScreenFft {
    slots: usize,
    fft: Option<RealFft2<f64>>,
    storage: Vec<Complex64>,
}

impl ScreenFft {
    /// The transform of screens of `slots` slots.
    pub(super) fn new(slots: usize) -> Self {
        let fft = (slots >= MINIMUM_SCREEN_SLOTS).then(|| {
            RealFft2::with_threads([1, slots], 1)
                .expect("a one-row real transform")
                .with_estimated_plan()
                .with_owned_plan()
        });
        let storage = if fft.is_some() {
            vec![Complex64::new(0.0, 0.0); slots / 2 + 1]
        } else {
            Vec::new()
        };
        Self {
            slots,
            fft,
            storage,
        }
    }

    /// A fractional-Brownian-motion screen of the slots (`fBM::initialize`
    /// in one dimension) of spectral exponent `beta`, drawn from stream
    /// `key` at `counter`, scaled to `scale` over its root-mean-square
    /// about its mean, the mean kept (`GJonesCorruptor::initialize`,
    /// `AtmosCorruptor::initialize`).
    pub(super) fn normalised_fbm(
        &mut self,
        key: [u32; 2],
        counter: [u32; 4],
        (beta, scale): (f64, f64),
    ) -> Vec<f64> {
        let Some(fft) = &mut self.fft else {
            // Too few slots for a non-DC spectrum: CASA's screen is flat.
            return vec![0.0; self.slots];
        };
        if scale == 0.0 {
            return vec![0.0; self.slots];
        }
        self.storage.fill(Complex64::new(0.0, 0.0));
        // Anchor amplitudes on the largest AC bin (bin 1 at wavenumber 2 for
        // `beta` >= 0, or the highest bin for `beta` < 0) so neither extreme
        // negative nor extreme positive exponents overflow or underflow the AC
        // spectrum (#899 review).
        let bins = self.slots / 2 - 1;
        let reference = if beta < 0.0 { bins as f64 } else { 2.0 };
        // `F(i)` for `i < N/2 - 1`, the rest zero.
        for (bin, storage) in self.storage[..bins].iter_mut().enumerate() {
            let mut bin_counter = counter;
            bin_counter[2] = bin as u32;
            let phase = 2.0 * std::f64::consts::PI * uniform(key, bin_counter);
            bin_counter[3] = 1;
            let [normal, _] = normal_pair(key, bin_counter);
            let amplitude = ((bin + 1) as f64 / reference).powf(-0.5 * beta) * normal;
            *storage = Complex64::from_polar(amplitude, phase);
        }
        // Keep the DC component out of the inverse transform so zero or tiny AC
        // spectra cannot lose precision to DC roundoff or amplify 1-ULP FFT
        // noise when normalising about the mean.
        let dc = self.storage[0].re;
        self.storage[0] = Complex64::new(0.0, 0.0);
        if !self.storage[1..bins]
            .iter()
            .any(|bin| bin.re != 0.0 || bin.im != 0.0)
        {
            return vec![0.0; self.slots];
        }
        fft.inverse(&mut self.storage)
            .expect("a one-row real transform");
        let mut ac: Vec<f64> = self
            .storage
            .iter()
            .flat_map(|value| [value.re, value.im])
            .take(self.slots)
            .collect();
        let ac_mean = ac.iter().sum::<f64>() / self.slots as f64;
        let rms = (ac
            .iter()
            .map(|value| (value - ac_mean).powi(2))
            .sum::<f64>()
            / self.slots as f64)
            .sqrt();
        if !rms.is_finite() || rms == 0.0 {
            return vec![0.0; self.slots];
        }
        let factor = scale / rms;
        let dc_scaled = dc * factor;
        // Keep the random DC mean for physical exponents, but drop it when an
        // extreme positive exponent would overflow f32 or swamp the AC wave's
        // 24-bit f32 significand.
        let offset = if dc_scaled.is_finite() && dc_scaled.abs() <= 1e4 * scale.abs() {
            dc_scaled
        } else {
            0.0
        };
        for value in &mut ac {
            *value = offset + *value * factor;
        }
        ac
    }
}

#[cfg(test)]
#[path = "../jones_tests.rs"]
mod tests;

fn apply_receptors(
    kind: JonesKind,
    p: [Complex32; 2],
    q: [Complex32; 2],
    receptors: &[[usize; 2]],
    cell: &mut [Complex32],
) {
    let correlations = receptors.len();
    if correlations == 0 {
        return;
    }
    match kind {
        JonesKind::Troposphere | JonesKind::General | JonesKind::SkyGeneral => {
            unreachable!("this term has its own values")
        }
        JonesKind::Gain | JonesKind::SkyGain => {
            // A cell has at most four correlations.
            debug_assert!(correlations <= 4);
            let mut factors = [Complex32::new(1.0, 0.0); 4];
            for (factor, &[r1, r2]) in factors.iter_mut().zip(receptors) {
                *factor = p[r1] * q[r2].conj();
            }
            for sample in cell.chunks_exact_mut(correlations) {
                for (value, factor) in sample.iter_mut().zip(&factors) {
                    *value *= *factor;
                }
            }
        }
        JonesKind::Leakage => {
            let position = |pair: [usize; 2]| receptors.iter().position(|&r| r == pair);
            // `corrupt` refuses leakage on data without all four
            // correlations.
            let (Some(xx), Some(xy), Some(yx), Some(yy)) = (
                position([0, 0]),
                position([0, 1]),
                position([1, 0]),
                position([1, 1]),
            ) else {
                return;
            };
            for sample in cell.chunks_exact_mut(correlations) {
                let (vxx, vyy) = (sample[xx], sample[yy]);
                sample[xy] += p[0] * vyy + q[1].conj() * vxx;
                sample[yx] += p[1] * vxx + q[0].conj() * vyy;
            }
        }
    }
}

#[cfg(test)]
mod audit_tests {
    use super::*;

    #[test]
    fn short_fbm_tracks_under_six_slots_stay_flat_unit_gains() {
        // 3 integrations of 10 s span 20 s -> 5 slots of 5 s (slots = 4 and 5
        // have bins = slots/2 - 1 = 1, i.e., DC only; previously 1-ULP mean
        // rounding blew up gain magnitudes to ~10^14).
        for span_s in [0.0, 10.0, 15.0, 20.0] {
            let mut chunks = Chunks::default();
            chunks.push(0, 0.0, 0);
            chunks.push(0, span_s, 0);
            for seed in 0..32 {
                let term = fbm_gains(seed, 0.05, 4, chunks.clone());
                assert!(
                    term.receptor_values()
                        .iter()
                        .flatten()
                        .all(|&g| g == Complex32::new(1.0, 0.0)),
                    "span {span_s}s seed {seed}: {:?}",
                    term.receptor_values()
                );
            }
        }
    }

    #[test]
    fn normalised_fbm_handles_zero_scale_and_extreme_exponents_with_exact_rms() {
        let mut fft = ScreenFft::new(16);
        assert_eq!(
            fft.normalised_fbm([7, 0x0200_0000], [0, 0, 0, 0], (1.1, 0.0)),
            vec![0.0; 16]
        );
        // Extreme positive and negative exponents keep finite f32-representable
        // variation with RMS equal to scale instead of overflowing or amplifying
        // DC roundoff.
        for beta in [1_000.0, 10_000.0, -1_000.0] {
            let series = fft.normalised_fbm([7, 0x0200_0000], [0, 0, 0, 0], (beta, 0.1));
            assert!(
                series
                    .iter()
                    .all(|v| v.is_finite() && (*v as f32).is_finite())
            );
            let mean = series.iter().sum::<f64>() / series.len() as f64;
            let rms = (series.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
                / series.len() as f64)
                .sqrt();
            assert!((rms - 0.1).abs() < 1e-6, "beta={beta} rms={rms}");
        }
    }

    #[test]
    fn slots_and_apply_channels_handle_degenerate_and_oob_inputs_cleanly() {
        assert_eq!(Slots::spanning(Some([10.0, 5.0]), 5.0).count, 1);
        assert_eq!(Slots::spanning(Some([0.0, 10.0]), 0.0).count, 1);
        assert_eq!(Slots::spanning(Some([0.0, f64::NAN]), 5.0).count, 1);
        let degenerate = Slots {
            start_s: 0.0,
            width_s: 0.0,
            count: 0,
        };
        assert_eq!(degenerate.nearest(5.0), 0);

        let mut chunks = Chunks::default();
        chunks.push_for_scan(0, 10.0, 0, 1);
        let term = applied(
            JonesKind::Gain,
            2,
            chunks,
            vec![[Complex32::new(2.0, 0.0); 2]; 2],
        );
        let start = [Complex32::new(3.0, -1.0); 2];
        let mut cell = start;
        // Missing scan 0, uncovered window 1, empty receptors, out-of-range antenna.
        term.apply_channels(
            (0, 10.0, 0),
            (0, 1),
            (&[[0, 0], [1, 1]], &BatchScales::default()),
            0,
            &mut cell,
        );
        assert_eq!(cell, start);
        term.apply_channels(
            (1, 10.0, 1),
            (0, 1),
            (&[[0, 0], [1, 1]], &BatchScales::default()),
            0,
            &mut cell,
        );
        assert_eq!(cell, start);
        term.apply_channels(
            (0, 10.0, 1),
            (0, 1),
            (&[], &BatchScales::default()),
            0,
            &mut cell,
        );
        assert_eq!(cell, start);
        term.apply_channels(
            (0, 10.0, 1),
            (0, 2),
            (&[[0, 0], [1, 1]], &BatchScales::default()),
            0,
            &mut cell,
        );
        assert_eq!(cell, start);
    }

    #[test]
    fn term_bytes_and_table_counts_saturate_without_overflow() {
        let fbm = TermBytes::fbm(&[usize::MAX], usize::MAX, usize::MAX);
        assert_eq!(fbm.kept, u64::MAX);
        assert_eq!(fbm.forming, u64::MAX);
        let per = TermBytes::per_chunk(&[usize::MAX, usize::MAX], usize::MAX);
        assert_eq!(per.kept, u64::MAX);
        let trop =
            TermBytes::troposphere((&[usize::MAX], &[usize::MAX]), (usize::MAX, usize::MAX), 1);
        assert_eq!(trop.kept, u64::MAX);
    }
}
