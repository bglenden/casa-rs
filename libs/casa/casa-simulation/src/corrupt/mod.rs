// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibility corruption: thermal noise, CASA's `ANoise` term
//! (`sm.setnoise(mode='simplenoise')` then `sm.corrupt()`), and the
//! `tsys-manual` noise that scales it per row ([`tsys`]).
//!
//! # What CASA adds
//!
//! Measured against CASA 6.7.6 (simulation Phase 1d probes, #841), each
//! `corrupt` adds, for every noise term, to every DATA sample:
//! - on a cross-correlation row, independent real and imaginary draws, each
//!   N(0, σ²), where σ is the term's `simplenoise` in Jy, or for a
//!   `tsys-manual` term the row's σ from its antennas, elevations, channel
//!   width and integration time ([`tsys`]);
//! - on an autocorrelation row, a real draw only: the imaginary part is
//!   unchanged;
//! - in every correlation, the cross-hands of four-correlation data
//!   included, each with its own draw;
//! - whatever the flags: flagged rows and samples get noise too.
//!
//! WEIGHT and SIGMA are left as observed, by both modes. CASA's
//! `ANoiseCorruptor::simPar`
//! draws in double precision and rounds `Complex(r·amp, i·amp)`, σ held as
//! a `Float`, to the single precision DATA is stored in. casa-rs draws in
//! single precision instead, and scales by σ in it too, for speed: a vector
//! register holds four lanes rather than two and the series are about half
//! as long. On an Apple M2 core that nearly halves the noise's cost, from
//! 6.2 to 3.2 ns per complex sample of two-correlation rows, the generator's
//! 1.2 ns included (#855). The difference is below what the stored `f32`
//! resolves: against noise of standard deviation σ it is of order 10⁻⁷σ
//! ([`casa_numerics::cell_noise`] gives the bounds and where they come
//! from).
//!
//! # Where the draws come from
//!
//! CASA draws from one `MLCG` stream per term, in the order its visibility
//! iterator visits rows, channels and correlations, and the stream carries on
//! across `corrupt` calls. casa-rs keys each draw instead: the draws come
//! from [`casa_numerics::cell_noise`] (Philox4x32-10 and Box–Muller in
//! `f32`), whose counter is the absolute MAIN row, the channel and the
//! correlation pair, and whose 64-bit key names the stream. This module
//! forms the key ([`NoiseApplication`]): its first word is the term's seed
//! (`sm.setseed`, as its 32 bits), and its second the purpose byte
//! [`PURPOSE_THERMAL_NOISE`] above the term's application ordinal (how many
//! `corrupt` calls the term had seen before). A `tsys-manual` term draws as
//! a `simplenoise` term of the same seed does, scaled by its row's σ, as
//! CASA's unit-amplitude `ANoise` is. The two schemes are
//! statistically equivalent, not bit-identical (plan, "Random numbers"), and
//! they share the structure scripts see:
//! - two terms with the same seed draw the same values in the same
//!   `corrupt`, so their noise adds coherently (variance 4σ² for two);
//! - one term applied twice draws independent values (variance 2σ²);
//! - a different seed draws different values.
//!
//! The result depends only on (seed, ordinal, row, channel, correlation) and
//! the row's σ, so it is bitwise the same for any batch size, worker count,
//! backend or platform; the tests hold a few cells to the bits they had
//! before the generator moved to casa-numerics (#855).

mod batch_scales;
pub(crate) mod jones;
pub(crate) mod noise_domain;
pub(crate) mod offline;
#[cfg(test)]
mod tests;
pub(crate) mod troposphere;
pub(crate) mod tsys;
pub(crate) mod tsys_atm;
pub(crate) mod tsys_snapshot;

use std::sync::Arc;

use casa_numerics::cell_noise::CellNoise;
use num_complex::Complex32;

pub(crate) use batch_scales::{BatchScales, BatchScalesBuilder};
pub use tsys::TsysParameters;
pub(crate) use tsys::{RowNoise, TsysManual, WindowNoise, airmass};
pub use tsys_atm::AtmosphereSpec;
pub(crate) use tsys_atm::TsysAtm;

/// The top byte of the key's second word names what the stream is for, so
/// later corruptions (gains, fBM screens) draw from streams disjoint from
/// thermal noise under the same seed.
const PURPOSE_THERMAL_NOISE: u32 = 0x01;

/// Application ordinals share the key word with the purpose byte, so a term
/// can be applied at most this many times.
pub(crate) const MAXIMUM_APPLICATIONS: u32 = 1 << 24;

/// How large a noise term's draws are.
#[derive(Debug, Clone)]
pub(crate) enum NoiseLevel {
    /// `simplenoise`: σ of each real and imaginary draw, Jy, held as CASA
    /// holds it.
    Simple(f32),
    /// A Noise calculated at setnoise and reused by later corrupt calls.
    Fixed(Arc<offline::OfflineNoise>),
    /// A fixed unit field, with the Tsys noise model scaling its contribution.
    ScaledFixed {
        field: Arc<offline::OfflineNoise>,
        scale: Arc<NoiseLevel>,
    },
    /// `tsys-manual`: σ of each row from the model ([`tsys`]).
    TsysManual(TsysManual),
    /// `tsys-atm`: σ of each row and channel from the atmosphere
    /// ([`tsys_atm`]), shared by the term and the corruptions applying it.
    TsysAtm(Arc<TsysAtm>),
    /// The original T/Tf solutions selected nearest in time on later scans.
    Snapshot(Arc<tsys_snapshot::TsysSnapshot>),
}

impl PartialEq for NoiseLevel {
    /// Equal levels; two `tsys-atm` levels are equal when they are the same
    /// term's.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Simple(left), Self::Simple(right)) => left == right,
            (Self::Fixed(left), Self::Fixed(right)) => Arc::ptr_eq(left, right),
            (
                Self::ScaledFixed { field: a, scale: x },
                Self::ScaledFixed { field: b, scale: y },
            ) => Arc::ptr_eq(a, b) && x == y,
            (Self::TsysManual(left), Self::TsysManual(right)) => left == right,
            (Self::TsysAtm(left), Self::TsysAtm(right)) => Arc::ptr_eq(left, right),
            (Self::Snapshot(left), Self::Snapshot(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

/// One application of a noise term: the noise one `corrupt` adds for one
/// `setnoise` term.
#[derive(Debug, Clone)]
pub(crate) struct NoiseApplication {
    pub(crate) domain: Arc<noise_domain::NoiseDomain>,
    /// The seed in force when the term was set (`sm.setseed`).
    pub(crate) seed: i32,
    /// How large its draws are.
    pub(crate) level: NoiseLevel,
    /// How many times the term had been applied before; below
    /// [`MAXIMUM_APPLICATIONS`].
    pub(crate) ordinal: u32,
    /// Inverse M/Mf factors on the additive side of CASA's simulation pivot.
    pub(crate) baseline: Vec<Arc<offline::OfflineNoise>>,
}

impl PartialEq for NoiseApplication {
    fn eq(&self, other: &Self) -> bool {
        self.domain == other.domain
            && self.seed == other.seed
            && self.level == other.level
            && self.ordinal == other.ordinal
            && self.baseline.len() == other.baseline.len()
            && self
                .baseline
                .iter()
                .zip(&other.baseline)
                .all(|(a, b)| Arc::ptr_eq(a, b))
    }
}

impl NoiseApplication {
    fn physical_level(&self) -> &NoiseLevel {
        match &self.level {
            NoiseLevel::ScaledFixed { scale, .. } => scale,
            level => level,
        }
    }

    /// The stream key: the seed's 32 bits (two's complement), then the
    /// thermal-noise purpose byte above the ordinal.
    fn key(&self) -> [u32; 2] {
        debug_assert!(self.ordinal < MAXIMUM_APPLICATIONS);
        [
            self.seed as u32,
            (PURPOSE_THERMAL_NOISE << 24) | self.ordinal,
        ]
    }

    /// This application's noise when every row has the same σ
    /// (`simplenoise`): σ under [`Self::key`]; `None` when σ depends on the
    /// row (the Tsys modes).
    pub(crate) fn uniform(&self) -> Option<CellNoise> {
        if !self.baseline.is_empty() {
            return None;
        }
        match self.level {
            NoiseLevel::Simple(sigma_jy) => Some(CellNoise::new(self.key(), sigma_jy)),
            NoiseLevel::Fixed(_)
            | NoiseLevel::ScaledFixed { .. }
            | NoiseLevel::TsysManual(_)
            | NoiseLevel::TsysAtm(_)
            | NoiseLevel::Snapshot(_) => None,
        }
    }

    /// Whether the term is a direct seeded sampler, with no stored noise
    /// field, calibration snapshot or attached baseline terms.
    pub(crate) fn direct_thermal(&self) -> bool {
        self.baseline.is_empty()
            && matches!(
                self.level,
                NoiseLevel::Simple(_) | NoiseLevel::TsysManual(_) | NoiseLevel::TsysAtm(_)
            )
    }

    /// Whether σ depends on the row (the Tsys modes), which then needs each
    /// row's [`RowNoise`].
    pub(crate) fn varies_by_row(&self) -> bool {
        matches!(
            self.physical_level(),
            NoiseLevel::TsysManual(_) | NoiseLevel::TsysAtm(_)
        )
    }

    pub(crate) fn fixed(&self) -> Option<&offline::OfflineNoise> {
        match &self.level {
            NoiseLevel::Fixed(noise) | NoiseLevel::ScaledFixed { field: noise, .. } => Some(noise),
            _ => None,
        }
    }

    pub(crate) fn fixed_scale(&self, window: &WindowNoise) -> Option<ScanNoise<'_>> {
        matches!(self.level, NoiseLevel::ScaledFixed { .. }).then(|| self.for_window(window))
    }

    pub(crate) fn covers(&self, window: usize) -> bool {
        self.domain.covers(window)
            && self.fixed().is_none_or(|field| field.covers(window))
            && match self.physical_level() {
                NoiseLevel::Snapshot(snapshot) => snapshot.covers(window),
                NoiseLevel::TsysAtm(model) => model.covers(window),
                _ => true,
            }
    }

    pub(crate) fn needs_time(&self) -> bool {
        self.varies_by_row()
            || self.fixed().is_some()
            || matches!(self.physical_level(), NoiseLevel::Snapshot(_))
    }

    pub(crate) fn channel_sigma(&self) -> bool {
        !self.baseline.is_empty()
            || matches!(self.physical_level(), NoiseLevel::TsysAtm(_))
            || matches!(self.physical_level(), NoiseLevel::Snapshot(snapshot) if snapshot.kind.depends_on_frequency())
    }

    /// The `tsys-atm` model, if the term is one.
    pub(crate) fn tsys_atm(&self) -> Option<&TsysAtm> {
        match self.physical_level() {
            NoiseLevel::TsysAtm(model) => Some(model),
            NoiseLevel::Fixed(_)
            | NoiseLevel::ScaledFixed { .. }
            | NoiseLevel::Simple(_)
            | NoiseLevel::TsysManual(_)
            | NoiseLevel::Snapshot(_) => None,
        }
    }

    /// This application for the rows of a scan in spectral window `window`.
    pub(crate) fn for_window(&self, window: &WindowNoise) -> ScanNoise<'_> {
        ScanNoise {
            key: self.key(),
            level: match self.physical_level() {
                NoiseLevel::Simple(sigma_jy) => ScanLevel::Simple(*sigma_jy),
                NoiseLevel::Fixed(_) | NoiseLevel::ScaledFixed { .. } => {
                    unreachable!("fixed fields are added directly")
                }
                NoiseLevel::TsysManual(model) => ScanLevel::TsysManual(model.for_window(window)),
                NoiseLevel::TsysAtm(model) => ScanLevel::TsysAtm {
                    model,
                    window_id: window.spectral_window_id,
                    window: model.window(window.spectral_window_id),
                },
                NoiseLevel::Snapshot(snapshot) => ScanLevel::Snapshot {
                    snapshot,
                    window: window.spectral_window_id,
                },
            },
        }
    }

    /// Add to `scales` what a `tsys-atm` application needs for `rows` of a
    /// scan in spectral window `window`; nothing for the other modes.
    pub(crate) fn add_scales<'a>(
        &'a self,
        window: &WindowNoise,
        rows: impl Iterator<Item = RowNoise>,
        scales: &mut BatchScalesBuilder<'a>,
    ) {
        if let NoiseLevel::TsysAtm(model) = self.physical_level() {
            let id = window.spectral_window_id;
            scales.add_rows(
                (model, id, model.window(id)),
                window.channel_bandwidth_hz,
                rows,
            );
        }
    }
}

/// A noise application for the rows of one spectral window.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScanNoise<'a> {
    key: [u32; 2],
    level: ScanLevel<'a>,
}

#[derive(Debug, Clone, Copy)]
enum ScanLevel<'a> {
    Simple(f32),
    TsysManual(tsys::WindowTsys),
    TsysAtm {
        model: &'a TsysAtm,
        window_id: usize,
        window: &'a tsys_atm::WindowAtmosphere,
    },
    Snapshot {
        snapshot: &'a tsys_snapshot::TsysSnapshot,
        window: usize,
    },
}

/// What a noise job reads and keeps between rows for `tsys-atm`: its
/// batch's antenna scales, and a row's σ per channel, at most
/// [`NoiseScratch::bytes`].
#[derive(Debug)]
pub(crate) struct NoiseScratch<'s> {
    scales: &'s BatchScales,
    sigma: Vec<f32>,
}

impl<'s> NoiseScratch<'s> {
    /// A scratch reading `scales`.
    pub(crate) fn new(scales: &'s BatchScales) -> Self {
        Self {
            scales,
            sigma: Vec::new(),
        }
    }

    /// The most a scratch for windows of at most `channels` channels holds.
    pub(crate) fn bytes(channels: usize) -> u64 {
        (channels as u64).saturating_mul((size_of::<f32>() + 4 * size_of::<Complex32>()) as u64)
    }

    /// σ per channel of a row of `row`'s antennas: s_i(c)·s_j(c).
    fn row_sigma(
        &mut self,
        noise: (&TsysAtm, usize, &tsys_atm::WindowAtmosphere),
        row: &RowNoise,
    ) -> &[f32] {
        let scales = self.scales;
        let (first, second) = (scales.get(noise, row, 0), scales.get(noise, row, 1));
        self.sigma.clear();
        self.sigma
            .extend(first.iter().zip(second).map(|(s_i, s_j)| s_i * s_j));
        &self.sigma
    }

    fn snapshot_sigma(
        &mut self,
        snapshot: &tsys_snapshot::TsysSnapshot,
        window: usize,
        row: &RowNoise,
    ) -> &[f32] {
        let (first, second) = snapshot.gains(window, row.time_s, row.antennas);
        self.sigma.clear();
        self.sigma.extend(
            first
                .iter()
                .zip(second)
                .map(|(&p, &q)| tsys::invert_gain(p) * tsys::invert_gain(q)),
        );
        &self.sigma
    }
}

impl ScanNoise<'_> {
    /// The same Tsys standard deviations as on-the-fly draws, for a saved field.
    pub(crate) fn fixed_sigma<'a>(
        &self,
        inputs: &RowNoise,
        scratch: &'a mut NoiseScratch<'_>,
    ) -> FixedSigma<'a> {
        match &self.level {
            ScanLevel::Simple(sigma) => FixedSigma::Uniform(*sigma),
            ScanLevel::TsysManual(model) => FixedSigma::Uniform(model.sigma(inputs)),
            ScanLevel::TsysAtm {
                model,
                window_id,
                window,
            } => FixedSigma::Channels(scratch.row_sigma((model, *window_id, window), inputs)),
            ScanLevel::Snapshot { snapshot, window } => {
                if snapshot.kind.depends_on_frequency() {
                    FixedSigma::Channels(scratch.snapshot_sigma(snapshot, *window, inputs))
                } else {
                    let (p, q) = snapshot.gains(*window, inputs.time_s, inputs.antennas);
                    let p = p.first().copied().unwrap_or(0.0);
                    let q = q.first().copied().unwrap_or(0.0);
                    FixedSigma::Uniform(tsys::invert_gain(p) * tsys::invert_gain(q))
                }
            }
        }
    }

    /// Add this application's noise to channels from `first_channel` of the
    /// cell of MAIN row `row`.
    pub(crate) fn add_to_row_channels(
        &self,
        (row, inputs): (u64, &RowNoise),
        (autocorrelation, correlations): (bool, usize),
        first_channel: usize,
        cell: &mut [Complex32],
        scratch: &mut NoiseScratch<'_>,
    ) {
        let sigma = match &self.level {
            ScanLevel::Simple(sigma_jy) => *sigma_jy,
            ScanLevel::TsysManual(model) => model.sigma(inputs),
            ScanLevel::TsysAtm {
                model,
                window_id,
                window,
            } => {
                let sigma = scratch.row_sigma((model, *window_id, window), inputs);
                // The draws of a unit term, scaled channel by channel, as
                // CASA's `T` scales its unit `ANoise`.
                CellNoise::new(self.key, 1.0).add_to_row_channels_scaled(
                    row,
                    autocorrelation,
                    correlations,
                    first_channel,
                    sigma,
                    cell,
                );
                return;
            }
            ScanLevel::Snapshot { .. } => {
                match self.fixed_sigma(inputs, scratch) {
                    FixedSigma::Uniform(sigma) => CellNoise::new(self.key, sigma)
                        .add_to_row_channels(
                            row,
                            autocorrelation,
                            correlations,
                            first_channel,
                            cell,
                        ),
                    FixedSigma::Channels(sigma) => CellNoise::new(self.key, 1.)
                        .add_to_row_channels_scaled(
                            row,
                            autocorrelation,
                            correlations,
                            first_channel,
                            sigma,
                            cell,
                        ),
                }
                return;
            }
        };
        CellNoise::new(self.key, sigma).add_to_row_channels(
            row,
            autocorrelation,
            correlations,
            first_channel,
            cell,
        );
    }
}

/// A saved unit field's multiplier: one standard deviation per row or channel.
pub(crate) enum FixedSigma<'a> {
    Uniform(f32),
    Channels(&'a [f32]),
}

impl FixedSigma<'_> {
    pub(crate) fn at(&self, channel: usize) -> f32 {
        match self {
            Self::Uniform(sigma) => *sigma,
            Self::Channels(sigma) => sigma[channel],
        }
    }
}

#[cfg(test)]
mod audit_tests {
    use super::*;
    use casa_calibration::table::{SimulatedJones, SimulatedTableMetadata};
    use casa_imaging_runtime::Reservation;

    fn snapshot_with(
        kind: SimulatedJones,
        channels: usize,
        values: Vec<f32>,
    ) -> Arc<tsys_snapshot::TsysSnapshot> {
        let mut snap = tsys_snapshot::TsysSnapshot {
            metadata: SimulatedTableMetadata {
                fields: 1,
                spectral_windows: 1,
            },
            kind,
            antennas: 2,
            chunks: vec![tsys_snapshot::Chunk {
                time_s: 0.0,
                field: 0,
                window: 0,
                channels,
                offset: 0,
            }],
            values,
            order: Vec::new(),
            reservation: Reservation::none(),
        };
        snap.finish_index();
        Arc::new(snap)
    }

    #[test]
    fn snapshot_neutralizes_zero_and_nan_antenna_gains_like_casa() {
        let row = RowNoise {
            time_s: 0.0,
            antennas: [0, 1],
            diameters_m: [12.0; 2],
            airmass: [1.0, 1000.0],
            exposure_s: 10.0,
        };
        let window = WindowNoise {
            spectral_window_id: 0,
            reference_frequency_hz: 230e9,
            channel_bandwidth_hz: 15.625e6,
        };
        let scales = BatchScales::default();
        let mut scratch = NoiseScratch::new(&scales);

        // Scalar T snapshot: antenna 0 has T = 2.0 (scale 0.5), antenna 1 has T = 0.0 (bad -> 1.0).
        let scalar = NoiseApplication {
            domain: noise_domain::NoiseDomain::unrestricted(),
            seed: 1,
            level: NoiseLevel::Snapshot(snapshot_with(
                SimulatedJones::ScalarGain,
                1,
                vec![2.0, 0.0],
            )),
            ordinal: 0,
            baseline: Vec::new(),
        };
        let FixedSigma::Uniform(sigma) = scalar.for_window(&window).fixed_sigma(&row, &mut scratch)
        else {
            panic!("scalar snapshot should produce uniform sigma");
        };
        assert_eq!(sigma, 0.5);

        // Frequency-dependent Tf snapshot: channel 0 has (2.0, 0.0) -> 0.5,
        // channel 1 has (NaN, 4.0) -> 0.25, channel 2 has (0.0, NaN) -> 1.0.
        let spectral = NoiseApplication {
            domain: noise_domain::NoiseDomain::unrestricted(),
            seed: 1,
            level: NoiseLevel::Snapshot(snapshot_with(
                SimulatedJones::Troposphere,
                3,
                vec![2.0, f32::NAN, 0.0, 0.0, 4.0, f32::NAN],
            )),
            ordinal: 0,
            baseline: Vec::new(),
        };
        let FixedSigma::Channels(sigmas) =
            spectral.for_window(&window).fixed_sigma(&row, &mut scratch)
        else {
            panic!("spectral snapshot should produce per-channel sigma");
        };
        assert_eq!(sigmas, &[0.5, 0.25, 1.0]);
    }

    #[test]
    fn covers_checks_both_offline_field_and_tsys_atm_windows() {
        let meta = SimulatedTableMetadata {
            fields: 1,
            spectral_windows: 2,
        };
        // Window 0 has a chunk, window 1 has none.
        let mut field = offline::OfflineNoise::new(2, &[1, 0], &[1, 1], Reservation::none(), meta);
        field.push(0, 0.0, 0, 1, 1.0);
        let field = Arc::new(field.sorted());
        let scaled = NoiseApplication {
            domain: noise_domain::NoiseDomain::unrestricted(),
            seed: 1,
            level: NoiseLevel::ScaledFixed {
                field,
                scale: Arc::new(NoiseLevel::TsysManual(TsysManual::new(
                    &TsysParameters::default(),
                ))),
            },
            ordinal: 0,
            baseline: Vec::new(),
        };
        assert!(scaled.covers(0));
        assert!(!scaled.covers(1));

        let atm = Arc::new(TsysAtm::new(
            &TsysParameters::default(),
            vec![None],
            Reservation::none(),
        ));
        let atm_app = NoiseApplication {
            domain: noise_domain::NoiseDomain::unrestricted(),
            seed: 1,
            level: NoiseLevel::TsysAtm(atm),
            ordinal: 0,
            baseline: Vec::new(),
        };
        assert!(!atm_app.covers(0));
        assert_eq!(NoiseScratch::bytes(usize::MAX), u64::MAX);
    }
}
