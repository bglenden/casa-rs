// SPDX-License-Identifier: LGPL-3.0-or-later
//! `sm.settrop`: the phase a turbulent screen of water vapour adds above
//! each antenna, channel by channel (CASA's `AtmosCorruptor` in its
//! `individual` and `screen` modes, a `Tf Jones` term; #841 Phase 4d).
//!
//! # What CASA computes
//!
//! Measured against CASA 6.7.6 (`settrop` probes of 64-channel windows over
//! the 183 GHz and 325 GHz water lines, #841 Phase 4d): `Simulator::settrop`
//! adds a `Tf Jones` term whose value for antenna `a` in channel `c` at a
//! time in slot `s` is `exp(i·δ_a(s)·φ(c))`, where
//! - `φ(c)` is ATM's zenith wet phase delay for the mean water column
//!   `pwv`, radians, at a site `settrop` fixes (5000 m, 560 hPa, 270 K,
//!   20 %, a 2 km water scale height), whatever `setnoise` set;
//! - `δ_a(s)` is the fractional excess of water vapour over `pwv` above the
//!   antenna in slot `s`: fractional Brownian motion of spectral exponent
//!   `beta`, scaled to a root-mean-square of `deltapwv` (at most 1) about
//!   its mean, the mean kept. The slots are even, 10 s wide (or `simint`,
//!   at least 0.1 s), spanning the integrations observed so far, and a
//!   solution takes the slot nearest its time (`CalCorruptor::setEvenSlots`
//!   and `setCurrTime`). In `individual` mode each antenna has a series of
//!   its own; in `screen` mode one two-dimensional screen of pixels half the
//!   smallest dish across is blown along the array's east axis at
//!   `windspeed`, and an antenna reads the pixel it is over, the screen
//!   moved on by `floor(s·Δt·v/pixel)` pixels in slot `s`
//!   (`AtmosCorruptor::cphase`).
//!
//! The term is phase only, so an autocorrelation is unchanged, and it has a
//! solution per integration, window and antenna, as CASA's table has.
//! The screen sits at the zenith: CASA neither scales the phase by the
//! airmass nor moves an antenna's pixel with the direction it observes
//! (its own `RI TODO`s), and casa-rs follows it; nor does it interpolate
//! between pixels.
//!
//! # Where casa-rs departs
//!
//! Recorded in `docs/CASA (C++) bugs.md`:
//! - **The wet path.** CASA's `φ` is ATM's *dispersive* wet phase delay
//!   alone, the part of the water vapour's refraction its lines add. The
//!   path a column of water vapour adds is mostly its non-dispersive part
//!   (`ℒ_V ≃ 6.3 w`, Thompson, Moran & Swenson 3rd ed. eq. 13.19, p. 702):
//!   at `settrop`'s site the whole wet delay is 8.5 to 940 times the
//!   dispersive part between 345 and 43 GHz. casa-rs takes both: `φ` is the
//!   whole wet phase delay.
//! - **The channels' frequencies.** As for `tsys-atm` noise
//!   ([`super::tsys_atm`]), CASA evaluates ATM half a band below each
//!   channel, and reads past the end of a later one-channel window's map;
//!   casa-rs evaluates it at each channel's CHAN_FREQ.
//! - **The screen.** CASA's two-dimensional spectrum has amplitudes
//!   `|(i, j)|^−(β+½)/2` in index units, on unwrapped indices (so the
//!   negative wavenumbers of the full axis get the smallest amplitudes) and
//!   on a screen whose two axes differ, and it writes past the end of its
//!   spectrum. casa-rs draws `|k|^−(β+1)/2` on the wavenumbers themselves
//!   (cycles per pixel, wrapped), the spectrum of a two-dimensional
//!   fractional Brownian motion whose one-dimensional cuts have the
//!   spectral exponent `beta`, as `individual` mode's series do, with the
//!   conjugate pairs the real transform needs on its boundary columns.
//! - **The series.** As for `setgain(mode='fbm')` ([`super::jones`]), CASA
//!   reads a series' last two slots from past the end of its transform and
//!   normalises with them; casa-rs transforms every slot, and refuses a
//!   track of fewer than [`FEWEST_SERIES_SLOTS`] slots, on which a series
//!   holds only its mean.
//! - As for `setgain`, every antenna is simulated where CASA's
//!   autocorrelation rows reset theirs to 1, and with `simint` longer than
//!   an integration each solution is stamped with its own integration's
//!   time, where CASA stamps it halfway between its interval's first
//!   integration and its own and so applies a slot from earlier in the
//!   interval.
//!
//! The draws are casa-rs's (Philox streams of their own purpose byte), so
//! realisations are compared with CASA's statistically.

use casa_atmosphere::{AbsorptionProfile, ChannelTotals};
use casa_fft::RealFft2;
use num_complex::{Complex32, Complex64};

use super::jones::{Slots, normal_pair, uniform};

/// The purpose byte of tropospheric screens' streams.
const PURPOSE_TROPOSPHERE_SCREEN: u32 = 0x05;

/// The Earth's radius CASA projects antenna positions with, metres.
const EARTH_RADIUS_M: f64 = 6_371_000.0;

/// Pixels CASA leaves around the antennas on each screen axis.
const SCREEN_BORDER_PIXELS: f64 = 2.0;

/// The margin CASA gives the screen along the wind, beyond what the wind
/// blows over the track.
const BLOW_MARGIN: f64 = 1.05;

/// The longest screen CASA makes for its width: a screen more than this
/// many times as long as wide is widened.
const LONGEST_ASPECT: usize = 5;

/// The most spectrum elements a screen may have: 2⁴⁰, 8 TiB of them, past
/// any budget, so that the bytes counted for admission cannot overflow.
pub(crate) const LARGEST_SCREEN_ELEMENTS: usize = 1 << 40;

/// The fewest slots on which an `individual` series varies: CASA's spectrum
/// fills bins `i < N/2 − 1`, so on fewer than six it holds only the mean
/// and the series, scaled about it, is flat (#899 review).
pub(crate) const FEWEST_SERIES_SLOTS: usize = 6;

/// A tropospheric term's phases: each solution's fractional excess of water
/// vapour above each antenna, and each window's wet phase delay per channel
/// for the mean water column.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TroposphericPhase {
    /// `[block · antennas + antenna]`: δ, the excess over `pwv` as a
    /// fraction of it.
    excess: Vec<f32>,
    /// `[window]`: each channel's zenith wet phase delay for `pwv`, radians;
    /// `None` for a window defined after the term was set.
    delays: Vec<Option<Vec<f64>>>,
}

impl TroposphericPhase {
    /// The phases of `excess` (`[block · antennas + antenna]`) through
    /// `delays` (`[window]`, radians per channel).
    pub(crate) fn new(excess: Vec<f32>, delays: Vec<Option<Vec<f64>>>) -> Self {
        Self { excess, delays }
    }

    /// The heap the phases keep.
    pub(crate) fn bytes(&self) -> u64 {
        let delay_values = self.delays.iter().flatten().fold(0_u64, |acc, delays| {
            acc.saturating_add((delays.capacity() as u64).saturating_mul(size_of::<f64>() as u64))
        });
        (self.excess.capacity() as u64)
            .saturating_mul(size_of::<f32>() as u64)
            .saturating_add(
                (self.delays.capacity() as u64)
                    .saturating_mul(size_of::<Option<Vec<f64>>>() as u64),
            )
            .saturating_add(delay_values)
    }

    /// The heap phases of `blocks` blocks of `antennas` antennas keep for
    /// windows of `channels` channels each.
    pub(crate) fn bytes_for(blocks: usize, antennas: usize, channels: &[usize]) -> u64 {
        let total_channels = channels
            .iter()
            .fold(0_u64, |acc, &c| acc.saturating_add(c as u64));
        (blocks as u64)
            .saturating_mul(antennas as u64)
            .saturating_mul(size_of::<f32>() as u64)
            .saturating_add(
                (channels.len() as u64).saturating_mul(size_of::<Option<Vec<f64>>>() as u64),
            )
            .saturating_add(total_channels.saturating_mul(size_of::<f64>() as u64))
    }

    /// Spectral window `window`'s channels, when the term has its delays.
    pub(crate) fn channels(&self, window: usize) -> Option<usize> {
        self.delays.get(window)?.as_ref().map(Vec::len)
    }

    /// Antenna `antenna`'s value in each channel of `window` in block
    /// `block` of `antennas` antennas, `exp(i·δ·φ(c))`, into `phasors`.
    pub(crate) fn phasors(
        &self,
        (window, block): (usize, usize),
        (antenna, antennas): (usize, usize),
        phasors: &mut [Complex32],
    ) {
        let excess = f64::from(self.excess[block * antennas + antenna]);
        let delays = self.delays[window]
            .as_ref()
            .expect("a tropospheric term has the delays of every window it has solutions in");
        debug_assert_eq!(phasors.len(), delays.len());
        for (phasor, &delay) in phasors.iter_mut().zip(delays) {
            let (sin, cos) = (excess * delay).sin_cos();
            *phasor = Complex32::new(cos as f32, sin as f32);
        }
    }
}

/// Each channel's zenith wet phase delay, radians, of `profile`'s channels
/// for a water column of `water_column_m`: the dispersive part (the lines)
/// and the non-dispersive part (the continuum) together.
pub(crate) fn wet_delays(
    profile: &AbsorptionProfile<ChannelTotals>,
    water_column_m: f64,
) -> Vec<f64> {
    (0..profile.channels().len())
        .map(|channel| {
            (profile.dispersive_h2o_phase_delay_deg(channel, water_column_m)
                + profile.non_dispersive_h2o_phase_delay_deg(channel, water_column_m))
            .to_radians()
        })
        .collect()
}

/// `individual` mode's excess: for each of `antennas` antennas a series of
/// fractional Brownian motion of spectral exponent `beta` over `slots`,
/// scaled to a root-mean-square of `scale` about its mean, the mean kept
/// (`AtmosCorruptor::initialize(Seed, Beta, scale, rxtype)`), drawn from
/// `seed`'s streams. `[slot · antennas + antenna]`.
pub(crate) fn antenna_series(
    seed: i32,
    (beta, scale): (f64, f64),
    slots: usize,
    antennas: usize,
) -> Vec<f32> {
    let key = [seed as u32, PURPOSE_TROPOSPHERE_SCREEN << 24];
    let mut fft = super::jones::ScreenFft::new(slots);
    let mut excess = vec![0.0; slots * antennas];
    for antenna in 0..antennas {
        let series = fft.normalised_fbm(key, [antenna as u32, 0, 0, 0], (beta, scale));
        for (slot, value) in series.into_iter().enumerate() {
            excess[slot * antennas + antenna] = value as f32;
        }
    }
    excess
}

/// Where a `screen` mode screen lies over the array, as CASA lays it
/// (`AtmosCorruptor::initialize(…, antcols)`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ScreenLayout {
    /// The pixel's side, metres: half the smallest dish.
    pub(crate) pixel_m: f64,
    /// `[rows, columns]`: north by east.
    pub(crate) shape: [usize; 2],
    /// Each antenna's pixel, (row, column), before the wind.
    pub(crate) antennas: Vec<[usize; 2]>,
}

impl ScreenLayout {
    /// The screen over antennas at `positions_itrf_m` with dishes of
    /// `diameters_m`, long enough for a wind of `windspeed_m_s` over a
    /// track of `track_s`: CASA projects each position's longitude and
    /// latitude onto a sphere of the Earth's radius, east scaled by the
    /// cosine of the mean latitude, from the westmost and southmost
    /// antennas, with two pixels' border and the wind's run along the east
    /// axis, 5 % more; a screen more than five times as long as wide is
    /// widened to a fifth of its length.
    ///
    /// # Errors
    ///
    /// A pixel that is not a positive length (a dish of no size), non-finite
    /// antenna coordinates or dish diameters, negative/non-finite wind speed
    /// or track length, or a screen of more than [`LARGEST_SCREEN_ELEMENTS`]
    /// spectrum elements or whose sides are not finite (a wind run past
    /// single precision), which CASA would make or index beyond (#899 review).
    pub(crate) fn new(
        positions_itrf_m: &[[f64; 3]],
        diameters_m: &[f64],
        (windspeed_m_s, track_s): (f64, f64),
    ) -> Result<Self, String> {
        if positions_itrf_m.is_empty() || positions_itrf_m.len() != diameters_m.len() {
            return Err(format!(
                "a screen needs matching non-empty antenna positions ({}) and diameters ({})",
                positions_itrf_m.len(),
                diameters_m.len()
            ));
        }
        if !diameters_m.iter().all(|d| d.is_finite() && *d > 0.0) {
            return Err("a screen's dish diameters must all be finite and positive".into());
        }
        if !positions_itrf_m
            .iter()
            .all(|pos| pos.iter().all(|coord| coord.is_finite()))
        {
            return Err("a screen's antenna positions must all be finite".into());
        }
        if !windspeed_m_s.is_finite() || windspeed_m_s < 0.0 {
            return Err(format!(
                "a screen's wind speed must be finite and non-negative, not {windspeed_m_s} m/s"
            ));
        }
        if !track_s.is_finite() || track_s < 0.0 {
            return Err(format!(
                "a screen's track duration must be finite and non-negative, not {track_s} s"
            ));
        }
        let pixel_m = 0.5 * diameters_m.iter().copied().fold(f64::INFINITY, f64::min);
        if !(pixel_m.is_finite() && pixel_m > 0.0) {
            return Err(format!(
                "a screen's pixels are half the smallest dish, here {pixel_m} m"
            ));
        }
        let north: Vec<f64> = positions_itrf_m
            .iter()
            .map(|[x, y, z]| z.atan2(x.hypot(*y)) * EARTH_RADIUS_M)
            .collect();
        let mean_latitude = north.iter().sum::<f64>() / north.len().max(1) as f64 / EARTH_RADIUS_M;
        let east: Vec<f64> = positions_itrf_m
            .iter()
            .map(|[x, y, _]| y.atan2(*x) * EARTH_RADIUS_M * mean_latitude.cos())
            .collect();
        let from_least = |values: &[f64]| {
            let least = values.iter().copied().fold(f64::INFINITY, f64::min);
            values
                .iter()
                .map(|value| (value - least) / pixel_m)
                .collect::<Vec<_>>()
        };
        let (east, north) = (from_least(&east), from_least(&north));
        let most = |values: &[f64]| values.iter().copied().fold(0.0, f64::max);
        // CASA holds the track and the run of the wind as `Float`s.
        let run_m = f64::from((windspeed_m_s * f64::from(track_s as f32) * BLOW_MARGIN) as f32);
        let sides = [
            (most(&north) + SCREEN_BORDER_PIXELS).ceil(),
            (most(&east) + SCREEN_BORDER_PIXELS + run_m / pixel_m).ceil(),
        ];
        // Both sides below 2³¹ (FFTW's), so their product is exact.
        if !sides
            .iter()
            .all(|&side| side.is_finite() && side > 0.0 && side < f64::from(i32::MAX))
        {
            return Err(format!(
                "a screen of {} by {} pixels cannot be made",
                sides[0], sides[1]
            ));
        }
        let columns = sides[1] as usize;
        let mut rows = sides[0] as usize;
        if columns > LONGEST_ASPECT * rows {
            rows = columns / LONGEST_ASPECT;
        }
        let spectrum_elements = (rows as u64).saturating_mul((columns / 2 + 1) as u64);
        if spectrum_elements > LARGEST_SCREEN_ELEMENTS as u64 {
            return Err(format!(
                "a screen of {rows} by {columns} pixels is too large to make"
            ));
        }
        Ok(Self {
            pixel_m,
            shape: [rows, columns],
            antennas: north
                .iter()
                .zip(&east)
                .map(|(&row, &column)| [row as usize, column as usize])
                .collect(),
        })
    }

    /// The real transform's elements: the screen's spectrum, which the
    /// real screen overwrites in place.
    pub(crate) fn spectrum_len(&self) -> usize {
        self.shape[0] * (self.shape[1] / 2 + 1)
    }

    /// The columns the wind has moved the screen by in slot `slot` of
    /// `slots` at `windspeed_m_s`.
    fn blown(&self, slots: &Slots, slot: usize, windspeed_m_s: f64) -> usize {
        ((slot as f64 * slots.width_s * windspeed_m_s) / self.pixel_m)
            .floor()
            .max(0.0) as usize
    }
}

/// The spectrum of a screen of fractional Brownian motion: at wavenumber
/// `k` (cycles per pixel, the full axis wrapped), a normal amplitude of
/// `|k|^−(β+1)/2` and a uniform phase, drawn from `seed`'s streams by bin.
/// The amplitudes are relative to the largest (at the smallest wavenumber,
/// or the largest when the exponent is positive), so no power overflows
/// (#899 review); the screen is scaled afterwards, so the factor is
/// immaterial.
struct ScreenSpectrum {
    key: [u32; 2],
    shape: [usize; 2],
    exponent: f64,
    reference: f64,
}

impl ScreenSpectrum {
    fn new(seed: i32, beta: f64, shape: [usize; 2]) -> Self {
        let exponent = -0.5 * (beta + 1.0);
        let [rows, columns] = shape;
        let smallest = 1.0 / rows.max(columns) as f64;
        let largest =
            ((rows / 2) as f64 / rows as f64).hypot((columns / 2) as f64 / columns as f64);
        Self {
            key: [seed as u32, (PURPOSE_TROPOSPHERE_SCREEN << 24) | 1],
            shape,
            exponent,
            reference: if exponent <= 0.0 { smallest } else { largest },
        }
    }

    /// Bin (`row`, `column`)'s amplitude: zero at the mean.
    fn amplitude(&self, row: usize, column: usize) -> f64 {
        let [rows, columns] = self.shape;
        let north = row.min(rows - row) as f64 / rows as f64;
        let east = column.min(columns - column) as f64 / columns as f64;
        let wavenumber = north.hypot(east);
        if wavenumber == 0.0 {
            return 0.0;
        }
        (wavenumber / self.reference).powf(self.exponent)
    }

    /// Bin (`row`, `column`)'s value: its amplitude times a normal draw, at
    /// a uniform phase.
    fn draw(&self, row: usize, column: usize) -> Complex64 {
        let phase =
            2.0 * std::f64::consts::PI * uniform(self.key, [row as u32, column as u32, 0, 0]);
        Complex64::from_polar(self.real(row, column), phase)
    }

    /// Bin (`row`, `column`)'s real value, for a bin its own conjugate: its
    /// amplitude times a normal draw.
    fn real(&self, row: usize, column: usize) -> f64 {
        let [normal, _] = normal_pair(self.key, [row as u32, column as u32, 1, 0]);
        self.amplitude(row, column) * normal
    }
}

/// `screen` mode's excess: one screen of fractional Brownian motion of
/// spectral exponent `beta` laid out by `layout`, scaled to a
/// root-mean-square of `scale` about its mean, the mean kept, drawn from
/// `seed`'s streams; each antenna reads its pixel, the screen blown on by
/// the wind at `windspeed_m_s` in each of `slots`. The transform runs on
/// `threads` threads. `[slot · antennas + antenna]`.
///
/// # Errors
///
/// The screen's transform cannot be planned.
pub(crate) fn screen_excess(
    seed: i32,
    (beta, scale): (f64, f64),
    layout: &ScreenLayout,
    (slots, windspeed_m_s): (&Slots, f64),
    threads: usize,
) -> Result<Vec<f32>, casa_fft::FftError> {
    let [rows, columns] = layout.shape;
    let half = columns / 2 + 1;
    let mut fft = RealFft2::<f32>::with_threads([rows, columns], threads.max(1))?
        .with_estimated_plan()
        .with_owned_plan();
    let antennas = layout.antennas.len();
    if scale == 0.0 {
        return Ok(vec![0.0; slots.count * antennas]);
    }
    let mut plane = vec![Complex32::new(0.0, 0.0); layout.spectrum_len()];
    let spectrum = ScreenSpectrum::new(seed, beta, [rows, columns]);
    // The half spectrum's first column, and its last when the width is
    // even, hold both signs of the full axis's wavenumbers: row r is the
    // conjugate of row N − r there, and a row that is its own mirror is
    // real (#899 review: drawn apart, C2R halves their power).
    let paired =
        |column: usize| column == 0 || (columns.is_multiple_of(2) && column == columns / 2);
    for (row, values) in plane.chunks_exact_mut(half).enumerate() {
        let mirror = (rows - row) % rows;
        for (column, value) in values.iter_mut().enumerate() {
            let drawn = if !paired(column) || row < mirror {
                spectrum.draw(row, column)
            } else if row == mirror {
                Complex64::new(spectrum.real(row, column), 0.0)
            } else {
                spectrum.draw(mirror, column).conj()
            };
            *value = Complex32::new(drawn.re as f32, drawn.im as f32);
        }
    }
    fft.inverse(&mut plane)?;
    // The real screen, `2·half` scalars a row: a column's pixel is its pair's
    // real or imaginary part.
    debug_assert_eq!(fft.real_row_stride(), 2 * half);
    let pixel = |row: usize, column: usize| -> f64 {
        assert!(
            row < rows && column < columns,
            "screen pixel ({row}, {column}) out of bounds for {rows}x{columns} screen"
        );
        let value = plane[row * half + column / 2];
        f64::from(if column.is_multiple_of(2) {
            value.re
        } else {
            value.im
        })
    };
    let count = (rows * columns) as f64;
    let mean = (0..rows)
        .flat_map(|row| (0..columns).map(move |column| (row, column)))
        .map(|(row, column)| pixel(row, column))
        .sum::<f64>()
        / count;
    let variance = (0..rows)
        .flat_map(|row| (0..columns).map(move |column| (row, column)))
        .map(|(row, column)| (pixel(row, column) - mean).powi(2))
        .sum::<f64>()
        / count;
    if !variance.is_finite() || variance <= 0.0 {
        return Ok(vec![0.0; slots.count * antennas]);
    }
    let factor = scale / variance.sqrt();
    let mut excess = vec![0.0; slots.count * antennas];
    for slot in 0..slots.count {
        let blown = layout.blown(slots, slot, windspeed_m_s);
        for (antenna, &[row, column]) in layout.antennas.iter().enumerate() {
            excess[slot * antennas + antenna] = (pixel(row, column + blown) * factor) as f32;
        }
    }
    Ok(excess)
}

#[cfg(test)]
#[path = "troposphere_tests.rs"]
mod tests;

#[cfg(test)]
mod audit_tests {
    use super::*;

    #[test]
    fn screen_layout_rejects_nan_non_finite_negative_and_mismatched_inputs() {
        let pos = [[2_225_000.0, -5_440_000.0, -2_481_000.0]; 2];
        // NaN diameter alongside a valid diameter must be rejected (f64::min ignores NaN).
        assert!(ScreenLayout::new(&pos, &[12.0, f64::NAN], (7.0, 100.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0, f64::INFINITY], (7.0, 100.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0, -1.0], (7.0, 100.0)).is_err());
        // Non-finite positions must be rejected rather than mapped to pixel [0, 0].
        assert!(
            ScreenLayout::new(&[pos[0], [f64::NAN, 0.0, 0.0]], &[12.0; 2], (7.0, 100.0)).is_err()
        );
        assert!(
            ScreenLayout::new(
                &[pos[0], [f64::INFINITY, 0.0, 0.0]],
                &[12.0; 2],
                (7.0, 100.0)
            )
            .is_err()
        );
        // Negative or non-finite wind speed / track duration must be rejected.
        assert!(ScreenLayout::new(&pos, &[12.0; 2], (-7.0, 100.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0; 2], (f64::NAN, 100.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0; 2], (7.0, -10.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0; 2], (7.0, f64::INFINITY)).is_err());
        // Empty or mismatched slices must be rejected.
        assert!(ScreenLayout::new(&[], &[], (7.0, 100.0)).is_err());
        assert!(ScreenLayout::new(&pos, &[12.0], (7.0, 100.0)).is_err());
    }

    #[test]
    fn screen_excess_zero_scale_and_bytes_saturation() {
        let layout = ScreenLayout {
            pixel_m: 6.0,
            shape: [8, 8],
            antennas: vec![[1, 1], [2, 3]],
        };
        let slots = Slots {
            start_s: 0.0,
            width_s: 10.0,
            count: 3,
        };
        let zero = screen_excess(1, (1.1, 0.0), &layout, (&slots, 0.0), 1).expect("zero scale");
        assert_eq!(zero, vec![0.0; 6]);
        assert_eq!(
            TroposphericPhase::bytes_for(usize::MAX, usize::MAX, &[usize::MAX]),
            u64::MAX
        );
    }

    #[test]
    #[should_panic(expected = "out of bounds")]
    fn screen_excess_panics_rather_than_reading_fftw_padding_on_overshot_wind() {
        let layout = ScreenLayout {
            pixel_m: 1.0,
            shape: [4, 4],
            antennas: vec![[0, 3]],
        };
        let slots = Slots {
            start_s: 0.0,
            width_s: 1.0,
            count: 2,
        };
        // At slot 1, column 3 + blown 1 == 4 == columns (padding slot).
        let _ = screen_excess(1, (1.1, 0.1), &layout, (&slots, 1.0), 1);
    }
}
