// SPDX-License-Identifier: LGPL-3.0-or-later
//! Polynomial, Chebyshev, piecewise cubic spline, and sinusoidal basis representations.

use std::collections::BTreeSet;
use std::f64::consts::TAU;

/// Error message when a sinusoidal wave specification is invalid.
pub const INVALID_WAVE_SPEC: &str = "wrong value given for addwn/rejwn";
const NO_WAVES: &str = "No effective wave number given for sinusoidal fitting.";
/// CASA error for an invalid sinusoidal fit order or input mask.
pub const INVALID_SINUSOID_FIT: &str = "sakura_LSQFitSinusoidFloat() failed -- InvalidArgument";

/// Polynomial basis family for 1D linear baseline fitting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolynomialFamily {
    /// Scaled monomial basis `(x / (N - 1))^k`.
    Monomial,
    /// Chebyshev polynomials of the first kind `T_k(2 x / (N - 1) - 1)`.
    Chebyshev,
}

/// Map a channel index on `[lower, upper]` to the conditioned domain `[-1, 1]`.
#[must_use]
pub fn chebyshev_conditioned_x(channel: usize, lower: usize, upper: usize) -> f64 {
    let span = upper.saturating_sub(lower).max(1) as f64;
    2.0 * (channel as f64 - lower as f64) / span - 1.0
}

/// Evaluate a Chebyshev polynomial expansion `sum c_k T_k(x)` at `x in [-1, 1]`.
#[must_use]
pub fn evaluate_chebyshev(x: f64, coefficients: &[f64]) -> f64 {
    let mut previous = 1.0;
    let mut current = x;
    let mut value = 0.0;
    for &coefficient in coefficients {
        value += coefficient * previous;
        (previous, current) = (current, 2.0 * x * current - previous);
    }
    value
}

/// Evaluate an unscaled monomial polynomial `sum c_k x^k` via Horner's method.
#[must_use]
pub fn evaluate_monomial(x: f64, coefficients: &[f64]) -> f64 {
    coefficients
        .iter()
        .rev()
        .fold(0.0, |acc, &coeff| acc * x + coeff)
}

/// Compute one row of the polynomial basis for `channel` in `0..channels`.
#[must_use]
pub fn polynomial_basis_row(
    family: PolynomialFamily,
    channel: usize,
    channels: usize,
    terms: usize,
) -> Vec<f64> {
    let mut row = vec![0.0; terms];
    fill_polynomial_basis_row(family, channel, channels, &mut row);
    row
}

/// Fill `row` with the polynomial basis for `channel` in `0..channels`.
pub fn fill_polynomial_basis_row(
    family: PolynomialFamily,
    channel: usize,
    channels: usize,
    row: &mut [f64],
) {
    let terms = row.len();
    if terms == 0 {
        return;
    }
    let unit = channel as f64 / channels.saturating_sub(1).max(1) as f64;
    let coordinate = match family {
        PolynomialFamily::Monomial => unit,
        PolynomialFamily::Chebyshev => 2.0 * unit - 1.0,
    };
    row[0] = 1.0;
    if terms > 1 {
        row[1] = coordinate;
    }
    for degree in 2..terms {
        row[degree] = match family {
            PolynomialFamily::Monomial => coordinate * row[degree - 1],
            PolynomialFamily::Chebyshev => 2.0 * coordinate * row[degree - 1] - row[degree - 2],
        };
    }
}

/// Build the flat row-major (`channels x terms`) polynomial basis matrix.
#[must_use]
pub fn polynomial_basis_matrix(
    family: PolynomialFamily,
    channels: usize,
    terms: usize,
) -> Vec<f64> {
    let mut matrix = vec![0.0; channels * terms];
    for channel in 0..channels {
        let start = channel * terms;
        fill_polynomial_basis_row(family, channel, channels, &mut matrix[start..start + terms]);
    }
    matrix
}

/// Rescale monomial coefficients fitted on normalized `[0, 1]` channels to raw channel indices.
pub fn scale_monomial_coefficients(coefficients: &mut [f64], channels: usize) {
    let span = channels.saturating_sub(1).max(1) as f64;
    let mut scale = 1.0;
    for coefficient in coefficients {
        *coefficient /= scale;
        scale *= span;
    }
}

/// Evaluate and subtract a fitted polynomial baseline from `spectrum` in-place.
pub fn subtract_polynomial(family: PolynomialFamily, spectrum: &mut [f32], coefficients: &[f64]) {
    let channels = spectrum.len();
    let last = channels.saturating_sub(1).max(1);
    for (channel, sample) in spectrum.iter_mut().enumerate() {
        let baseline = match family {
            PolynomialFamily::Monomial => evaluate_monomial(channel as f64, coefficients),
            PolynomialFamily::Chebyshev => {
                let x = chebyshev_conditioned_x(channel, 0, last);
                evaluate_chebyshev(x, coefficients)
            }
        };
        *sample -= baseline as f32;
    }
}

/// Compute quantile-based piecewise cubic spline segment boundaries from an inclusion mask,
/// matching libsakura's quantile placement.
///
/// Returns `[0, mask.len()]` if `pieces <= 1` or no channels are included; clamps quantile
/// indices when fewer than `pieces` channels are included so the call never panics.
#[must_use]
pub fn quantile_spline_boundaries(mask: &[bool], pieces: usize) -> Vec<usize> {
    if pieces <= 1 {
        return vec![0, mask.len()];
    }
    let valid: Vec<usize> = mask
        .iter()
        .enumerate()
        .filter_map(|(channel, &included)| included.then_some(channel))
        .collect();
    if valid.is_empty() {
        return vec![0, mask.len()];
    }
    let last_valid = valid.len() - 1;
    std::iter::once(0)
        .chain((1..pieces).map(|piece| {
            let index = (valid.len() as u128 * piece as u128).div_ceil(pieces as u128);
            valid[(index as usize).min(last_valid)]
        }))
        .chain(std::iter::once(mask.len()))
        .collect()
}

/// Compute uniform piecewise cubic spline boundaries over `0..=channels`.
#[must_use]
pub fn uniform_spline_boundaries(channels: usize, pieces: usize) -> Vec<usize> {
    if pieces == 0 {
        return vec![0, channels];
    }
    (0..=pieces)
        .map(|piece| ((channels as u128 * piece as u128) / pieces as u128) as usize)
        .collect()
}

/// Build the flat row-major (`channels x (knots.len() + 4)`) truncated-power cubic spline basis.
#[must_use]
pub fn truncated_power_basis_matrix(channels: usize, knots: &[f64], scale: f64) -> Vec<f64> {
    let terms = knots.len() + 4;
    let mut matrix = vec![0.0; channels * terms];
    for channel in 0..channels {
        let x = channel as f64 / scale;
        let row = &mut matrix[channel * terms..(channel + 1) * terms];
        row[0] = 1.0;
        row[1] = x;
        row[2] = x * x;
        row[3] = x * x * x;
        for (slot, &knot) in row[4..].iter_mut().zip(knots) {
            let d = (x - knot).max(0.0);
            *slot = d * d * d;
        }
    }
    matrix
}

/// Convert truncated-power spline coefficients into per-piece local channel polynomials
/// `[c0, c1, c2, c3]` per piece.
///
/// Returns an empty vector if `solution.len() < 4` or `scale` is non-finite or zero.
#[must_use]
pub fn spline_piece_coefficients(solution: &[f64], knots: &[f64], scale: f64) -> Vec<f64> {
    if solution.len() < 4 || !scale.is_finite() || scale == 0.0 {
        return Vec::new();
    }
    let mut terms = [solution[0], solution[1], solution[2], solution[3]];
    let mut coefficients = Vec::with_capacity((knots.len() + 1) * terms.len());
    let units = [1.0, scale, scale * scale, scale.powi(3)];
    coefficients.extend(
        terms
            .into_iter()
            .zip(units)
            .map(|(value, unit)| value / unit),
    );
    for (&knot, &delta) in knots.iter().zip(&solution[4..]) {
        terms[0] -= delta * knot.powi(3);
        terms[1] += 3.0 * delta * knot * knot;
        terms[2] -= 3.0 * delta * knot;
        terms[3] += delta;
        coefficients.extend(
            terms
                .into_iter()
                .zip(units)
                .map(|(value, unit)| value / unit),
        );
    }
    coefficients
}

/// Evaluate and subtract a piecewise cubic spline baseline from `spectrum` in-place.
///
/// # Errors
/// Returns an error if `boundaries` or `coefficients` have invalid lengths or ordering.
pub fn subtract_piecewise_cubic(
    spectrum: &mut [f32],
    coefficients: &[f64],
    boundaries: &[usize],
) -> Result<(), String> {
    if boundaries.first() != Some(&0)
        || boundaries.last() != Some(&spectrum.len())
        || boundaries.windows(2).any(|pair| pair[0] >= pair[1])
        || coefficients.len() != 4 * boundaries.len().saturating_sub(1)
    {
        return Err("Invalid boundaries or coefficients in cubic-spline baseline table.".into());
    }
    for (pair, terms) in boundaries.windows(2).zip(coefficients.as_chunks::<4>().0) {
        for (channel, sample) in spectrum[pair[0]..pair[1]].iter_mut().enumerate() {
            let x = (channel + pair[0]) as f64;
            let baseline = evaluate_monomial(x, terms);
            *sample -= baseline as f32;
        }
    }
    Ok(())
}

/// Wave-number selection for sinusoidal baseline fitting.
#[derive(Debug, Clone)]
pub enum WaveSelection {
    /// Explicit integer wave-number list.
    Explicit(Vec<usize>),
    /// Exact pre-validated wave indices.
    Exact(Vec<usize>),
    /// Closed `[first, last]` wave-number interval.
    Interval {
        /// Lower wave-number bound.
        first: usize,
        /// Upper wave-number bound.
        last: usize,
    },
    /// All waves from this lower bound through Nyquist.
    ThroughNyquist(usize),
}

impl WaveSelection {
    /// Construct an explicit wave list from signed integer arguments.
    ///
    /// # Errors
    /// Returns an error if any wave number is negative.
    pub fn explicit(numbers: impl IntoIterator<Item = i64>) -> Result<Self, String> {
        numbers
            .into_iter()
            .map(|number| usize::try_from(number).map_err(|_| INVALID_WAVE_SPEC.into()))
            .collect::<Result<Vec<_>, _>>()
            .map(Self::Explicit)
    }

    /// Parse CASA task-level wave-number strings (e.g., `"0,1,2"`, `"1~5"`, `"<=4"`, `">3"`).
    ///
    /// # Errors
    /// Returns an error when the expression cannot be parsed.
    pub fn from_task_text(text: &str) -> Result<Self, String> {
        let index = |value: &str| value.trim().parse::<usize>().map_err(|_| INVALID_WAVE_SPEC);
        if text.contains(',') {
            let indexes = text
                .split(',')
                .map(index)
                .collect::<Result<BTreeSet<_>, _>>()?;
            return Ok(Self::Explicit(indexes.into_iter().collect()));
        }
        if let Some(delimiter) = ['-', '~']
            .into_iter()
            .find(|&delimiter| text.contains(delimiter))
        {
            let bounds = text
                .split(delimiter)
                .map(index)
                .collect::<Result<Vec<_>, _>>()?;
            let [first, last, ..] = bounds.as_slice() else {
                return Err(INVALID_WAVE_SPEC.into());
            };
            let (first, last) = (*first, *last);
            return Ok(Self::Interval {
                first: first.min(last),
                last: first.max(last),
            });
        }
        if let Some(last) = text
            .strip_prefix("<=")
            .or_else(|| text.strip_prefix("=<"))
            .or_else(|| text.strip_suffix(">="))
            .or_else(|| text.strip_suffix("=>"))
        {
            return Ok(Self::Interval {
                first: 0,
                last: index(last)?,
            });
        }
        if let Some(last) = text.strip_prefix('<').or_else(|| text.strip_suffix('>')) {
            return Ok(Self::Interval {
                first: 0,
                last: index(last)?.checked_sub(1).ok_or(INVALID_WAVE_SPEC)?,
            });
        }
        if let Some(first) = text
            .strip_prefix(">=")
            .or_else(|| text.strip_prefix("=>"))
            .or_else(|| text.strip_suffix("<="))
            .or_else(|| text.strip_suffix("=<"))
        {
            return Ok(Self::ThroughNyquist(index(first)?));
        }
        if let Some(first) = text.strip_prefix('>').or_else(|| text.strip_suffix('<')) {
            return Ok(Self::ThroughNyquist(
                index(first)?.checked_add(1).ok_or(INVALID_WAVE_SPEC)?,
            ));
        }
        Ok(Self::Explicit(vec![index(text)?]))
    }

    /// Parse comma-delimited tool waves. Only the pair `first,-999` selects an interval through Nyquist.
    #[must_use]
    pub fn from_tool_text(text: &str) -> Self {
        let values: Vec<i32> = text
            .split(',')
            .filter(|term| !term.is_empty())
            .map(|token| parse_integer_prefix(token).unwrap_or_default() as i32)
            .collect();
        if let [first, -999] = values.as_slice() {
            return Self::ThroughNyquist(usize::try_from(*first).unwrap_or_default());
        }
        Self::Explicit(
            values
                .into_iter()
                .filter_map(|value| usize::try_from(value).ok())
                .collect(),
        )
    }

    /// Whether `wave` is contained in this selection.
    #[must_use]
    pub fn includes(&self, wave: usize) -> bool {
        match self {
            Self::Explicit(values) | Self::Exact(values) => values.contains(&wave),
            Self::Interval { first, last } => (*first..=*last).contains(&wave),
            Self::ThroughNyquist(first) => wave >= *first,
        }
    }

    /// Whether `wave` is rejected from FFT-discovered candidate wavenumbers.
    /// CASA compares candidates with the original `[first, -999]` list for
    /// a through-Nyquist rejection, so only `first` matches.
    #[must_use]
    pub fn rejects_fft(&self, wave: usize) -> bool {
        match self {
            Self::ThroughNyquist(first) => wave == *first,
            _ => self.includes(wave),
        }
    }
}

fn parse_integer_prefix(text: &str) -> Option<i64> {
    let text = text.trim_start();
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    let count = digits.bytes().take_while(u8::is_ascii_digit).count();
    let sign = text.len() - digits.len();
    text[..sign + count].parse().ok()
}

/// FFT peak detection threshold for automatic sinusoidal wave selection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FftThreshold {
    /// Signal-to-noise ratio threshold above mean FFT amplitude.
    Sigma(f32),
    /// Fixed count of highest-amplitude Fourier components.
    Top(usize),
}

impl FftThreshold {
    /// Validate a CASA `fftthresh` parameter string.
    ///
    /// # Errors
    /// Returns an error for malformed or nonpositive thresholds.
    pub fn validate(text: &str) -> Result<(), String> {
        const FORMAT: &str = "fftthresh has a wrong format.";
        const POSITIVE: &str = "threshold given to fftthresh must be positive.";
        let not_positive = if let Some(top) = text.strip_prefix("top") {
            top.trim().parse::<i64>().map_err(|_| FORMAT)? <= 0
        } else {
            let value = text
                .strip_suffix("sigma")
                .unwrap_or(text)
                .trim()
                .parse::<f64>()
                .map_err(|_| FORMAT)?;
            !value.is_finite() || value <= 0.0
        };
        if not_positive {
            Err(POSITIVE.into())
        } else {
            Ok(())
        }
    }

    /// Parse a CASA tool `fftthresh` string (such as `"3.0"`, `"3sigma"`, `"top5"`).
    ///
    /// # Errors
    /// Returns an error message when the threshold string cannot be parsed.
    pub fn from_tool(text: &str) -> Result<Self, &'static str> {
        const INVALID: &str = "fftthresh has a wrong value";
        if let Some(count) = text.strip_prefix("top") {
            return parse_integer_prefix(count)
                .and_then(|count| i32::try_from(count).ok())
                .map(|count| Self::Top(count.max(0) as usize))
                .ok_or(INVALID);
        }
        let sigma = if let Some(sigma) = text.strip_suffix("sigma") {
            sigma
        } else if text.is_empty()
            || !text
                .bytes()
                .take(text.len() - 1)
                .all(|byte| byte.is_ascii_digit() || byte == b'.')
        {
            return Err(INVALID);
        } else {
            text
        };
        let sigma = sigma.trim_start();
        let prefix = sigma
            .bytes()
            .take_while(|&byte| {
                byte.is_ascii_digit() || matches!(byte, b'+' | b'-' | b'.' | b'e' | b'E')
            })
            .count();
        sigma[..prefix]
            .parse::<f32>()
            .ok()
            .filter(|value| value.is_finite())
            .map(Self::Sigma)
            .ok_or(INVALID)
    }
}

/// Validate that a sinusoidal model with maximum wavenumber `wave` fits within `channels`.
///
/// # Errors
/// Returns an error if `2 * wave + 2 > channels`.
pub fn validate_sinusoid_context(wave: usize, channels: usize) -> Result<(), String> {
    if wave.saturating_mul(2).saturating_add(2) > channels {
        Err("sakura_CreateLSQFitContextSinusoidFloat() failed -- InvalidArgument".into())
    } else {
        Ok(())
    }
}

/// Resolve base sinusoidal wave numbers before optional FFT augmentation.
///
/// Returns `(waves, base_maximum, extended_through_nyquist)`.
///
/// # Errors
/// Returns an error if no valid wave numbers exist or exceed the channel Nyquist bound.
pub fn resolve_base_waves(
    include: &WaveSelection,
    exclude: &WaveSelection,
    channels: usize,
    has_fft: bool,
) -> Result<(Vec<usize>, usize, bool), String> {
    let maximum = (channels / 2).checked_sub(1).ok_or(NO_WAVES)?;
    let extended = matches!(exclude, WaveSelection::ThroughNyquist(_));
    let first_rejected = match exclude {
        WaveSelection::ThroughNyquist(first) => Some(*first),
        _ => None,
    };
    let waves: Vec<usize> = match (include, first_rejected) {
        (WaveSelection::Exact(waves), _) => waves.clone(),
        (WaveSelection::Explicit(values), _) => values
            .iter()
            .copied()
            .filter(|&wave| (extended || wave <= maximum) && !exclude.includes(wave))
            .collect(),
        (WaveSelection::Interval { first, last }, Some(rejected)) => {
            let last = (*last).min(rejected.checked_sub(1).ok_or(NO_WAVES)?);
            if last < *first {
                return Err(NO_WAVES.into());
            }
            validate_sinusoid_context(last, channels)?;
            (*first..=last).collect()
        }
        _ => (0..=maximum)
            .filter(|&wave| include.includes(wave) && !exclude.includes(wave))
            .collect(),
    };
    let base_maximum = *waves.last().ok_or(NO_WAVES)?;
    if !has_fft || extended {
        validate_sinusoid_context(base_maximum, channels)?;
    }
    Ok((waves, base_maximum, extended))
}

/// Merge FFT-detected peak wave numbers into the base wave list and validate ordering/context.
///
/// # Errors
/// Returns an error if the merged waves are invalid or exceed channel constraints.
pub fn merge_fft_waves(
    waves: &mut Vec<usize>,
    exclude: &WaveSelection,
    fft_waves: &[usize],
    channels: usize,
    base_maximum: usize,
    extended: bool,
) -> Result<(), String> {
    append_fft_waves(waves, exclude, fft_waves);
    validate_sinusoid_waves(waves, channels, base_maximum, extended)
}

/// Add FFT candidates absent from the original selection and sort the result.
///
/// Retain repeated FFT peaks. Single-dish fits need the full term count to
/// skip undersampled spectra before calling [`validate_sinusoid_waves`].
/// Use [`merge_fft_waves`] for immediate validation.
pub fn append_fft_waves(waves: &mut Vec<usize>, exclude: &WaveSelection, fft_waves: &[usize]) {
    let base_len = waves.len();
    for &wave in fft_waves {
        if !exclude.rejects_fft(wave) && !waves[..base_len].contains(&wave) {
            waves.push(wave);
        }
    }
    waves.sort_unstable();
}

/// Check the final wave order using the fit limits from [`resolve_base_waves`].
///
/// # Errors
/// Returns an error for empty, unordered, repeated or out-of-context waves.
pub fn validate_sinusoid_waves(
    waves: &[usize],
    channels: usize,
    base_maximum: usize,
    extended: bool,
) -> Result<(), String> {
    let largest = *waves.last().ok_or(NO_WAVES)?;
    if !extended {
        validate_sinusoid_context(largest, channels)?;
    }
    if (extended && largest > base_maximum) || !waves.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(INVALID_SINUSOID_FIT.into());
    }
    Ok(())
}

/// Fill each masked gap with the mean of its two neighbors before the FFT.
/// At an edge, repeat the nearest unmasked sample.
///
/// # Errors
/// Returns an error if `spectrum` and `included` lengths disagree or every channel is masked.
pub fn interpolate_masked_spectrum(
    spectrum: &[f32],
    included: &[bool],
) -> Result<Vec<f32>, String> {
    if spectrum.len() != included.len() {
        return Err("Spectrum and mask lengths disagree.".into());
    }
    let mut values = spectrum.to_vec();
    let mut previous = None;
    let mut from = 0;
    for (channel, &valid) in included.iter().enumerate() {
        if !valid {
            continue;
        }
        if from < channel {
            let value = previous.map_or(spectrum[channel], |before| {
                (before + spectrum[channel]) / 2.0
            });
            values[from..channel].fill(value);
        }
        previous = Some(spectrum[channel]);
        from = channel + 1;
    }
    let last = previous.ok_or("Bad data. all channels are masked.")?;
    values[from..].fill(last);
    Ok(values)
}

/// Select Fourier peak wave numbers from normalized FFT amplitude bins.
#[must_use]
pub fn select_fft_peaks_from_amplitudes(
    amplitudes: &[f32],
    maximum: usize,
    channels: usize,
    threshold: FftThreshold,
) -> Vec<usize> {
    if amplitudes.is_empty() {
        return Vec::new();
    }
    let max_wave = maximum.min(amplitudes.len() - 1);
    match threshold {
        FftThreshold::Sigma(sigma) => {
            let count = amplitudes.len() as f64;
            let mean = amplitudes.iter().map(|&a| f64::from(a)).sum::<f64>() / count;
            let variance = amplitudes
                .iter()
                .map(|&a| {
                    let delta = f64::from(a) - mean;
                    delta * delta
                })
                .sum::<f64>()
                / count;
            let cutoff = (mean + f64::from(sigma) * variance.max(0.0).sqrt()) as f32;
            amplitudes[..=max_wave]
                .iter()
                .enumerate()
                .filter_map(|(wave, &amp)| (cutoff <= amp).then_some(wave))
                .collect()
        }
        FftThreshold::Top(count) => {
            let mut indexes: Vec<usize> = (0..=max_wave)
                .filter(|&idx| amplitudes[idx] > 0.0)
                .collect();
            indexes.sort_by(|&l, &r| amplitudes[r].total_cmp(&amplitudes[l]));
            indexes.truncate(count);
            indexes.extend(std::iter::repeat_n(
                0,
                count
                    .saturating_sub(indexes.len())
                    .min(channels.saturating_add(1)),
            ));
            indexes
        }
    }
}

/// Count two terms per wave, subtracting one for a leading zero.
/// Repeated zeros from FFT padding still count toward the minimum number
/// of samples required before checking the final wave order.
#[must_use]
pub fn sinusoid_terms(waves: &[usize]) -> usize {
    2 * waves.len() - usize::from(waves.first() == Some(&0))
}

fn exact_sinusoid_columns(waves: &[usize]) -> usize {
    waves
        .iter()
        .map(|&wave| if wave == 0 { 1 } else { 2 })
        .sum()
}

/// Evaluate one sinusoidal basis row for `channel` in `0..channels`.
#[must_use]
pub fn sinusoid_basis_row(channel: usize, channels: usize, waves: &[usize]) -> Vec<f64> {
    let norm = TAU / channels.saturating_sub(1).max(1) as f64;
    let mut result = Vec::with_capacity(exact_sinusoid_columns(waves));
    for &wave in waves {
        if wave == 0 {
            result.push(1.0);
        } else {
            let (sine, cosine) = (channel as f64 * wave as f64 * norm).sin_cos();
            result.extend([sine, cosine]);
        }
    }
    result
}

/// Build the flat row-major sinusoidal basis matrix for `waves` over `channels`.
#[must_use]
pub fn sinusoid_basis_matrix(channels: usize, waves: &[usize]) -> Vec<f64> {
    let terms = exact_sinusoid_columns(waves);
    let mut matrix = vec![0.0; channels * terms];
    let norm = TAU / channels.saturating_sub(1).max(1) as f64;
    for channel in 0..channels {
        let row = &mut matrix[channel * terms..(channel + 1) * terms];
        let mut col = 0;
        for &wave in waves {
            if wave == 0 {
                row[col] = 1.0;
                col += 1;
            } else {
                let (sine, cosine) = (channel as f64 * wave as f64 * norm).sin_cos();
                row[col] = sine;
                row[col + 1] = cosine;
                col += 2;
            }
        }
    }
    matrix
}

/// Evaluate and subtract a fitted sinusoidal baseline from `spectrum` in-place.
///
/// # Errors
/// Returns an error if `waves` is empty or `coefficients.len()` disagrees with the basis columns for `waves`.
pub fn subtract_sinusoid(
    spectrum: &mut [f32],
    coefficients: &[f64],
    waves: &[usize],
) -> Result<(), String> {
    if waves.is_empty() || coefficients.len() != exact_sinusoid_columns(waves) {
        return Err("Invalid sinusoidal baseline coefficients.".into());
    }
    let channels = spectrum.len();
    let norm = TAU / channels.saturating_sub(1).max(1) as f64;
    for (channel, sample) in spectrum.iter_mut().enumerate() {
        let mut fitted = 0.0_f64;
        let mut col = 0;
        let angle_base = channel as f64 * norm;
        for &wave in waves {
            if wave == 0 {
                fitted += coefficients[col];
                col += 1;
            } else {
                let (sine, cosine) = (angle_base * wave as f64).sin_cos();
                fitted += sine * coefficients[col] + cosine * coefficients[col + 1];
                col += 2;
            }
        }
        *sample -= fitted as f32;
    }
    Ok(())
}

/// Streaming Givens-QR Chebyshev least-squares fitter over `[lower, upper]`.
#[derive(Debug, Clone)]
pub struct ChebyshevQr {
    size: usize,
    lower: usize,
    upper: usize,
    matrix: Vec<f64>,
    rhs: Vec<f64>,
    row: Vec<f64>,
}

impl ChebyshevQr {
    /// Allocate a Givens-QR workspace for `size` Chebyshev terms on `[lower, upper]`.
    #[must_use]
    pub fn new(size: usize, lower: usize, upper: usize) -> Option<Self> {
        if size == 0 {
            return None;
        }
        let count = size.checked_mul(size)?;
        Some(Self {
            size,
            lower,
            upper,
            matrix: vec![0.0; count],
            rhs: vec![0.0; size],
            row: vec![0.0; size],
        })
    }

    /// Incorporate one `(channel, observed_value)` sample into the upper-triangular QR factor.
    pub fn add(&mut self, channel: usize, mut value: f64) {
        let x = chebyshev_conditioned_x(channel, self.lower, self.upper);
        let mut previous = 1.0;
        let mut current = x;
        for element in &mut self.row {
            *element = previous;
            (previous, current) = (current, 2.0 * x * current - previous);
        }
        for index in 0..self.size {
            let pivot = index * self.size + index;
            let norm = self.matrix[pivot].hypot(self.row[index]);
            if norm == 0.0 {
                continue;
            }
            let cosine = self.matrix[pivot] / norm;
            let sine = self.row[index] / norm;
            self.matrix[pivot] = norm;
            for (a, b) in self.matrix[pivot + 1..(index + 1) * self.size]
                .iter_mut()
                .zip(&mut self.row[index + 1..])
            {
                (*a, *b) = (cosine * *a + sine * *b, -sine * *a + cosine * *b);
            }
            let rhs = &mut self.rhs[index];
            (*rhs, value) = (cosine * *rhs + sine * value, -sine * *rhs + cosine * value);
        }
    }

    /// Back-substitute to obtain Chebyshev coefficients over `[lower, upper]`.
    ///
    /// Returns `None` if the upper-triangular factor is singular or numerically
    /// rank-deficient relative to its largest diagonal entry.
    #[must_use]
    pub fn solve(mut self) -> Option<Vec<f64>> {
        let max_diag = (0..self.size)
            .map(|i| self.matrix[i * self.size + i].abs())
            .fold(0.0_f64, f64::max);
        if !max_diag.is_finite() || max_diag == 0.0 {
            return None;
        }
        let rank_tol = max_diag * (self.size as f64) * 64.0 * f64::EPSILON;
        for row in (0..self.size).rev() {
            let pivot = row * self.size + row;
            let diagonal = self.matrix[pivot];
            if !diagonal.is_finite() || diagonal.abs() <= rank_tol {
                return None;
            }
            let tail: f64 = self.rhs[row + 1..]
                .iter()
                .zip(&self.matrix[pivot + 1..(row + 1) * self.size])
                .map(|(&coefficient, &matrix)| coefficient * matrix)
                .sum();
            self.rhs[row] = (self.rhs[row] - tail) / diagonal;
            if !self.rhs[row].is_finite() {
                return None;
            }
        }
        Some(self.rhs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ranges_and_tool_sentinels_reject_different_fft_candidates() {
        let include = WaveSelection::from_task_text("6~1").unwrap();
        let exclude = WaveSelection::from_tool_text("  +4tail,-999");
        let (mut waves, maximum, extended) =
            resolve_base_waves(&include, &exclude, 16, true).unwrap();
        assert_eq!(waves, [1, 2, 3]);
        // During FFT merging CASA checks candidates against the literal
        // [4, -999] list. Wave 5 therefore exceeds the original fit context.
        let error =
            merge_fft_waves(&mut waves, &exclude, &[2, 4, 5], 16, maximum, extended).unwrap_err();
        assert_eq!(waves, [1, 2, 3, 5]);
        assert_eq!(
            error,
            "sakura_LSQFitSinusoidFloat() failed -- InvalidArgument"
        );
    }

    #[test]
    fn fft_gap_fill_and_padded_top_peaks_follow_tool_rules() {
        let filled = interpolate_masked_spectrum(
            &[0., 2., 9., 9., 8., 0.],
            &[false, true, false, false, true, false],
        )
        .unwrap();
        assert_eq!(filled, [2., 2., 5., 5., 8., 8.]);

        assert!(FftThreshold::validate("top4x").is_err());
        let threshold = FftThreshold::from_tool("top4x").unwrap();
        let peaks = select_fft_peaks_from_amplitudes(&[0., 3., 0., 4., 8.], 3, 8, threshold);
        assert_eq!(peaks, [3, 1, 0, 0]);
    }

    #[test]
    fn fft_sigma_handles_constant_spectrum_and_guards_top_and_validation() {
        let peaks =
            select_fft_peaks_from_amplitudes(&[0.1_f32; 7], 6, 14, FftThreshold::Sigma(0.0));
        assert_eq!(peaks, [0, 1, 2, 3, 4, 5, 6]);

        let clamped_top =
            select_fft_peaks_from_amplitudes(&[1.0_f32, 2.0], 5, 4, FftThreshold::Top(1));
        assert_eq!(clamped_top, [1]);
        assert!(select_fft_peaks_from_amplitudes(&[], 5, 4, FftThreshold::Top(1)).is_empty());

        assert!(FftThreshold::validate("NaN").is_err());
        assert!(FftThreshold::validate("inf").is_err());
        assert!(FftThreshold::validate("nansigma").is_err());
        assert!(interpolate_masked_spectrum(&[1.0, 2.0], &[true, true, true]).is_err());
    }

    #[test]
    fn chebyshev_qr_rejects_zero_size_and_rank_deficient_duplicate_channels() {
        assert!(ChebyshevQr::new(0, 0, 2).is_none());

        let mut qr = ChebyshevQr::new(3, 0, 2).unwrap();
        qr.add(0, 1.0);
        qr.add(2, 2.0);
        qr.add(2, 3.0);
        assert!(qr.solve().is_none());

        let mut qr4 = ChebyshevQr::new(4, 0, 2).unwrap();
        qr4.add(0, 1.0);
        qr4.add(1, 2.0);
        qr4.add(2, 3.0);
        qr4.add(2, 4.0);
        assert!(qr4.solve().is_none());

        let mut ok = ChebyshevQr::new(3, 0, 4).unwrap();
        for ch in 0..=4 {
            let x = chebyshev_conditioned_x(ch, 0, 4);
            ok.add(ch, 1.5 - 2.0 * x + 0.5 * (2.0 * x * x - 1.0));
        }
        let coeffs = ok.solve().unwrap();
        assert!((coeffs[0] - 1.5).abs() < 1e-12);
        assert!((coeffs[1] + 2.0).abs() < 1e-12);
        assert!((coeffs[2] - 0.5).abs() < 1e-12);
    }

    #[test]
    fn quantile_boundaries_and_sinusoid_helpers_handle_edge_cases_safely() {
        assert_eq!(quantile_spline_boundaries(&[true, false], 2), [0, 0, 2]);
        assert_eq!(quantile_spline_boundaries(&[false; 4], 3), [0, 4]);
        assert!(spline_piece_coefficients(&[1.0, 2.0], &[], 1.0).is_empty());
        assert!(spline_piece_coefficients(&[1.0; 4], &[], 0.0).is_empty());

        let unsorted = [1usize, 0];
        let row = sinusoid_basis_row(0, 8, &unsorted);
        let mat = sinusoid_basis_matrix(8, &unsorted);
        assert_eq!(row.len(), 3);
        assert_eq!(mat.len(), 8 * 3);
        let mut spec = vec![5.0_f32; 8];
        subtract_sinusoid(&mut spec, &[0.0, 0.0, 2.0], &unsorted).unwrap();
        assert!(spec.iter().all(|&v| (v - 3.0).abs() < 1e-6));
    }
}
