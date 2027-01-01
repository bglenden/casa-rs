// SPDX-License-Identifier: LGPL-3.0-or-later
//! Robust sample statistics: CASA's statistics-framework algorithms.
//!
//! C++ casacore implements `imstat`'s `hinges-fences`, `chauvenet`,
//! `fit-half` and `biweight` algorithms in
//! `casacore/scimath/StatsFramework`. This module follows those sources on
//! a materialized sample of `(value, linear position)` pairs: every
//! algorithm selects its own effective sample from the caller's, and the
//! statistics reported are the classical ones over that sample.
//!
//! The quantile rule is the framework's: the quantile at fraction `q` of
//! `n` sorted values is the value at index `ceil(q * n) - 1`, without
//! interpolation; the median and the median absolute deviation average
//! the two middle values of even samples. The biweight's initial scale
//! is casacore's `C::probit_3_4` constant, `1.482602218505602` — despite
//! its name, the reciprocal of the probit at 3/4, the factor that makes
//! the median absolute deviation estimate a Gaussian sigma.

use casa_core::cancellation::Cancellation;

use crate::statistics::progress::{BATCH_SIZE, StatisticsInterrupted, batches, check};
use crate::statistics::{
    OrderStatsSummary, RunningStats, Statistic, framework_order_summary, quartiles_and_median,
    selection_median,
};

/// The MAD-to-sigma factor casacore names `C::probit_3_4`.
const PROBIT_3_4: f64 = 1.482602218505602;

/// The biweight tuning constant CASA's statistics surface uses.
const BIWEIGHT_C: f64 = 6.0;

/// Which of CASA's statistics algorithms a computation ran.
///
/// It fixes the keys the CASA record carries: the biweight reports only
/// its location and scale, and `fit-half` reports only the real
/// extremum's position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StatisticsAlgorithmKind {
    /// The classical moments and order statistics.
    Classic,
    /// Classical statistics over the hinges-and-fences range.
    HingesFences,
    /// Classical statistics over Chauvenet's converged range.
    Chauvenet,
    /// Classical statistics over the reflected half sample.
    FitToHalf,
    /// The biweight location and scale.
    Biweight,
}

/// One of CASA's statistics algorithms, with its parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StatisticsAlgorithm {
    /// The classical moments and order statistics.
    Classic,
    /// Data outside `[q1 - fence * d, q3 + fence * d]`, for the first
    /// and third quartiles of the full sample and their difference `d`,
    /// is excluded. A negative fence keeps every value, exactly as
    /// `classic`. A `NaN` fence returns
    /// [`RobustStatsError::InvalidHingesFence`].
    HingesFences {
        /// The fence multiplier; negative keeps the whole sample, `NaN` is rejected.
        fence: f64,
    },
    /// Data is excluded iteratively beyond `zscore` standard deviations
    /// of the current mean, or, when `zscore` is negative, beyond
    /// Chauvenet criterion for the current sample size. `maxiter`
    /// bounds the iterations; negative means until the excluded set
    /// stops changing.
    Chauvenet {
        /// The fixed z-score, or a negative value for Chauvenet's
        /// criterion.
        zscore: f64,
        /// The iteration bound; negative means until convergence.
        maxiter: i64,
    },
    /// Only values at or below (or at or above) a center are kept, and
    /// each is mirrored about the center so the doubled sample is
    /// symmetric. The center is the full sample's mean or median, or
    /// zero.
    FitToHalf {
        /// Which full-sample statistic the center is.
        center: FitHalfCenter,
        /// Whether the kept half is at or above the center, rather
        /// than at or below it.
        upper: bool,
    },
    /// The biweight location and scale, iterating at most `niter`
    /// times; a negative count takes the single fast pass.
    Biweight {
        /// The iteration bound; negative takes the fast pass.
        niter: i64,
    },
}

impl StatisticsAlgorithm {
    /// The kind of record this algorithm produces.
    pub fn kind(&self) -> StatisticsAlgorithmKind {
        match self {
            Self::Classic => StatisticsAlgorithmKind::Classic,
            Self::HingesFences { .. } => StatisticsAlgorithmKind::HingesFences,
            Self::Chauvenet { .. } => StatisticsAlgorithmKind::Chauvenet,
            Self::FitToHalf { .. } => StatisticsAlgorithmKind::FitToHalf,
            Self::Biweight { .. } => StatisticsAlgorithmKind::Biweight,
        }
    }
}

/// The center a `fit-half` computation reflects about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FitHalfCenter {
    /// The full sample's mean.
    Mean,
    /// The full sample's median.
    Median,
    /// Zero.
    Zero,
}

/// A sample value with its linear position in the caller's indexing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SamplePoint {
    /// The selected value.
    pub value: f64,
    /// The value's linear position in the caller's index space.
    pub position: u64,
}

/// The statistics an algorithm's effective sample reports.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RobustSampleStats {
    /// Number of points in the effective sample.
    pub npts: f64,
    /// Effective-sample minimum.
    pub min: f64,
    /// Effective-sample maximum.
    pub max: f64,
    /// Effective-sample sum.
    pub sum: f64,
    /// Effective-sample sum of squares.
    pub sumsq: f64,
    /// Effective-sample mean.
    pub mean: f64,
    /// Effective-sample root-mean-square.
    pub rms: f64,
    /// Effective-sample Bessel-corrected standard deviation.
    pub sigma: f64,
    /// Effective-sample median.
    pub median: f64,
    /// Effective-sample median absolute deviation.
    pub medabsdevmed: f64,
    /// Effective-sample first quartile.
    pub q1: f64,
    /// Effective-sample third quartile.
    pub q3: f64,
    /// `q3 - q1`.
    pub quartile: f64,
    /// The effective-sample minimum's position, when it is a real
    /// point of the caller's sample.
    pub minpos: Option<u64>,
    /// The effective-sample maximum's position, when it is a real point
    /// of the caller's sample.
    pub maxpos: Option<u64>,
    /// CASA's reported Chauvenet iteration count, capped by `maxiter`.
    pub chauvenet_iterations: Option<usize>,
}

/// The outcome of one robust computation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RobustStats {
    /// The full classical statistics of an algorithm's effective
    /// sample, as `hinges-fences`, `chauvenet` and `fit-half` report.
    Sample(RobustSampleStats),
    /// The biweight's location and scale.
    Biweight {
        /// Biweight location estimate in the sample units.
        location: f64,
        /// Biweight scale estimate in the sample units.
        scale: f64,
    },
}

/// Why a robust computation cannot proceed, with CASA's wording.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum RobustStatsError {
    /// The caller requested cancellation of the algorithm.
    #[error("statistics interrupted")]
    Interrupted,

    /// The biweight needs at least two points.
    #[error(
        "npts is {npts}. There must be at least two points to compute the biweight location and scale"
    )]
    BiweightNeedsTwoPoints {
        /// The number of points the sample held.
        npts: u64,
    },
    /// `fit-half`'s center excluded every point.
    #[error("No data included using current configuration, cannot compute min and max")]
    FitHalfEmpty,
    /// The `hinges-fences` multiplier must not be `NaN`.
    #[error("hinges-fences fence must not be NaN")]
    InvalidHingesFence,
}

impl From<StatisticsInterrupted> for RobustStatsError {
    fn from(_: StatisticsInterrupted) -> Self {
        Self::Interrupted
    }
}

/// Parse CASA's `algorithm` argument: minimum match, in any case, of
/// `biweight`, `chauvenet`, `classic`, `fit-half` and `hinges-fences`.
///
/// An empty, ambiguous or unknown token fails with CASA's wording, as
/// `c` does against `classic` and `chauvenet`.
pub fn parse_algorithm(token: &str) -> Result<StatisticsAlgorithmKind, String> {
    const NAMES: [(&str, StatisticsAlgorithmKind); 5] = [
        ("biweight", StatisticsAlgorithmKind::Biweight),
        ("chauvenet", StatisticsAlgorithmKind::Chauvenet),
        ("classic", StatisticsAlgorithmKind::Classic),
        ("fit-half", StatisticsAlgorithmKind::FitToHalf),
        ("hinges-fences", StatisticsAlgorithmKind::HingesFences),
    ];
    let lowered = token.to_ascii_lowercase();
    let mut matched = None;
    for &(name, kind) in &NAMES {
        if name.starts_with(&lowered) {
            if matched.is_some() {
                return Err(format!("Unsupported algorithm {lowered}"));
            }
            matched = Some(kind);
        }
    }
    matched.ok_or_else(|| format!("Unsupported algorithm {lowered}"))
}

/// Parse CASA's `center` argument for `fit-half`: minimum match, in any
/// case, of `mean`, `median` and `zero`.
///
/// A minimum match must be at least three characters long for the mean
/// and median, as CASA's parser requires; `zero` matches from its first
/// letter.
pub fn parse_center(token: &str) -> Result<FitHalfCenter, String> {
    const NAMES: [(&str, FitHalfCenter, usize); 3] = [
        ("mean", FitHalfCenter::Mean, 3),
        ("median", FitHalfCenter::Median, 3),
        ("zero", FitHalfCenter::Zero, 1),
    ];
    let lowered = token.to_ascii_lowercase();
    let mut matched = None;
    for &(name, center, minimum) in &NAMES {
        if lowered.len() >= minimum && name.starts_with(&lowered) {
            if matched.is_some() {
                return Err(format!("Unsupported center value {lowered}"));
            }
            matched = Some(center);
        }
    }
    matched.ok_or_else(|| format!("Unsupported center value {lowered}"))
}

/// Parse CASA's `clmethod` argument: minimum match, in any case, of
/// `auto`, `tiled` and `framework`.
///
/// The choice is an execution strategy and the statistics it produces
/// are the same, so the parsed value is accepted and not otherwise used.
pub fn parse_clmethod(token: &str) -> Result<(), String> {
    const NAMES: [&str; 3] = ["auto", "tiled", "framework"];
    let lowered = token.to_ascii_lowercase();
    if !lowered.is_empty() && NAMES.iter().any(|name| name.starts_with(&lowered)) {
        Ok(())
    } else {
        Err(format!("Unsupported classical method {lowered}"))
    }
}

/// Compute one robust algorithm over the sample.
///
/// # Errors
///
/// The biweight with fewer than two points, a `fit-half` whose center
/// excludes every point, or a `hinges-fences` call with a `NaN` fence.
pub fn compute_robust_stats(
    sample: &[SamplePoint],
    algorithm: &StatisticsAlgorithm,
) -> Result<RobustStats, RobustStatsError> {
    compute_robust_stats_with_cancellation(sample, algorithm, None)
}

/// Compute sample statistics with cooperative checks between batches of
/// samples and before order-statistic selection. The sample and arithmetic
/// order are preserved. Cancellation returns [`RobustStatsError::Interrupted`];
/// a `NaN` `hinges-fences` multiplier returns
/// [`RobustStatsError::InvalidHingesFence`] after checking cancellation.
pub fn compute_robust_stats_with_cancellation(
    sample: &[SamplePoint],
    algorithm: &StatisticsAlgorithm,
    cancellation: Option<&Cancellation>,
) -> Result<RobustStats, RobustStatsError> {
    check(cancellation)?;
    match algorithm {
        StatisticsAlgorithm::Classic => {
            Ok(RobustStats::Sample(classical_stats(sample, cancellation)?))
        }
        StatisticsAlgorithm::HingesFences { fence } => {
            if fence.is_nan() {
                return Err(RobustStatsError::InvalidHingesFence);
            }
            if *fence < 0.0 {
                return Ok(RobustStats::Sample(classical_stats(sample, cancellation)?));
            }
            let [q1, _, q3] =
                quartiles_and_median(&mut sample_values(sample, cancellation)?, cancellation)?;
            let span = q3 - q1;
            let (low, high) = (q1 - fence * span, q3 + fence * span);
            let mut kept = Vec::new();
            extend_range(&mut kept, sample, low, high, cancellation)?;
            Ok(RobustStats::Sample(classical_stats(&kept, cancellation)?))
        }
        StatisticsAlgorithm::Chauvenet { zscore, maxiter } => {
            let max_iterations = if *maxiter < 0 {
                1000
            } else {
                usize::try_from(*maxiter).unwrap_or(usize::MAX)
            };
            let mut current = sample;
            let mut kept = Vec::with_capacity(sample.len());
            let mut iterations = 0usize;
            for _ in 0..=max_iterations {
                check(cancellation)?;
                // Only the final sample needs positions and order statistics.
                let mut moments = RunningStats::default();
                for batch in batches(current, cancellation) {
                    for point in batch? {
                        moments.push(point.value);
                    }
                }
                let npts = current.len();
                let z = if *zscore >= 0.0 {
                    *zscore
                } else {
                    max_zscore(npts as u64)
                };
                // Casacore replaces the range on the original data at each
                // iteration. An empty previous range has mean and sigma zero.
                let center = moments.statistic(Statistic::Mean).unwrap_or(0.0);
                let width = z * moments.statistic(Statistic::Sigma).unwrap_or(0.0);
                let (low, high) = (center - width, center + width);
                kept.clear();
                extend_range(&mut kept, sample, low, high, cancellation)?;
                if kept.len() == npts {
                    break;
                }
                iterations += 1;
                current = &kept;
            }
            let mut stats = classical_stats(&kept, cancellation)?;
            stats.chauvenet_iterations = Some(iterations.min(max_iterations));
            Ok(RobustStats::Sample(stats))
        }
        StatisticsAlgorithm::FitToHalf { center, upper } => {
            let center_value = match center {
                FitHalfCenter::Mean => sample_mean(sample, cancellation)?,
                FitHalfCenter::Median => sample_median(sample, cancellation)?,
                FitHalfCenter::Zero => 0.0,
            };
            let mut reals: Vec<&SamplePoint> = Vec::new();
            for batch in batches(sample, cancellation) {
                reals.extend(batch?.iter().filter(|point| {
                    if *upper {
                        point.value >= center_value
                    } else {
                        point.value <= center_value
                    }
                }));
            }
            if reals.is_empty() {
                return Err(RobustStatsError::FitHalfEmpty);
            }
            // The effective sample is the kept values joined with their
            // reflections about the center; only the real extremum has a
            // position, and the median is the center itself.
            let mut values: Vec<f64> = Vec::with_capacity(2 * reals.len());
            for batch in batches(&reals, cancellation) {
                for point in batch? {
                    values.push(point.value);
                    values.push(reflect_about(center_value, point.value));
                }
            }
            let mut stats = classical_stats_of_values(&mut values, cancellation)?;
            stats.median = center_value;
            let extremum = real_extremum(&reals, *upper, cancellation)?;
            if *upper {
                stats.max = extremum.value;
                stats.maxpos = Some(extremum.position);
                stats.min = reflect_about(center_value, extremum.value);
            } else {
                stats.min = extremum.value;
                stats.minpos = Some(extremum.position);
                stats.max = reflect_about(center_value, extremum.value);
            }
            Ok(RobustStats::Sample(stats))
        }
        StatisticsAlgorithm::Biweight { niter } => {
            let values = sample_values(sample, cancellation)?;
            let (location, scale) =
                biweight_location_scale(&values, BIWEIGHT_C, *niter, cancellation)?;
            Ok(RobustStats::Biweight { location, scale })
        }
    }
}

fn reflect_about(center: f64, value: f64) -> f64 {
    center + (center - value)
}

fn real_extremum(
    reals: &[&SamplePoint],
    upper: bool,
    cancellation: Option<&Cancellation>,
) -> Result<SamplePoint, StatisticsInterrupted> {
    let mut best = *reals[0];
    for batch in batches(reals, cancellation) {
        for &point in batch? {
            let order = point.value.total_cmp(&best.value);
            let better = if upper { order.is_gt() } else { order.is_lt() };
            if better || (order.is_eq() && point.position < best.position) {
                best = *point;
            }
        }
    }
    Ok(best)
}

fn extend_range(
    kept: &mut Vec<SamplePoint>,
    sample: &[SamplePoint],
    low: f64,
    high: f64,
    cancellation: Option<&Cancellation>,
) -> Result<(), StatisticsInterrupted> {
    for batch in batches(sample, cancellation) {
        kept.extend(
            batch?
                .iter()
                .copied()
                .filter(|point| low <= point.value && point.value <= high),
        );
    }
    Ok(())
}

fn sample_values(
    sample: &[SamplePoint],
    cancellation: Option<&Cancellation>,
) -> Result<Vec<f64>, StatisticsInterrupted> {
    let mut values = Vec::with_capacity(sample.len());
    for batch in batches(sample, cancellation) {
        values.extend(batch?.iter().map(|point| point.value));
    }
    Ok(values)
}

/// The classical statistics of a sample: the framework's moments and
/// order statistics, with the extremum positions of the first non-`NaN`
/// extremum in sample order.
fn classical_stats(
    sample: &[SamplePoint],
    cancellation: Option<&Cancellation>,
) -> Result<RobustSampleStats, StatisticsInterrupted> {
    let mut values = sample_values(sample, cancellation)?;
    let mut stats = classical_stats_of_values(&mut values, cancellation)?;
    let mut minpos = None;
    let mut maxpos = None;
    for batch in batches(sample, cancellation) {
        for point in batch? {
            if point.value.is_nan() {
                continue;
            }
            if minpos.is_none() || point.value < stats.min {
                stats.min = point.value;
                minpos = Some(point.position);
            }
            if maxpos.is_none() || point.value > stats.max {
                stats.max = point.value;
                maxpos = Some(point.position);
            }
        }
    }
    stats.minpos = minpos;
    stats.maxpos = maxpos;
    Ok(stats)
}

/// Compute moments in sample order, then reuse the values for order statistics.
fn classical_stats_of_values(
    values: &mut [f64],
    cancellation: Option<&Cancellation>,
) -> Result<RobustSampleStats, StatisticsInterrupted> {
    let npts = values.len();
    let mut moments = RunningStats::default();
    for batch in batches(values, cancellation) {
        for &value in batch? {
            moments.push(value);
        }
    }
    let [min, max, sum, sumsq, mean, rms, sigma] = if npts == 0 {
        [f64::NAN, f64::NAN, 0.0, 0.0, f64::NAN, f64::NAN, 0.0]
    } else {
        [
            Statistic::Min,
            Statistic::Max,
            Statistic::Sum,
            Statistic::SumSq,
            Statistic::Mean,
            Statistic::Rms,
            Statistic::Sigma,
        ]
        .map(|statistic| moments.finish(statistic))
    };
    check(cancellation)?;
    let OrderStatsSummary {
        median,
        q1,
        q3,
        quartile,
        mad: medabsdevmed,
    } = framework_order_summary(values, cancellation)?;
    Ok(RobustSampleStats {
        npts: npts as f64,
        min,
        max,
        sum,
        sumsq,
        mean,
        rms,
        sigma,
        median,
        medabsdevmed,
        q1,
        q3,
        quartile,
        minpos: None,
        maxpos: None,
        chauvenet_iterations: None,
    })
}

fn sample_median(
    sample: &[SamplePoint],
    cancellation: Option<&Cancellation>,
) -> Result<f64, StatisticsInterrupted> {
    selection_median(&mut sample_values(sample, cancellation)?, cancellation)
}

fn sample_mean(
    sample: &[SamplePoint],
    cancellation: Option<&Cancellation>,
) -> Result<f64, StatisticsInterrupted> {
    if sample.is_empty() {
        return Ok(f64::NAN);
    }
    let mut sum = -0.0; // Keep f64::sum's identity for signed zero.
    for batch in batches(sample, cancellation) {
        for point in batch? {
            sum += point.value;
        }
    }
    let mean = sum / sample.len() as f64;
    if mean.is_finite() {
        return Ok(mean);
    }
    // Fall back to shifted running mean when the raw sum overflows on huge
    // finite values (e.g. near f64::MAX).
    let mut moments = RunningStats::default();
    for batch in batches(sample, cancellation) {
        for point in batch? {
            moments.push(point.value);
        }
    }
    Ok(moments.finish(Statistic::Mean))
}

/// The biweight location and scale, as casacore's
/// `BiweightStatistics` computes them.
///
/// The location starts at the sample median and the scale at
/// `probit_3_4 * MAD`. With a non-negative iteration count the scale is
/// refined once from the initial weights, and then location-and-scale
/// pairs iterate until the scale's relative change falls below
/// `0.03 / sqrt(2 * (npts - 1))` or the count runs out. With a negative
/// count both are taken in one pass over the initial weights. Only
/// values strictly inside `c * scale` of the location contribute.
fn biweight_location_scale(
    values: &[f64],
    c: f64,
    max_niter: i64,
    cancellation: Option<&Cancellation>,
) -> Result<(f64, f64), RobustStatsError> {
    let npts = values.len() as u64;
    if npts <= 1 {
        return Err(RobustStatsError::BiweightNeedsTwoPoints { npts });
    }
    let mut workspace = Vec::with_capacity(values.len());
    for batch in batches(values, cancellation) {
        workspace.extend_from_slice(batch?);
    }
    let mut location = selection_median(&mut workspace, cancellation)?;
    for (deviations, batch) in workspace
        .chunks_mut(BATCH_SIZE)
        .zip(batches(values, cancellation))
    {
        for (deviation, value) in deviations.iter_mut().zip(batch?) {
            *deviation = (value - location).abs();
        }
    }
    let mut scale = PROBIT_3_4 * selection_median(&mut workspace, cancellation)?;
    drop(workspace);

    let mut spread = c * scale;
    let (mut low, mut high) = (location - spread, location + spread);
    let location_sums =
        |location: f64, scale: f64, low: f64, high: f64| -> Result<f64, StatisticsInterrupted> {
            let (mut sxw2, mut sw2) = (0.0, 0.0);
            for batch in batches(values, cancellation) {
                for &value in batch? {
                    if low < value && value < high {
                        let u = (value - location) / (c * scale);
                        let w = 1.0 - u * u;
                        sxw2 += value * w * w;
                        sw2 += w * w;
                    }
                }
            }
            Ok(sxw2 / sw2)
        };
    let scale_sums =
        |location: f64, scale: f64, low: f64, high: f64| -> Result<f64, StatisticsInterrupted> {
            let (mut sx_m2w4, mut ww_4u2) = (0.0, 0.0);
            for batch in batches(values, cancellation) {
                for &value in batch? {
                    if low < value && value < high {
                        let u = (value - location) / (c * scale);
                        let w = 1.0 - u * u;
                        sx_m2w4 += (value - location) * (value - location) * w * w * w * w;
                        ww_4u2 += w * (5.0 * w - 4.0);
                    }
                }
            }
            let p = ww_4u2.abs();
            Ok((npts as f64 * sx_m2w4 / (p * (p - 1.0).max(1.0))).sqrt())
        };

    if max_niter >= 0 {
        // Casacore's BiweightStatistics refines `scale` once before iteration 1
        // without refreshing `spread` until the end of iteration 1.
        scale = scale_sums(location, scale, low, high)?;
        let epsilon = 0.03 / std::f64::consts::SQRT_2 / (npts as f64 - 1.0).sqrt();
        for iteration in 1..=max_niter {
            let previous = scale;
            location = location_sums(location, scale, low, high)?;
            low = location - spread;
            high = location + spread;
            scale = scale_sums(location, scale, low, high)?;
            if (location.is_nan() && scale.is_nan())
                || (1.0 - scale / previous).abs() < epsilon
                || iteration == max_niter
            {
                break;
            }
            spread = c * scale;
            low = location - spread;
            high = location + spread;
        }
    } else {
        let initial_location = location;
        location = location_sums(initial_location, scale, low, high)?;
        scale = scale_sums(initial_location, scale, low, high)?;
    }
    Ok((location, scale))
}

/// The maximum z-score Chauvenet's criterion allows for a sample of
/// `npts` points, as casacore's `ZScoreCalculator` computes it: the
/// tabulated breakpoints, then a bisection on
/// `0.5 / erfc(z / sqrt(2))`.
pub fn max_zscore(npts: u64) -> f64 {
    const TABLE: [(u64, f64); 14] = [
        (0, 0.5),
        (1, 1.0),
        (3, 1.5),
        (10, 2.0),
        (40, 2.5),
        (185, 3.0),
        (1074, 3.5),
        (7893, 4.0),
        (73579, 4.5),
        (872138, 5.0),
        (13165126, 5.5),
        (253398672, 6.0),
        (6225098696, 6.5),
        (195341107722, 7.0),
    ];
    if let Some((_, z)) = TABLE.iter().find(|(n, _)| *n == npts) {
        return *z;
    }
    let (mut low_z, mut high_z);
    if npts > TABLE[TABLE.len() - 1].0 {
        low_z = TABLE[TABLE.len() - 1].1;
        high_z = low_z + 0.5;
        while zscore_to_npts(high_z) < npts {
            low_z = high_z;
            high_z += 0.5;
        }
    } else {
        let pair = TABLE
            .windows(2)
            .find(|pair| pair[0].0 < npts && npts < pair[1].0)
            .expect("the table starts at zero");
        low_z = pair[0].1;
        high_z = pair[1].1;
    }
    let mut z = (low_z + high_z) / 2.0;
    loop {
        let npts_min = zscore_to_npts(z);
        if npts_min == npts || (high_z - low_z).abs() <= 1.0e-13 * high_z.abs().max(1.0) {
            return z;
        }
        if npts_min > npts {
            high_z = z;
        } else {
            low_z = z;
        }
        z = (low_z + high_z) / 2.0;
    }
}

/// The number of points whose maximum expected z-score is `z`:
/// casacore's `zscoreToNpts`, `0.5 / erfc(z / sqrt(2))`.
fn zscore_to_npts(z: f64) -> u64 {
    (0.5 / erfc(z / std::f64::consts::SQRT_2)) as u64
}

/// The complementary error function.
///
/// `erfc(x) = Q(1/2, x * x)`, the regularized upper incomplete gamma
/// function, evaluated with its alternating series for small arguments
/// and the modified Lentz continued fraction for large ones, to
/// double-precision accuracy.
fn erfc(x: f64) -> f64 {
    if x.is_nan() {
        return f64::NAN;
    }
    if x < 0.0 {
        return 2.0 - erfc(-x);
    }
    if x == 0.0 {
        return 1.0;
    }
    if x >= 27.5 {
        return 0.0;
    }
    if x < 1.3 {
        // The alternating Maclaurin series of erf.
        let x_squared = x * x;
        let mut term = x;
        let mut sum = x;
        for n in 1..100 {
            term *= -x_squared * (2 * n - 1) as f64 / (n * (2 * n + 1)) as f64;
            sum += term;
            if term.abs() < 1.0e-18 * sum.abs() {
                break;
            }
        }
        1.0 - 2.0 / std::f64::consts::PI.sqrt() * sum
    } else {
        // erfc(x) = Q(1/2, x^2): the continued fraction of the
        // regularized upper incomplete gamma function.
        let z = x * x;
        let a = 0.5;
        let tiny = 1.0e-300;
        let mut b = z + 1.0 - a;
        let mut c = 1.0 / tiny;
        let mut d = 1.0 / b;
        let mut h = d;
        for iteration in 1..300 {
            let an = -(iteration as f64) * (iteration as f64 - a);
            b += 2.0;
            d = an * d + b;
            if d.abs() < tiny {
                d = tiny;
            }
            c = b + an / c;
            if c.abs() < tiny {
                c = tiny;
            }
            d = 1.0 / d;
            let delta = d * c;
            h *= delta;
            if (delta - 1.0).abs() < 1.0e-16 {
                break;
            }
        }
        (-z + a * z.ln() - std::f64::consts::PI.sqrt().ln()).exp() * h
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(values: &[f64]) -> Vec<SamplePoint> {
        values
            .iter()
            .enumerate()
            .map(|(index, &value)| SamplePoint {
                value,
                position: index as u64,
            })
            .collect()
    }

    #[test]
    fn algorithm_names_minimum_match() {
        for (token, expected) in [
            ("b", StatisticsAlgorithmKind::Biweight),
            ("bi", StatisticsAlgorithmKind::Biweight),
            ("biweight", StatisticsAlgorithmKind::Biweight),
            ("BIWEIGHT", StatisticsAlgorithmKind::Biweight),
            ("ch", StatisticsAlgorithmKind::Chauvenet),
            ("cla", StatisticsAlgorithmKind::Classic),
            ("classic", StatisticsAlgorithmKind::Classic),
            ("fit", StatisticsAlgorithmKind::FitToHalf),
            ("h", StatisticsAlgorithmKind::HingesFences),
            ("Hinges-Fences", StatisticsAlgorithmKind::HingesFences),
        ] {
            assert_eq!(parse_algorithm(token), Ok(expected), "token {token}");
        }
        for token in ["", "c", "x", "half", "fences"] {
            assert!(
                parse_algorithm(token).is_err(),
                "token {token} must be refused"
            );
        }
        assert_eq!(parse_algorithm("c").unwrap_err(), "Unsupported algorithm c");
        assert_eq!(parse_algorithm("").unwrap_err(), "Unsupported algorithm ");
    }

    #[test]
    fn center_and_clmethod_minimum_match() {
        assert_eq!(parse_center("mea"), Ok(FitHalfCenter::Mean));
        assert_eq!(parse_center("MEAN"), Ok(FitHalfCenter::Mean));
        assert_eq!(parse_center("med"), Ok(FitHalfCenter::Median));
        assert_eq!(parse_center("Med"), Ok(FitHalfCenter::Median));
        assert_eq!(parse_center("MEDIAN"), Ok(FitHalfCenter::Median));
        assert_eq!(parse_center("z"), Ok(FitHalfCenter::Zero));
        assert_eq!(parse_center("zer"), Ok(FitHalfCenter::Zero));
        // A minimum match of the mean and median needs three letters,
        // as CASA's parser requires; shorter m-tokens are ambiguous.
        assert_eq!(parse_center("m").unwrap_err(), "Unsupported center value m");
        assert_eq!(
            parse_center("me").unwrap_err(),
            "Unsupported center value me"
        );
        assert_eq!(
            parse_center("bad").unwrap_err(),
            "Unsupported center value bad"
        );
        assert!(parse_clmethod("a").is_ok());
        assert!(parse_clmethod("F").is_ok());
        assert_eq!(
            parse_clmethod("bad").unwrap_err(),
            "Unsupported classical method bad"
        );
    }

    #[test]
    fn framework_quantiles_and_median() {
        let stats =
            classical_stats_of_values(&mut [7.0, 0.0, 2.0, 1.0, 6.0, 4.0, 5.0, 3.0], None).unwrap();
        assert_eq!([stats.q1, stats.median, stats.q3], [1.0, 3.5, 5.0]);
        assert_eq!(
            sample_median(&sample(&[6.0, 4.0, 0.0, 2.0, 3.0, 5.0, 1.0]), None).unwrap(),
            3.0
        );
    }

    #[test]
    fn erfc_matches_the_system_values() {
        let reference = [
            (0.0, 1.0),
            (0.5, 0.4795001221869535),
            (1.0, 0.15729920705028516),
            (1.3, 0.06599205505934755),
            (2.0, 0.0046777349810472645),
            (3.0, 2.2090496998585438e-5),
            (5.0, 1.537459794428035e-12),
            (7.0, 4.183825607779415e-23),
        ];
        for (x, expected) in reference {
            let relative = if expected == 0.0 {
                f64::INFINITY
            } else {
                ((erfc(x) - expected) / expected).abs()
            };
            assert!(relative < 1.0e-12, "erfc({x}) = {} vs {expected}", erfc(x));
        }
        assert!((erfc(-1.0) - (2.0 - 0.15729920705028516)).abs() < 1.0e-15);
    }

    #[test]
    fn zscores_at_the_tabulated_breakpoints() {
        for (npts, z) in [
            (0, 0.5),
            (1, 1.0),
            (3, 1.5),
            (10, 2.0),
            (40, 2.5),
            (185, 3.0),
            (1074, 3.5),
            (7893, 4.0),
            (73579, 4.5),
            (872138, 5.0),
            (13165126, 5.5),
            (253398672, 6.0),
        ] {
            assert_eq!(max_zscore(npts), z, "npts {npts}");
        }
        // Between breakpoints the criterion reproduces the sample size.
        let z = max_zscore(256);
        assert!((3.0..3.5).contains(&z), "z(256) = {z}");
        assert_eq!(zscore_to_npts(z), 256);
        let z = max_zscore(14);
        assert!((2.0..2.5).contains(&z), "z(14) = {z}");
        assert_eq!(zscore_to_npts(z), 14);
    }

    #[test]
    fn biweight_needs_two_points() {
        let one = sample(&[4.0]);
        let error =
            compute_robust_stats(&one, &StatisticsAlgorithm::Biweight { niter: 3 }).unwrap_err();
        assert_eq!(
            error.to_string(),
            "npts is 1. There must be at least two points to compute the biweight location and scale"
        );
    }

    #[test]
    fn biweight_on_a_symmetric_sample_returns_its_center() {
        let values = sample(&[-4.0, -2.0, 2.0, 4.0]);
        let (location, scale) =
            match compute_robust_stats(&values, &StatisticsAlgorithm::Biweight { niter: 3 })
                .unwrap()
            {
                RobustStats::Biweight { location, scale } => (location, scale),
                other => panic!("the biweight reports its location: {other:?}"),
            };
        assert!(location.abs() < 1.0e-12, "location {location}");
        assert!(scale > 0.0);
        // A single point on each side keeps the fast path finite too.
        let (location, scale) =
            match compute_robust_stats(&values, &StatisticsAlgorithm::Biweight { niter: -1 })
                .unwrap()
            {
                RobustStats::Biweight { location, scale } => (location, scale),
                other => panic!("the biweight reports its location: {other:?}"),
            };
        assert!(location.abs() < 1.0e-12, "location {location}");
        assert!(scale > 0.0);
    }

    #[test]
    fn fit_half_reflects_about_the_center() {
        let points = sample(&[1.0, 2.0, 8.0]);
        let stats = match compute_robust_stats(
            &points,
            &StatisticsAlgorithm::FitToHalf {
                center: FitHalfCenter::Mean,
                upper: false,
            },
        )
        .unwrap()
        {
            RobustStats::Sample(stats) => stats,
            other => panic!("fit-half reports sample statistics: {other:?}"),
        };
        let center = 11.0 / 3.0;
        assert_eq!(stats.npts, 4.0);
        assert!((stats.mean - center).abs() < 1.0e-12);
        assert_eq!(stats.median, center);
        assert_eq!(stats.min, 1.0);
        assert_eq!(stats.minpos, Some(0));
        assert!((stats.max - (2.0 * center - 1.0)).abs() < 1.0e-12);
        assert_eq!(stats.maxpos, None);
    }

    #[test]
    fn fit_half_upper_keeps_the_real_maximum() {
        let points = sample(&[1.0, 2.0, 8.0]);
        let stats = match compute_robust_stats(
            &points,
            &StatisticsAlgorithm::FitToHalf {
                center: FitHalfCenter::Mean,
                upper: true,
            },
        )
        .unwrap()
        {
            RobustStats::Sample(stats) => stats,
            other => panic!("fit-half reports sample statistics: {other:?}"),
        };
        let center = 11.0 / 3.0;
        assert_eq!(stats.npts, 2.0);
        assert_eq!(stats.max, 8.0);
        assert_eq!(stats.maxpos, Some(2));
        assert!((stats.min - (2.0 * center - 8.0)).abs() < 1.0e-12);
        assert_eq!(stats.minpos, None);
    }

    #[test]
    fn fit_half_without_kept_values_fails() {
        let points = sample(&[1.0, 2.0, 8.0]);
        let error = compute_robust_stats(
            &points,
            &StatisticsAlgorithm::FitToHalf {
                center: FitHalfCenter::Zero,
                upper: false,
            },
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "No data included using current configuration, cannot compute min and max"
        );
    }

    #[test]
    fn hinges_fences_include_endpoints_and_recompute_order_statistics() {
        // The original hinges are 0 and 10, so a unit fence keeps [-10, 20].
        let points = sample(&[
            10.0, 31.0, 0.0, 20.0, -11.0, -10.0, 3.0, 30.0, 1.0, 7.0, 8.0, 9.0,
        ]);
        let RobustStats::Sample(stats) =
            compute_robust_stats(&points, &StatisticsAlgorithm::HingesFences { fence: 1.0 })
                .unwrap()
        else {
            panic!("hinges-fences reports sample statistics");
        };

        // The retained values in sorted order are -10, 0, 1, 3, 7, 8, 9, 10, 20.
        assert_eq!(stats.npts, 9.0);
        assert_eq!(stats.sum, 48.0);
        assert_eq!((stats.min, stats.max), (-10.0, 20.0));
        assert_eq!((stats.minpos, stats.maxpos), (Some(5), Some(3)));
        assert_eq!((stats.q1, stats.median, stats.q3), (1.0, 7.0, 9.0));
        assert_eq!(stats.quartile, 8.0);
        assert_eq!(stats.medabsdevmed, 4.0);
    }

    #[test]
    fn hinges_fences_cut_the_outliers() {
        let mut values: Vec<f64> = (0..100).map(|index| index as f64).collect();
        values.push(1000.0);
        let points = sample(&values);
        let stats =
            match compute_robust_stats(&points, &StatisticsAlgorithm::HingesFences { fence: 1.0 })
                .unwrap()
            {
                RobustStats::Sample(stats) => stats,
                other => panic!("hinges-fences reports sample statistics: {other:?}"),
            };
        // q1 = 25, q3 = 75, so the fences are [-25, 125]: the spike is
        // out.
        assert_eq!(stats.npts, 100.0);
        assert_eq!(stats.max, 99.0);
        // A negative fence keeps everything, as classic does.
        let stats =
            match compute_robust_stats(&points, &StatisticsAlgorithm::HingesFences { fence: -1.0 })
                .unwrap()
            {
                RobustStats::Sample(stats) => stats,
                other => panic!("hinges-fences reports sample statistics: {other:?}"),
            };
        assert_eq!(stats.npts, 101.0);
        assert_eq!(stats.max, 1000.0);
    }

    #[test]
    fn hinges_fences_rejects_nan_and_preserves_ordered_fences_and_cancellation() {
        let reproducer = sample(&[
            10.0, 31.0, 0.0, 20.0, -11.0, -10.0, 3.0, 30.0, 1.0, 7.0, 8.0, 9.0,
        ]);
        let single = sample(&[5.0]);
        let nan_fences = [f64::NAN, -f64::NAN, f64::from_bits(0x7ff8_0000_0000_0001)];
        for points in [&[][..], &single[..], &reproducer[..]] {
            for fence in nan_fences {
                let error =
                    compute_robust_stats(points, &StatisticsAlgorithm::HingesFences { fence })
                        .unwrap_err();
                assert_eq!(error, RobustStatsError::InvalidHingesFence);
                assert_eq!(error.to_string(), "hinges-fences fence must not be NaN");
            }
        }

        // Cancellation must win over NaN fence validation.
        let cancelled = Cancellation::new();
        cancelled.cancel();
        let error = compute_robust_stats_with_cancellation(
            &reproducer,
            &StatisticsAlgorithm::HingesFences { fence: f64::NAN },
            Some(&cancelled),
        )
        .unwrap_err();
        assert_eq!(error, RobustStatsError::Interrupted);

        for (fence, expected_npts, expected_sum) in [
            (-1.0, 12.0, 98.0),
            (f64::NEG_INFINITY, 12.0, 98.0),
            (0.0, 7.0, 38.0),
            (-0.0, 7.0, 38.0),
            (1.0, 9.0, 48.0),
            (f64::INFINITY, 12.0, 98.0),
        ] {
            let RobustStats::Sample(stats) =
                compute_robust_stats(&reproducer, &StatisticsAlgorithm::HingesFences { fence })
                    .unwrap()
            else {
                panic!("hinges-fences reports sample statistics");
            };
            assert_eq!(
                (stats.npts, stats.sum),
                (expected_npts, expected_sum),
                "fence {fence}"
            );
        }

        // Preserve existing `inf * 0.0 == NaN` behavior for a zero-span sample.
        let constant = sample(&[4.0, 4.0, 4.0]);
        let RobustStats::Sample(stats) = compute_robust_stats(
            &constant,
            &StatisticsAlgorithm::HingesFences {
                fence: f64::INFINITY,
            },
        )
        .unwrap() else {
            panic!("hinges-fences reports sample statistics");
        };
        assert_eq!(stats.npts, 0.0);
    }

    #[test]
    fn chauvenet_reapplies_the_range_to_the_original_sample() {
        // A zero-width range at 1.5 is empty. The next range is [0, 0],
        // which admits the original zero again (matching CASA 6.7.7-19 N Iter).
        let points = sample(&[1.0, 2.0, 0.0, 3.0]);
        for (maxiter, npts, pos, iterations) in [
            (0, 0.0, None, 0),
            (1, 1.0, Some(2), 1),
            (2, 1.0, Some(2), 2),
            (-1, 1.0, Some(2), 2),
        ] {
            let algorithm = StatisticsAlgorithm::Chauvenet {
                zscore: 0.0,
                maxiter,
            };
            let RobustStats::Sample(stats) = compute_robust_stats(&points, &algorithm).unwrap()
            else {
                panic!("Chauvenet reports sample statistics");
            };
            assert_eq!(stats.npts, npts, "maxiter {maxiter}");
            assert_eq!(stats.minpos, pos, "maxiter {maxiter}");
            assert_eq!(
                stats.chauvenet_iterations,
                Some(iterations),
                "maxiter {maxiter}"
            );
        }

        // Matches CASA 6.7.7-19: [0..5, 20, 100, 1000] with z=0.5 re-admits 0.0
        // after emptying at iter 4, converging at N Iter = 6.
        let skewed = sample(&[0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 20.0, 100.0, 1000.0]);
        let RobustStats::Sample(stats) = compute_robust_stats(
            &skewed,
            &StatisticsAlgorithm::Chauvenet {
                zscore: 0.5,
                maxiter: -1,
            },
        )
        .unwrap() else {
            panic!("Chauvenet reports sample statistics");
        };
        assert_eq!(stats.npts, 1.0);
        assert_eq!(stats.max, 0.0);
        assert_eq!(stats.chauvenet_iterations, Some(6));
    }

    #[test]
    fn chauvenet_converges_on_a_clean_sample() {
        let mut values: Vec<f64> = (0..100).map(|index| index as f64).collect();
        values.push(1000.0);
        let points = sample(&values);
        let stats = match compute_robust_stats(
            &points,
            &StatisticsAlgorithm::Chauvenet {
                zscore: -1.0,
                maxiter: -1,
            },
        )
        .unwrap()
        {
            RobustStats::Sample(stats) => stats,
            other => panic!("chauvenet reports sample statistics: {other:?}"),
        };
        assert_eq!(stats.npts, 100.0);
        assert_eq!(stats.max, 99.0);
        assert_eq!(stats.chauvenet_iterations, Some(1));
        assert_eq!((stats.q1, stats.median, stats.q3), (24.0, 49.5, 74.0));
        assert_eq!(stats.medabsdevmed, 25.0);
        // A tight fixed z-score drives the sample to a stable core.
        let stats = match compute_robust_stats(
            &points,
            &StatisticsAlgorithm::Chauvenet {
                zscore: 0.5,
                maxiter: -1,
            },
        )
        .unwrap()
        {
            RobustStats::Sample(stats) => stats,
            other => panic!("chauvenet reports sample statistics: {other:?}"),
        };
        assert!(stats.npts < 100.0, "the range tightens: {stats:?}");
    }

    #[test]
    fn parse_clmethod_rejects_empty_token() {
        assert_eq!(
            parse_clmethod("").unwrap_err(),
            "Unsupported classical method "
        );
    }

    #[test]
    fn classical_stats_nan_bounds_are_position_and_sign_invariant() {
        let cases = [
            (sample(&[f64::NAN, 1.0, 4.0]), (1.0, 4.0, Some(1), Some(2))),
            (sample(&[1.0, -f64::NAN, 4.0]), (1.0, 4.0, Some(0), Some(2))),
            (
                sample(&[f64::NAN, f64::INFINITY]),
                (f64::INFINITY, f64::INFINITY, Some(1), Some(1)),
            ),
        ];
        for (points, (exp_min, exp_max, exp_minpos, exp_maxpos)) in cases {
            let RobustStats::Sample(stats) =
                compute_robust_stats(&points, &StatisticsAlgorithm::Classic).unwrap()
            else {
                panic!("classic reports sample statistics");
            };
            assert_eq!(
                (stats.min, stats.max, stats.minpos, stats.maxpos),
                (exp_min, exp_max, exp_minpos, exp_maxpos)
            );
        }

        let all_nan = sample(&[f64::NAN, -f64::NAN]);
        let RobustStats::Sample(stats) =
            compute_robust_stats(&all_nan, &StatisticsAlgorithm::Classic).unwrap()
        else {
            panic!("classic reports sample statistics");
        };
        assert!(stats.min.is_nan() && stats.max.is_nan());
        assert_eq!((stats.minpos, stats.maxpos), (None, None));
    }

    #[test]
    fn fit_half_huge_values_avoid_reflection_and_mean_overflow() {
        let huge = sample(&[1.0e308, 1.0e308]);
        for center in [FitHalfCenter::Mean, FitHalfCenter::Median] {
            let RobustStats::Sample(stats) = compute_robust_stats(
                &huge,
                &StatisticsAlgorithm::FitToHalf {
                    center,
                    upper: false,
                },
            )
            .unwrap() else {
                panic!("fit-half reports sample statistics");
            };
            assert_eq!(stats.npts, 4.0);
            assert_eq!(stats.mean, 1.0e308);
            assert_eq!(stats.median, 1.0e308);
            assert_eq!((stats.min, stats.max), (1.0e308, 1.0e308));
            assert_eq!(stats.sigma, 0.0);
        }
    }

    #[test]
    fn biweight_zero_mad_exits_early_and_matches_casa_scale_window_parity() {
        let constant = sample(&[5.0, 5.0, 5.0, 5.0]);
        let RobustStats::Biweight { location, scale } = compute_robust_stats(
            &constant,
            &StatisticsAlgorithm::Biweight { niter: i64::MAX },
        )
        .unwrap() else {
            panic!("biweight reports location and scale");
        };
        assert!(location.is_nan() && scale.is_nan());

        let RobustStats::Biweight { location, scale } =
            compute_robust_stats(&constant, &StatisticsAlgorithm::Biweight { niter: 0 }).unwrap()
        else {
            panic!("biweight reports location and scale");
        };
        assert_eq!(location, 5.0);
        assert!(scale.is_nan());

        // Pin CASA 6.7.7-19 iteration-1 scale-window parity (shrinking scale).
        let mut vals = vec![0.0; 10];
        vals.extend([0.125, -0.125]);
        vals.extend([5.0; 5]);
        vals.extend([-5.0; 5]);
        vals.extend([20.0, 30.0, 40.0]);
        let RobustStats::Biweight { location, scale } =
            compute_robust_stats(&sample(&vals), &StatisticsAlgorithm::Biweight { niter: 1 })
                .unwrap()
        else {
            panic!("biweight reports location and scale");
        };
        assert!((location - 0.7289141671327312).abs() < 1e-12);
        assert!((scale - 4.391034467785838).abs() < 1e-12);
    }

    #[test]
    fn erfc_infinities_and_extreme_max_zscore_are_well_behaved() {
        assert_eq!(erfc(f64::INFINITY), 0.0);
        assert_eq!(erfc(f64::NEG_INFINITY), 2.0);
        assert_eq!(erfc(1.0e200), 0.0);
        assert!(erfc(f64::NAN).is_nan());
        for npts in [u64::MAX - 1, u64::MAX] {
            let z = max_zscore(npts);
            assert!(z.is_finite() && z > 7.0, "npts={npts} -> z={z}");
        }
    }
}
