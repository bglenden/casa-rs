// SPDX-License-Identifier: LGPL-3.0-or-later
//! Accumulator types for TaQL aggregate functions.
//!
//! # C++ reference
//!
//! `ExprGroupAggrFunc.cc`.

use casa_core::{ArrayValue as CoreArrayValue, Value};
use num_complex::Complex64;

use super::ast::AggregateFunc;
use super::error::TaqlError;
use super::eval::{ArrayValue, ExprValue};
use crate::casacore_order;

/// Shared numeric mean state for per-cell `MEAN`/`AVG(array)`, SQL `AVG`, and `GMEAN`/`GAVG`.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct MeanAccum {
    re: f64,
    im: f64,
    count: i64,
    saw_numeric: bool,
    has_complex: bool,
}

impl MeanAccum {
    #[inline]
    fn add_real(&mut self, value: f64, masked: bool) {
        self.saw_numeric = true;
        if !masked {
            self.re += value;
            self.count += 1;
        }
    }

    #[inline]
    fn add_complex(&mut self, re: f64, im: f64, masked: bool) {
        self.saw_numeric = true;
        self.has_complex = true;
        if !masked {
            self.re += re;
            self.im += im;
            self.count += 1;
        }
    }

    /// Validate and accumulate a single numeric scalar (`Int`, `Float`, or `Complex`).
    pub(crate) fn add_expr(
        &mut self,
        name: &str,
        value: &ExprValue,
        masked: bool,
    ) -> Result<(), TaqlError> {
        match value {
            ExprValue::Int(n) => self.add_real(*n as f64, masked),
            ExprValue::Float(x) => self.add_real(*x, masked),
            ExprValue::Complex(c) => self.add_complex(c.re, c.im, masked),
            _ => {
                return Err(TaqlError::TypeError {
                    message: format!(
                        "{name}() requires numeric elements, got {}",
                        value.type_name()
                    ),
                });
            }
        }
        Ok(())
    }

    /// Validate every element (including masked entries) and accumulate unmasked samples.
    pub(crate) fn add_array_expr(
        &mut self,
        name: &str,
        array: &ArrayValue,
        mask: Option<&[bool]>,
    ) -> Result<(), TaqlError> {
        if let Some(flags) = mask {
            if flags.len() != array.data.len() {
                return Err(TaqlError::TypeError {
                    message: format!("{name}() data and mask lengths differ"),
                });
            }
            for (elem, &flag) in array.data.iter().zip(flags) {
                self.add_expr(name, elem, flag)?;
            }
        } else {
            for elem in &array.data {
                self.add_expr(name, elem, false)?;
            }
        }
        Ok(())
    }

    /// Stream a typed numeric table array cell (optionally paired with a Boolean `FLAG` mask)
    /// without constructing intermediate `ExprValue` buffers.
    ///
    /// Returns `Ok(false)` if `value` is not a numeric `Value::Array` so callers can fall back
    /// to standard evaluation and diagnostics.
    pub(crate) fn add_table_array(
        &mut self,
        value: &Value,
        flags: Option<&ndarray::ArrayD<bool>>,
    ) -> Result<bool, TaqlError> {
        let Value::Array(arr) = value else {
            return Ok(false);
        };
        if let Some(mask) = flags
            && arr.shape() != mask.shape()
        {
            return Err(TaqlError::TypeError {
                message: "marray() data and mask shapes differ".into(),
            });
        }
        macro_rules! accum_typed {
            ($data:expr, $add:expr) => {{
                match flags {
                    Some(mask) => {
                        if $data.strides() == mask.strides()
                            && $data.t().is_standard_layout()
                            && let (Some(ds), Some(ms)) =
                                ($data.as_slice_memory_order(), mask.as_slice_memory_order())
                        {
                            for (v, &m) in ds.iter().zip(ms) {
                                $add(self, *v, m);
                            }
                        } else {
                            for (v, &m) in casacore_order($data).zip(casacore_order(mask)) {
                                $add(self, *v, m);
                            }
                        }
                    }
                    None => {
                        for v in casacore_order($data) {
                            $add(self, *v, false);
                        }
                    }
                }
            }};
        }
        match arr {
            CoreArrayValue::UInt8(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::UInt16(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::UInt32(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::Int16(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::Int32(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::Int64(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(v as f64, m))
            }
            CoreArrayValue::Float32(a) => {
                accum_typed!(a, |s: &mut Self, v, m| s.add_real(f64::from(v), m))
            }
            CoreArrayValue::Float64(a) => accum_typed!(a, Self::add_real),
            CoreArrayValue::Complex32(a) => {
                accum_typed!(a, |s: &mut Self, v: num_complex::Complex32, m| {
                    s.add_complex(f64::from(v.re), f64::from(v.im), m)
                })
            }
            CoreArrayValue::Complex64(a) => accum_typed!(a, |s: &mut Self, v: Complex64, m| {
                s.add_complex(v.re, v.im, m)
            }),
            CoreArrayValue::Bool(_) | CoreArrayValue::String(_) => return Ok(false),
        }
        Ok(true)
    }

    /// Return `Null` if no numeric element was seen, typed zero if all were masked, or the mean.
    pub(crate) fn finish(self) -> ExprValue {
        if !self.saw_numeric {
            ExprValue::Null
        } else if self.has_complex {
            if self.count == 0 {
                ExprValue::Complex(Complex64::new(0.0, 0.0))
            } else {
                let n = self.count as f64;
                ExprValue::Complex(Complex64::new(self.re / n, self.im / n))
            }
        } else if self.count == 0 {
            ExprValue::Float(0.0)
        } else {
            ExprValue::Float(self.re / self.count as f64)
        }
    }
}

/// An accumulator for computing aggregate function results over a group of rows.
///
/// Each variant tracks the running state needed to compute the final aggregate
/// value. Call [`accumulate`](Accumulator::accumulate) for each row value, then
/// [`finish`](Accumulator::finish) to get the result.
pub struct Accumulator {
    func: AggregateFunc,
    count: i64,
    sum: f64,
    mean_acc: MeanAccum,
    mean: f64,
    m2: f64,
    min: Option<ExprValue>,
    max: Option<ExprValue>,
    first: Option<ExprValue>,
    last: Option<ExprValue>,
    product: f64,
    product_started: bool,
    bool_and: bool,
    bool_or: bool,
    ntrue: i64,
    nfalse: i64,
    /// Collected values for median/fractile (lazy accumulation).
    values: Vec<f64>,
    /// Fractile fraction (set from the second argument).
    fraction: f64,
    /// Collected ExprValues for GAGGR.
    collected: Vec<ExprValue>,
    /// Collected row IDs for GROWID.
    row_ids: Vec<i64>,
    /// Histogram parameters (nbins, start, end) for GHIST.
    hist_params: Option<(usize, f64, f64)>,
}

impl Accumulator {
    /// Create a new accumulator for the given aggregate function.
    pub fn new(func: AggregateFunc) -> Self {
        Self {
            func,
            count: 0,
            sum: 0.0,
            mean_acc: MeanAccum::default(),
            mean: 0.0,
            m2: 0.0,
            min: None,
            max: None,
            first: None,
            last: None,
            product: 1.0,
            product_started: false,
            bool_and: true,
            bool_or: false,
            ntrue: 0,
            nfalse: 0,
            values: Vec::new(),
            fraction: 0.5,
            collected: Vec::new(),
            row_ids: Vec::new(),
            hist_params: None,
        }
    }

    /// Create a fractile accumulator with the given fraction.
    pub fn new_fractile(fraction: f64) -> Self {
        let mut acc = Self::new(AggregateFunc::Fractile);
        acc.fraction = fraction;
        acc
    }

    /// Create a histogram accumulator with the given parameters.
    pub fn new_hist(nbins: usize, start: f64, end: f64) -> Self {
        let mut acc = Self::new(AggregateFunc::Hist);
        acc.hist_params = Some((nbins, start, end));
        acc
    }

    /// Feed a row index (for GROWID).
    pub fn accumulate_row_id(&mut self, row_id: i64) {
        self.row_ids.push(row_id);
    }

    /// Feed a value into the accumulator, reporting type/mask errors for `Avg` and `GroupMean`.
    pub(crate) fn try_accumulate(&mut self, val: &ExprValue) -> Result<(), TaqlError> {
        match self.func {
            AggregateFunc::Avg => {
                if !val.is_null() {
                    self.mean_acc.add_expr("avg", val, false)?;
                }
                Ok(())
            }
            AggregateFunc::GroupMean => {
                if val.is_null() {
                    return Ok(());
                }
                if let Some((arr, mask)) = val.array_with_mask() {
                    self.mean_acc.add_array_expr("gmean", arr, mask)
                } else {
                    self.mean_acc.add_expr("gmean", val, false)
                }
            }
            _ => {
                self.accumulate(val);
                Ok(())
            }
        }
    }

    /// Stream a typed numeric table array directly into a `GroupMean` accumulator.
    pub(crate) fn try_accumulate_table_array(
        &mut self,
        val: &Value,
        flags: Option<&ndarray::ArrayD<bool>>,
    ) -> Result<bool, TaqlError> {
        if self.func != AggregateFunc::GroupMean {
            return Ok(false);
        }
        self.mean_acc.add_table_array(val, flags)
    }

    /// Feed a value into the accumulator.
    ///
    /// Invalid values are ignored without advancing the sample count for `Avg`/`GroupMean`.
    /// Query execution uses fallible validation to report type and mask errors.
    pub fn accumulate(&mut self, val: &ExprValue) {
        if matches!(self.func, AggregateFunc::Avg | AggregateFunc::GroupMean) {
            let _ = self.try_accumulate(val);
            return;
        }
        if val.is_null() {
            // NULL values are ignored by aggregates (except COUNT(*))
            if self.func == AggregateFunc::Count {
                self.count += 1;
            }
            return;
        }

        self.count += 1;

        match self.func {
            AggregateFunc::Count | AggregateFunc::Avg | AggregateFunc::GroupMean => {}
            AggregateFunc::Sum => {
                if let Ok(f) = val.to_float() {
                    self.sum += f;
                }
            }
            AggregateFunc::Min => {
                let replace = match &self.min {
                    None => true,
                    Some(current) => val
                        .compare(current)
                        .is_ok_and(|o| o == std::cmp::Ordering::Less),
                };
                if replace {
                    self.min = Some(val.clone());
                }
            }
            AggregateFunc::Max => {
                let replace = match &self.max {
                    None => true,
                    Some(current) => val
                        .compare(current)
                        .is_ok_and(|o| o == std::cmp::Ordering::Greater),
                };
                if replace {
                    self.max = Some(val.clone());
                }
            }
            AggregateFunc::First => {
                if self.first.is_none() {
                    self.first = Some(val.clone());
                }
            }
            AggregateFunc::Last => {
                self.last = Some(val.clone());
            }
            AggregateFunc::Product => {
                if let Ok(f) = val.to_float() {
                    if !self.product_started {
                        self.product = f;
                        self.product_started = true;
                    } else {
                        self.product *= f;
                    }
                }
            }
            AggregateFunc::SumSqr | AggregateFunc::Rms => {
                if let Ok(f) = val.to_float() {
                    self.sum += f * f;
                }
            }
            AggregateFunc::Variance
            | AggregateFunc::SampleVariance
            | AggregateFunc::StdDev
            | AggregateFunc::SampleStdDev => {
                if let Ok(f) = val.to_float() {
                    // Match TableExprGroupVarianceDouble. Subtracting raw second
                    // moments loses the dispersion of closely spaced MS epochs.
                    let delta = f - self.mean;
                    self.mean += delta / self.count as f64;
                    self.m2 += delta * (f - self.mean);
                }
            }
            AggregateFunc::Any => {
                if let Ok(b) = val.to_bool() {
                    self.bool_or = self.bool_or || b;
                }
            }
            AggregateFunc::All => {
                if let Ok(b) = val.to_bool() {
                    self.bool_and = self.bool_and && b;
                }
            }
            AggregateFunc::NTrue => {
                if let Ok(b) = val.to_bool()
                    && b
                {
                    self.ntrue += 1;
                }
            }
            AggregateFunc::NFalse => {
                if let Ok(b) = val.to_bool()
                    && !b
                {
                    self.nfalse += 1;
                }
            }
            AggregateFunc::Median | AggregateFunc::Fractile => {
                if let Ok(f) = val.to_float() {
                    self.values.push(f);
                }
            }
            AggregateFunc::Aggr => {
                self.collected.push(val.clone());
            }
            AggregateFunc::RowId => {
                // Row ID accumulation is done via accumulate_row_id
            }
            AggregateFunc::Hist => {
                if let Ok(f) = val.to_float() {
                    self.values.push(f);
                }
            }
        }
    }

    /// Finish the accumulation and return the final value.
    pub fn finish(&mut self) -> ExprValue {
        let n = self.count;
        match self.func {
            AggregateFunc::Count => ExprValue::Int(n),
            AggregateFunc::Sum => ExprValue::Float(self.sum),
            AggregateFunc::Avg | AggregateFunc::GroupMean => self.mean_acc.finish(),
            AggregateFunc::Min => self.min.clone().unwrap_or(ExprValue::Null),
            AggregateFunc::Max => self.max.clone().unwrap_or(ExprValue::Null),
            AggregateFunc::First => self.first.clone().unwrap_or(ExprValue::Null),
            AggregateFunc::Last => self.last.clone().unwrap_or(ExprValue::Null),
            AggregateFunc::Product => {
                if !self.product_started {
                    ExprValue::Null
                } else {
                    ExprValue::Float(self.product)
                }
            }
            AggregateFunc::SumSqr => ExprValue::Float(self.sum),
            AggregateFunc::Variance
            | AggregateFunc::SampleVariance
            | AggregateFunc::StdDev
            | AggregateFunc::SampleStdDev => {
                if n == 0 {
                    return ExprValue::Null;
                }
                let sample = matches!(
                    self.func,
                    AggregateFunc::SampleVariance | AggregateFunc::SampleStdDev
                );
                let divisor = n - i64::from(sample);
                // casacore returns a numeric zero for a singleton sample.
                let variance = if divisor == 0 {
                    0.0
                } else {
                    self.m2 / divisor as f64
                };
                if matches!(
                    self.func,
                    AggregateFunc::StdDev | AggregateFunc::SampleStdDev
                ) {
                    ExprValue::Float(variance.sqrt())
                } else {
                    ExprValue::Float(variance)
                }
            }
            AggregateFunc::Rms => {
                if n == 0 {
                    ExprValue::Null
                } else {
                    ExprValue::Float((self.sum / n as f64).sqrt())
                }
            }
            AggregateFunc::Any => ExprValue::Bool(self.bool_or),
            AggregateFunc::All => {
                if n == 0 {
                    ExprValue::Bool(true) // vacuous truth
                } else {
                    ExprValue::Bool(self.bool_and)
                }
            }
            AggregateFunc::NTrue => ExprValue::Int(self.ntrue),
            AggregateFunc::NFalse => ExprValue::Int(self.nfalse),
            AggregateFunc::Median => match self.values.len() {
                0 => ExprValue::Null,
                n => ExprValue::Float(group_rank(&mut self.values, (n - 1) / 2)),
            },
            AggregateFunc::Fractile => {
                if self.values.is_empty() {
                    ExprValue::Null
                } else {
                    self.values.sort_by(|a, b| a.total_cmp(b));
                    let idx =
                        ((self.values.len() as f64 - 1.0) * self.fraction.clamp(0.0, 1.0)) as usize;
                    ExprValue::Float(self.values[idx])
                }
            }
            AggregateFunc::Aggr => {
                let len = self.collected.len();
                ExprValue::Array(ArrayValue {
                    shape: vec![len],
                    data: std::mem::take(&mut self.collected),
                })
            }
            AggregateFunc::RowId => {
                let data: Vec<ExprValue> =
                    self.row_ids.iter().map(|&id| ExprValue::Int(id)).collect();
                let len = data.len();
                ExprValue::Array(ArrayValue {
                    shape: vec![len],
                    data,
                })
            }
            AggregateFunc::Hist => {
                let (nbins, start, end) = self.hist_params.unwrap_or((10, 0.0, 1.0));
                let bin_width = (end - start) / nbins as f64;
                let mut bins = vec![0i64; nbins];
                for &v in &self.values {
                    if v >= start && v < end {
                        let idx = ((v - start) / bin_width) as usize;
                        let idx = idx.min(nbins - 1);
                        bins[idx] += 1;
                    } else if (v - end).abs() < f64::EPSILON {
                        // Include the right boundary in the last bin.
                        bins[nbins - 1] += 1;
                    }
                }
                ExprValue::Array(ArrayValue {
                    shape: vec![nbins],
                    data: bins.into_iter().map(ExprValue::Int).collect(),
                })
            }
        }
    }
}

// TableExprGroupFractileDouble uses GenSort::kthLargest for GMEDIAN.
// Its partition order is observable for NaNs and signed zeros, which a
// total-order sort or select_nth_unstable_by would place differently.
fn group_rank(values: &mut [f64], rank: usize) -> f64 {
    let (mut lo, mut hi) = (0, values.len() - 1);
    while hi - lo > 1 {
        // Put the median of the first, middle and last values at the end.
        let mid = lo + (hi - lo) / 2;
        if values[mid] < values[lo] {
            values.swap(mid, lo);
        }
        if values[hi] < values[lo] {
            values.swap(hi, lo);
        }
        if values[mid] < values[hi] {
            values.swap(mid, hi);
        }

        let pivot = values[hi];
        let (mut left, mut right) = (lo + 1, hi - 1);
        loop {
            while values[left] < pivot {
                left += 1;
            }
            while values[right] > pivot {
                right -= 1;
            }
            if left >= right {
                break;
            }
            values.swap(left, right);
            left += 1;
            right -= 1;
        }
        values.swap(left, hi);
        match left.cmp(&rank) {
            std::cmp::Ordering::Less => lo = left,
            std::cmp::Ordering::Greater => hi = left,
            std::cmp::Ordering::Equal => return values[rank],
        }
    }
    if values[lo] > values[hi] {
        values.swap(lo, hi);
    }
    values[rank]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Count);
        acc.accumulate(&ExprValue::Int(1));
        acc.accumulate(&ExprValue::Int(2));
        acc.accumulate(&ExprValue::Int(3));
        assert_eq!(acc.finish(), ExprValue::Int(3));
    }

    #[test]
    fn sum_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Sum);
        acc.accumulate(&ExprValue::Float(1.0));
        acc.accumulate(&ExprValue::Float(2.0));
        acc.accumulate(&ExprValue::Float(3.0));
        assert_eq!(acc.finish(), ExprValue::Float(6.0));
    }

    #[test]
    fn avg_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Avg);
        acc.accumulate(&ExprValue::Float(2.0));
        acc.accumulate(&ExprValue::Float(4.0));
        assert_eq!(acc.finish(), ExprValue::Float(3.0));
    }

    #[test]
    fn min_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Min);
        acc.accumulate(&ExprValue::Int(3));
        acc.accumulate(&ExprValue::Int(1));
        acc.accumulate(&ExprValue::Int(2));
        assert_eq!(acc.finish(), ExprValue::Int(1));
    }

    #[test]
    fn max_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Max);
        acc.accumulate(&ExprValue::Int(3));
        acc.accumulate(&ExprValue::Int(1));
        acc.accumulate(&ExprValue::Int(2));
        assert_eq!(acc.finish(), ExprValue::Int(3));
    }

    #[test]
    fn avg_empty() {
        let mut acc = Accumulator::new(AggregateFunc::Avg);
        assert!(acc.finish().is_null());
    }

    #[test]
    fn sum_with_nulls() {
        let mut acc = Accumulator::new(AggregateFunc::Sum);
        acc.accumulate(&ExprValue::Float(1.0));
        acc.accumulate(&ExprValue::Null);
        acc.accumulate(&ExprValue::Float(3.0));
        assert_eq!(acc.finish(), ExprValue::Float(4.0));
    }

    // ── New aggregate tests ──

    #[test]
    fn first_last() {
        let mut first = Accumulator::new(AggregateFunc::First);
        let mut last = Accumulator::new(AggregateFunc::Last);
        for v in [1, 2, 3] {
            first.accumulate(&ExprValue::Int(v));
            last.accumulate(&ExprValue::Int(v));
        }
        assert_eq!(first.finish(), ExprValue::Int(1));
        assert_eq!(last.finish(), ExprValue::Int(3));
    }

    #[test]
    fn product_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Product);
        acc.accumulate(&ExprValue::Float(2.0));
        acc.accumulate(&ExprValue::Float(3.0));
        acc.accumulate(&ExprValue::Float(4.0));
        assert_eq!(acc.finish(), ExprValue::Float(24.0));
    }

    #[test]
    fn sumsqr_basic() {
        let mut acc = Accumulator::new(AggregateFunc::SumSqr);
        acc.accumulate(&ExprValue::Float(1.0));
        acc.accumulate(&ExprValue::Float(2.0));
        acc.accumulate(&ExprValue::Float(3.0));
        assert_eq!(acc.finish(), ExprValue::Float(14.0));
    }

    #[test]
    fn variance_population() {
        let mut acc = Accumulator::new(AggregateFunc::Variance);
        for v in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
            acc.accumulate(&ExprValue::Float(v));
        }
        match acc.finish() {
            ExprValue::Float(f) => assert!((f - 4.0).abs() < 0.01, "got {f}"),
            other => panic!("expected Float, got {other:?}"),
        }
    }

    #[test]
    fn stddev_population() {
        let mut acc = Accumulator::new(AggregateFunc::StdDev);
        for v in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
            acc.accumulate(&ExprValue::Float(v));
        }
        match acc.finish() {
            ExprValue::Float(f) => assert!((f - 2.0).abs() < 0.01, "got {f}"),
            other => panic!("expected Float, got {other:?}"),
        }
    }

    #[test]
    fn rms_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Rms);
        acc.accumulate(&ExprValue::Float(1.0));
        acc.accumulate(&ExprValue::Float(2.0));
        acc.accumulate(&ExprValue::Float(3.0));
        match acc.finish() {
            ExprValue::Float(f) => {
                let expected = ((1.0 + 4.0 + 9.0) / 3.0_f64).sqrt();
                assert!((f - expected).abs() < 1e-10, "got {f}");
            }
            other => panic!("expected Float, got {other:?}"),
        }
    }

    #[test]
    fn any_all() {
        let mut any = Accumulator::new(AggregateFunc::Any);
        let mut all = Accumulator::new(AggregateFunc::All);
        any.accumulate(&ExprValue::Bool(false));
        any.accumulate(&ExprValue::Bool(true));
        all.accumulate(&ExprValue::Bool(true));
        all.accumulate(&ExprValue::Bool(false));
        assert_eq!(any.finish(), ExprValue::Bool(true));
        assert_eq!(all.finish(), ExprValue::Bool(false));
    }

    #[test]
    fn ntrue_nfalse() {
        let mut nt = Accumulator::new(AggregateFunc::NTrue);
        let mut nf = Accumulator::new(AggregateFunc::NFalse);
        for b in [true, false, true, true, false] {
            nt.accumulate(&ExprValue::Bool(b));
            nf.accumulate(&ExprValue::Bool(b));
        }
        assert_eq!(nt.finish(), ExprValue::Int(3));
        assert_eq!(nf.finish(), ExprValue::Int(2));
    }

    #[test]
    fn median_basic() {
        let mut acc = Accumulator::new(AggregateFunc::Median);
        for v in [3.0, 1.0, 4.0, 1.0, 5.0] {
            acc.accumulate(&ExprValue::Float(v));
        }
        assert_eq!(acc.finish(), ExprValue::Float(3.0));
    }

    #[test]
    fn fractile_basic() {
        let mut acc = Accumulator::new_fractile(0.5);
        for v in [1.0, 2.0, 3.0, 4.0, 5.0] {
            acc.accumulate(&ExprValue::Float(v));
        }
        assert_eq!(acc.finish(), ExprValue::Float(3.0));
    }

    // ── Wave 6: Group array aggregates ──

    #[test]
    fn gaggr_collects_values() {
        let mut acc = Accumulator::new(AggregateFunc::Aggr);
        acc.accumulate(&ExprValue::Int(10));
        acc.accumulate(&ExprValue::Int(20));
        acc.accumulate(&ExprValue::Int(30));
        match acc.finish() {
            ExprValue::Array(a) => {
                assert_eq!(a.shape, vec![3]);
                assert_eq!(
                    a.data,
                    vec![ExprValue::Int(10), ExprValue::Int(20), ExprValue::Int(30)]
                );
            }
            other => panic!("expected Array, got {other:?}"),
        }
    }

    #[test]
    fn growid_collects_row_ids() {
        let mut acc = Accumulator::new(AggregateFunc::RowId);
        acc.accumulate_row_id(0);
        acc.accumulate_row_id(3);
        acc.accumulate_row_id(7);
        match acc.finish() {
            ExprValue::Array(a) => {
                assert_eq!(a.shape, vec![3]);
                assert_eq!(
                    a.data,
                    vec![ExprValue::Int(0), ExprValue::Int(3), ExprValue::Int(7)]
                );
            }
            other => panic!("expected Array, got {other:?}"),
        }
    }

    #[test]
    fn ghist_basic() {
        let mut acc = Accumulator::new_hist(4, 0.0, 4.0);
        for v in [0.5, 1.5, 1.8, 2.1, 3.0, 3.9] {
            acc.accumulate(&ExprValue::Float(v));
        }
        match acc.finish() {
            ExprValue::Array(a) => {
                assert_eq!(a.shape, vec![4]);
                // Bins: [0,1) [1,2) [2,3) [3,4)
                // Values: 0.5→bin0, 1.5→bin1, 1.8→bin1, 2.1→bin2, 3.0→bin3, 3.9→bin3
                assert_eq!(
                    a.data,
                    vec![
                        ExprValue::Int(1),
                        ExprValue::Int(2),
                        ExprValue::Int(1),
                        ExprValue::Int(2)
                    ]
                );
            }
            other => panic!("expected Array, got {other:?}"),
        }
    }

    #[test]
    fn gaggr_empty() {
        let mut acc = Accumulator::new(AggregateFunc::Aggr);
        match acc.finish() {
            ExprValue::Array(a) => {
                assert_eq!(a.shape, vec![0]);
                assert!(a.data.is_empty());
            }
            other => panic!("expected empty Array, got {other:?}"),
        }
    }
}
