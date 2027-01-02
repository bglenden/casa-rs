// SPDX-License-Identifier: LGPL-3.0-or-later
//! Frequency-domain `contsub` fits supplied to the ordinary MS transform.

use std::collections::{BTreeMap, HashMap};

use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::{MeasurementSet, MsSelection, ResolvedMsSelectionRow};
use casa_mstransform::{PreparedTransformInputView, TransformInputColumns, TransformInputView};
use casa_tables::{RequiredScalarColumnValues, Table, TableError};
use ndarray::{Array2, ArrayD, Ix2, ShapeBuilder};

use super::fit::{ComplexPolynomial, MAX_CONTINUUM_ORDER};
use crate::session::resolve_casa_calibration_selection;

/// The input transformation of the historical named-output `ms.contsub`.
/// The MS transform applies subsequent selection, ID remapping and publication.
#[derive(Debug, Clone)]
pub struct LegacyContinuumTransform {
    /// Visibility column whose complex fitted spectrum is removed.
    pub column: &'static str,
    /// Degree of the fitted continuum polynomial.
    pub order: usize,
    /// Spectral windows and channels used to estimate the continuum.
    pub fit_spw: String,
    /// Union of the fit and output windows, plus the shared row selectors.
    pub union: MsSelection,
    /// Which axes to move after integration time in the grouping order.
    pub combine: String,
}

impl TransformInputView for LegacyContinuumTransform {
    fn order_output_rows(
        &self,
        input: &MeasurementSet,
        rows: &mut [ResolvedMsSelectionRow],
    ) -> Result<(), TableError> {
        let ordered: Vec<_> = grouped_rows(input.main_table(), rows, &self.combine)?
            .into_iter()
            .flatten()
            .map(|slot| rows[slot].clone())
            .collect();
        rows.clone_from_slice(&ordered);
        Ok(())
    }

    fn prepare<'a>(
        &self,
        input: &'a MeasurementSet,
        rows: &[ResolvedMsSelectionRow],
        _: &BTreeMap<i32, &[usize]>,
    ) -> Result<Box<dyn PreparedTransformInputView + 'a>, TableError> {
        if self.order > MAX_CONTINUUM_ORDER {
            return Err(error(format!(
                "fitorder {} exceeds maximum supported polynomial degree {MAX_CONTINUUM_ORDER}",
                self.order
            )));
        }
        let selected = resolve_casa_calibration_selection(input, &self.union)
            .map_err(error)?
            .selected_rows;
        let (grid, domain) = FitGrid::read(input, self, &selected)?;
        let groups = grouped_rows(input.main_table(), &selected, &self.combine)?;
        let output = rows
            .iter()
            .map(|row| row.row_index)
            .collect::<std::collections::HashSet<_>>();
        let mut model = HashMap::with_capacity(output.len());
        let mut estimates = Vec::new();
        for group in groups {
            if group
                .iter()
                .all(|&position| !output.contains(&selected[position].row_index))
            {
                continue;
            }
            let coefficients =
                fit_group(input.main_table(), self, &selected, &group, &grid, domain)?;
            let index = estimates.len();
            for &slot in &group {
                let row = &selected[slot];
                if output.contains(&row.row_index) {
                    model.insert(
                        row.row_index,
                        (index, row.spectral_window_id, baseline(row)),
                    );
                }
            }
            estimates.push(coefficients);
        }
        Ok(Box::new(Residuals {
            column: self.column,
            domain,
            grid,
            model,
            estimates,
        }))
    }

    fn additional_bytes_per_sample(&self) -> usize {
        2 * std::mem::size_of::<Complex32>()
    }

    fn provides(&self, _input: &MeasurementSet, _column: &str) -> bool {
        false
    }
}

struct Window {
    frequencies: Vec<f64>,
    channels: Vec<usize>,
}

struct FitGrid(BTreeMap<i32, Window>);

#[derive(Clone, Copy)]
struct FrequencyDomain {
    midpoint: f64,
    half_span: f64,
}

impl FrequencyDomain {
    fn from_bounds(low: f64, high: f64) -> Result<Self, TableError> {
        if !low.is_finite() || !high.is_finite() || low > high {
            return Err(error("The continuum fitter must first be initialized."));
        }
        let midpoint = 0.5 * low + 0.5 * high;
        let half_span = 0.5 * high - 0.5 * low;
        if !midpoint.is_finite() || !half_span.is_finite() {
            return Err(error("CHAN_FREQ range overflows finite frequency domain"));
        }
        Ok(Self {
            midpoint,
            half_span,
        })
    }

    fn coordinate(self, frequency: f64) -> f64 {
        if self.half_span == 0.0 {
            0.0
        } else {
            (frequency - self.midpoint) / self.half_span
        }
    }
}

impl FitGrid {
    fn read(
        input: &MeasurementSet,
        options: &LegacyContinuumTransform,
        selected: &[ResolvedMsSelectionRow],
    ) -> Result<(Self, FrequencyDomain), TableError> {
        let windows = input.spectral_window().map_err(error)?;
        let fit = input
            .resolve_spw_selector(if options.fit_spw.is_empty() {
                "*"
            } else {
                &options.fit_spw
            })
            .map_err(error)?;
        let mut grid = BTreeMap::<i32, Window>::new();
        for row in selected {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                grid.entry(row.spectral_window_id)
            {
                let spw_idx = usize::try_from(row.spectral_window_id).map_err(error)?;
                let frequencies = windows.chan_freq(spw_idx).map_err(error)?;
                if frequencies.iter().any(|frequency| !frequency.is_finite()) {
                    return Err(error("CHAN_FREQ must contain finite frequencies"));
                }
                entry.insert(Window {
                    frequencies,
                    channels: Vec::new(),
                });
            }
        }
        for selection in fit.channel_list() {
            let Ok(spw_id) = i32::try_from(selection.spw_id) else {
                continue;
            };
            if let Some(window) = grid.get_mut(&spw_id)
                && let Some(channels) = selection.channels()
            {
                for channel in channels {
                    if channel >= window.frequencies.len() {
                        return Err(error(format!(
                            "channel {channel} exceeds spectral window {spw_id} ({} channels)",
                            window.frequencies.len()
                        )));
                    }
                    window.channels.push(channel);
                }
            }
        }
        let mut bounds = [f64::INFINITY, f64::NEG_INFINITY];
        for window in grid
            .values_mut()
            .filter(|window| !window.channels.is_empty())
        {
            window.channels.sort_unstable();
            window.channels.dedup();
            for &frequency in &window.frequencies {
                bounds[0] = bounds[0].min(frequency);
                bounds[1] = bounds[1].max(frequency);
            }
        }
        let domain = FrequencyDomain::from_bounds(bounds[0], bounds[1])?;
        Ok((Self(grid), domain))
    }
}

type Baseline = (i32, i32);
type Coefficients = HashMap<Baseline, Vec<ComplexPolynomial>>;
type Samples = BTreeMap<Baseline, Vec<Vec<(f64, Complex32, f64)>>>;
type AveragingKey = (Baseline, i32, i32);

fn baseline(row: &ResolvedMsSelectionRow) -> Baseline {
    (row.antenna1_id, row.antenna2_id)
}

fn grouped_rows(
    table: &Table,
    rows: &[ResolvedMsSelectionRow],
    combine: &str,
) -> Result<Vec<Vec<usize>>, TableError> {
    let ids = rows.iter().map(|row| row.row_index).collect::<Vec<_>>();
    let columns = ["ARRAY_ID", "SCAN_NUMBER", "STATE_ID", "OBSERVATION_ID"];
    let mut metadata = table.required_scalar_columns_owned_for_rows(&columns, &ids)?;
    let mut ints = |name| match metadata.remove(name) {
        Some(RequiredScalarColumnValues::Int32(ids)) => Ok(ids),
        _ => Err(error(format!("{name} must contain integer cells"))),
    };
    let arrays = ints("ARRAY_ID")?;
    let scans = ints("SCAN_NUMBER")?;
    let states = ints("STATE_ID")?;
    let observations = ints("OBSERVATION_ID")?;
    let combine = combine.to_ascii_lowercase();
    let includes = ["scan", "state", "spw", "obs"].map(|axis| !combine.contains(axis));
    let keys: Vec<_> = (0..rows.len())
        .map(|position| {
            let row = &rows[position];
            let scan = scans[position];
            let state = states[position];
            let observation = observations[position];
            let ddid = row.data_desc_id;
            let watch = |axis: usize, id| if includes[axis] { id } else { 0 };
            let after = |axis: usize, id| if includes[axis] { 0 } else { id };
            (
                [
                    arrays[position],
                    watch(0, scan),
                    watch(1, state),
                    row.field_id,
                    watch(2, ddid),
                ],
                row.time_mjd_seconds,
                [
                    watch(3, observation),
                    after(0, scan),
                    after(1, state),
                    after(2, ddid),
                    after(3, observation),
                ],
                row.row_index,
            )
        })
        .collect();
    let mut order = (0..rows.len()).collect::<Vec<_>>();
    order.sort_unstable_by(|&a, &b| {
        let a = &keys[a];
        let b = &keys[b];
        a.0.cmp(&b.0)
            .then_with(|| a.1.total_cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
    });
    // Keep non-combined axes (array, field, and uncombined scan/state/spw)
    // separated even when adjacent groups share a boundary timestamp.
    Ok(order
        .chunk_by(|&a, &b| {
            keys[a].0 == keys[b].0 && rows[a].time_mjd_seconds == rows[b].time_mjd_seconds
        })
        .map(<[usize]>::to_vec)
        .collect())
}

fn fit_group(
    table: &Table,
    options: &LegacyContinuumTransform,
    rows: &[ResolvedMsSelectionRow],
    slots: &[usize],
    fit: &FitGrid,
    domain: FrequencyDomain,
) -> Result<Coefficients, TableError> {
    let windows = slots
        .iter()
        .map(|&slot| &rows[slot])
        .filter(|row| !fit.0[&row.spectral_window_id].channels.is_empty())
        .collect::<Vec<_>>();
    if windows.is_empty() {
        return Err(error("The continuum fitter must first be initialized."));
    }
    let fitting = windows
        .into_iter()
        .filter(|row| !row.flag_row)
        .collect::<Vec<_>>();
    if fitting.is_empty() {
        return Ok(HashMap::new());
    }
    let ids = fitting.iter().map(|row| row.row_index).collect::<Vec<_>>();
    let data = array_cells(table, options.column, &ids)?;
    let flags = array_cells(table, "FLAG", &ids)?;
    let weights = array_cells(table, "WEIGHT", &ids)?;
    let mut averages = BTreeMap::new();
    for (((row, data), flags), weight) in fitting.into_iter().zip(data).zip(flags).zip(weights) {
        let key = (baseline(row), row.spectral_window_id, row.field_id);
        accumulate_row(
            &mut averages,
            key,
            &fit.0[&row.spectral_window_id],
            (data, flags, weight),
        )?;
    }
    let mut group = Samples::new();
    for ((baseline, window, _), average) in averages {
        average.add_to_fit(&mut group, baseline, &fit.0[&window], domain)?;
    }
    let terms = options.order.saturating_add(1);
    Ok(group
        .into_iter()
        .map(|(baseline, samples)| {
            let fits = samples
                .into_iter()
                .map(|hand| ComplexPolynomial::fit(hand.into_iter(), terms))
                .collect();
            (baseline, fits)
        })
        .collect())
}

type FitCells = (Option<ArrayValue>, Option<ArrayValue>, Option<ArrayValue>);

fn accumulate_row(
    groups: &mut BTreeMap<AveragingKey, WindowAverage>,
    key: AveragingKey,
    window: &Window,
    (data, flags, weight): FitCells,
) -> Result<(), TableError> {
    let (
        Some(ArrayValue::Complex32(data)),
        Some(ArrayValue::Bool(flags)),
        Some(ArrayValue::Float32(weight)),
    ) = (data, flags, weight)
    else {
        return Err(error(
            "continuum fitting requires complex data, FLAG and WEIGHT",
        ));
    };
    let data = data.into_dimensionality::<Ix2>().map_err(error)?;
    let flags = flags.into_dimensionality::<Ix2>().map_err(error)?;
    if data.shape() != flags.shape()
        || weight.ndim() != 1
        || data.nrows() != weight.len()
        || data.ncols() != window.frequencies.len()
        || weight.is_empty()
    {
        return Err(error(
            "continuum fitting received a different channel or correlation shape",
        ));
    }
    let average = groups
        .entry(key)
        .or_insert_with(|| WindowAverage::new(data.dim()));
    if average.sum.dim() != data.dim() {
        return Err(error(
            "continuum fitting received different shapes for an averaged baseline",
        ));
    }
    let mut good = false;
    for (channel, flags) in flags.columns().into_iter().enumerate() {
        if flags.iter().all(|&flag| !flag) {
            good = true;
            average.unflagged[channel] = true;
            for (hand, (&value, &weight)) in
                data.column(channel).iter().zip(weight.iter()).enumerate()
            {
                if weight.is_finite() && weight > 0.0 && value.is_finite() {
                    let w = f64::from(weight);
                    average.sum[[hand, channel]] +=
                        Complex64::new(f64::from(value.re), f64::from(value.im)) * w;
                }
            }
        }
    }
    if good {
        for (sum, &weight) in average.weights.iter_mut().zip(weight.iter()) {
            if weight.is_finite() && weight > 0.0 {
                *sum += f64::from(weight);
            }
        }
    }
    Ok(())
}

// The old VisBuffAccumulator maintains a weight per hand of a baseline,
// not per channel. Any unflagged channel contributes the row's weight to
// that baseline before the continuum channel mask is applied.
struct WindowAverage {
    sum: Array2<Complex64>,
    weights: Vec<f64>,
    unflagged: Vec<bool>,
}

impl WindowAverage {
    fn new((hands, channels): (usize, usize)) -> Self {
        Self {
            sum: Array2::zeros((hands, channels).f()),
            weights: vec![0.0; hands],
            unflagged: vec![false; channels],
        }
    }

    fn add_to_fit(
        self,
        group: &mut Samples,
        baseline: Baseline,
        window: &Window,
        domain: FrequencyDomain,
    ) -> Result<(), TableError> {
        let row_weight = 0.5 * self.weights[0] + 0.5 * self.weights[self.weights.len() - 1];
        if !row_weight.is_finite() || row_weight <= 0.0 || self.sum.ncols() == 0 {
            return Ok(());
        }
        let samples = group
            .entry(baseline)
            .or_insert_with(|| vec![Vec::new(); self.weights.len()]);
        if samples.len() != self.weights.len() {
            return Err(error(
                "continuum fitting cannot combine unequal correlation counts",
            ));
        }
        for &channel in &window.channels {
            if channel >= self.unflagged.len()
                || channel >= window.frequencies.len()
                || !self.unflagged[channel]
            {
                continue;
            }
            let frequency = domain.coordinate(window.frequencies[channel]);
            for (hand, &weight) in self.weights.iter().enumerate() {
                let observed = if weight.is_finite() && weight > 0.0 {
                    let mean = self.sum[[hand, channel]] / weight;
                    let value = Complex32::new(mean.re as f32, mean.im as f32);
                    if value.is_finite() {
                        value
                    } else {
                        Complex32::ZERO
                    }
                } else {
                    Complex32::ZERO
                };
                let weight = if (1e-20..=1e20).contains(&weight) {
                    weight
                } else {
                    1.0
                };
                samples[hand].push((frequency, observed, weight / self.sum.ncols() as f64));
            }
        }
        Ok(())
    }
}

struct Residuals {
    column: &'static str,
    domain: FrequencyDomain,
    grid: FitGrid,
    model: HashMap<usize, (usize, i32, Baseline)>,
    estimates: Vec<Coefficients>,
}

impl PreparedTransformInputView for Residuals {
    fn read(
        &self,
        input: &Table,
        rows: &[usize],
        columns: &[&str],
    ) -> Result<TransformInputColumns, TableError> {
        let mut output = BTreeMap::new();
        if columns.contains(&self.column) {
            let mut cells = array_cells(input, self.column, rows)?;
            for (&row, cell) in rows.iter().zip(&mut cells) {
                if let Some(ArrayValue::Complex32(data)) = cell {
                    self.subtract(row, data)?;
                }
            }
            output.insert(self.column, cells);
        }
        if columns.contains(&"FLAG") {
            let mut cells = array_cells(input, "FLAG", rows)?;
            for (&row, cell) in rows.iter().zip(&mut cells) {
                if let Some(ArrayValue::Bool(flags)) = cell {
                    self.flag_missing_fit(row, flags)?;
                }
            }
            output.insert("FLAG", cells);
        }
        if self.column != "DATA" && columns.contains(&"SIGMA") {
            let mut sigmas = array_cells(input, "WEIGHT", rows)?;
            for sigma in &mut sigmas {
                let Some(ArrayValue::Float32(weight)) = sigma else {
                    return Err(error("continuum fitting requires float32 WEIGHT"));
                };
                weight.mapv_inplace(|weight| {
                    if weight.is_finite() && weight > 0.0 {
                        f64::from(weight).sqrt().recip() as f32
                    } else {
                        f32::MAX
                    }
                });
            }
            output.insert("SIGMA", sigmas);
        }
        Ok(output)
    }
}

impl Residuals {
    fn flag_missing_fit(&self, row: usize, flags: &mut ArrayD<bool>) -> Result<(), TableError> {
        let Some(&(group, _, baseline)) = self.model.get(&row) else {
            return Ok(());
        };
        let Some(coefficients) = self.estimates[group].get(&baseline) else {
            flags.fill(true);
            return Ok(());
        };
        let mut flags = flags
            .view_mut()
            .into_dimensionality::<Ix2>()
            .map_err(error)?;
        if flags.nrows() != coefficients.len() {
            return Err(error("continuum fit and output flag axes disagree"));
        }
        for (mut hand, fit) in flags.rows_mut().into_iter().zip(coefficients) {
            if !fit.is_defined() {
                hand.fill(true);
            }
        }
        Ok(())
    }

    fn subtract(&self, row: usize, data: &mut ArrayD<Complex32>) -> Result<(), TableError> {
        let Some(&(group, window, baseline)) = self.model.get(&row) else {
            return Ok(());
        };
        let Some(coefficients) = self.estimates[group].get(&baseline) else {
            return Ok(());
        };
        let mut data = data
            .view_mut()
            .into_dimensionality::<Ix2>()
            .map_err(error)?;
        let frequencies = &self.grid.0[&window].frequencies;
        if data.nrows() != coefficients.len() || data.ncols() != frequencies.len() {
            return Err(error("continuum fit and output visibility axes disagree"));
        }
        for (hand, fit) in coefficients.iter().enumerate() {
            if !fit.is_defined() {
                continue;
            }
            for (channel, &frequency) in frequencies.iter().enumerate() {
                data[[hand, channel]] -= fit.at(self.domain.coordinate(frequency));
            }
        }
        Ok(())
    }
}

fn array_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
) -> Result<Vec<Option<ArrayValue>>, TableError> {
    table
        .column_accessor(name)?
        .array_cells_owned_uncached(rows)
}

fn error(error: impl std::fmt::Display) -> TableError {
    TableError::Storage(error.to_string())
}

#[cfg(test)]
mod tests {
    use ndarray::{arr1, array};

    use crate::solve::observation_gain::tests::trial_ms;

    use super::*;

    #[test]
    fn grouped_rows_separates_uncombined_spws_at_shared_boundary_timestamp() {
        let root = trial_ms();
        let ms = MeasurementSet::open(root.path().join("ms_trial.ms")).unwrap();
        let mut rows = resolve_casa_calibration_selection(&ms, &MsSelection::default())
            .unwrap()
            .selected_rows;
        assert!(rows.len() >= 2);
        rows.truncate(2);
        rows[0].data_desc_id = 0;
        rows[1].data_desc_id = 1;
        rows[0].time_mjd_seconds = 5.0e9;
        rows[1].time_mjd_seconds = 5.0e9;

        // Without combine="spw", distinct DDIDs sharing a timestamp stay separate.
        let uncombined = grouped_rows(ms.main_table(), &rows, "").unwrap();
        assert_eq!(uncombined.len(), 2);

        // With combine="spw" (case-insensitive), matching timestamps merge.
        let combined = grouped_rows(ms.main_table(), &rows, "SPW").unwrap();
        assert_eq!(combined.len(), 1);
        assert_eq!(combined[0].len(), 2);
    }

    #[test]
    fn frequency_domain_rejects_non_finite_and_handles_extreme_bounds() {
        assert!(FrequencyDomain::from_bounds(f64::NAN, 1.0).is_err());
        assert!(FrequencyDomain::from_bounds(f64::INFINITY, f64::NEG_INFINITY).is_err());
        assert!(FrequencyDomain::from_bounds(2.0, 1.0).is_err());

        // Single-channel window maps to 0.0 without dividing by zero.
        let single = FrequencyDomain::from_bounds(1.4e9, 1.4e9).unwrap();
        assert_eq!(single.coordinate(1.4e9), 0.0);

        // Large bounds near f64::MAX do not overflow midpoint.
        let large = FrequencyDomain::from_bounds(1.0e308, 1.5e308).unwrap();
        assert!((large.coordinate(1.0e308) - (-1.0)).abs() < 1e-12);
        assert!((large.coordinate(1.5e308) - 1.0).abs() < 1e-12);
    }

    #[test]
    fn window_average_guards_nan_weights_zero_weight_nan_data_and_f32_overflow() {
        let window = Window {
            frequencies: vec![1.0e9, 1.01e9],
            channels: vec![0, 1],
        };
        let domain = FrequencyDomain::from_bounds(1.0e9, 1.01e9).unwrap();
        let mut groups = BTreeMap::new();
        let key = ((0, 1), 0, 0);

        let big_data = ArrayValue::Complex32(
            array![
                [Complex32::new(1.0e20, 0.0), Complex32::new(1.0e20, 0.0)],
                [Complex32::new(2.0e20, 0.0), Complex32::new(2.0e20, 0.0)]
            ]
            .into_dyn(),
        );
        let unflagged = ArrayValue::Bool(array![[false, false], [false, false]].into_dyn());
        let big_wt = ArrayValue::Float32(arr1(&[1.0e20_f32, 1.0e20_f32]).into_dyn());
        accumulate_row(
            &mut groups,
            key,
            &window,
            (Some(big_data), Some(unflagged.clone()), Some(big_wt)),
        )
        .unwrap();

        let nan_data = ArrayValue::Complex32(
            array![
                [Complex32::new(f32::NAN, 0.0), Complex32::new(f32::NAN, 0.0)],
                [Complex32::new(f32::NAN, 0.0), Complex32::new(f32::NAN, 0.0)]
            ]
            .into_dyn(),
        );
        let zero_wt = ArrayValue::Float32(arr1(&[0.0_f32, f32::NAN]).into_dyn());
        accumulate_row(
            &mut groups,
            key,
            &window,
            (Some(nan_data), Some(unflagged), Some(zero_wt)),
        )
        .unwrap();

        let mut samples = Samples::new();
        groups
            .remove(&key)
            .unwrap()
            .add_to_fit(&mut samples, (0, 1), &window, domain)
            .unwrap();
        let hand0 = &samples[&(0, 1)][0];
        assert_eq!(hand0.len(), 2);
        assert!((hand0[0].1.re - 1.0e20).abs() / 1.0e20 < 1e-6);

        // NaN row_weight in WindowAverage must not slip through add_to_fit.
        let mut nan_avg = WindowAverage::new((2, 2));
        nan_avg.weights = vec![f64::NAN, 1.0];
        nan_avg.unflagged = vec![true, true];
        let mut out = Samples::new();
        nan_avg
            .add_to_fit(&mut out, (0, 2), &window, domain)
            .unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn legacy_continuum_transform_rejects_excessive_order() {
        let root = trial_ms();
        let ms = MeasurementSet::open(root.path().join("ms_trial.ms")).unwrap();
        let transform = LegacyContinuumTransform {
            column: "DATA",
            order: MAX_CONTINUUM_ORDER + 1,
            fit_spw: "*".into(),
            union: MsSelection::default(),
            combine: String::new(),
        };
        assert!(transform.prepare(&ms, &[], &BTreeMap::new()).is_err());
    }
}
