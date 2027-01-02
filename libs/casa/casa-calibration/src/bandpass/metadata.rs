// SPDX-License-Identifier: LGPL-3.0-or-later
//! Selected B-table channelization, including CASA's persisted width defects.
use super::{BandpassFrequencyInterval, BandpassSolveError};
use crate::solve::grouping::SelectedSolveRow;
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::{ChannelSelection, MeasurementSet, SubtableId};
use casa_tables::{Table, TableOptions};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

pub(crate) fn bin_widths(
    ms: &MeasurementSet,
    rows: &[SelectedSolveRow],
    interval: Option<BandpassFrequencyInterval>,
) -> Result<BTreeMap<i32, usize>, BandpassSolveError> {
    match interval {
        Some(BandpassFrequencyInterval::Channels(count)) => {
            if !count.is_finite() {
                return Err(metadata_error(format!(
                    "non-finite channel frequency interval: {count}"
                )));
            }
            if count > 1.0 {
                Ok(rows
                    .iter()
                    .map(|row| (row.data_spw_id, (count as usize).max(1)))
                    .collect())
            } else {
                Ok(BTreeMap::new())
            }
        }
        Some(BandpassFrequencyInterval::Hertz(hertz)) => {
            if !hertz.is_finite() || hertz <= 0.0 {
                return Err(metadata_error(format!(
                    "frequency interval must be finite and positive: {hertz} Hz"
                )));
            }
            bandwidth_bin_widths(ms, rows, hertz)
        }
        None => Ok(BTreeMap::new()),
    }
}

fn bandwidth_bin_widths(
    ms: &MeasurementSet,
    rows: &[SelectedSolveRow],
    hertz: f64,
) -> Result<BTreeMap<i32, usize>, BandpassSolveError> {
    let selected_spws: BTreeSet<i32> = rows.iter().map(|row| row.data_spw_id).collect();
    if selected_spws.is_empty() {
        return Ok(BTreeMap::new());
    }
    let fail = |reason: String| BandpassSolveError::UnsupportedConfiguration { reason };
    let window = ms
        .spectral_window()
        .map_err(|error| fail(error.to_string()))?;
    let mut widths = BTreeMap::new();
    for spw in selected_spws {
        let spw_row = usize::try_from(spw).map_err(|_| fail(format!("invalid SPW id {spw}")))?;
        let channels = window
            .chan_width(spw_row)
            .map_err(|error| fail(error.to_string()))?;
        let width = channels
            .first()
            .filter(|width| width.is_finite() && **width != 0.0)
            .ok_or_else(|| fail(format!("SPW {spw} has no valid first channel width")))?;
        widths.insert(spw, (hertz / width.abs()).floor().max(1.0) as usize);
    }
    // Once the layer is installed, even windows with a width of one use
    // the frequency averager's scalar weights for the time centroid.
    if widths.values().all(|&width| width == 1) {
        widths.clear();
    }
    Ok(widths)
}

pub(crate) fn write(
    path: &Path,
    solution_windows: &BTreeSet<i32>,
    channel_bin_widths: &BTreeMap<i32, usize>,
    selected_rows: &[SelectedSolveRow],
    combine_windows: bool,
) -> Result<(), BandpassSolveError> {
    let table = Table::open(TableOptions::new(path)).map_err(metadata_error)?;
    write_table(
        table,
        path,
        solution_windows,
        channel_bin_widths,
        selected_rows,
        combine_windows,
    )
}

pub(super) fn write_from_source(
    ms: &MeasurementSet,
    path: &Path,
    solution_windows: &BTreeSet<i32>,
    channel_bin_widths: &BTreeMap<i32, usize>,
    selected_rows: &[SelectedSolveRow],
    combine_windows: bool,
) -> Result<(), BandpassSolveError> {
    let table = ms
        .subtable(SubtableId::SpectralWindow)
        .ok_or_else(|| metadata_error("missing MeasurementSet SPECTRAL_WINDOW"))?
        .to_memory()
        .map_err(metadata_error)?;
    write_table(
        table,
        path,
        solution_windows,
        channel_bin_widths,
        selected_rows,
        combine_windows,
    )
}

fn write_table(
    mut table: Table,
    path: &Path,
    solution_windows: &BTreeSet<i32>,
    channel_bin_widths: &BTreeMap<i32, usize>,
    selected_rows: &[SelectedSolveRow],
    combine_windows: bool,
) -> Result<(), BandpassSolveError> {
    let selections = selected_rows
        .iter()
        .map(|row| (row.data_spw_id, row.channel_selection.as_ref()))
        .collect::<BTreeMap<_, _>>();
    let grid = |table: &Table, spw| {
        select_grid(
            table,
            spw as usize,
            selections.get(&spw).copied().flatten(),
            channel_bin_widths.get(&spw).copied().unwrap_or(1),
        )
    };
    let aggregate = if combine_windows && selections.len() > 1 {
        Some(combine_grids(selections.keys().copied(), |spw| {
            grid(&table, spw)
        })?)
    } else {
        None
    };
    for row in 0..table.row_count() {
        let spw = row as i32;
        let present = solution_windows.contains(&spw);
        table
            .cell_accessor_mut(row, "FLAG_ROW")
            .and_then(|mut c| c.set(Value::Scalar(ScalarValue::Bool(!present))))
            .map_err(metadata_error)?;
        if let Some((reference, combined)) = &aggregate {
            if *reference == spw {
                combined.write(&mut table, row)?;
            }
        } else if present {
            grid(&table, spw)?.write(&mut table, row)?;
        }
    }
    table.save(TableOptions::new(path)).map_err(metadata_error)
}

#[derive(Clone, Copy)]
pub(crate) enum GatherFrequencyLayout {
    Collapsed,
    WidthWeighted,
    Channelized(Option<BandpassFrequencyInterval>),
}

/// Check the frequency grid used by the gather and any append destination.
pub(crate) fn check_gather_frequency(
    ms: &MeasurementSet,
    destination: Option<&Path>,
    rows: &[SelectedSolveRow],
    layout: GatherFrequencyLayout,
    combine_windows: bool,
) -> Result<(), BandpassSolveError> {
    let existing = destination
        .map(|path| Table::open(TableOptions::new(path.join("SPECTRAL_WINDOW"))))
        .transpose()
        .map_err(metadata_error)?;
    let source = ms
        .subtable(casa_ms::schema::SubtableId::SpectralWindow)
        .ok_or_else(|| metadata_error("missing MeasurementSet SPECTRAL_WINDOW"))?;
    let selections = rows
        .iter()
        .map(|row| (row.data_spw_id, row.channel_selection.as_ref()))
        .collect::<BTreeMap<_, _>>();
    let widths = match layout {
        GatherFrequencyLayout::Channelized(interval) => bin_widths(ms, rows, interval)?,
        _ => BTreeMap::new(),
    };
    let grid = |spw: i32| {
        let spw_row =
            usize::try_from(spw).map_err(|_| metadata_error(format!("invalid SPW id {spw}")))?;
        let width = match layout {
            GatherFrequencyLayout::Collapsed => usize::MAX,
            GatherFrequencyLayout::WidthWeighted => 1,
            GatherFrequencyLayout::Channelized(_) => widths.get(&spw).copied().unwrap_or(1),
        };
        let grid = select_grid(source, spw_row, selections[&spw], width)?;
        if matches!(layout, GatherFrequencyLayout::WidthWeighted) {
            grid.collapse_weighted()
        } else {
            Ok(grid)
        }
    };
    let compare = |spw: i32, grid: ChannelGrid| -> Result<(), BandpassSolveError> {
        let Some(existing) = &existing else {
            return Ok(());
        };
        let row =
            usize::try_from(spw).map_err(|_| metadata_error(format!("invalid SPW id {spw}")))?;
        let scalar = |column| {
            existing
                .cell_accessor(row, column)
                .and_then(|cell| cell.scalar())
                .map_err(metadata_error)
        };
        if matches!(scalar("FLAG_ROW")?, ScalarValue::Bool(true)) {
            return Ok(());
        }
        let count = scalar("NUM_CHAN")?;
        let frequencies = existing
            .cell_accessor(row, "CHAN_FREQ")
            .and_then(|cell| cell.array())
            .map_err(metadata_error)?;
        let matches_grid = matches!(count, ScalarValue::Int32(n) if usize::try_from(*n) == Ok(grid.frequencies.len()))
            && matches!(frequencies, ArrayValue::Float64(values) if values.iter().copied().eq(grid.frequencies));
        if matches_grid {
            Ok(())
        } else {
            Err(metadata_error(format!(
                "frequency metadata differs for appended SPW {spw}"
            )))
        }
    };
    if combine_windows && selections.len() > 1 {
        let (spw, combined) = combine_grids(selections.keys().copied(), grid)?;
        compare(spw, combined)
    } else {
        for spw in selections.keys().copied() {
            compare(spw, grid(spw)?)?;
        }
        Ok(())
    }
}

fn combine_grids(
    mut selected: impl Iterator<Item = i32>,
    grid: impl Fn(i32) -> Result<ChannelGrid, BandpassSolveError>,
) -> Result<(i32, ChannelGrid), BandpassSolveError> {
    let reference = selected
        .next()
        .ok_or_else(|| metadata_error("Cannot combine empty spectral window list"))?;
    let first_grid = grid(reference)?;
    let channel_count = first_grid.frequencies.len();
    if channel_count == 0 {
        return Err(metadata_error("Cannot combine empty spectral windows"));
    }
    let mut grids = vec![first_grid];
    for spw in selected {
        let next = grid(spw)?;
        if next.frequencies.len() != channel_count {
            return Err(metadata_error(
                "Cannot combine spectral windows with different channel counts",
            ));
        }
        grids.push(next);
    }
    let frequency_offset = grids[0].frequencies[0];
    if !frequency_offset.is_finite() {
        return Err(metadata_error(
            "Cannot combine windows with non-finite channel frequencies",
        ));
    }
    let mut frequencies = Vec::with_capacity(channel_count);
    let mut widths = Vec::with_capacity(channel_count);
    let mut effective_bandwidths = Vec::with_capacity(channel_count);
    for index in 0..channel_count {
        let width_scale = grids
            .iter()
            .map(|g| g.widths[index])
            .fold(
                0.0_f64,
                |acc, w| if w.is_finite() { acc.max(w) } else { acc },
            );
        if !width_scale.is_finite() || width_scale <= 0.0 {
            return Err(metadata_error(
                "Cannot combine windows with invalid channel widths",
            ));
        }
        let mut weighted_freq = 0.0_f64;
        let mut weighted_width_sq = 0.0_f64;
        let mut scaled_bw = 0.0_f64;
        for g in &grids {
            let raw_width = g.widths[index];
            let raw_freq = g.frequencies[index];
            if !raw_width.is_finite() || raw_width < 0.0 || !raw_freq.is_finite() {
                return Err(metadata_error(
                    "Cannot combine windows with invalid channel widths",
                ));
            }
            let width = raw_width / width_scale;
            weighted_freq += (raw_freq - frequency_offset) * width;
            weighted_width_sq += width * width;
            scaled_bw += width;
        }
        if !scaled_bw.is_finite() || scaled_bw <= 0.0 {
            return Err(metadata_error(
                "Cannot combine windows with invalid channel widths",
            ));
        }
        let combined_freq = weighted_freq / scaled_bw + frequency_offset;
        let combined_width = weighted_width_sq / scaled_bw * width_scale;
        let combined_ebw = scaled_bw * width_scale;
        if !combined_freq.is_finite() || !combined_width.is_finite() || !combined_ebw.is_finite() {
            return Err(metadata_error(
                "Combined spectral window metadata is non-finite",
            ));
        }
        frequencies.push(combined_freq);
        widths.push(combined_width);
        effective_bandwidths.push(combined_ebw);
    }
    Ok((
        reference,
        ChannelGrid {
            frequencies,
            widths,
            effective_bandwidths,
        },
    ))
}

struct ChannelGrid {
    frequencies: Vec<f64>,
    widths: Vec<f64>,
    effective_bandwidths: Vec<f64>,
}

fn select_grid(
    table: &Table,
    row: usize,
    selection: Option<&ChannelSelection>,
    bin_width: usize,
) -> Result<ChannelGrid, BandpassSolveError> {
    if bin_width == 0 {
        return Err(metadata_error("channel bin width must be positive"));
    }
    let array = |column| -> Result<Vec<f64>, BandpassSolveError> {
        let ArrayValue::Float64(values) = table
            .cell_accessor(row, column)
            .and_then(|c| c.array())
            .map_err(metadata_error)?
        else {
            return Err(metadata_error(format!("SPW {row} {column} is not Float64")));
        };
        Ok(values.iter().copied().collect())
    };
    let frequencies = array("CHAN_FREQ")?;
    let widths = array("CHAN_WIDTH")?;
    if frequencies.len() != widths.len() {
        return Err(metadata_error("SPW channel width shape mismatch"));
    }
    let channels = crate::solve::grouping::selected_channels(selection, frequencies.len())?;
    if channels
        .iter()
        .any(|&channel| !frequencies[channel].is_finite() || !widths[channel].is_finite())
    {
        return Err(metadata_error(format!(
            "SPW {row} has non-finite channel frequencies or widths"
        )));
    }
    let bins = channels.chunks(bin_width);
    let frequencies = average_frequencies(&frequencies, &channels, bin_width);
    let widths = bins
        .map(|bin| {
            bin.iter()
                .map(|&channel| widths[channel].abs())
                .sum::<f64>()
        })
        .collect::<Vec<_>>();
    if frequencies.iter().any(|v| !v.is_finite()) || widths.iter().any(|v| !v.is_finite()) {
        return Err(metadata_error(format!(
            "SPW {row} binned channel grid is non-finite"
        )));
    }
    Ok(ChannelGrid {
        frequencies,
        effective_bandwidths: widths.clone(),
        widths,
    })
}

pub(super) fn average_frequencies(
    frequencies: &[f64],
    channels: &[usize],
    bin_width: usize,
) -> Vec<f64> {
    let bin_width = bin_width.max(1);
    channels
        .chunks(bin_width)
        .map(|bin| bin.iter().map(|&channel| frequencies[channel]).sum::<f64>() / bin.len() as f64)
        .collect()
}

impl ChannelGrid {
    fn collapse_weighted(self) -> Result<Self, BandpassSolveError> {
        let width = self.widths.iter().sum::<f64>();
        let first = self
            .frequencies
            .first()
            .copied()
            .ok_or_else(|| metadata_error("empty frequency grid"))?;
        if !first.is_finite() || !width.is_finite() || width <= 0.0 {
            return Err(metadata_error("invalid total channel width"));
        }
        let offset = self
            .frequencies
            .iter()
            .zip(&self.widths)
            .map(|(frequency, width)| (frequency - first) * width)
            .sum::<f64>();
        let collapsed = first + offset / width;
        if !offset.is_finite() || !collapsed.is_finite() {
            return Err(metadata_error("collapsed frequency grid is non-finite"));
        }
        Ok(Self {
            frequencies: vec![collapsed],
            widths: vec![width],
            effective_bandwidths: vec![width],
        })
    }

    fn write(&self, table: &mut Table, row: usize) -> Result<(), BandpassSolveError> {
        let count = i32::try_from(self.frequencies.len())
            .map_err(|_| metadata_error("channel count exceeds i32"))?;
        let total: f64 = self.frequencies.iter().sum();
        if !total.is_finite() {
            return Err(metadata_error("SPW frequency sum is non-finite"));
        }
        // SolvableVisCal::setCTFrequencies aliases resolution to frequency
        // and sums frequencies as bandwidth. CASA requires exact agreement
        // when appending; these fields are not used to apply the solutions.
        for (column, values) in [
            ("CHAN_FREQ", &self.frequencies),
            ("RESOLUTION", &self.frequencies),
            ("CHAN_WIDTH", &self.widths),
            ("EFFECTIVE_BW", &self.effective_bandwidths),
        ] {
            table
                .cell_accessor_mut(row, column)
                .and_then(|mut c| c.set(Value::Array(ArrayValue::from_f64_vec(values.clone()))))
                .map_err(metadata_error)?;
        }
        for (column, value) in [
            ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(count))),
            (
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(total)),
            ),
        ] {
            table
                .cell_accessor_mut(row, column)
                .and_then(|mut c| c.set(value))
                .map_err(metadata_error)?;
        }
        Ok(())
    }
}

fn metadata_error(error: impl std::fmt::Display) -> BandpassSolveError {
    BandpassSolveError::UnsupportedConfiguration {
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use casa_tables::{ColumnSchema, TableSchema};

    fn spw_table(rows: &[(Vec<f64>, Vec<f64>)]) -> Table {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("CHAN_WIDTH", PrimitiveType::Float64, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for (freqs, widths) in rows {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new(
                        "CHAN_FREQ",
                        Value::Array(ArrayValue::from_f64_vec(freqs.clone())),
                    ),
                    RecordField::new(
                        "CHAN_WIDTH",
                        Value::Array(ArrayValue::from_f64_vec(widths.clone())),
                    ),
                ]))
                .unwrap();
        }
        table
    }

    fn dummy_row(spw: i32) -> SelectedSolveRow {
        SelectedSolveRow {
            row_index: 0,
            array_id: 0,
            field_id: 0,
            observation_id: 0,
            data_desc_id: spw,
            data_spw_id: spw,
            channel_selection: None,
            antenna1: 0,
            antenna2: 1,
            time_seconds: 0.0,
            time_centroid_seconds: 0.0,
            interval_seconds: 1.0,
            scan_number: 1,
            flag_row: false,
        }
    }

    #[test]
    fn bin_widths_rejects_nonfinite_and_ignores_invalid_unselected_spw() {
        let root = crate::solve::observation_gain::tests::trial_ms();
        let ms_path = root.path().join("ms_trial.ms");
        // Append an unselected SPW 1 whose CHAN_WIDTH is all zero (invalid).
        {
            let spw_path = ms_path.join("SPECTRAL_WINDOW");
            let mut tbl = Table::open(TableOptions::new(&spw_path)).unwrap();
            let row = tbl.rows().unwrap()[0].clone();
            tbl.add_row(row).unwrap();
            let count = match tbl.cell_accessor(0, "CHAN_WIDTH").unwrap().array().unwrap() {
                ArrayValue::Float64(v) => v.len(),
                _ => panic!("expected Float64 CHAN_WIDTH"),
            };
            tbl.cell_accessor_mut(1, "CHAN_WIDTH")
                .and_then(|mut c| c.set(Value::Array(ArrayValue::from_f64_vec(vec![0.0; count]))))
                .unwrap();
            tbl.save(TableOptions::new(&spw_path)).unwrap();
        }
        let ms = MeasurementSet::open(&ms_path).unwrap();
        let selected = [dummy_row(0)];
        let spw0_width = ms.spectral_window().unwrap().chan_width(0).unwrap()[0].abs();

        // Selecting only SPW 0 succeeds despite unselected SPW 1 having zero width.
        let widths = bin_widths(
            &ms,
            &selected,
            Some(BandpassFrequencyInterval::Hertz(2.0 * spw0_width)),
        )
        .unwrap();
        assert_eq!(widths, BTreeMap::from([(0, 2)]));

        // Selecting SPW 1 still rejects its zero channel width.
        assert!(
            bin_widths(
                &ms,
                &[dummy_row(1)],
                Some(BandpassFrequencyInterval::Hertz(2.0 * spw0_width)),
            )
            .is_err()
        );

        // Non-finite or non-positive frequency intervals are rejected.
        for bad in [
            BandpassFrequencyInterval::Channels(f64::NAN),
            BandpassFrequencyInterval::Channels(f64::INFINITY),
            BandpassFrequencyInterval::Hertz(f64::NAN),
            BandpassFrequencyInterval::Hertz(f64::INFINITY),
            BandpassFrequencyInterval::Hertz(0.0),
            BandpassFrequencyInterval::Hertz(-1.0e6),
        ] {
            assert!(bin_widths(&ms, &selected, Some(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn combine_grids_guards_empty_zero_width_overflow_and_nonfinite_inputs() {
        // Empty grid returns Err instead of panicking.
        let empty = combine_grids([0, 1].into_iter(), |_| {
            Ok(ChannelGrid {
                frequencies: vec![],
                widths: vec![],
                effective_bandwidths: vec![],
            })
        });
        assert!(empty.is_err());

        // Zero width in SPW 0 channel 0 must not poison combination when SPW 1 has valid width.
        let (_, combined) = combine_grids([0, 1].into_iter(), |spw| {
            Ok(if spw == 0 {
                ChannelGrid {
                    frequencies: vec![100.0e9, 100.001e9],
                    widths: vec![0.0, 1.0e6],
                    effective_bandwidths: vec![0.0, 1.0e6],
                }
            } else {
                ChannelGrid {
                    frequencies: vec![100.030e9, 100.031e9],
                    widths: vec![2.0e6, 2.0e6],
                    effective_bandwidths: vec![2.0e6, 2.0e6],
                }
            })
        })
        .unwrap();
        assert_eq!(combined.frequencies[0], 100.030e9);
        assert_eq!(combined.widths[0], 2.0e6);
        assert!((combined.frequencies[1] - 100.021e9).abs() < 1e-6);

        // Huge finite widths stay finite via per-channel normalization.
        let (_, huge) = combine_grids([0, 1].into_iter(), |spw| {
            let w = if spw == 0 { 1.0e200 } else { 2.0e200 };
            Ok(ChannelGrid {
                frequencies: vec![1.0e9 + spw as f64 * 3.0e6],
                widths: vec![w],
                effective_bandwidths: vec![w],
            })
        })
        .unwrap();
        assert!(huge.frequencies[0].is_finite());
        assert!(huge.widths[0].is_finite());

        // Non-finite frequency is rejected.
        let bad_freq = combine_grids([0, 1].into_iter(), |spw| {
            Ok(ChannelGrid {
                frequencies: vec![if spw == 0 { f64::NAN } else { 100.0e9 }],
                widths: vec![1.0e6],
                effective_bandwidths: vec![1.0e6],
            })
        });
        assert!(bad_freq.is_err());
    }

    #[test]
    fn select_grid_and_collapse_guard_zero_bin_width_and_nonfinite() {
        let valid = spw_table(&[(vec![100.0e9, 101.0e9], vec![1.0e6, 1.0e6])]);
        assert!(select_grid(&valid, 0, None, 0).is_err());
        assert_eq!(
            average_frequencies(&[100.0e9, 101.0e9], &[0, 1], 0).len(),
            2
        );

        let nan_freq = spw_table(&[(vec![100.0e9, f64::NAN], vec![1.0e6, 1.0e6])]);
        assert!(select_grid(&nan_freq, 0, None, 1).is_err());

        let bad_collapse = ChannelGrid {
            frequencies: vec![100.0e9, f64::INFINITY],
            widths: vec![1.0e6, 1.0e6],
            effective_bandwidths: vec![1.0e6, 1.0e6],
        }
        .collapse_weighted();
        assert!(bad_collapse.is_err());
    }
}
