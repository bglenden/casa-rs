// SPDX-License-Identifier: LGPL-3.0-or-later
//! Select and order the rows and frequency axes of a random-groups export.

use std::collections::{BTreeMap, BTreeSet};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::{RequiredScalarColumnValues, Table, TableOptions};

use super::invalid;
use super::uvfits_export::UvFitsExportOptions;
use crate::selection::MsSelectionIndices;
use crate::{MeasurementSet, MsError, MsResult, SubtableId};

pub(super) struct OutputLayout {
    pub(super) rows: Vec<VisibilityRow>,
    pub(super) groups: Vec<OutputGroup>,
    pub(super) windows: Vec<OutputWindow>,
    pub(super) fields: BTreeMap<i32, i32>,
    pub(super) field: i32,
    pub(super) correlations: Vec<(i32, usize)>,
    pub(super) input_channels: usize,
    pub(super) channels: Vec<usize>,
    pub(super) astron_bin_width: Option<usize>,
    pub(super) reference: f64,
    pub(super) pixel: usize,
    pub(super) step: f64,
    pub(super) frame: i32,
    pub(super) combine: bool,
    pub(super) multi: bool,
}

pub(super) struct VisibilityRow {
    pub(super) index: usize,
    pub(super) time: f64,
    pub(super) antenna: [i32; 2],
    pub(super) field: i32,
    pub(super) window: usize,
    pub(super) array: i32,
    pub(super) interval: f64,
    pub(super) exposure: f64,
    pub(super) flagged: bool,
    description: i32,
}

pub(super) struct OutputGroup {
    pub(super) first: usize,
    pub(super) slots: Vec<Option<usize>>,
}

pub(super) struct OutputWindow {
    pub(super) id: i32,
    pub(super) frequency: f64,
    pub(super) increment: f64,
    pub(super) bandwidth: f64,
    pub(super) sideband: i32,
}

impl OutputLayout {
    pub(super) fn resolve(
        ms: &MeasurementSet,
        options: &UvFitsExportOptions<'_>,
    ) -> MsResult<Self> {
        let mut indices = MsSelectionIndices::default();
        let mut selector = options.selection.clone();
        selector.spw.get_or_insert_with(|| "*".to_owned());
        let predicate = ms.parse_ms_tool_selection(&selector, &mut indices)?;
        if !options.multisource && indices.field.len() > 1 {
            return Err(invalid(
                "If multisource is false, no more than one field should be specified",
            ));
        }
        let selected = predicate.select_rows(ms)?;
        if selected.is_empty() {
            return Err(invalid("The selected MeasurementSet has zero rows"));
        }
        let observation = subtable(ms, SubtableId::Observation)?;
        if observation.row_count() == 0 {
            return Err(invalid("OBSERVATION subtable is empty"));
        }
        let wsrt = matches!(observation.cell_accessor(0, "TELESCOPE_NAME")?.scalar()?,
            ScalarValue::String(name) if name == "WSRT");
        let time_column = if wsrt { "TIME" } else { "TIME_CENTROID" };
        let descriptions = subtable(ms, SubtableId::DataDescription)?;
        let (rows, used) = load_rows(ms.main_table(), descriptions, &selected, time_column)?;
        let fields = rows
            .iter()
            .map(|row| row.field)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .zip(1..)
            .collect::<BTreeMap<_, _>>();
        let field = *fields.keys().next().expect("non-empty selected rows");
        let multi = options.multisource || fields.len() > 1;
        let mut spectral = SpectralLayout::resolve(ms, &used, &indices.channel, wsrt)?;
        if wsrt {
            spectral.apply_wsrt_line_reference(ms)?;
        }
        let windows_by_id = spectral
            .windows
            .iter()
            .enumerate()
            .map(|(index, window)| (window.id, index))
            .collect::<BTreeMap<_, _>>();
        let mut ddid_to_window = BTreeMap::new();
        for &ddid in &used {
            let window_id = i32_cell(descriptions, ddid as usize, "SPECTRAL_WINDOW_ID")?;
            let index = *windows_by_id
                .get(&window_id)
                .ok_or_else(|| invalid(format!("Invalid SPECTRAL_WINDOW_ID {window_id}")))?;
            ddid_to_window.insert(ddid, index);
        }
        let mut rows = rows;
        for row in &mut rows {
            row.window = ddid_to_window[&row.description];
        }
        rows.sort_by(|a, b| {
            a.time
                .total_cmp(&b.time)
                .then(a.antenna.cmp(&b.antenna))
                .then(a.field.cmp(&b.field))
                .then(a.array.cmp(&b.array))
                .then(a.description.cmp(&b.description))
        });
        let combine = options.combinespw;
        let groups = group_rows(
            &rows,
            spectral.windows.len(),
            combine,
            multi,
            options.padwithflags,
        )?;
        Ok(Self {
            rows,
            groups,
            windows: spectral.windows,
            fields,
            field,
            correlations: spectral.correlations,
            input_channels: spectral.input_channels,
            channels: spectral.channels,
            astron_bin_width: spectral.astron_bin_width,
            reference: spectral.reference,
            pixel: spectral.pixel,
            step: spectral.step,
            frame: spectral.frame,
            combine,
            multi,
        })
    }
}

/// Exact integer limit for IEEE-754 single-precision (`BITPIX = -32`) parameters.
pub(super) const MAX_F32_EXACT_INT: i32 = 1 << 24;

fn load_rows(
    table: &Table,
    descriptions: &Table,
    selected: &[usize],
    time_column: &str,
) -> MsResult<(Vec<VisibilityRow>, BTreeSet<i32>)> {
    let names = [
        "DATA_DESC_ID",
        "ANTENNA1",
        "ANTENNA2",
        "FIELD_ID",
        "ARRAY_ID",
        time_column,
        "INTERVAL",
        "EXPOSURE",
        "FLAG_ROW",
    ];
    let mut projection = table.required_scalar_columns_owned_for_rows(&names, selected)?;
    let mut integers = |name| match projection.remove(name) {
        Some(RequiredScalarColumnValues::Int32(values)) => Ok(values),
        _ => Err(invalid(format!("Invalid integer column {name}"))),
    };
    let description = integers("DATA_DESC_ID")?;
    let first = integers("ANTENNA1")?;
    let second = integers("ANTENNA2")?;
    let field = integers("FIELD_ID")?;
    let array = integers("ARRAY_ID")?;
    let mut doubles = |name| match projection.remove(name) {
        Some(RequiredScalarColumnValues::Float64(values)) => Ok(values),
        _ => Err(invalid(format!("Invalid floating-point column {name}"))),
    };
    let time = doubles(time_column)?;
    let interval = doubles("INTERVAL")?;
    let exposure = doubles("EXPOSURE")?;
    let Some(RequiredScalarColumnValues::Bool(flagged)) = projection.remove("FLAG_ROW") else {
        return Err(invalid("Invalid FLAG_ROW column"));
    };
    if let Some(&bad_array) = array
        .iter()
        .find(|&&id| !(0..MAX_F32_EXACT_INT - 1).contains(&id))
    {
        return Err(invalid(format!("Invalid ARRAY_ID {bad_array}")));
    }
    if time.iter().any(|v| !v.is_finite())
        || interval.iter().any(|v| !v.is_finite())
        || exposure.iter().any(|v| !v.is_finite())
    {
        return Err(invalid(
            "Non-finite TIME, INTERVAL, or EXPOSURE value in MeasurementSet",
        ));
    }
    let used: BTreeSet<_> = description.iter().copied().collect();
    if let Some(&invalid_id) = used
        .iter()
        .find(|&&id| id < 0 || id as usize >= descriptions.row_count())
    {
        return Err(invalid(format!("Invalid DATA_DESC_ID {invalid_id}")));
    }
    let rows = selected
        .iter()
        .enumerate()
        .map(|(row, &index)| VisibilityRow {
            index,
            time: time[row],
            antenna: [first[row], second[row]],
            field: field[row],
            window: 0,
            description: description[row],
            array: array[row],
            interval: interval[row],
            exposure: exposure[row],
            flagged: flagged[row],
        })
        .collect();
    Ok((rows, used))
}

fn group_rows(
    rows: &[VisibilityRow],
    windows: usize,
    combine: bool,
    multi: bool,
    pad: bool,
) -> MsResult<Vec<OutputGroup>> {
    if !combine || windows == 1 {
        return Ok((0..rows.len())
            .map(|index| OutputGroup {
                first: index,
                slots: vec![Some(index)],
            })
            .collect());
    }
    let mut groups = Vec::new();
    let mut start = 0;
    while start < rows.len() {
        let first = &rows[start];
        let limit = first.time + 0.2 * first.interval.max(0.0);
        let mut slots = vec![None; windows];
        let mut length = 0;
        for (index, row) in rows.iter().enumerate().skip(start).take(windows) {
            if length > 0
                && (row.time > limit
                    || row.antenna != first.antenna
                    || (multi && row.field != first.field)
                    || row.array != first.array)
            {
                break;
            }
            if slots[row.window].is_some() {
                if pad && row.time > first.time {
                    break;
                }
                return Err(invalid("Duplicate spectral window in a UVFITS integration"));
            }
            slots[row.window] = Some(index);
            length += 1;
        }
        if !pad && slots.iter().any(Option::is_none) {
            return Err(invalid(
                "Spectral windows cannot be combined without padwithflags",
            ));
        }
        groups.push(OutputGroup {
            first: start,
            slots,
        });
        start += length;
    }
    Ok(groups)
}

struct SpectralLayout {
    windows: Vec<OutputWindow>,
    correlations: Vec<(i32, usize)>,
    input_channels: usize,
    channels: Vec<usize>,
    astron_bin_width: Option<usize>,
    reference: f64,
    pixel: usize,
    step: f64,
    frame: i32,
}

impl SpectralLayout {
    fn apply_wsrt_line_reference(&mut self, ms: &MeasurementSet) -> MsResult<()> {
        use casa_core::measures::frequency::FrequencyRef;
        if self.frame == FrequencyRef::TOPO.casacore_code() {
            return Ok(());
        }
        let Some(reference) = ms.main_table().keywords().get("NFRA_TMS_PARAMETERS") else {
            return Ok(());
        };
        let (Value::TableRef(reference) | Value::Scalar(ScalarValue::String(reference))) =
            reference
        else {
            return Err(invalid("NFRA_TMS_PARAMETERS is not a table reference"));
        };
        let path = std::path::Path::new(reference);
        let resolved = if path.is_absolute() {
            path.to_path_buf()
        } else {
            let root = ms
                .path()
                .ok_or_else(|| invalid("Cannot resolve NFRA_TMS_PARAMETERS on a detached MS"))?;
            casa_tables::add_directory(reference, root)
        };
        let nfra = Table::open(TableOptions::new(resolved))?;
        let center = wsrt_line_center(&nfra)?;
        let spw = subtable(ms, SubtableId::SpectralWindow)?;
        let window = self.windows[0].id as usize;
        let ArrayValue::Float64(frequencies) = spw.cell_accessor(window, "CHAN_FREQ")?.array()?
        else {
            return Err(invalid("Invalid WSRT channel frequencies"));
        };
        let delta = center - frequencies[self.input_channels / 2];
        for window in &mut self.windows {
            window.frequency += delta;
        }
        self.reference += delta;
        self.frame = FrequencyRef::GEO.casacore_code();
        Ok(())
    }

    fn resolve(
        ms: &MeasurementSet,
        used: &BTreeSet<i32>,
        channel_selections: &[[i32; 4]],
        wsrt: bool,
    ) -> MsResult<Self> {
        let descriptions = subtable(ms, SubtableId::DataDescription)?;
        let spectral = subtable(ms, SubtableId::SpectralWindow)?;
        let polarization = subtable(ms, SubtableId::Polarization)?;
        let mut windows = BTreeMap::new();
        let mut shape = None;
        for &id in used {
            let window_id = i32_cell(descriptions, id as usize, "SPECTRAL_WINDOW_ID")?;
            let pol_id = i32_cell(descriptions, id as usize, "POLARIZATION_ID")?;
            let window_row = checked_row_index(window_id, spectral.row_count(), "spectral window")?;
            let pol_row = checked_row_index(pol_id, polarization.row_count(), "polarization")?;
            let ArrayValue::Int32(stokes) =
                polarization.cell_accessor(pol_row, "CORR_TYPE")?.array()?
            else {
                return Err(invalid("Invalid MeasurementSet correlation types"));
            };
            let stokes = stokes.iter().copied().collect::<Vec<_>>();
            let ArrayValue::Float64(frequencies) =
                spectral.cell_accessor(window_row, "CHAN_FREQ")?.array()?
            else {
                return Err(invalid("Invalid MeasurementSet channel frequencies"));
            };
            let bandwidth = f64_cell(spectral, window_row, "TOTAL_BANDWIDTH")?;
            let frequencies = frequencies.iter().copied().collect::<Vec<_>>();
            if !bandwidth.is_finite() || frequencies.iter().any(|value| !value.is_finite()) {
                return Err(invalid(
                    "Non-finite channel frequency or bandwidth in SPECTRAL_WINDOW",
                ));
            }
            let first = *frequencies
                .first()
                .ok_or_else(|| invalid("No spectral channels"))?;
            let delta = frequencies.get(1).map_or(bandwidth, |next| next - first);
            let frame = i32_cell(spectral, window_row, "MEAS_FREQ_REF")?;
            let selection = channel_selection_for_window(channel_selections, window_id)?;
            let (selected_channels, selected_stride) =
                select_channels(frequencies.len(), selection);
            let initial = shape.get_or_insert_with(|| AxisShape {
                channels: selected_channels.clone(),
                stride: selected_stride,
                count: frequencies.len(),
                frame,
                stokes: stokes.clone(),
                width: delta,
            });
            if initial.count != frequencies.len()
                || initial.channels != selected_channels
                || initial.stride != selected_stride
                || initial.stokes != stokes
                || initial.frame != frame
                || !near(initial.width.abs(), delta.abs())
            {
                return Err(invalid(
                    "Spectral windows have incompatible channel, correlation or frequency axes",
                ));
            }
            let channels = &initial.channels;
            let step = channels
                .get(1)
                .map_or(delta * initial.stride as f64, |index| {
                    frequencies[*index] - frequencies[channels[0]]
                });
            if channels
                .windows(2)
                .any(|pair| !near(frequencies[pair[1]] - frequencies[pair[0]], step))
            {
                return Err(invalid("Channel width varies across the band"));
            }
            let middle = channels.len() / 2;
            windows.insert(
                window_id,
                OutputWindow {
                    id: window_id,
                    frequency: frequencies[channels[middle]]
                        + if wsrt {
                            0.5 * (initial.stride - 1) as f64 * delta
                        } else {
                            0.0
                        },
                    increment: step,
                    bandwidth,
                    sideband: i32_cell(spectral, window_row, "NET_SIDEBAND")?,
                },
            );
        }
        let shape = shape.ok_or_else(|| invalid("No selected spectral windows"))?;
        let windows = windows.into_values().collect::<Vec<_>>();
        let reference = windows[0].frequency;
        let step = windows[0].increment;
        let pixel = shape.channels.len() / 2 + 1;
        Ok(Self {
            windows,
            correlations: fits_correlations(&shape.stokes)?,
            input_channels: shape.count,
            channels: shape.channels,
            astron_bin_width: wsrt.then_some(shape.stride),
            reference,
            pixel,
            step,
            frame: shape.frame,
        })
    }
}

fn channel_selection_for_window(
    selections: &[[i32; 4]],
    window_id: i32,
) -> MsResult<Option<[i32; 4]>> {
    let mut matched = selections
        .iter()
        .copied()
        .filter(|entry| entry[0] == window_id);
    let first = matched.next();
    if matched.next().is_some() {
        return Err(invalid(
            "Discontiguous channel ranges for a spectral window cannot be written to UVFITS",
        ));
    }
    Ok(first)
}

fn wsrt_line_center(table: &Table) -> MsResult<f64> {
    for row in 0..table.row_count() {
        let entry = table.cell_accessor(row, "NAME")?;
        if matches!(entry.scalar()?, ScalarValue::String(name) if name == "FW1.GeoSkyFreq") {
            let cell = table.cell_accessor(row, "VALUE")?;
            let ScalarValue::String(value) = cell.scalar()? else {
                return Err(invalid("Invalid FW1.GeoSkyFreq value"));
            };
            let numeric = value
                .split([',', ' '])
                .find(|part| !part.is_empty())
                .unwrap_or_default();
            let frequency = numeric.parse::<f64>().map_err(invalid)? * 1e6;
            if frequency.is_finite() && frequency > 0.0 {
                return Ok(frequency);
            }
            return Err(invalid("Invalid FW1.GeoSkyFreq frequency"));
        }
    }
    Err(invalid("NFRA_TMS_PARAMETERS is missing FW1.GeoSkyFreq"))
}

struct AxisShape {
    channels: Vec<usize>,
    stride: usize,
    count: usize,
    frame: i32,
    stokes: Vec<i32>,
    width: f64,
}

fn near(left: f64, right: f64) -> bool {
    (left - right).abs() <= 1.0e-5 * left.abs().max(right.abs())
}

fn select_channels(count: usize, selection: Option<[i32; 4]>) -> (Vec<usize>, usize) {
    if let Some([_, first, last, stride]) = selection {
        let first = i64::from(first);
        let last = i64::from(last);
        let mut stride = i64::from(stride).max(1);
        let mut length = (last - first + 1) / stride;
        if length < 1 {
            length = 1;
            stride = 1;
        }
        if first >= 0 && first + length * stride <= count as i64 {
            return (
                (0..length)
                    .map(|index| (first + index * stride) as usize)
                    .collect(),
                stride as usize,
            );
        }
    }
    ((0..count).collect(), 1)
}

fn fits_correlations(stokes: &[i32]) -> MsResult<Vec<(i32, usize)>> {
    let mut correlations = stokes
        .iter()
        .enumerate()
        .map(|(index, &value)| {
            let fits = match value {
                1..=4 => value,
                5 => -1,
                6 => -3,
                7 => -4,
                8 => -2,
                9 => -5,
                10 => -7,
                11 => -8,
                12 => -6,
                _ => {
                    return Err(invalid(format!(
                        "Stokes code {value} cannot be written to UVFITS"
                    )));
                }
            };
            Ok((fits, index))
        })
        .collect::<MsResult<Vec<_>>>()?;
    let first = correlations
        .first()
        .ok_or_else(|| invalid("No spectral correlations"))?
        .0;
    correlations.sort_unstable_by_key(|(code, _)| if first >= 0 { *code } else { -*code });
    if correlations
        .windows(2)
        .any(|values| values[0].0 == values[1].0)
        || correlations
            .windows(3)
            .any(|values| values[2].0 - values[1].0 != values[1].0 - values[0].0)
    {
        return Err(invalid(
            "The selected Stokes types cannot be represented on a FITS axis",
        ));
    }
    Ok(correlations)
}

pub(super) fn checked_row_index(id: i32, row_count: usize, label: &str) -> MsResult<usize> {
    usize::try_from(id)
        .ok()
        .filter(|&index| index < row_count)
        .ok_or_else(|| invalid(format!("Invalid {label} ID {id}")))
}

pub(super) fn i32_cell(table: &Table, row: usize, column: &str) -> MsResult<i32> {
    match table.cell_accessor(row, column)?.scalar()? {
        ScalarValue::Int32(value) => Ok(*value),
        _ => Err(invalid(format!("Invalid integer column {column}"))),
    }
}

pub(super) fn f64_cell(table: &Table, row: usize, column: &str) -> MsResult<f64> {
    match table.cell_accessor(row, column)?.scalar()? {
        ScalarValue::Float64(value) => Ok(*value),
        _ => Err(invalid(format!("Invalid floating-point column {column}"))),
    }
}

pub(super) fn subtable(ms: &MeasurementSet, id: SubtableId) -> MsResult<&Table> {
    ms.subtable(id)
        .ok_or_else(|| MsError::MissingSubtable(id.name().to_owned()))
}

pub(super) fn has_column(table: &Table, name: &str) -> bool {
    table
        .schema()
        .is_some_and(|schema| schema.contains_column(name))
}

#[cfg(test)]
mod tests {
    use super::super::uvfits_export::test_support::{
        add_field, add_main_row, add_spw, base_ms, default_options,
    };
    use super::*;

    fn row(time: f64, ant: [i32; 2], field: i32, array: i32, window: usize) -> VisibilityRow {
        VisibilityRow {
            index: 0,
            time,
            antenna: ant,
            field,
            window,
            array,
            interval: 1.0,
            exposure: 1.0,
            flagged: false,
            description: window as i32,
        }
    }

    #[test]
    fn channel_selection_uses_selected_spw_instead_of_first_spw() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 4, 1.0e9, 1.0e6, 0);
        add_spw(&mut ms, 16, 2.0e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 0.0, 0.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 4);
        add_main_row(&mut ms, 5.0e9, [0, 1], 1, 0, 0, 2, 16);

        let mut opts = default_options();
        opts.selection.msselect = Some("DATA_DESC_ID == 1".to_owned());
        let layout = OutputLayout::resolve(&ms, &opts).unwrap();
        assert_eq!(layout.input_channels, 16);
        assert_eq!(layout.channels, (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn discontiguous_and_mismatched_spw_channel_selections_rejected() {
        assert!(channel_selection_for_window(&[[0, 0, 1, 1], [0, 4, 5, 1]], 0).is_err());

        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 8, 1.0e9, 1.0e6, 0);
        add_spw(&mut ms, 8, 2.0e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 0.0, 0.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 8);
        add_main_row(&mut ms, 5.0e9, [0, 1], 1, 0, 0, 2, 8);

        let mut opts = default_options();
        opts.selection.spw = Some("0:0~1,1:2~3".to_owned());
        assert!(OutputLayout::resolve(&ms, &opts).is_err());
    }

    #[test]
    fn single_source_taql_selects_actual_field_not_zero() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 4, 1.0e9, 1.0e6, 0);
        add_field(&mut ms, "CALIB", 10.0, 20.0);
        add_field(&mut ms, "TARGET", 45.0, -30.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 4);
        add_main_row(&mut ms, 5.0e9 + 10.0, [0, 1], 0, 1, 0, 2, 4);

        let mut opts = default_options();
        opts.selection.msselect = Some("FIELD_ID == 1".to_owned());
        let layout = OutputLayout::resolve(&ms, &opts).unwrap();
        assert!(!layout.multi);
        assert_eq!(layout.field, 1);
    }

    #[test]
    fn group_rows_preserves_array_boundaries_handles_negative_interval_and_padwithflags() {
        // Two subarrays at identical (time, ant, field) stay separate groups.
        let rows = vec![
            row(100.0, [0, 1], 0, 0, 0),
            row(100.0, [0, 1], 0, 0, 1),
            row(100.0, [0, 1], 0, 1, 0),
            row(100.0, [0, 1], 0, 1, 1),
        ];
        let groups = group_rows(&rows, 2, true, false, false).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].slots, vec![Some(0), Some(1)]);
        assert_eq!(groups[1].slots, vec![Some(2), Some(3)]);

        // Negative interval still groups simultaneous SPWs.
        let mut neg = vec![row(100.0, [0, 1], 0, 0, 0), row(100.0, [0, 1], 0, 0, 1)];
        neg[0].interval = -5.0;
        let groups = group_rows(&neg, 2, true, false, false).unwrap();
        assert_eq!(groups.len(), 1);

        // Consecutive integration within 0.2 * interval with padwithflags starts a new group.
        let consecutive = vec![
            row(100.0, [0, 1], 0, 0, 0),
            row(100.1, [0, 1], 0, 0, 0),
            row(100.1, [0, 1], 0, 0, 1),
        ];
        let groups = group_rows(&consecutive, 2, true, false, true).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].slots, vec![Some(0), None]);
        assert_eq!(groups[1].slots, vec![Some(1), Some(2)]);

        // True same-timestamp duplicate SPW still errors even with padwithflags.
        let dup = vec![row(100.0, [0, 1], 0, 0, 0), row(100.0, [0, 1], 0, 0, 0)];
        assert!(group_rows(&dup, 2, true, false, true).is_err());
    }

    #[test]
    fn fits_correlations_rejects_duplicates_and_select_channels_avoids_i32_overflow() {
        assert!(fits_correlations(&[9, 9]).is_err());
        assert!(fits_correlations(&[9, 9, 9]).is_err());
        assert_eq!(
            fits_correlations(&[9, 10, 11, 12]).unwrap(),
            vec![(-5, 0), (-6, 3), (-7, 1), (-8, 2)]
        );
        assert_eq!(
            select_channels(8, Some([0, 0, i32::MAX, 1])),
            ((0..8).collect(), 1)
        );
    }

    #[test]
    fn load_rows_rejects_invalid_array_id_and_non_finite_time() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.0e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 0.0, 0.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, -1, 2, 2);
        assert!(OutputLayout::resolve(&ms, &default_options()).is_err());

        let mut ms2 = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms2, 2, 1.0e9, 1.0e6, 0);
        add_field(&mut ms2, "SRC", 0.0, 0.0);
        add_main_row(&mut ms2, f64::NAN, [0, 1], 0, 0, 0, 2, 2);
        assert!(OutputLayout::resolve(&ms2, &default_options()).is_err());
    }
}
