// SPDX-License-Identifier: LGPL-3.0-or-later
//! Channel bins and the independent channel selection for variance estimates.

use std::collections::BTreeMap;
use std::ops::Range;

use casa_ms::{MeasurementSet, MsError, MsResult, ResolvedMsSelectionRow};

use super::{StatWtChannelBin, StatWtOptions};

pub(super) struct Channels {
    pub(super) bins: Vec<Range<usize>>,
    pub(super) fit: Vec<bool>,
    /// Contiguous ranges of fitted channels inside each bin of `bins`.
    pub(super) fit_ranges: Vec<Vec<Range<usize>>>,
}

pub(super) fn prepare(
    ms: &MeasurementSet,
    selection: &[ResolvedMsSelectionRow],
    options: &StatWtOptions,
) -> MsResult<BTreeMap<i32, Channels>> {
    let spws: Vec<i32> = selection.iter().map(|row| row.spectral_window_id).collect();
    prepare_spws(ms, &spws, options)
}

pub(super) fn prepare_spws(
    ms: &MeasurementSet,
    spw_ids: &[i32],
    options: &StatWtOptions,
) -> MsResult<BTreeMap<i32, Channels>> {
    let fitted = ms.resolve_spw_selector(&options.fit_spw)?;
    let windows = ms.spectral_window()?;
    let mut channels = BTreeMap::new();
    for &spw in spw_ids {
        let std::collections::btree_map::Entry::Vacant(entry) = channels.entry(spw) else {
            continue;
        };
        let index = usize::try_from(spw)
            .map_err(|_| MsError::InvalidInput(format!("invalid spectral window {spw}")))?;
        let count = usize::try_from(windows.num_chan(index)?).map_err(|_| {
            MsError::InvalidInput(format!("negative NUM_CHAN for spectral window {spw}"))
        })?;
        let bins = match options.channel_bin {
            StatWtChannelBin::Window => (count > 0).then_some(0..count).into_iter().collect(),
            StatWtChannelBin::Channels(width) => (0..count)
                .step_by(width)
                .map(|start| start..start.saturating_add(width).min(count))
                .collect(),
            StatWtChannelBin::Hertz(width) => {
                let frequencies = windows.chan_freq(index)?;
                if frequencies.len() != count {
                    return Err(MsError::InvalidInput(format!(
                        "CHAN_FREQ length {} disagrees with NUM_CHAN {} for spectral window {spw}",
                        frequencies.len(),
                        count
                    )));
                }
                if !frequencies.iter().all(|frequency| frequency.is_finite()) {
                    return Err(MsError::InvalidInput(format!(
                        "non-finite CHAN_FREQ in spectral window {spw}"
                    )));
                }
                frequency_bins(&frequencies, width)
            }
        };
        let fit = if let Some(fitted) = fitted.channels_of(index)? {
            let mut mask = vec![options.exclude_channels; count];
            for channel in fitted {
                if let Some(value) = mask.get_mut(channel) {
                    *value = !options.exclude_channels;
                }
            }
            mask
        } else {
            vec![true; count]
        };
        let fit_ranges = bins
            .iter()
            .map(|bounds| contiguous_fit_ranges(bounds.clone(), &fit))
            .collect();
        entry.insert(Channels {
            bins,
            fit,
            fit_ranges,
        });
    }
    Ok(channels)
}

fn frequency_bins(frequencies: &[f64], width: f64) -> Vec<Range<usize>> {
    if frequencies.is_empty() {
        return Vec::new();
    }
    let mut bins = Vec::new();
    let mut start = 0;
    for (channel, &frequency) in frequencies.iter().enumerate() {
        if (frequency - frequencies[start]).abs() > width {
            bins.push(start..channel);
            start = channel;
        }
    }
    bins.push(start..frequencies.len());
    bins
}

fn contiguous_fit_ranges(bounds: Range<usize>, fit: &[bool]) -> Vec<Range<usize>> {
    let end = bounds.end;
    let mut ranges = Vec::new();
    let mut run_start = None;
    for channel in bounds {
        if fit[channel] {
            run_start.get_or_insert(channel);
        } else if let Some(start) = run_start.take() {
            ranges.push(start..channel);
        }
    }
    if let Some(start) = run_start {
        ranges.push(start..end);
    }
    ranges
}

#[cfg(test)]
mod channel_tests {
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::{MeasurementSet, MeasurementSetBuilder};
    use ndarray::{ArrayD, IxDyn};

    use super::*;
    use crate::statwt::{StatWtAlgorithm, StatWtCombine, StatWtDataColumn, StatWtTimeBin};

    fn hertz_options(width: f64) -> StatWtOptions {
        StatWtOptions {
            data_column: StatWtDataColumn::Data,
            algorithm: StatWtAlgorithm::Classic,
            minimum_samples: 2,
            combine: StatWtCombine::default(),
            time_bin: StatWtTimeBin::Timestamps(1),
            sliding: false,
            channel_bin: StatWtChannelBin::Hertz(width),
            fit_spw: String::new(),
            exclude_channels: false,
            weight_range: None,
        }
    }

    fn ms_with_spw(num_chan: i32, chan_freq: Vec<f64>) -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let row = RecordValue::new(vec![
            RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(num_chan))),
            RecordField::new("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
            RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
            RecordField::new(
                "CHAN_FREQ",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[chan_freq.len()]), chan_freq).unwrap(),
                )),
            ),
            RecordField::new(
                "CHAN_WIDTH",
                Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                    IxDyn(&[num_chan.max(0) as usize]),
                    1.0e6,
                ))),
            ),
            RecordField::new(
                "EFFECTIVE_BW",
                Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                    IxDyn(&[num_chan.max(0) as usize]),
                    1.0e6,
                ))),
            ),
            RecordField::new(
                "RESOLUTION",
                Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                    IxDyn(&[num_chan.max(0) as usize]),
                    1.0e6,
                ))),
            ),
            RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
            RecordField::new(
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(8.0e6)),
            ),
            RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "FREQ_GROUP_NAME",
                Value::Scalar(ScalarValue::String(String::new())),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]);
        ms.subtable_mut(casa_ms::SubtableId::SpectralWindow)
            .unwrap()
            .add_row(row)
            .unwrap();
        ms
    }

    #[test]
    fn rejects_negative_num_chan_mismatched_and_non_finite_chan_freq() {
        let neg = ms_with_spw(-1, vec![]);
        let err = prepare_spws(&neg, &[0], &hertz_options(1.0e6))
            .err()
            .unwrap();
        assert!(err.to_string().contains("negative NUM_CHAN"), "{err}");

        let mismatched = ms_with_spw(2, vec![1.0e9, 1.001e9, 1.002e9, 1.003e9]);
        let err = prepare_spws(&mismatched, &[0], &hertz_options(1.0e6))
            .err()
            .unwrap();
        assert!(err.to_string().contains("disagrees with NUM_CHAN"), "{err}");

        let non_finite = ms_with_spw(2, vec![1.0e9, f64::NAN]);
        let err = prepare_spws(&non_finite, &[0], &hertz_options(1.0e6))
            .err()
            .unwrap();
        assert!(err.to_string().contains("non-finite CHAN_FREQ"), "{err}");
    }

    #[test]
    fn empty_window_produces_no_bins_for_every_channel_bin_mode() {
        let empty = ms_with_spw(0, vec![]);
        for channel_bin in [
            StatWtChannelBin::Window,
            StatWtChannelBin::Channels(4),
            StatWtChannelBin::Hertz(1.0e6),
        ] {
            let mut opts = hertz_options(1.0e6);
            opts.channel_bin = channel_bin;
            let plans = prepare_spws(&empty, &[0], &opts).unwrap();
            assert!(plans[&0].bins.is_empty());
            assert!(plans[&0].fit_ranges.is_empty());
        }
    }
}
