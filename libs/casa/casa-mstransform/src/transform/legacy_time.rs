// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunk geometry and baseline identity used by the legacy visibility iterator.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use casa_tables::{RequiredScalarColumnValues, Table, TableError};

use casa_ms::MeasurementSet;
use casa_ms::selection::ResolvedMsSelectionRow;

use super::time_average::{TimeChunk, TimeGroup, TimeInputRow, TimeSample};
use super::time_work::METADATA_ROWS;
use super::{LegacyTimeOptions, MsTransformError, TimeAverageOptions, TimeWork};

struct Sample {
    time: TimeSample,
    interval: f64,
    baseline: [i32; 5],
}

pub(super) fn plan(
    input: &MeasurementSet,
    rows: &[ResolvedMsSelectionRow],
    valid: Vec<usize>,
    time: TimeAverageOptions,
    legacy: LegacyTimeOptions,
    work: TimeWork<'_>,
) -> Result<Vec<TimeGroup>, MsTransformError> {
    let path = input.path().unwrap_or_else(|| Path::new("<memory>"));
    let error = |source| MsTransformError::MutateMeasurementSet {
        path: path.display().to_string(),
        source: Box::new(source),
    };
    let mut samples = Vec::with_capacity(rows.len());
    for block in rows.chunks(work.read_rows(rows.len(), 1)) {
        work.check()?;
        #[cfg(feature = "transform-test-hooks")]
        super::test_hooks::notify(super::test_hooks::Checkpoint::TimeMetadataStarted(
            block.len(),
        ));
        read_samples(input.main_table(), block, time, legacy, error, &mut samples)?;
        #[cfg(feature = "transform-test-hooks")]
        super::test_hooks::notify(super::test_hooks::Checkpoint::TimeMetadataFinished(
            block.len(),
        ));
    }
    work.check()?;
    samples.sort_unstable_by(|left, right| {
        left.time
            .chunk
            .cmp(&right.time.chunk)
            .then_with(|| left.time.time.total_cmp(&right.time.time))
            .then_with(|| left.time.row.cmp(&right.time.row))
    });
    let mut valid_rows = HashSet::with_capacity(valid.len());
    for block in valid.chunks(METADATA_ROWS) {
        work.check()?;
        valid_rows.extend(block.iter().copied());
    }
    let mut pending = samples.as_slice();
    let mut output = Vec::new();
    while let Some(first) = pending.first() {
        let offset = first.time.time - 0.01;
        let end = pending
            .partition_point(|sample| {
                sample.time.chunk == first.time.chunk
                    && (sample.time.time == first.time.time
                        || sample.time.time - offset < time.interval_seconds)
            })
            .max(1);
        append_chunk(&pending[..end], &valid_rows, &mut output, work)?;
        pending = &pending[end..];
    }
    work.check()?;
    Ok(output)
}

fn read_samples(
    table: &Table,
    rows: &[ResolvedMsSelectionRow],
    time: TimeAverageOptions,
    legacy: LegacyTimeOptions,
    error: impl Fn(TableError) -> MsTransformError + Copy,
    samples: &mut Vec<Sample>,
) -> Result<(), MsTransformError> {
    let physical = rows.iter().map(|row| row.row_index).collect::<Vec<_>>();
    let values = table
        .required_scalar_columns_owned_for_rows(
            &[
                "ARRAY_ID",
                "SCAN_NUMBER",
                "STATE_ID",
                "OBSERVATION_ID",
                "PROCESSOR_ID",
                "FEED1",
                "FEED2",
                "INTERVAL",
            ],
            &physical,
        )
        .map_err(error)?;
    let integer = |name| match &values[name] {
        RequiredScalarColumnValues::Int32(values) => Ok(values.as_slice()),
        _ => Err(error(TableError::Schema(format!("{name} must hold Int32")))),
    };
    let RequiredScalarColumnValues::Float64(interval) = &values["INTERVAL"] else {
        return Err(error(TableError::Schema(
            "INTERVAL must hold Float64".into(),
        )));
    };
    let arrays = integer("ARRAY_ID")?;
    let scans = integer("SCAN_NUMBER")?;
    let states = integer("STATE_ID")?;
    let observations = integer("OBSERVATION_ID")?;
    let proc = integer("PROCESSOR_ID")?;
    let feed1 = integer("FEED1")?;
    let feed2 = integer("FEED2")?;
    samples.extend(rows.iter().enumerate().map(|(index, row)| Sample {
        time: TimeSample {
            row: row.row_index,
            description: row.data_desc_id,
            time: row.time_mjd_seconds,
            chunk: TimeChunk([
                arrays[index],
                if time.span_scans { 0 } else { scans[index] },
                if time.span_states { 0 } else { states[index] },
                row.field_id,
                row.data_desc_id,
                if legacy.combine_observations {
                    0
                } else {
                    observations[index]
                },
                0,
                0,
            ]),
            antenna_pair: [row.antenna1_id, row.antenna2_id],
            uvw: [0.0; 3],
        },
        interval: interval[index],
        baseline: [
            proc[index],
            row.antenna1_id,
            row.antenna2_id,
            feed1[index],
            feed2[index],
        ],
    }));
    Ok(())
}

fn append_chunk(
    samples: &[Sample],
    valid: &HashSet<usize>,
    output: &mut Vec<TimeGroup>,
    work: TimeWork<'_>,
) -> Result<(), MsTransformError> {
    let mut baselines = BTreeMap::new();
    let mut previous = None;
    let mut buffer_first = samples[0].time.row;
    let mut first = None;
    let mut last = None;
    for (index, sample) in samples.iter().enumerate() {
        if index % METADATA_ROWS == 0 {
            work.check()?;
        }
        if previous != Some(sample.time.time) {
            buffer_first = sample.time.row;
            previous = Some(sample.time.time);
        }
        if !valid.contains(&sample.time.row) {
            continue;
        }
        first.get_or_insert(sample);
        last = Some(sample);
        let (_, rows) = baselines
            .entry(sample.baseline)
            .or_insert_with(|| (sample.time, Vec::new()));
        rows.push(TimeInputRow {
            physical: sample.time.row,
            buffer_first,
        });
    }
    if let (Some(first), Some(last)) = (first, last) {
        let elapsed = last.time.time - first.time.time;
        let geometry = (
            first.time.time + 0.5 * elapsed,
            elapsed + 0.5 * (first.interval + last.interval),
        );
        for (index, (first, rows)) in baselines.into_values().enumerate() {
            if index % METADATA_ROWS == 0 {
                work.check()?;
            }
            output.push(TimeGroup::legacy(first, rows, index, geometry));
        }
    }
    Ok(())
}
