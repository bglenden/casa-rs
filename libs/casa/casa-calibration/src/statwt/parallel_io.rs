// SPDX-License-Identifier: LGPL-3.0-or-later
//! Lock-authorized parallel column writers and overlapped tile reader for `statwt`.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use casa_ms::{MsError, MsResult};
use casa_tables::{Table, TableOptions, TableWriteLock};

use super::compute::PackedUpdates;
use super::output::Output;
use super::{StatWtWriteScratch, output};

/// Split view of [`ParallelIo`] allowing concurrent reads on `read_table` and
/// parallel column writes on `write_tables`.
pub(super) struct ParallelWriters<'a> {
    write_tables: &'a mut HashMap<&'static str, Table>,
}

impl ParallelWriters<'_> {
    pub(super) fn has_parallel_writers(&self) -> bool {
        self.write_tables.len() >= 2
    }

    /// Patch independent single-column TSM columns concurrently. Returns the
    /// output columns (and whether `FLAG` needs fallback) that must fall back
    /// to sequential writes on the primary table.
    pub(super) fn patch_packed_parallel(
        &mut self,
        output: &Output,
        packed: &PackedUpdates,
        scratch: &mut StatWtWriteScratch,
        lock: &mut TableWriteLock,
    ) -> MsResult<(Vec<&'static str>, bool)> {
        let write_w = output.has_weight() && self.write_tables.contains_key("WEIGHT");
        let write_s = output.has_sigma() && self.write_tables.contains_key("SIGMA");
        let write_ws =
            output.has_weight_spectrum() && self.write_tables.contains_key("WEIGHT_SPECTRUM");
        let write_ss =
            output.has_sigma_spectrum() && self.write_tables.contains_key("SIGMA_SPECTRUM");
        let write_flag = !packed.flag_rows.is_empty() && self.write_tables.contains_key("FLAG");

        let active_count = usize::from(write_w)
            + usize::from(write_s)
            + usize::from(write_ws)
            + usize::from(write_ss)
            + usize::from(write_flag);

        let mut fallback_cols: Vec<&'static str> = Vec::new();
        if output.has_weight() && !write_w {
            fallback_cols.push("WEIGHT");
        }
        if output.has_sigma() && !write_s {
            fallback_cols.push("SIGMA");
        }
        if output.has_weight_spectrum() && !write_ws {
            fallback_cols.push("WEIGHT_SPECTRUM");
        }
        if output.has_sigma_spectrum() && !write_ss {
            fallback_cols.push("SIGMA_SPECTRUM");
        }
        let mut flag_needs_fallback = !packed.flag_rows.is_empty() && !write_flag;

        if active_count == 0 {
            return Ok((fallback_cols, flag_needs_fallback));
        }
        // Record the write before spawning disk mutations so an interrupted
        // multi-column write is still announced on lock release.
        lock.record_write();
        let lock_ref: &TableWriteLock = &*lock;

        let mut t_w = self.write_tables.remove("WEIGHT");
        let mut t_s = self.write_tables.remove("SIGMA");
        let mut t_ws = self.write_tables.remove("WEIGHT_SPECTRUM");
        let mut t_ss = self.write_tables.remove("SIGMA_SPECTRUM");
        let mut t_flag = self.write_tables.remove("FLAG");

        let rows = &packed.rows;
        let shape = packed.shape;
        let corr = shape[0];
        let scalar_weights = &packed.scalar_weights;
        let spectra = &packed.spectra;
        let flag_rows = &packed.flag_rows;
        let flag_data = &packed.flag_data;
        let sigma_scalar = &mut scratch.sigma_scalar;
        let sigma_spec = &mut scratch.sigma_spec;

        let results = std::thread::scope(|scope| {
            let h_w = write_w.then(|| {
                let table = t_w.as_mut().expect("WEIGHT handle");
                scope.spawn(|| -> MsResult<bool> {
                    Ok(table
                        .prepare_patch()?
                        .using_write_lock(Some(lock_ref))
                        .patch_tiled_float32_vec1d_rows("WEIGHT", rows, corr, scalar_weights)?)
                })
            });
            let h_s = write_s.then(|| {
                let table = t_s.as_mut().expect("SIGMA handle");
                scope.spawn(|| -> MsResult<bool> {
                    fill_sigma_serial(scalar_weights, sigma_scalar);
                    Ok(table
                        .prepare_patch()?
                        .using_write_lock(Some(lock_ref))
                        .patch_tiled_float32_vec1d_rows("SIGMA", rows, corr, sigma_scalar)?)
                })
            });
            let h_ws = write_ws.then(|| {
                let table = t_ws.as_mut().expect("WEIGHT_SPECTRUM handle");
                scope.spawn(|| -> MsResult<bool> {
                    Ok(table
                        .prepare_patch()?
                        .using_write_lock(Some(lock_ref))
                        .patch_tiled_float32_rows("WEIGHT_SPECTRUM", rows, shape, spectra)?)
                })
            });
            let h_ss = write_ss.then(|| {
                let table = t_ss.as_mut().expect("SIGMA_SPECTRUM handle");
                scope.spawn(|| -> MsResult<bool> {
                    fill_sigma_serial(spectra, sigma_spec);
                    Ok(table
                        .prepare_patch()?
                        .using_write_lock(Some(lock_ref))
                        .patch_tiled_float32_rows("SIGMA_SPECTRUM", rows, shape, sigma_spec)?)
                })
            });
            let h_flag = write_flag.then(|| {
                let table = t_flag.as_mut().expect("FLAG handle");
                scope.spawn(|| -> MsResult<bool> {
                    Ok(table
                        .prepare_patch()?
                        .using_write_lock(Some(lock_ref))
                        .patch_tiled_bool_rows("FLAG", flag_rows, shape, flag_data)?)
                })
            });
            let join = |h: Option<std::thread::ScopedJoinHandle<'_, MsResult<bool>>>| {
                h.map(|handle| handle.join().expect("statwt column writer panicked"))
            };
            (join(h_w), join(h_s), join(h_ws), join(h_ss), join(h_flag))
        });

        for (name, table) in [
            ("WEIGHT", t_w),
            ("SIGMA", t_s),
            ("WEIGHT_SPECTRUM", t_ws),
            ("SIGMA_SPECTRUM", t_ss),
            ("FLAG", t_flag),
        ] {
            if let Some(table) = table {
                self.write_tables.insert(name, table);
            }
        }

        if let Some(res) = results.0
            && !res?
        {
            fallback_cols.push("WEIGHT");
        }
        if let Some(res) = results.1
            && !res?
        {
            fallback_cols.push("SIGMA");
        }
        if let Some(res) = results.2
            && !res?
        {
            fallback_cols.push("WEIGHT_SPECTRUM");
        }
        if let Some(res) = results.3
            && !res?
        {
            fallback_cols.push("SIGMA_SPECTRUM");
        }
        if let Some(res) = results.4
            && !res?
        {
            flag_needs_fallback = true;
        }
        Ok((fallback_cols, flag_needs_fallback))
    }
}

/// Lightweight `Table` handles opened under the caller's `TableWriteLock` for
/// concurrent reads and independent single-column TSM writes.
pub(super) struct ParallelIo {
    read_table: Table,
    write_tables: HashMap<&'static str, Table>,
    flag_row_tile: Option<usize>,
    output_disjoint_from_reads: bool,
    flag_row_disjoint_from_reads: bool,
}

impl ParallelIo {
    /// Open lock-authorized handles for a single-part on-disk MS after
    /// `Output::plan` and spectrum initialization have finalized output columns.
    pub(super) fn open(
        path: &Path,
        primary_table: &Table,
        output: &Output,
        data_column: &str,
        read_model: bool,
        single_spw: bool,
        lock: &TableWriteLock,
    ) -> MsResult<Self> {
        let read_table = lock
            .open_table(TableOptions::new(path))
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let dm_info = primary_table.data_manager_info();
        let col_seq = |name: &str| -> Option<u32> {
            dm_info
                .iter()
                .find_map(|dm| dm.columns.iter().any(|c| c == name).then_some(dm.seq_nr))
        };
        let standalone_dm = |name: &str| -> Option<(u32, &str)> {
            dm_info.iter().find_map(|dm| {
                (dm.columns.len() == 1
                    && dm.columns[0] == name
                    && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan"))
                .then_some((dm.seq_nr, dm.dm_type.as_str()))
            })
        };
        let multifile = dm_info
            .iter()
            .any(|dm| dm.seq_nr > 0 && !path.join(format!("table.f{}", dm.seq_nr)).is_file());
        let mut read_seqs = std::collections::HashSet::new();
        for name in [
            Some(data_column),
            Some("FLAG"),
            read_model.then_some("MODEL_DATA"),
        ]
        .into_iter()
        .flatten()
        {
            if let Some(seq) = col_seq(name) {
                read_seqs.insert(seq);
            }
        }
        let candidates = active_output_columns(output);
        let output_disjoint_from_reads = !multifile
            && candidates
                .iter()
                .all(|name| col_seq(name).is_some_and(|seq| !read_seqs.contains(&seq)));
        let flag_row_disjoint_from_reads =
            !multifile && col_seq("FLAG_ROW").is_some_and(|seq| !read_seqs.contains(&seq));
        let flag_row_tile = (!multifile)
            .then(|| standalone_dm("FLAG"))
            .flatten()
            .filter(|&(_, dm_type)| dm_type == "TiledColumnStMan" || single_spw)
            .and_then(|_| {
                primary_table
                    .array_column_tile_shape("FLAG")
                    .ok()
                    .flatten()
                    .and_then(|shape| shape.last().copied())
                    .filter(|&rows| rows >= 1)
            });
        let mut seen_seq = std::collections::HashSet::new();
        let mut eligible = Vec::new();
        if !multifile {
            for name in candidates.into_iter().chain(std::iter::once("FLAG")) {
                if let Some((seq_nr, _)) = standalone_dm(name)
                    && seen_seq.insert(seq_nr)
                {
                    eligible.push(name);
                }
            }
        }
        let mut write_tables = HashMap::new();
        if eligible.len() >= 2 {
            for name in eligible {
                let handle = lock
                    .open_table(TableOptions::new(path))
                    .map_err(|error| MsError::InvalidInput(error.to_string()))?;
                write_tables.insert(name, handle);
            }
        }
        Ok(Self {
            read_table,
            write_tables,
            flag_row_tile,
            output_disjoint_from_reads,
            flag_row_disjoint_from_reads,
        })
    }

    pub(super) fn split_mut(&mut self) -> (&Table, ParallelWriters<'_>) {
        (
            &self.read_table,
            ParallelWriters {
                write_tables: &mut self.write_tables,
            },
        )
    }

    pub(super) fn writers_mut(&mut self) -> ParallelWriters<'_> {
        ParallelWriters {
            write_tables: &mut self.write_tables,
        }
    }

    /// Return whether `packed`'s `FLAG` writes are guaranteed disjoint from
    /// every row tile read by `next_min_row..=next_max_row`.
    pub(super) fn flag_writes_disjoint(
        &self,
        flag_rows: &[usize],
        next_min_row: usize,
        next_max_row: usize,
    ) -> bool {
        if flag_rows.is_empty() {
            return true;
        }
        let Some(row_tile) = self.flag_row_tile else {
            return false;
        };
        let (Some(&min_f), Some(&max_f)) = (flag_rows.first(), flag_rows.last()) else {
            return true;
        };
        min_f <= max_f
            && (max_f.saturating_add(row_tile) <= next_min_row
                || next_max_row.saturating_add(row_tile) <= min_f)
    }
}

/// Linear auto-vectorizable sigma conversion that avoids stealing Rayon
/// threads when overlapped with `evaluate_batch`.
pub(super) fn fill_sigma_serial(weights: &[f32], out: &mut Vec<f32>) {
    out.resize(weights.len(), 0.0);
    for (dst, &w) in out.iter_mut().zip(weights) {
        *dst = output::sigma(w);
    }
}

fn active_output_columns(output: &Output) -> Vec<&'static str> {
    let mut cols = Vec::with_capacity(4);
    if output.has_weight() {
        cols.push("WEIGHT");
    }
    if output.has_sigma() {
        cols.push("SIGMA");
    }
    if output.has_weight_spectrum() {
        cols.push("WEIGHT_SPECTRUM");
    }
    if output.has_sigma_spectrum() {
        cols.push("SIGMA_SPECTRUM");
    }
    cols
}

/// Return whether `locks` contains the single-part path and open `ParallelIo`.
pub(super) fn open_if_single_part(
    path: &Path,
    table: &Table,
    output: &Output,
    data_column: &str,
    read_model: bool,
    single_spw: bool,
    locks: Option<&BTreeMap<std::path::PathBuf, TableWriteLock>>,
) -> MsResult<Option<ParallelIo>> {
    let Some(locks) = locks else {
        return Ok(None);
    };
    let Some(lock) = locks.get(path) else {
        return Ok(None);
    };
    Ok(Some(ParallelIo::open(
        path,
        table,
        output,
        data_column,
        read_model,
        single_spw,
        lock,
    )?))
}

/// Read `DATA`/`MODEL_DATA`/`FLAG` into `read_state` from `table`. When
/// `overlap_io` is true, runs column reads via OS threads and serial residual
/// subtraction so tile I/O never contends with Rayon compute workers.
pub(super) fn read_packed_samples_on_table(
    table: &Table,
    read_state: &mut super::StatWtReadState,
    data_column: &str,
    read_model: bool,
    shape: [usize; 2],
    overlap_io: bool,
) -> MsResult<bool> {
    use casa_core::Complex32;
    use casa_tables::RowChannelSliceMut;

    if read_model && !crate::weight_spectra::has_column(table, "MODEL_DATA") {
        return Ok(false);
    }
    let rows = read_state.indices_buf.as_slice();
    let Some(total_elems) = shape[0]
        .checked_mul(shape[1])
        .and_then(|cell| cell.checked_mul(rows.len()))
    else {
        return Ok(false);
    };
    read_state
        .data_buf
        .resize(total_elems, Complex32::default());
    read_state.flag_buf.resize(total_elems, false);
    if read_model {
        read_state
            .model_buf
            .resize(total_elems, Complex32::default());
    }
    let (data_ok, model_ok, flag_ok) = if overlap_io {
        std::thread::scope(|scope| {
            let h_data = scope.spawn(|| {
                super::StatWtMs::fill_packed_2d_slice_on_table(
                    table,
                    data_column,
                    rows,
                    shape,
                    RowChannelSliceMut::Complex32(&mut read_state.data_buf),
                    &mut read_state.data_session,
                )
            });
            let h_model = read_model.then(|| {
                scope.spawn(|| {
                    super::StatWtMs::fill_packed_2d_slice_on_table(
                        table,
                        "MODEL_DATA",
                        rows,
                        shape,
                        RowChannelSliceMut::Complex32(&mut read_state.model_buf),
                        &mut read_state.model_session,
                    )
                })
            });
            let flag_ok = super::StatWtMs::fill_packed_2d_slice_on_table(
                table,
                "FLAG",
                rows,
                shape,
                RowChannelSliceMut::Bool(&mut read_state.flag_buf),
                &mut read_state.flag_session,
            );
            let data_ok = h_data.join().expect("statwt data reader panicked");
            let model_ok = h_model
                .map(|h| h.join().expect("statwt model reader panicked"))
                .unwrap_or(Ok(true));
            (data_ok, model_ok, flag_ok)
        })
    } else {
        let (data_ok, (model_ok, flag_ok)) = rayon::join(
            || {
                super::StatWtMs::fill_packed_2d_slice_on_table(
                    table,
                    data_column,
                    rows,
                    shape,
                    RowChannelSliceMut::Complex32(&mut read_state.data_buf),
                    &mut read_state.data_session,
                )
            },
            || {
                rayon::join(
                    || {
                        if read_model {
                            super::StatWtMs::fill_packed_2d_slice_on_table(
                                table,
                                "MODEL_DATA",
                                rows,
                                shape,
                                RowChannelSliceMut::Complex32(&mut read_state.model_buf),
                                &mut read_state.model_session,
                            )
                        } else {
                            Ok(true)
                        }
                    },
                    || {
                        super::StatWtMs::fill_packed_2d_slice_on_table(
                            table,
                            "FLAG",
                            rows,
                            shape,
                            RowChannelSliceMut::Bool(&mut read_state.flag_buf),
                            &mut read_state.flag_session,
                        )
                    },
                )
            },
        );
        (data_ok, model_ok, flag_ok)
    };
    if !(data_ok? && model_ok? && flag_ok?) {
        return Ok(false);
    }
    if read_model {
        if overlap_io {
            for (dst, &m) in read_state.data_buf.iter_mut().zip(&read_state.model_buf) {
                *dst -= m;
            }
        } else {
            super::subtract_model_in_place(&mut read_state.data_buf, &read_state.model_buf);
        }
    }
    Ok(true)
}

pub(super) fn plan_pending_flush(
    pending_packed: Option<&mut PackedUpdates>,
    frontier_tile: Option<usize>,
    row_tile: usize,
    effective_batch_bytes: usize,
    pending_hard_limit: usize,
) -> Option<PackedUpdates> {
    let pending = pending_packed?;
    let bytes = pending.byte_len();
    if bytes < effective_batch_bytes {
        return None;
    }
    let min_rows = if bytes >= pending_hard_limit {
        0
    } else {
        pending.rows.len() / 2
    };
    let mut flush = pending.drain_sorted_before_min(frontier_tile, row_tile, min_rows);
    if flush.is_empty() && bytes >= pending_hard_limit {
        flush = pending.drain_sorted_before(None, row_tile);
    }
    (!flush.is_empty()).then_some(flush)
}

pub(super) fn next_batch_packed_shape(
    ms: &super::StatWtMs,
    models: Option<&[crate::solve::grouping::VisibilityModels]>,
    batch: &[super::grouping::Group<'_>],
    channel_plans: &BTreeMap<i32, super::channels::Channels>,
    correlation_count: &[usize],
) -> Option<[usize; 2]> {
    (ms.is_single_part()
        && models.is_none_or(|m| {
            batch.iter().all(|g| {
                g.rows
                    .iter()
                    .all(|r| m[ms.by_row(r.row_index).0].reads_column(r.field_id))
            })
        }))
    .then(|| super::uniform_batch_shape(batch, channel_plans, correlation_count))
    .flatten()
}

pub(super) fn can_overlap_statwt_read(
    parallel_io: Option<&ParallelIo>,
    next_batch: Option<&[super::grouping::Group<'_>]>,
    next_packed_shape: Option<[usize; 2]>,
    no_per_row_writes: bool,
    flush_flags_now: bool,
    saving_packed: Option<&PackedUpdates>,
) -> bool {
    let (Some(pio), Some(nb), Some(_)) = (parallel_io, next_batch, next_packed_shape) else {
        return false;
    };
    if !no_per_row_writes || (flush_flags_now && !pio.flag_row_disjoint_from_reads) {
        return false;
    }
    saving_packed.is_none_or(|p| {
        pio.output_disjoint_from_reads && {
            let (n_min, n_max) = batch_row_bounds(nb);
            pio.flag_writes_disjoint(&p.flag_rows, n_min, n_max)
        }
    })
}

pub(super) fn sample_batch_view<'a>(
    owned: Option<super::OwnedSamples>,
    batch: &[super::grouping::Group<'_>],
    cur_state: &'a super::StatWtReadState,
    channel_plans: &BTreeMap<i32, super::channels::Channels>,
    correlation_count: &[usize],
) -> super::compute::SampleBatch<'a> {
    match owned {
        None => super::compute::SampleBatch::PackedRef {
            shape: super::uniform_batch_shape(batch, channel_plans, correlation_count)
                .expect("reused buffers imply uniform batch shape"),
            values: &cur_state.data_buf,
            flags: &cur_state.flag_buf,
        },
        Some(super::OwnedSamples::Packed {
            shape,
            values,
            flags,
        }) => super::compute::SampleBatch::PackedOwned {
            shape,
            values,
            flags,
        },
        Some(super::OwnedSamples::PerRow(rows)) => super::compute::SampleBatch::PerRow(rows),
    }
}

fn batch_row_bounds(batch: &[super::grouping::Group<'_>]) -> (usize, usize) {
    let (mut lo, mut hi) = (usize::MAX, 0usize);
    for group in batch {
        for row in &group.rows {
            lo = lo.min(row.row_index);
            hi = hi.max(row.row_index);
        }
    }
    (lo, hi)
}

pub(super) fn build_suffix_min_rows(groups: &[super::grouping::Group<'_>]) -> Vec<usize> {
    let mut suffix_min_row = vec![usize::MAX; groups.len() + 1];
    for idx in (0..groups.len()).rev() {
        let group_min = groups[idx]
            .rows
            .iter()
            .map(|row| row.row_index)
            .min()
            .unwrap_or(usize::MAX);
        suffix_min_row[idx] = suffix_min_row[idx + 1].min(group_min);
    }
    suffix_min_row
}

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_next_owned(
    prefetched: Option<MsResult<bool>>,
    ms: &super::StatWtMs,
    read_state: &mut super::StatWtReadState,
    data_column: super::StatWtDataColumn,
    models: Option<&[crate::solve::grouping::VisibilityModels]>,
    batch: &[super::grouping::Group<'_>],
    channel_plans: &BTreeMap<i32, super::channels::Channels>,
    correlation_count: &[usize],
) -> MsResult<Option<super::OwnedSamples>> {
    if let Some(res) = prefetched
        && res?
    {
        return Ok(None);
    }
    super::read_samples(
        ms,
        read_state,
        data_column,
        models,
        batch,
        channel_plans,
        correlation_count,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn flush_remaining_outputs(
    ms: &mut super::StatWtMs,
    output: &Output,
    columns: &[&str],
    row_tile: usize,
    pending_packed: Option<PackedUpdates>,
    unsaved_per_row: &mut Vec<super::RowUpdate>,
    pending_flag_rows: &mut Vec<(usize, bool)>,
    write_scratch: &mut StatWtWriteScratch,
    parallel_io: Option<&mut ParallelIo>,
    locks: &mut BTreeMap<std::path::PathBuf, TableWriteLock>,
) -> MsResult<()> {
    if let Some(mut pending) = pending_packed {
        let mut flush = pending.drain_sorted_before(None, row_tile);
        let mut writers = parallel_io.map(ParallelIo::writers_mut);
        ms.persist_packed(output, &mut flush, write_scratch, writers.as_mut(), locks)?;
    }
    if !unsaved_per_row.is_empty() {
        ms.persist(columns, unsaved_per_row, locks)?;
    }
    if !pending_flag_rows.is_empty() {
        ms.persist_flag_rows(pending_flag_rows, locks)?;
    }
    Ok(())
}

#[cfg(test)]
mod parallel_io_tests {
    use casa_core::{
        ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
    };
    use casa_ms::schema::main_table::REQUIRED_COLUMNS;
    use casa_ms::{ColumnKind, MeasurementSet, MeasurementSetBuilder, MsSelection};
    use casa_tables::ColumnSchema;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    use super::*;
    use crate::statwt::{
        StatWtAlgorithm, StatWtChannelBin, StatWtCombine, StatWtDataColumn, StatWtMs,
        StatWtOptions, StatWtTimeBin, estimate_statwt,
    };

    fn single_spw_ms(path: &Path, standard: bool) {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let freqs: Vec<f64> = (0..8).map(|i| 1.0e9 + i as f64 * 1.0e6).collect();
        ms.subtable_mut(casa_ms::SubtableId::SpectralWindow)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(8))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("S0".into()))),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                RecordField::new(
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[8]), freqs).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new(
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new(
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("TOTAL_BANDWIDTH", Value::Scalar(ScalarValue::Float64(8e6))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(casa_ms::SubtableId::Polarization)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new(
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![5, 8]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 2])))),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(casa_ms::SubtableId::DataDescription)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
        for row_idx in 0..4usize {
            let mut fields: Vec<RecordField> = REQUIRED_COLUMNS
                .iter()
                .map(|column| {
                    let value = match (column.name, column.data_type, column.column_kind) {
                        ("ANTENNA2", _, _) => Value::Scalar(ScalarValue::Int32(1)),
                        ("TIME" | "TIME_CENTROID", _, _) => {
                            Value::Scalar(ScalarValue::Float64(100.0 + row_idx as f64 * 10.0))
                        }
                        (_, PrimitiveType::Int32, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Int32(0))
                        }
                        (_, PrimitiveType::Float64, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Float64(1.0))
                        }
                        (_, PrimitiveType::Bool, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Bool(false))
                        }
                        (_, PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => {
                            let shape = if ndim == 2 { vec![2, 8] } else { vec![1; ndim] };
                            Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&shape), false)))
                        }
                        (_, PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                            Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                        }
                        (_, PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                            Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2]), 1.0)))
                        }
                        _ => unreachable!("unexpected MAIN column {}", column.name),
                    };
                    RecordField::new(column.name, value)
                })
                .collect();
            let scale = (row_idx + 1) as f32;
            let mut vals = Vec::with_capacity(16);
            for chan in 0..8 {
                let x = scale * (chan as f32 - 3.5);
                vals.push(Complex32::new(x, -x));
                vals.push(Complex32::new(2.0 * x, -2.0 * x));
            }
            let data = ArrayD::from_shape_vec(IxDyn(&[2, 8]).f(), vals).unwrap();
            fields.push(RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(data)),
            ));
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        if standard {
            ms.save_as_standard(path).unwrap();
        } else {
            ms.save_as(path).unwrap();
        }
    }

    #[test]
    fn parallel_tsm_spectra_with_standard_stman_sigma_fallback_writes_exact_sigma() {
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("packed_sigma_fallback.ms");
        single_spw_ms(&path, true);
        let canonical = path.canonicalize().unwrap();
        let opts = StatWtOptions {
            data_column: StatWtDataColumn::Data,
            algorithm: StatWtAlgorithm::Classic,
            minimum_samples: 2,
            combine: StatWtCombine::default(),
            time_bin: StatWtTimeBin::Timestamps(1),
            sliding: false,
            channel_bin: StatWtChannelBin::Channels(4),
            fit_spw: String::new(),
            exclude_channels: false,
            weight_range: None,
        };
        let mut locks = StatWtMs::write_locks(std::slice::from_ref(&canonical)).unwrap();
        let mut ms = StatWtMs::open(&canonical, false).unwrap();
        let selection = ms.select(&MsSelection::default()).unwrap();
        estimate_statwt(&mut ms, &selection, &opts, Some(&mut locks)).unwrap();
        drop(ms);

        let check = MeasurementSet::open(&canonical).unwrap();
        let table = check.main_table();
        let plan = Output::plan(table, StatWtDataColumn::Data, true, &[0, 1, 2, 3], false).unwrap();
        let mut pio = ParallelIo::open(
            &canonical,
            table,
            &plan.output,
            "DATA",
            false,
            true,
            &locks[&canonical],
        )
        .unwrap();
        assert!(pio.writers_mut().has_parallel_writers());
        assert!(!pio.write_tables.contains_key("SIGMA"));
        drop(pio);
        drop(check);
        for lock in locks.into_values() {
            lock.release().unwrap();
        }

        let check = MeasurementSet::open(&canonical).unwrap();
        let table = check.main_table();
        let weights = table
            .column_accessor("WEIGHT")
            .unwrap()
            .array_cells_owned_uncached(&[0, 1, 2, 3])
            .unwrap();
        let sigmas = table
            .column_accessor("SIGMA")
            .unwrap()
            .array_cells_owned_uncached(&[0, 1, 2, 3])
            .unwrap();
        for row in 0..4 {
            let (Some(ArrayValue::Float32(w)), Some(ArrayValue::Float32(s))) =
                (&weights[row], &sigmas[row])
            else {
                panic!("WEIGHT/SIGMA defined at row {row}");
            };
            for corr in 0..2 {
                assert!(w[corr] > 0.0, "row {row} corr {corr} weight {}", w[corr]);
                let expected_sigma = output::sigma(w[corr]);
                assert!(
                    (s[corr] - expected_sigma).abs() <= 1e-6 * expected_sigma,
                    "row {row} corr {corr}: sigma={} expected={expected_sigma}",
                    s[corr]
                );
            }
        }
    }

    #[test]
    fn shared_standard_stman_and_multi_spw_tsm_gate_overlapped_prefetch() {
        let scratch = tempfile::tempdir().unwrap();
        let std_path = scratch.path().join("shared_dm.ms");
        single_spw_ms(&std_path, true);
        let std_canonical = std_path.canonicalize().unwrap();
        let lock = TableWriteLock::acquire_to_reread(&std_canonical, 0).unwrap();
        let ms = MeasurementSet::open(&std_canonical).unwrap();
        let plan = Output::plan(
            ms.main_table(),
            StatWtDataColumn::Data,
            false,
            &[0, 1],
            false,
        )
        .unwrap();
        let pio = ParallelIo::open(
            &std_canonical,
            ms.main_table(),
            &plan.output,
            "DATA",
            false,
            true,
            &lock,
        )
        .unwrap();
        assert!(!pio.output_disjoint_from_reads);
        assert!(!pio.flag_row_disjoint_from_reads);
        assert!(pio.flag_row_tile.is_none());
        assert!(!pio.flag_writes_disjoint(&[0], 100, 200));
        drop(pio);
        drop(ms);
        lock.release().unwrap();

        let tsm_path = scratch.path().join("tsm_dm.ms");
        single_spw_ms(&tsm_path, false);
        let tsm_canonical = tsm_path.canonicalize().unwrap();
        let lock = TableWriteLock::acquire_to_reread(&tsm_canonical, 0).unwrap();
        let ms = MeasurementSet::open(&tsm_canonical).unwrap();
        let plan = Output::plan(
            ms.main_table(),
            StatWtDataColumn::Data,
            false,
            &[0, 1],
            false,
        )
        .unwrap();
        let multi = ParallelIo::open(
            &tsm_canonical,
            ms.main_table(),
            &plan.output,
            "DATA",
            false,
            false,
            &lock,
        )
        .unwrap();
        assert!(multi.output_disjoint_from_reads);
        assert!(multi.flag_row_disjoint_from_reads);
        assert!(multi.flag_row_tile.is_none());
        assert!(!multi.flag_writes_disjoint(&[0], 100, 200));
        drop(multi);
        drop(ms);
        lock.release().unwrap();
    }
}
