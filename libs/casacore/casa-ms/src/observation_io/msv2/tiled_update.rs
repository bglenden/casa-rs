// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct in-place tiled creation and window patching for MSv2 visibility columns.

use std::mem::size_of;

use casa_core::ArrayValue;
use casa_observation::{
    Correlation, ObservationError, PartitionEntry, PatchValues, WeightChannels, WritableRole,
    uniform_over_channels,
};
use casa_tables::{Table, TableWriteLock, TiledComplex32Fill, TiledComplex32WindowPatch};
use ndarray::{ArrayD, ArrayView3, Axis, IxDyn, ShapeBuilder};
use num_complex::Complex32;

use super::Msv2Observation;
use super::index::NO_ROW;
use super::standard_scratch::is_standard_scratch;
use crate::MeasurementSet;
use crate::observation_io::update::{request_error, storage};
use crate::schema::main_table::initial_model_visibility;

/// A bound target: the role and the MAIN column it writes.
pub(super) struct Column {
    pub(super) role: WritableRole,
    pub(super) name: String,
}

/// One target's cells for a batch's present rows, in row order.
pub(super) type Cells = Vec<ArrayValue>;

/// The part of a MAIN cell a batch covers.
pub(super) struct Window<'a> {
    pub(super) first_channel: usize,
    pub(super) channels: usize,
    pub(super) products: &'a [usize],
    pub(super) correlations: usize,
    /// Every channel and product of the cell.
    pub(super) whole: bool,
}

/// Distinct seed vectors across `observation`'s partitions and each partition's pattern index.
fn partition_seed_patterns(
    observation: &Msv2Observation,
) -> Result<(Vec<Vec<Complex32>>, Vec<u32>), ObservationError> {
    let partitions = &observation.catalogue().partitions;
    let mut patterns: Vec<Vec<Complex32>> = Vec::new();
    let mut partition_pattern = Vec::with_capacity(partitions.len());
    for entry in partitions {
        let seed: Vec<Complex32> = entry
            .correlations
            .iter()
            .map(|corr| initial_model_visibility(corr.casacore_code()))
            .collect();
        let idx = if let Some(existing) = patterns.iter().position(|known| *known == seed) {
            existing
        } else {
            patterns.push(seed);
            patterns.len() - 1
        };
        let idx = u32::try_from(idx)
            .map_err(|_| request_error("too many distinct MODEL_DATA seed patterns"))?;
        partition_pattern.push(idx);
    }
    Ok((patterns, partition_pattern))
}

/// Workspace bytes needed when creating `MODEL_DATA` via a direct seeded clone
/// across partitions with distinct correlation seed vectors.
pub(super) fn mixed_model_seed_map_bytes(observation: &Msv2Observation) -> usize {
    let Ok((patterns, _)) = partition_seed_patterns(observation) else {
        return observation.main_rows().saturating_mul(2 * size_of::<u32>());
    };
    if patterns.len() <= 1 {
        0
    } else {
        // Caller `row_patterns` plus cloned per-cube row map in `casa-tables`.
        observation.main_rows().saturating_mul(2 * size_of::<u32>())
    }
}

/// Create `MODEL_DATA` directly on disk as a seeded clone of `DATA`'s tiled
/// storage manager, writing CASA's initial model in a single pass without
/// copying `DATA`'s `.tsm` payload or running `seed_model`.
pub(super) fn install_seeded_tiled_model(
    table: &mut Table,
    lock: &mut TableWriteLock,
    observation: &Msv2Observation,
) -> Result<usize, ObservationError> {
    let rows = observation.main_rows();
    if table.row_count() != rows {
        return Err(request_error(format!(
            "MAIN has {} rows and had {rows} when MODEL_DATA seeding started",
            table.row_count()
        )));
    }
    let (patterns, partition_pattern) = partition_seed_patterns(observation)?;
    if observation.partitions.len() != partition_pattern.len() {
        return Err(request_error(
            "catalogue partition count disagrees with indexed MSv2 partitions",
        ));
    }

    let (row_patterns, uniform_only) = if patterns.len() <= 1 {
        (Vec::new(), true)
    } else {
        let mut row_patterns = Vec::new();
        row_patterns.try_reserve_exact(rows).map_err(|_| {
            request_error(format!(
                "MODEL_DATA seed map for {rows} rows exceeds available memory"
            ))
        })?;
        row_patterns.resize(rows, u32::MAX);
        for (partition, &pat_idx) in observation.partitions.iter().zip(&partition_pattern) {
            for &row in partition.grid.cells.iter().filter(|row| **row != NO_ROW) {
                let slot = row_patterns.get_mut(row as usize).ok_or_else(|| {
                    request_error(format!("MODEL_DATA seed grid has invalid MAIN row {row}"))
                })?;
                if *slot != u32::MAX {
                    return Err(request_error(format!(
                        "MODEL_DATA seed grid repeats MAIN row {row}"
                    )));
                }
                *slot = pat_idx;
            }
        }
        if row_patterns.contains(&u32::MAX) {
            return Err(request_error(
                "not every MAIN row is placed in a partition for MODEL_DATA seeding",
            ));
        }
        (row_patterns, false)
    };

    let fill = if uniform_only {
        let uniform = patterns.first().map(Vec::as_slice).unwrap_or(&[]);
        TiledComplex32Fill::UniformCorrelations(uniform)
    } else {
        TiledComplex32Fill::PerRowCorrelations {
            patterns: &patterns,
            row_patterns: &row_patterns,
        }
    };

    // Record write intent before mutating on-disk tiled files so any
    // interrupted or post-publish failure still updates casacore sync data.
    lock.record_write();
    if let Err(error) = table.prepare_patch().and_then(|patch| {
        patch
            .using_write_lock(Some(lock))
            .add_tiled_column_clone_complex32_filled("DATA", "MODEL_DATA", "TiledMODEL_DATA", fill)
    }) {
        let _ = table.resync_or_discard();
        return Err(storage(error));
    }
    Ok(rows)
}

/// Attempt to patch a 2-D `Complex32` visibility window directly inside an
/// eligible single-column tiled manager. Returns `Ok(false)` when the caller
/// must fall back to `column_cells` + `mutate`.
pub(super) fn try_patch_tiled_visibilities(
    table: &mut Table,
    lock: &mut TableWriteLock,
    column: &str,
    value: &PatchValues<'_>,
    present: &[(usize, usize)],
    window: &Window<'_>,
) -> Result<bool, ObservationError> {
    let PatchValues::Visibilities { values, written } = value else {
        return Ok(false);
    };
    let patch = TiledComplex32WindowPatch {
        present,
        first_channel: window.first_channel,
        cell_channels: window.channels,
        cell_correlations: window.correlations,
        products: window.products,
        values: *values,
        written: *written,
    };
    match table.prepare_patch().and_then(|handle| {
        handle
            .using_write_lock(Some(lock))
            .patch_tiled_complex32_window(column, &patch)
    }) {
        Ok(applied) => {
            if applied {
                lock.record_write();
            }
            Ok(applied)
        }
        Err(error) => {
            // Earlier tile runs may have reached disk before the error.
            lock.record_write();
            let _ = table.resync_or_discard();
            Err(storage(error))
        }
    }
}

/// The delivered products' positions among the partition's.
pub(super) fn product_indices(
    correlations: &[Correlation],
    entry: &PartitionEntry,
) -> Result<Vec<usize>, ObservationError> {
    let mut indices = Vec::with_capacity(correlations.len());
    for product in correlations {
        let idx = entry
            .correlations
            .iter()
            .position(|known| known == product)
            .ok_or_else(|| request_error("a delivered product is not the partition's"))?;
        if indices.contains(&idx) {
            return Err(request_error("a delivered product is repeated"));
        }
        indices.push(idx);
    }
    Ok(indices)
}

/// Refuse, before anything is written, a change the store cannot make:
/// clearing a flag where no row exists, or a weight shared by channels
/// changed for some channels only (`WEIGHT` without `WEIGHT_SPECTRUM`).
pub(super) fn refuse_unaddressable(
    column: &Column,
    value: &PatchValues<'_>,
    cells: &[u32],
    window: &Window<'_>,
) -> Result<(), ObservationError> {
    match value {
        PatchValues::Flags {
            clear: Some(clear), ..
        } => {
            let padded_cleared = cells.iter().enumerate().any(|(sample, row)| {
                *row == NO_ROW && clear.slice(ndarray::s![sample, .., ..]).iter().any(|c| *c)
            });
            if padded_cleared {
                return Err(request_error(
                    "a flag cleared where the MeasurementSet holds no row (padding)",
                ));
            }
        }
        PatchValues::Weights {
            values,
            channels: WeightChannels::Delivered,
        } if column.name == "WEIGHT" => {
            let every_channel = window.first_channel == 0 && values.shape()[1] == window.channels;
            if !every_channel || !uniform_over_channels(values) {
                return Err(request_error(
                    "WEIGHT is one value per row and correlation that every channel reads: \
                     changing it for some channels changes the others too; give every \
                     channel one value, or change all channels (WeightChannels::All)",
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

/// `column`'s new cells for the `present` (sample, row) pairs, and how
/// many cells were read to merge into: those the patch covers partly, read
/// in one call past the table's row cache, which would otherwise load
/// every row of MAIN (ADR-0008).
pub(super) fn column_cells(
    ms: &MeasurementSet,
    column: &Column,
    value: &PatchValues<'_>,
    present: &[(usize, usize)],
    window: &Window<'_>,
) -> Result<(Cells, usize), ObservationError> {
    let partly: Vec<bool> = present
        .iter()
        .map(|(sample, _)| !covers_whole(column, value, *sample, window))
        .collect();
    let rows: Vec<usize> = present
        .iter()
        .zip(&partly)
        .filter(|(_, partly)| **partly)
        .map(|((_, row), _)| *row)
        .collect();
    let shape = [window.correlations, window.channels];
    let main = ms.main_table();
    let stored_cells = if rows.is_empty() {
        Vec::new()
    } else {
        let cells = main.column_accessor(&column.name).map_err(storage)?;
        if is_standard_scratch(main, &column.name) {
            cells
                .read_checked_array_cells_with_shape(&rows, &shape)
                .map_err(storage)?
        } else {
            cells.array_cells_owned_uncached(&rows).map_err(storage)?
        }
    };
    if stored_cells.len() != rows.len() {
        return Err(super::invalid(format!(
            "MAIN {} returned {} cells for {} requested rows",
            column.name,
            stored_cells.len(),
            rows.len()
        )));
    }
    let mut stored = stored_cells.into_iter();
    let mut cells = Vec::with_capacity(present.len());
    for (&(sample, _), partly) in present.iter().zip(partly) {
        let stored = partly
            .then(|| {
                stored
                    .next()
                    .flatten()
                    .ok_or_else(|| super::invalid(format!("a {} cell is undefined", column.name)))
            })
            .transpose()?;
        let cell = match value {
            PatchValues::Visibilities { values, written } => {
                let sample_values = values.index_axis(Axis(0), sample);
                let contiguous = sample_values.as_slice();
                let cell = if stored.is_none()
                    && written.is_none()
                    && window.whole
                    && window.products.iter().copied().eq(0..window.correlations)
                    && let Some(values) = contiguous
                {
                    // A delivered [channel, correlation] sample is already
                    // in the MSv2 cell's Fortran [correlation, channel] order.
                    ArrayD::from_shape_vec(IxDyn(&shape).f(), values.to_vec()).map_err(|_| {
                        request_error(
                            "the delivered visibility patch does not match the cell shape",
                        )
                    })?
                } else {
                    let mut cell = match stored {
                        Some(stored) => complex(stored, &shape)?,
                        None => ArrayD::from_elem(IxDyn(&shape), Complex32::default()),
                    };
                    overlay(&mut cell, values, written.as_ref(), sample, window);
                    cell
                };
                ArrayValue::Complex32(cell)
            }
            PatchValues::Flags { set, clear } => {
                let mut cell = match stored {
                    Some(stored) => boolean(stored, &shape)?,
                    None => ArrayD::from_elem(IxDyn(&shape), false),
                };
                change_flags(&mut cell, set.as_ref(), clear.as_ref(), sample, window);
                ArrayValue::Bool(cell)
            }
            PatchValues::Weights { values, channels } => {
                let expected_shape: &[usize] = if column.name == "WEIGHT" {
                    &shape[..1]
                } else {
                    &shape
                };
                let stored = stored
                    .map(|value| float(value, expected_shape))
                    .transpose()?;
                ArrayValue::Float32(weight_cell(
                    column, values, *channels, sample, window, stored,
                )?)
            }
        };
        cells.push(cell);
    }
    Ok((cells, rows.len()))
}

/// Whether `value` supplies `sample`'s whole `column` cell, which is then
/// written without being read: every channel and product, every element
/// a visibility mask or a flag change names, and for weights every product
/// (and channel, unless `WEIGHT` is one value per correlation).
pub(super) fn covers_whole(
    column: &Column,
    value: &PatchValues<'_>,
    sample: usize,
    window: &Window<'_>,
) -> bool {
    let all_products = window.products.len() == window.correlations;
    match value {
        PatchValues::Visibilities { written, .. } => {
            window.whole
                && written
                    .as_ref()
                    .is_none_or(|written| written.index_axis(Axis(0), sample).iter().all(|on| *on))
        }
        // A change with neither mask assigns nothing: every flag keeps its
        // stored value.
        PatchValues::Flags { set, clear } => {
            if !window.whole {
                return false;
            }
            match (set, clear) {
                (Some(set), Some(clear)) => set
                    .index_axis(Axis(0), sample)
                    .iter()
                    .zip(clear.index_axis(Axis(0), sample).iter())
                    .all(|(&s, &c)| s || c),
                (Some(mask), None) | (None, Some(mask)) => {
                    mask.index_axis(Axis(0), sample).iter().all(|&on| on)
                }
                (None, None) => false,
            }
        }
        PatchValues::Weights { channels, .. } => {
            all_products
                && (column.name == "WEIGHT" || *channels == WeightChannels::All || window.whole)
        }
    }
}

/// Write `values`' sample into the `[correlation, channel]` cell, where
/// `written` holds when given.
fn overlay<T: Copy>(
    cell: &mut ArrayD<T>,
    values: &ArrayView3<'_, T>,
    written: Option<&ArrayView3<'_, bool>>,
    sample: usize,
    window: &Window<'_>,
) {
    for (channel, row) in values
        .slice(ndarray::s![sample, .., ..])
        .outer_iter()
        .enumerate()
    {
        for (product, value) in row.iter().enumerate() {
            if written.is_none_or(|written| written[[sample, channel, product]]) {
                cell[[window.products[product], window.first_channel + channel]] = *value;
            }
        }
    }
}

/// Apply a flag change to the `[correlation, channel]` cell.
fn change_flags(
    cell: &mut ArrayD<bool>,
    set: Option<&ArrayView3<'_, bool>>,
    clear: Option<&ArrayView3<'_, bool>>,
    sample: usize,
    window: &Window<'_>,
) {
    for (mask, to) in [(set, true), (clear, false)] {
        let Some(mask) = mask else { continue };
        for (channel, row) in mask
            .slice(ndarray::s![sample, .., ..])
            .outer_iter()
            .enumerate()
        {
            for (product, on) in row.iter().enumerate() {
                if *on {
                    cell[[window.products[product], window.first_channel + channel]] = to;
                }
            }
        }
    }
}

/// The weight cell of `sample`: `WEIGHT` `[correlation]` takes each
/// product's one value; `WEIGHT_SPECTRUM` `[correlation, channel]` takes the
/// delivered channels, or every channel for [`WeightChannels::All`]. The
/// cell starts from `stored` when the patch covers it partly
/// ([`covers_whole`]).
fn weight_cell(
    column: &Column,
    values: &ArrayView3<'_, f32>,
    channels: WeightChannels,
    sample: usize,
    window: &Window<'_>,
    stored: Option<ArrayD<f32>>,
) -> Result<ArrayD<f32>, ObservationError> {
    if column.name == "WEIGHT" {
        if values.shape()[1] == 0 {
            return Err(request_error(
                "WEIGHT patch requires at least one delivered channel",
            ));
        }
        let mut cell = stored.unwrap_or_else(|| ArrayD::zeros(IxDyn(&[window.correlations])));
        for (product, corr) in window.products.iter().enumerate() {
            cell[[*corr]] = values[[sample, 0, product]];
        }
        return Ok(cell);
    }
    let mut cell =
        stored.unwrap_or_else(|| ArrayD::zeros(IxDyn(&[window.correlations, window.channels])));
    if channels == WeightChannels::All {
        if values.shape()[1] == 0 {
            return Err(request_error(
                "WeightChannels::All patch requires at least one delivered channel",
            ));
        }
        for (product, corr) in window.products.iter().enumerate() {
            let value = values[[sample, 0, product]];
            cell.slice_mut(ndarray::s![*corr, ..]).fill(value);
        }
    } else {
        overlay(&mut cell, values, None, sample, window);
    }
    Ok(cell)
}

fn expect_shape<T>(
    cell: ArrayD<T>,
    expected: &[usize],
    label: &str,
) -> Result<ArrayD<T>, ObservationError> {
    if cell.shape() != expected {
        return Err(super::invalid(format!(
            "stored {label} cell has shape {:?}; expected {expected:?}",
            cell.shape()
        )));
    }
    Ok(cell)
}

fn complex(value: ArrayValue, expected: &[usize]) -> Result<ArrayD<Complex32>, ObservationError> {
    match value {
        ArrayValue::Complex32(cell) => expect_shape(cell, expected, "visibility"),
        _ => Err(super::invalid("a visibility cell is not complex64")),
    }
}

fn boolean(value: ArrayValue, expected: &[usize]) -> Result<ArrayD<bool>, ObservationError> {
    match value {
        ArrayValue::Bool(cell) => expect_shape(cell, expected, "FLAG"),
        _ => Err(super::invalid("a FLAG cell is not boolean")),
    }
}

fn float(value: ArrayValue, expected: &[usize]) -> Result<ArrayD<f32>, ObservationError> {
    match value {
        ArrayValue::Float32(cell) => expect_shape(cell, expected, "weight"),
        _ => Err(super::invalid("a weight cell is not float32")),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::fs::File;
    use std::path::Path;

    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::{EpochRef, MjdHighPrec};
    use casa_core::{ArrayValue, PrimitiveType, Value};
    use casa_observation::{
        AccessRequest, BatchBuffers, Correlation, CorrelationRequest, FieldSelection, Grouping,
        ObservationId, PartitionEntry, PartitionId, PatchValues, ReadEvent, Roles, TimeSelection,
        UpdateTarget, WeightChannels, WeightRequest, WindowId, WritableRole,
    };
    use casa_tables::{
        ColumnBinding, ColumnSchema, DataManagerKind, Table, TableOptions, TableWriteLock,
    };
    use flate2::read::GzDecoder;
    use ndarray::{Array3, ArrayD, IxDyn};
    use num_complex::Complex32;
    use tar::Archive;

    use super::*;
    use crate::observation_io::{OpenOptions, open_update};

    fn unpack_trial(root: &Path) -> std::path::PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        Archive::new(GzDecoder::new(File::open(archive).expect("fixture")))
            .unpack(root)
            .expect("unpack");
        root.join("ms_trial.ms")
    }

    fn base_request(channels: usize) -> AccessRequest {
        AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".to_string(),
            roles: Roles::ALL,
            channels: 0..channels,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            weights: WeightRequest::Stored,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        }
    }

    #[test]
    fn failed_tiled_model_install_records_write_and_resyncs_phantom_column() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial(root.path());

        let obs = Msv2Observation::open_with(&path, &OpenOptions::default()).expect("obs");
        let mut lock = TableWriteLock::acquire_to_reread(&path, 0).expect("lock");
        let before_counter = lock.modify_counter().expect("before counter");
        let mut table = Table::open(TableOptions::new(&path)).expect("open MAIN");
        // Add an incompatible Float32 MODEL_DATA in memory to force install failure
        // after record_write() has armed publication.
        table
            .add_column(
                ColumnSchema::array_variable("MODEL_DATA", PrimitiveType::Float32, Some(2)),
                None,
            )
            .expect("add bad schema column");
        assert!(
            table
                .schema()
                .expect("schema")
                .contains_column("MODEL_DATA")
        );

        let _err = install_seeded_tiled_model(&mut table, &mut lock, &obs)
            .expect_err("type mismatch must fail install");
        // Resync cleared the unpersisted in-memory MODEL_DATA schema column.
        assert!(
            !table
                .schema()
                .expect("schema")
                .contains_column("MODEL_DATA"),
            "failed install must not leave phantom column in table schema"
        );
        lock.release().expect("release lock");

        // Re-acquiring confirms the write counter advanced because record_write was armed.
        let check = TableWriteLock::acquire_to_reread(&path, 0).expect("relock");
        let after_counter = check.modify_counter().expect("after counter");
        assert_ne!(
            after_counter, before_counter,
            "lock must record write before attempting disk mutation"
        );
        check.release().expect("release check");
    }

    #[test]
    fn reacquired_lock_revalidates_changed_standard_scratch() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial(root.path());

        // Ensure MODEL_DATA exists in StandardStMan so the session starts bounded.
        let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
        let shape = main
            .column_accessor("DATA")
            .expect("DATA")
            .array_shapes_uncached(&[0])
            .expect("DATA shape")[0]
            .clone()
            .expect("defined DATA shape");
        if !main.schema().expect("schema").contains_column("MODEL_DATA") {
            let zeros = Value::Array(ArrayValue::Complex32(ArrayD::zeros(IxDyn(&shape))));
            main.add_column(
                ColumnSchema::array_variable("MODEL_DATA", PrimitiveType::Complex32, Some(2)),
                Some(zeros),
            )
            .expect("add MODEL_DATA");
        }
        main.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save MAIN in StandardStMan");

        let target = UpdateTarget::new("model", WritableRole::Visibilities);
        let session = open_update(&path, &OpenOptions::default(), &[target]).expect("session");
        let request = base_request(shape[1]);
        let mut traversal = session.observation().bind_read(&request).expect("bind");
        let mut updater = session.updater(&request, &[0]).expect("updater");
        let mut buffers = BatchBuffers::default();
        let batch = loop {
            match traversal.next(&mut buffers).expect("next") {
                Some(ReadEvent::Batch(batch)) => break batch,
                Some(_) => continue,
                None => panic!("expected visibility batch"),
            }
        };

        // Simulate a prior failed write releasing MAIN's lock while updater stays live.
        session.clear_lock_for_test();

        // Externally move MODEL_DATA to StManAipsIO so it is no longer in-place writable.
        let main = Table::open(TableOptions::new(&path)).expect("reopen MAIN");
        let bindings: HashMap<String, ColumnBinding> = main
            .schema()
            .expect("schema")
            .columns()
            .iter()
            .map(|col| {
                let dm = if col.name() == "MODEL_DATA" {
                    DataManagerKind::StManAipsIO
                } else {
                    DataManagerKind::StandardStMan
                };
                (
                    col.name().to_string(),
                    ColumnBinding {
                        data_manager: dm,
                        tile_shape: None,
                    },
                )
            })
            .collect();
        main.save_with_bindings(TableOptions::new(&path), &bindings)
            .expect("relayout MODEL_DATA to StManAipsIO");

        let patch = Array3::from_elem(batch.shape(), Complex32::new(1.0, 0.0));
        let err = updater
            .write(&batch, &[PatchValues::visibilities(patch.view())])
            .expect_err("re-acquired lock must refuse changed layout");
        let reason = format!("{err:?}");
        assert!(
            reason.contains("MODEL_DATA") && reason.contains("in place"),
            "{reason}"
        );
    }

    #[test]
    fn reacquired_lock_refuses_externally_removed_column_without_recording_write() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial(root.path());
        let target = UpdateTarget {
            create: true,
            ..UpdateTarget::new("model", WritableRole::Visibilities)
        };
        let session = open_update(&path, &OpenOptions::default(), &[target]).expect("session");
        let request = base_request(8);
        let mut traversal = session.observation().bind_read(&request).expect("bind");
        let mut updater = session.updater(&request, &[0]).expect("updater");
        let mut buffers = BatchBuffers::default();
        let batch = loop {
            match traversal.next(&mut buffers).expect("next") {
                Some(ReadEvent::Batch(batch)) => break batch,
                Some(_) => continue,
                None => panic!("expected batch"),
            }
        };

        session.clear_lock_for_test();
        {
            let mut main = Table::open(TableOptions::new(&path)).expect("reopen MAIN");
            main.remove_column("MODEL_DATA").expect("remove MODEL_DATA");
            main.save(TableOptions::new(&path)).expect("save MAIN");
        }
        let probe = TableWriteLock::acquire_to_reread(&path, 0).expect("probe");
        let before = probe.modify_counter().expect("before counter");
        probe.release().expect("release probe");

        let patch = Array3::from_elem(batch.shape(), Complex32::new(1.0, 0.0));
        let err = updater
            .write(&batch, &[PatchValues::visibilities(patch.view())])
            .expect_err("removed column must be refused");
        assert!(err.to_string().contains("was removed from MAIN"), "{err}");

        let probe = TableWriteLock::acquire_to_reread(&path, 0).expect("probe after");
        assert_eq!(
            probe.modify_counter().expect("after counter"),
            before,
            "refusing removed column must not falsely record a write"
        );
        probe.release().expect("release probe after");
    }

    #[cfg(unix)]
    #[test]
    fn directory_swap_to_same_row_count_ms_is_refused() {
        let root_a = tempfile::tempdir().expect("root_a");
        let root_b = tempfile::tempdir().expect("root_b");
        let path_a = unpack_trial(root_a.path());
        let path_b = unpack_trial(root_b.path());

        let target = UpdateTarget::new("base", WritableRole::Visibilities);
        let session = open_update(&path_a, &OpenOptions::default(), &[target]).expect("session");
        let moved_a = root_a.path().join("original.ms");
        std::fs::rename(&path_a, &moved_a).expect("move original away");
        std::os::unix::fs::symlink(&path_b, &path_a).expect("swap symlink");

        let err = match session.updater(&base_request(8), &[0]) {
            Ok(_) => panic!("symlinked replacement must be refused"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("no longer a regular directory")
                || err.to_string().contains("was replaced"),
            "{err}"
        );

        std::fs::remove_file(&path_a).expect("remove symlink");
        let copy_path = unpack_trial(root_a.path());
        assert_eq!(copy_path, path_a);
        let err = match session.updater(&base_request(8), &[0]) {
            Ok(_) => panic!("replaced directory with same row count must be refused"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("was replaced"), "{err}");
    }

    #[test]
    fn poisoned_writer_refuses_new_ops_while_lease_still_releases_lock() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack_trial(root.path());
        let obs = Msv2Observation::open_with(&path, &OpenOptions::default()).expect("obs");
        let update = super::super::update::Msv2Update::over(obs).expect("update");
        let target = casa_observation::ResolvedTarget {
            target: UpdateTarget::new("base", WritableRole::Visibilities),
            variable: "DATA".to_string(),
            aliases: Vec::new(),
            created: false,
        };
        let req = base_request(8);
        update.hold_and_poison_for_test();

        let err = update
            .preflight(std::slice::from_ref(&target))
            .expect_err("poisoned preflight must fail");
        assert!(err.to_string().contains("poisoned"), "{err}");
        let err = update
            .write_bytes(&req, &[&target])
            .expect_err("poisoned write_bytes must fail");
        assert!(err.to_string().contains("poisoned"), "{err}");

        // Leaving reports poison AND still releases MAIN's write lock cleanly.
        let err = update
            .leave_for_test()
            .expect_err("poisoned leave returns error");
        assert!(err.to_string().contains("poisoned"), "{err}");
        let lock = TableWriteLock::acquire_to_reread(&path, 1)
            .expect("MAIN lock must be released despite mutex poison");
        lock.release().expect("release lock");
    }

    #[test]
    fn patch_helpers_reject_duplicate_products_bad_shapes_and_zero_channel_weights() {
        let entry = PartitionEntry {
            spectral_window: "spw0".to_string(),
            window: WindowId(0),
            frequencies_hz: vec![1.0e9, 2.0e9],
            frequency_frame: FrequencyRef::TOPO,
            channel_widths_hz: vec![1.0e6, 1.0e6],
            correlations: vec![Correlation::XX, Correlation::YY],
            intents: Vec::new(),
            observation: ObservationId(0),
            feeds: None,
            fields: Vec::new(),
            scans: Vec::new(),
            baselines: Vec::new(),
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            states: Vec::new(),
            processor: None,
        };
        let err = product_indices(&[Correlation::XX, Correlation::XX], &entry)
            .expect_err("duplicate correlation product must fail");
        assert!(err.to_string().contains("repeated"), "{err}");

        let bad_vis = ArrayValue::Complex32(ArrayD::zeros(IxDyn(&[1, 2])));
        assert!(complex(bad_vis, &[2, 2]).is_err());
        let bad_flag = ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[4]), false));
        assert!(boolean(bad_flag, &[2, 2]).is_err());
        let bad_weight = ArrayValue::Float32(ArrayD::zeros(IxDyn(&[2, 2])));
        assert!(float(bad_weight, &[2]).is_err());

        let empty_channels = Array3::<f32>::zeros((1, 0, 2));
        let window = Window {
            first_channel: 0,
            channels: 0,
            products: &[0, 1],
            correlations: 2,
            whole: true,
        };
        let col_weight = Column {
            role: WritableRole::Weights,
            name: "WEIGHT".to_string(),
        };
        assert!(
            weight_cell(
                &col_weight,
                &empty_channels.view(),
                WeightChannels::Delivered,
                0,
                &window,
                None,
            )
            .is_err()
        );
        let col_spec = Column {
            role: WritableRole::Weights,
            name: "WEIGHT_SPECTRUM".to_string(),
        };
        assert!(
            weight_cell(
                &col_spec,
                &empty_channels.view(),
                WeightChannels::All,
                0,
                &window,
                None,
            )
            .is_err()
        );
    }
}
