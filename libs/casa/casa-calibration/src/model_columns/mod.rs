// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA scratch-column initialization and model removal.

mod compression;
mod streamed;
mod tiled_replace;
use streamed::install_initial_corrected_from_observed;
use tiled_replace::{data_accessor_packed_complex32, try_patch_replace_holding};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, PrimitiveType};
use casa_ms::schema::main_table::{
    OptionalMainColumn, VisibilityDataColumn, initial_model_visibility,
};

use casa_ms::selection::syntax::ChannelSelection;
use casa_ms::selection::{ResolvedMsSelection, ResolvedMsSelectionRow};
use casa_ms::{MeasurementSet, MsError, MsResult, MsSelection};
use casa_ms::{
    MeasurementSetMutationBatch, MeasurementSetWritePlan, MeasurementSetWriteResources,
    MeasurementSetWriteSession, maximum_visibility_cell_elements,
};
use casa_tables::streamed_tiled::{
    StreamedTiledShapeColumn, StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType,
    StreamingTiledShapeWriter,
};
use casa_tables::{RequiredScalarColumnValues, TableWriteLock, TileLayoutPlanner};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use crate::session::resolve_casa_calibration_selection;
pub(crate) use compression::ScratchDestination;

const DATA: VisibilityDataColumn = VisibilityDataColumn::Data;
const CORRECTED: VisibilityDataColumn = VisibilityDataColumn::CorrectedData;
const MODEL: VisibilityDataColumn = VisibilityDataColumn::ModelData;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScratchWriteMode<'a> {
    Replace,
    Create,
    Projected { corrected: &'a str, model: &'a str },
}

impl<'a> ScratchWriteMode<'a> {
    fn physical_name(self, column: VisibilityDataColumn) -> &'a str {
        match (self, column) {
            (Self::Projected { corrected, .. }, CORRECTED) => corrected,
            (Self::Projected { model, .. }, MODEL) => model,
            _ => column.name(),
        }
    }
}

/// Resets selected scratch columns using the MeasurementSet's observed visibility layout and the
/// caller's MAIN-table lock.
pub fn reset_scratch_columns(
    ms: &mut MeasurementSet,
    selection: &MsSelection,
    add_model: bool,
    mut lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    let has_corrected = has_column(ms, CORRECTED);
    let has_model = has_column(ms, MODEL);
    let mut new = Vec::new();
    if !has_corrected {
        new.push(CORRECTED);
    }
    if add_model && !has_model {
        new.push(MODEL);
    }
    if !new.is_empty() {
        // CASA adds and initializes missing columns across the entire MS
        // before resolving the user's selectors.
        let all =
            resolve_casa_calibration_selection(ms, &MsSelection::default()).map_err(invalid)?;
        lock = reset(ms, all, &new, true, false, lock)?;
    }
    if has_corrected {
        lock = reset_existing_scratch(ms, selection, has_model, true, lock)?;
    }
    Ok(lock)
}

pub(crate) fn initialize_calibrater_columns(
    ms: &mut MeasurementSet,
    compress: bool,
    add_corrected: bool,
    add_model: bool,
    mut lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    initialize_calibrater_columns_holding(ms, compress, add_corrected, add_model, &mut lock)?;
    Ok(lock)
}

pub(crate) fn initialize_calibrater_columns_holding(
    ms: &mut MeasurementSet,
    compress: bool,
    add_corrected: bool,
    add_model: bool,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let missing = [(MODEL, add_model), (CORRECTED, add_corrected)]
        .into_iter()
        .filter(|&(column, requested)| requested && !has_column(ms, column))
        .map(|(column, _)| column)
        .collect::<Vec<_>>();
    if missing.is_empty() {
        // Calibrater preserves both existing scratch cells and virtual
        // recipes on open. Adding a missing MODEL_DATA clears the recipes.
        return Ok(());
    }
    let all = resolve_casa_calibration_selection(ms, &MsSelection::default()).map_err(invalid)?;
    if compress {
        compression::initialize_columns(ms, all, &missing, lock)?;
        return Ok(());
    }
    let observed = observed_column(ms);
    reset_holding(
        ms,
        all,
        &missing,
        observed,
        ScratchWriteMode::Create,
        false,
        lock,
    )
}

pub(crate) fn initialize_projected_scratch_holding(
    ms: &mut MeasurementSet,
    rows: &[usize],
    observed: &str,
    [corrected, model]: [&str; 2],
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let missing = [(CORRECTED, corrected), (MODEL, model)]
        .into_iter()
        .filter(|&(_, physical)| !has_column_named(ms, physical))
        .map(|(column, physical)| {
            if column.name() == physical {
                Ok(column)
            } else {
                Err(invalid(format!(
                    "missing projected scratch column {physical}"
                )))
            }
        })
        .collect::<MsResult<Vec<_>>>()?;
    if missing.is_empty() {
        return Ok(());
    }
    let whole_table = rows.iter().copied().eq(0..ms.row_count());
    if whole_table && missing.contains(&CORRECTED) && can_clone_tiled_observed(ms, observed) {
        return initialize_hanning_scratch_holding(ms, rows, observed, [corrected, model], lock);
    }
    let mut selection =
        resolve_casa_calibration_selection(ms, &MsSelection::default()).map_err(invalid)?;
    if !whole_table {
        let rows: HashSet<_> = rows.iter().copied().collect();
        selection
            .selected_rows
            .retain(|row| rows.contains(&row.row_index));
    }
    reset_holding(
        ms,
        selection,
        &missing,
        observed,
        ScratchWriteMode::Create,
        false,
        lock,
    )
}

/// Reset existing scratch columns for `calibrater.initcalset`.
///
/// `calset=1` removes virtual models from the entire MeasurementSet before
/// initializing the selected scratch cells. Other values keep virtual models.
/// Like CASA, the reset requires the legacy visibility iterator mode.
///
/// # Errors
///
/// Returns an error for the modern iterator mode, a missing corrected column,
/// an empty or invalid selection, or a failed read or write.
pub fn reset_calibration_set(
    ms: &mut MeasurementSet,
    selection: &MsSelection,
    calset: i64,
    old_iterator: bool,
    mut lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    check_main_lock(ms, &lock)?;
    let clear_virtual = calset == 1;
    if !old_iterator || !has_column(ms, CORRECTED) {
        if clear_virtual {
            casa_ms::clear_virtual_model_holding(ms, &[], &[], &mut lock)?;
        }
        return Err(invalid(if old_iterator {
            "the MeasurementSet has no CORRECTED_DATA column"
        } else {
            "Calibrater::initCalSet not implemented"
        }));
    }
    reset_existing_scratch(ms, selection, has_column(ms, MODEL), clear_virtual, lock)
}

fn reset_existing_scratch(
    ms: &mut MeasurementSet,
    selection: &MsSelection,
    has_model: bool,
    clear_virtual: bool,
    lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    let selected = resolve_casa_calibration_selection(ms, selection).map_err(invalid)?;
    if selected.selected_rows.is_empty() {
        return Err(invalid("selection matches no rows"));
    }
    let columns = if has_model {
        &[CORRECTED, MODEL][..]
    } else {
        &[CORRECTED]
    };
    reset(ms, selected, columns, false, clear_virtual, lock)
}

/// Prepare a visibility scratch column at attachment, before data selection.
pub(crate) fn initialize_scratch_column(
    ms: &mut MeasurementSet,
    column: VisibilityDataColumn,
    mut lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    if has_column(ms, column) {
        if column == MODEL {
            // CASA invalidates virtual recipes when it attaches a scratch
            // model iterator, even if the scratch samples already exist.
            casa_ms::prepare_write_holding(ms, column, false, &mut lock)?;
        }
        return Ok(lock);
    }
    let all = resolve_casa_calibration_selection(ms, &MsSelection::default()).map_err(invalid)?;
    reset(ms, all, &[column], true, false, lock)
}

/// Delete selected virtual models and/or the entire scratch model column.
///
/// CASA resolves `field` and `spw` when `virtual_model` is true. An empty
/// field selection clears every virtual model. The scratch deletion includes
/// any physical backing columns used for compression.
///
/// # Errors
///
/// Returns an error for an invalid selector or a failed table update.
pub fn delete_calibration_model(
    ms: &mut MeasurementSet,
    field: Option<&str>,
    spw: Option<&str>,
    virtual_model: bool,
    scratch: bool,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    check_main_lock(ms, lock)?;
    if virtual_model {
        let field = field.filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("false"));
        let spw = spw.filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("false"));
        let fields = field.map_or_else(
            || Ok(Vec::new()),
            |text| ms.resolve_field_selector(if text.trim().is_empty() { "*" } else { text }),
        )?;
        let mut windows = Vec::new();
        if !fields.is_empty()
            && let Some(spw) = spw
        {
            windows.extend(
                ms.resolve_spw_selector(spw)?
                    .spw_ids()
                    .iter()
                    .map(|&id| id as i32),
            );
            windows.sort_unstable();
            windows.dedup();
        }
        casa_ms::clear_virtual_model_holding(ms, &fields, &windows, lock)?;
    }
    if scratch {
        casa_ms::remove_scratch_model_holding(ms, lock)?;
    }
    Ok(())
}

fn check_main_lock(ms: &MeasurementSet, lock: &TableWriteLock) -> MsResult<()> {
    let path = ms
        .path()
        .ok_or_else(|| invalid("the MeasurementSet has no on-disk MAIN table"))?;
    if path.canonicalize().map_err(invalid)? != lock.path().canonicalize().map_err(invalid)? {
        return Err(invalid(format!(
            "the write lock held on {} is not on MAIN of {}",
            lock.path().display(),
            path.display()
        )));
    }
    Ok(())
}

pub(crate) fn has_column(ms: &MeasurementSet, column: VisibilityDataColumn) -> bool {
    has_column_named(ms, column.name())
}

fn has_column_named(ms: &MeasurementSet, column: &str) -> bool {
    ms.main_table()
        .schema()
        .is_some_and(|schema| schema.contains_column(column))
}

pub(crate) fn observed_column(ms: &MeasurementSet) -> &'static str {
    let float = OptionalMainColumn::FloatData.name();
    if ms
        .main_table()
        .schema()
        .is_some_and(|schema| schema.contains_column(float))
    {
        float
    } else {
        DATA.name()
    }
}

/// Legacy calibration iterators visit the inclusive span of all selected segments.
pub(crate) fn calibration_channel_span(selection: &ChannelSelection) -> Option<Range<usize>> {
    let first = selection
        .segments
        .iter()
        .map(|segment| segment.start.min(segment.end))
        .min()?;
    let last = selection
        .segments
        .iter()
        .map(|segment| segment.start.max(segment.end))
        .max()?;
    Some(first as usize..last as usize + 1)
}

fn reset(
    ms: &mut MeasurementSet,
    selected: ResolvedMsSelection,
    columns: &[VisibilityDataColumn],
    create: bool,
    clear_virtual: bool,
    mut lock: TableWriteLock,
) -> MsResult<TableWriteLock> {
    let observed = observed_column(ms);
    reset_holding(
        ms,
        selected,
        columns,
        observed,
        if create {
            ScratchWriteMode::Create
        } else {
            ScratchWriteMode::Replace
        },
        clear_virtual,
        &mut lock,
    )?;
    Ok(lock)
}

/// Initialize Hanning scratch columns for the physical rows in the current
/// attachment. Existing model cells and virtual model recipes are preserved.
///
/// # Errors
/// The caller's MAIN lock is stale, or a required column cannot be filled.
pub fn initialize_hanning_scratch_holding(
    ms: &mut MeasurementSet,
    rows: &[usize],
    observed: &str,
    [corrected, model]: [&str; 2],
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    if !ms.path().is_some_and(|path| lock.matches_table_path(path)) {
        return Err(invalid(
            "the Hanning write lock does not protect physical MAIN",
        ));
    }
    let has_corrected = has_column_named(ms, corrected);
    let has_model = has_column_named(ms, model);
    if (!has_corrected && corrected != CORRECTED.name()) || (!has_model && model != MODEL.name()) {
        return Err(invalid(
            "a physical column named by the scratch projection is missing",
        ));
    }
    let mode = ScratchWriteMode::Projected { corrected, model };
    casa_ms::prepare_write_holding(ms, CORRECTED, true, lock)?;
    let whole_table = !rows.is_empty() && rows.iter().copied().eq(0..ms.row_count());
    if whole_table && !has_corrected && can_clone_tiled_observed(ms, observed) {
        add_scratch_schema(ms, CORRECTED, observed)?;
        lock.record_write();
        ms.main_table_mut()
            .prepare_patch()?
            .using_write_lock(Some(lock))
            .add_tiled_column_clone(observed, CORRECTED.name(), "TiledCORRECTED_DATA")?;
        if !has_model {
            install_initial_model(ms, rows, observed, lock)?;
        }
        return Ok(());
    }
    let mut columns = Vec::with_capacity(2);
    if !has_corrected || (!rows.is_empty() && observed != corrected) {
        columns.push(CORRECTED);
    }
    if !has_model {
        columns.push(MODEL);
    }
    if columns.is_empty() {
        return Ok(());
    }
    if rows.is_empty() {
        let (plan, _) = scratch_write_plan(ms, Vec::new(), &columns, observed, mode, false, lock)?;
        MeasurementSetWriteSession::mutate_selected_rows(ms, plan, Some(lock), invalid, |_, _| {
            Ok(())
        })?;
        return Ok(());
    }
    let mut selection =
        resolve_casa_calibration_selection(ms, &MsSelection::default()).map_err(invalid)?;
    if !whole_table {
        let selected: HashSet<_> = rows.iter().copied().collect();
        selection
            .selected_rows
            .retain(|row| selected.contains(&row.row_index));
    }
    reset_holding(ms, selection, &columns, observed, mode, false, lock)
}

fn install_initial_model(
    ms: &mut MeasurementSet,
    rows: &[usize],
    observed: &str,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let staging = tempfile::tempdir_in(lock.path()).map_err(invalid)?;
    let model = stream_initial_model(ms, rows, observed, &staging.path().join("MODEL"))?;
    add_scratch_schema(ms, MODEL, observed)?;
    lock.record_write();
    ms.main_table_mut()
        .prepare_patch()?
        .using_write_lock(Some(lock))
        .add_streamed_tiled_shape_column(MODEL.name(), model)?;
    Ok(())
}

fn stream_initial_model(
    ms: &MeasurementSet,
    rows: &[usize],
    observed: &str,
    temporary: &Path,
) -> MsResult<StreamedTiledShapeColumn> {
    let table = ms.main_table();
    let shapes = table
        .column_accessor(observed)?
        .array_shapes_uncached(rows)?
        .into_iter()
        .map(|shape| {
            let Some([correlations, channels]) = shape.as_deref() else {
                return Err(invalid("observed data must have a defined rank-2 shape"));
            };
            Ok([*correlations, *channels])
        })
        .collect::<MsResult<Vec<_>>>()?;
    let mut rows_per_shape = BTreeMap::<_, usize>::new();
    for &shape in &shapes {
        *rows_per_shape.entry(shape).or_default() += 1;
    }
    let layouts = rows_per_shape
        .into_iter()
        .map(|(shape, count)| {
            let tiles = TileLayoutPlanner::repository_default()
                .plan_column(&shape, count, std::mem::size_of::<Complex32>())
                .map_err(invalid)?;
            Ok(StreamedTiledShapeCubeLayout::new(
                shape.to_vec(),
                count,
                tiles.tile_shape().to_vec(),
            ))
        })
        .collect::<MsResult<Vec<_>>>()?;
    let mut scalar = table.required_scalar_columns_owned_for_rows(&["DATA_DESC_ID"], rows)?;
    let Some(RequiredScalarColumnValues::Int32(descriptions)) = scalar.remove("DATA_DESC_ID")
    else {
        return Err(invalid("DATA_DESC_ID must be Int32"));
    };
    let dd = ms.data_description()?;
    let pol_ids = (0..dd.row_count())
        .map(|row| dd.polarization_id(row))
        .collect::<MsResult<Vec<_>>>()?;
    let polarizations = model_polarizations(ms)?;
    let big_endian = table
        .stored_endian_format()?
        .is_none_or(casa_tables::EndianFormat::is_big_endian);
    let resources = MeasurementSetWriteResources::from_system_memory(1).map_err(invalid)?;
    let mut writer = StreamingTiledShapeWriter::create(
        temporary,
        StreamedTiledShapeValueType::Complex32,
        layouts,
        resources.available_bytes,
        big_endian,
    )
    .map_err(invalid)?;
    let mut models = HashMap::new();
    let mut run_key: Option<([usize; 2], i32)> = None;
    let mut run_count = 0usize;
    let mut run_buf = Vec::<Complex32>::new();
    const RUN_TARGET_BYTES: usize = 16 * 1024 * 1024;
    let flush_run = |writer: &mut StreamingTiledShapeWriter,
                     models: &HashMap<([usize; 2], i32), Vec<Complex32>>,
                     run_buf: &mut Vec<Complex32>,
                     key: ([usize; 2], i32),
                     count: usize|
     -> MsResult<()> {
        if count == 0 {
            return Ok(());
        }
        let shape = key.0;
        let cell = &models[&key];
        if count == 1 {
            return writer.push_complex32_row(&shape, cell).map_err(invalid);
        }
        let cell_bytes = cell
            .len()
            .saturating_mul(std::mem::size_of::<Complex32>())
            .max(1);
        let chunk_cap = (RUN_TARGET_BYTES / cell_bytes).clamp(1, 1024).min(count);
        run_buf.clear();
        run_buf.reserve(chunk_cap * cell.len());
        for _ in 0..chunk_cap {
            run_buf.extend_from_slice(cell);
        }
        let mut remaining = count;
        while remaining > 0 {
            let take = remaining.min(chunk_cap);
            writer
                .push_complex32_rows(&shape, take, &run_buf[..take * cell.len()])
                .map_err(invalid)?;
            remaining -= take;
        }
        Ok(())
    };
    for (shape, description) in shapes.into_iter().zip(descriptions) {
        let pol = *pol_ids
            .get(description as usize)
            .ok_or_else(|| invalid("invalid DATA_DESC_ID"))?;
        let values = polarizations
            .get(&pol)
            .ok_or_else(|| invalid("invalid POLARIZATION_ID"))?;
        if values.len() != shape[0] {
            return Err(invalid("POLARIZATION does not agree with DATA"));
        }
        let key = (shape, pol);
        models.entry(key).or_insert_with(|| {
            values
                .iter()
                .copied()
                .cycle()
                .take(shape[0] * shape[1])
                .collect::<Vec<_>>()
        });
        if run_key == Some(key) {
            run_count += 1;
        } else {
            if let Some(prev_key) = run_key {
                flush_run(&mut writer, &models, &mut run_buf, prev_key, run_count)?;
            }
            run_key = Some(key);
            run_count = 1;
        }
    }
    if let Some(prev_key) = run_key {
        flush_run(&mut writer, &models, &mut run_buf, prev_key, run_count)?;
    }
    writer.finish().map_err(invalid)
}

fn can_clone_tiled_observed(ms: &MeasurementSet, observed: &str) -> bool {
    let table = ms.main_table();
    table.schema().is_some_and(|schema| {
        schema.column(observed).and_then(|col| col.data_type()) == Some(PrimitiveType::Complex32)
            && !schema
                .columns()
                .iter()
                .any(|col| table.is_virtual_column(col.name()))
    }) && table
        .data_manager_info()
        .iter()
        .any(|manager| manager.dm_type == "TiledShapeStMan" && manager.columns == [observed])
}

fn reset_holding(
    ms: &mut MeasurementSet,
    selected: ResolvedMsSelection,
    columns: &[VisibilityDataColumn],
    observed: &str,
    mode: ScratchWriteMode<'_>,
    clear_virtual: bool,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    // Saving batches into a new, partly undefined column rewrites every
    // previously filled tile at each batch. A full model needs just the
    // observed shapes and polarization IDs, so stream each tile once.
    if mode == ScratchWriteMode::Create
        && !clear_virtual
        && !selected.selected_rows.is_empty()
        && selected.channel_selections.is_empty()
        && selected.row_indices().eq(0..ms.row_count())
    {
        if columns == [MODEL]
            && !has_column(ms, MODEL)
            && ms.main_table().can_add_tiled_shape_column(MODEL.name())?
        {
            check_main_lock(ms, lock)?;
            ms.main_table().validate_write_snapshot(lock)?;
            let rows = selected.row_indices().collect::<Vec<_>>();
            drop(selected);
            casa_ms::prepare_write_holding(ms, MODEL, true, lock)?;
            return install_initial_model(ms, &rows, observed, lock);
        }
        if columns.contains(&CORRECTED)
            && !has_column(ms, CORRECTED)
            && can_clone_tiled_observed(ms, observed)
        {
            check_main_lock(ms, lock)?;
            ms.main_table().validate_write_snapshot(lock)?;
            let rows = selected.row_indices().collect::<Vec<_>>();
            drop(selected);
            casa_ms::prepare_write_holding(ms, CORRECTED, true, lock)?;
            add_scratch_schema(ms, CORRECTED, observed)?;
            lock.record_write();
            ms.main_table_mut()
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .add_tiled_column_clone(observed, CORRECTED.name(), "TiledCORRECTED_DATA")?;
            if columns.contains(&MODEL) && !has_column(ms, MODEL) {
                casa_ms::prepare_write_holding(ms, MODEL, true, lock)?;
                install_initial_model(ms, &rows, observed, lock)?;
            }
            return Ok(());
        }
        if columns.contains(&CORRECTED)
            && !has_column(ms, CORRECTED)
            && ms
                .main_table()
                .can_add_tiled_shape_column(CORRECTED.name())?
            && (!columns.contains(&MODEL)
                || has_column(ms, MODEL)
                || ms.main_table().can_add_tiled_shape_column(MODEL.name())?)
        {
            check_main_lock(ms, lock)?;
            ms.main_table().validate_write_snapshot(lock)?;
            let rows = selected.row_indices().collect::<Vec<_>>();
            drop(selected);
            casa_ms::prepare_write_holding(ms, CORRECTED, true, lock)?;
            install_initial_corrected_from_observed(ms, &rows, observed, lock)?;
            if columns.contains(&MODEL) && !has_column(ms, MODEL) {
                casa_ms::prepare_write_holding(ms, MODEL, true, lock)?;
                install_initial_model(ms, &rows, observed, lock)?;
            }
            return Ok(());
        }
    }
    if mode == ScratchWriteMode::Replace
        && !selected.selected_rows.is_empty()
        && selected.channel_selections.is_empty()
    {
        if clear_virtual {
            casa_ms::clear_virtual_model_holding(ms, &[], &[], lock)?;
        }
        if try_patch_replace_holding(ms, &selected.selected_rows, columns, observed, lock)? {
            return Ok(());
        }
        return reset_with_write_session(ms, selected, columns, observed, mode, false, lock);
    }
    reset_with_write_session(ms, selected, columns, observed, mode, clear_virtual, lock)
}

fn reset_with_write_session(
    ms: &mut MeasurementSet,
    selected: ResolvedMsSelection,
    columns: &[VisibilityDataColumn],
    observed: &str,
    mode: ScratchWriteMode<'_>,
    clear_virtual: bool,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let (plan, destinations) = scratch_write_plan(
        ms,
        selected.row_indices().collect(),
        columns,
        observed,
        mode,
        clear_virtual,
        lock,
    )?;
    let batch_rows = plan.batch_rows().max(1);
    let polarizations = if columns.contains(&MODEL) {
        model_polarizations(ms)?
    } else {
        BTreeMap::new()
    };
    let ranges = selected
        .channel_selections
        .iter()
        .filter_map(|(&spw, selection)| Some((spw, calibration_channel_span(selection)?)))
        .collect::<BTreeMap<_, _>>();
    let rows = &selected.selected_rows;
    if mode == ScratchWriteMode::Replace
        && observed == DATA.name()
        && rows.len() <= batch_rows
        && tiled_replace::try_patch_channel_span(ms, rows, columns, &ranges, &polarizations, lock)?
    {
        return Ok(());
    }
    MeasurementSetWriteSession::mutate_selected_rows(
        ms,
        plan,
        Some(lock),
        invalid,
        |session, ms| {
            for rows in rows.chunks(batch_rows) {
                let batch =
                    reset_batch(ms, observed, rows, &destinations, &ranges, &polarizations)?;
                session.write_mutation_batch(ms, batch).map_err(invalid)?;
            }
            Ok(())
        },
    )?;
    Ok(())
}

pub(crate) fn scratch_write_plan<'a>(
    ms: &mut MeasurementSet,
    row_indices: Vec<usize>,
    columns: &[VisibilityDataColumn],
    observed: &str,
    mode: ScratchWriteMode<'a>,
    clear_virtual: bool,
    lock: &mut TableWriteLock,
) -> MsResult<(MeasurementSetWritePlan, Vec<ScratchDestination<'a>>)> {
    let destinations = columns
        .iter()
        .map(|&column| ScratchDestination::new(ms, column, mode.physical_name(column)))
        .collect::<MsResult<Vec<_>>>()?;
    if clear_virtual {
        casa_ms::clear_virtual_model_holding(ms, &[], &[], lock)?;
    }
    let creates = columns
        .iter()
        .map(|&column| match mode {
            ScratchWriteMode::Replace => false,
            ScratchWriteMode::Create => true,
            ScratchWriteMode::Projected { .. } => !has_column_named(ms, mode.physical_name(column)),
        })
        .collect::<Vec<_>>();
    if mode == ScratchWriteMode::Create {
        for &column in columns {
            casa_ms::prepare_write_holding(ms, column, true, lock)?;
        }
    }
    for (&column, &create) in columns.iter().zip(&creates) {
        if create {
            add_scratch_schema(ms, column, observed)?;
        }
    }
    let sizes = maximum_visibility_cell_elements(ms).map_err(invalid)?;
    let write_columns = destinations
        .iter()
        .zip(creates)
        .flat_map(|(column, create)| column.plans(sizes, create))
        .collect();
    let resources = MeasurementSetWriteResources::from_system_memory(2).map_err(invalid)?;
    let plan =
        MeasurementSetWritePlan::selected_row_mutation(row_indices, write_columns, resources)
            .map_err(invalid)?;
    Ok((plan, destinations))
}

fn add_scratch_schema(
    ms: &mut MeasurementSet,
    column: VisibilityDataColumn,
    observed: &str,
) -> MsResult<()> {
    let keyword = (column == CORRECTED)
        .then(|| ms.main_table().column_keywords(observed))
        .flatten()
        .cloned();
    let schema =
        casa_ms::build_table_schema(&[*column.optional_column().column_def()]).map_err(invalid)?;
    let definition = schema
        .column(column.name())
        .expect("scratch column schema")
        .clone();
    ms.main_table_mut().add_column(definition, None)?;
    if let Some(keyword) = keyword {
        ms.main_table_mut()
            .set_column_keywords(column.name(), keyword);
    }
    Ok(())
}

fn model_polarizations(ms: &MeasurementSet) -> MsResult<BTreeMap<i32, Vec<Complex32>>> {
    let polarization = ms.polarization()?;
    (0..polarization.row_count())
        .map(|id| {
            let values = polarization
                .corr_type(id)?
                .into_iter()
                .map(initial_model_visibility)
                .collect();
            Ok((id as i32, values))
        })
        .collect()
}

fn reset_batch(
    ms: &MeasurementSet,
    observed: &str,
    rows: &[ResolvedMsSelectionRow],
    columns: &[ScratchDestination<'_>],
    ranges: &BTreeMap<i32, Range<usize>>,
    polarizations: &BTreeMap<i32, Vec<Complex32>>,
) -> MsResult<MeasurementSetMutationBatch> {
    let row_indices = rows.iter().map(|row| row.row_index).collect::<Vec<_>>();
    let main = ms.main_table();
    let data_col = main.column_accessor(observed)?;
    let shapes = data_col.array_shapes_uncached(&row_indices)?;
    let needs_preserved_channels = rows
        .iter()
        .any(|row| ranges.contains_key(&row.spectral_window_id));
    let uniform_shape = shapes.first().and_then(|first| {
        let &[correlations, channels] = first.as_deref()? else {
            return None;
        };
        (correlations > 0
            && channels > 0
            && shapes
                .iter()
                .all(|s| s.as_deref() == Some(&[correlations, channels])))
        .then_some([correlations, channels])
    });
    let mut data = None;
    let mut packed_data = None;
    if columns.iter().any(|column| column.visibility == CORRECTED) {
        if !needs_preserved_channels
            && observed == DATA.name()
            && uniform_shape.is_some()
            && columns.iter().any(|column| {
                column.visibility == CORRECTED && column.name() == column.visibility.name()
            })
            && let Some(packed) = data_accessor_packed_complex32(
                &data_col,
                &row_indices,
                uniform_shape.expect("checked"),
            )?
        {
            packed_data = Some(packed);
        } else {
            data = Some(data_col.array_cells_owned_uncached(&row_indices)?);
        }
    }
    let mut batch = Vec::with_capacity(columns.len());
    for destination in columns {
        let column = destination.visibility;
        if !needs_preserved_channels
            && destination.name() == destination.visibility.name()
            && let Some(shape @ [correlations, channels]) = uniform_shape
        {
            if column == MODEL {
                let first_pol = rows.first().map(|row| row.polarization_id);
                let same_pol = rows.iter().all(|row| Some(row.polarization_id) == first_pol);
                if same_pol
                    && let Some(pol_id) = first_pol
                    && let Some(model) = polarizations.get(&pol_id)
                    && model.len() == correlations
                {
                    let mut packed = Vec::with_capacity(rows.len() * correlations * channels);
                    let cell: Vec<Complex32> = model
                        .iter()
                        .copied()
                        .cycle()
                        .take(correlations * channels)
                        .collect();
                    for _ in rows {
                        packed.extend_from_slice(&cell);
                    }
                    batch.push(casa_ms::MeasurementSetMutationColumnBatch {
                        name: destination.name().to_string(),
                        values: casa_ms::MeasurementSetMutationColumnValues::Complex32Grid {
                            cell_shape: shape,
                            values: std::sync::Arc::new(packed),
                        },
                    });
                    continue;
                }
                let mut packed = Vec::with_capacity(rows.len() * correlations * channels);
                for row in rows {
                    let Some(model) = polarizations.get(&row.polarization_id) else {
                        return Err(invalid("invalid POLARIZATION_ID"));
                    };
                    if model.len() != correlations {
                        return Err(invalid("POLARIZATION does not agree with DATA"));
                    }
                    packed.extend(model.iter().copied().cycle().take(correlations * channels));
                }
                batch.push(casa_ms::MeasurementSetMutationColumnBatch {
                    name: destination.name().to_string(),
                    values: casa_ms::MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: shape,
                        values: std::sync::Arc::new(packed),
                    },
                });
                continue;
            } else if let Some(packed) = packed_data.take() {
                batch.push(casa_ms::MeasurementSetMutationColumnBatch {
                    name: destination.name().to_string(),
                    values: casa_ms::MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: shape,
                        values: std::sync::Arc::new(packed),
                    },
                });
                continue;
            } else if let Some(observed_rows) = data.as_mut()
                && observed_rows.iter().all(|cell| {
                    matches!(cell, Some(ArrayValue::Complex32(a)) if crate::execute::fortran_2d_shape(a) == Some(shape))
                })
            {
                let mut packed = Vec::with_capacity(rows.len() * correlations * channels);
                for cell in observed_rows.iter_mut() {
                    if let Some(ArrayValue::Complex32(a)) = cell.take() {
                        packed.extend_from_slice(a.as_slice_memory_order().expect("checked slice"));
                    }
                }
                batch.push(casa_ms::MeasurementSetMutationColumnBatch {
                    name: destination.name().to_string(),
                    values: casa_ms::MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: shape,
                        values: std::sync::Arc::new(packed),
                    },
                });
                continue;
            }
        }
        let mut previous = needs_preserved_channels
            .then(|| {
                main.column_accessor(destination.name())?
                    .array_cells_owned_uncached(&row_indices)
            })
            .transpose()?;
        let mut values = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter().enumerate() {
            let shape = shapes[index]
                .as_deref()
                .ok_or_else(|| invalid("DATA is undefined"))?;
            let &[correlations, channels] = shape else {
                return Err(invalid("visibility data must have two axes"));
            };
            let replacement = if column == MODEL {
                let model = polarizations
                    .get(&row.polarization_id)
                    .ok_or_else(|| invalid("invalid POLARIZATION_ID"))?;
                if model.len() != correlations {
                    return Err(invalid("POLARIZATION does not agree with DATA"));
                }
                ArrayValue::Complex32(ArrayD::from_shape_fn(IxDyn(shape).f(), |position| {
                    model[position[0]]
                }))
            } else {
                let observed = data
                    .as_mut()
                    .and_then(|rows| rows[index].take())
                    .ok_or_else(|| invalid("observed visibility is undefined"))?;
                match observed {
                    ArrayValue::Float32(array) => {
                        ArrayValue::Complex32(array.mapv(|value| Complex32::new(value, 0.0)))
                    }
                    complex => complex,
                }
            };
            if let Some(range) = ranges.get(&row.spectral_window_id) {
                if range.end > channels {
                    return Err(invalid("spectral-window selection exceeds DATA shape"));
                }
                let mut previous = previous
                    .as_mut()
                    .and_then(|rows| rows[index].take())
                    .ok_or_else(|| invalid("scratch column is undefined"))?;
                copy_channels(&mut previous, &replacement, range.clone())?;
                values.push(previous);
            } else {
                values.push(replacement);
            }
        }
        batch.extend(destination.batch(ms, &row_indices, rows, ranges, values)?);
    }
    Ok(MeasurementSetMutationBatch {
        row_indices,
        columns: batch,
    })
}

fn copy_channels(
    current: &mut ArrayValue,
    replacement: &ArrayValue,
    channels: Range<usize>,
) -> MsResult<()> {
    let (ArrayValue::Complex32(current), ArrayValue::Complex32(replacement)) =
        (current, replacement)
    else {
        return Err(invalid("expected complex scratch visibilities"));
    };
    if current.shape() != replacement.shape() {
        return Err(invalid("scratch and DATA shapes do not match"));
    }
    for channel in channels {
        current
            .index_axis_mut(ndarray::Axis(1), channel)
            .assign(&replacement.index_axis(ndarray::Axis(1), channel));
    }
    Ok(())
}

fn invalid(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}

/// Reset `corrected` (and optionally `model`) data groups on an MSv4 store.
pub fn reset_scratch_columns_msv4(
    path: &Path,
    selection: &MsSelection,
    add_model: bool,
) -> Result<(), casa_ms::observation_io::ObservationError> {
    use casa_ms::observation_io::{OpenOptions, open_update, with_calibration_observation};
    use casa_observation::{
        AccessRequest, BatchBuffers, CorrelationRequest, Grouping, PatchValues, ReadEvent, Roles,
        TimeSelection, UpdateTarget, WeightRequest, WritableRole,
    };
    use ndarray::{Array3, s};

    let (selected_partitions, fields, had_corrected, any_corrected, any_model, batch_bytes) =
        with_calibration_observation(
            path,
            |_| Ok(()),
            |input| {
                let resolved = crate::solve::observation_selection::GainObservationSelection::resolve_msv4_field_scan_spw(
                    &input,
                    selection,
                    "MSv4 clearcal only supports field and whole-window spw selectors",
                )?;
                let catalogue = input.observation.catalogue();
                let mut had_corrected = Vec::with_capacity(catalogue.partitions.len());
                for partition in &catalogue.partitions {
                    had_corrected.push(partition.data_group("corrected").is_some());
                }
                let any_corrected = had_corrected.iter().any(|&has| has);
                let any_model = catalogue
                    .partitions
                    .iter()
                    .any(|partition| partition.data_group("model").is_some());
                let partitions = catalogue
                    .partition_ids()
                    .into_iter()
                    .filter(|&id| {
                        resolved.holds_partition(
                            catalogue.partition(id),
                            &input.partitions[id.0 as usize],
                        )
                    })
                    .collect::<Vec<_>>();
                Ok((
                    partitions,
                    resolved.fields,
                    had_corrected,
                    any_corrected,
                    any_model,
                    (input.available_bytes / 2).max(1),
                ))
            },
        )??;

    let write_model = add_model || any_model;
    let mut targets = vec![UpdateTarget {
        create: true,
        ..UpdateTarget::new("corrected", WritableRole::Visibilities)
    }];
    let corrected_index = any_corrected.then_some(0usize);
    let model_index = write_model.then(|| {
        let index = targets.len();
        targets.push(UpdateTarget {
            create: add_model,
            ..UpdateTarget::new("model", WritableRole::Visibilities)
        });
        index
    });
    let session = open_update(path, &OpenOptions::default(), &targets)?;
    session.initialize_msv4_targets()?;
    let observation = session.observation();
    let catalogue = observation.catalogue();
    for id in selected_partitions {
        let partition = catalogue.partition(id);
        let part_reset_corrected = corrected_index.filter(|_| had_corrected[id.0 as usize]);
        let part_write_model =
            model_index.filter(|_| add_model || partition.data_group("model").is_some());
        let target_indices: Vec<usize> = [part_reset_corrected, part_write_model]
            .into_iter()
            .flatten()
            .collect();
        if target_indices.is_empty() {
            continue;
        }
        let request = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_owned(),
            roles: Roles {
                values: part_reset_corrected.is_some(),
                flags: false,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes,
        };
        let corr_init: Vec<Complex32> = partition
            .correlations
            .iter()
            .map(|c| initial_model_visibility(c.casacore_code()))
            .collect();
        let mut traversal = observation.bind_read(&request)?;
        let mut updater = session.updater(&request, &target_indices)?;
        let mut buffers = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = traversal.next(&mut buffers)? {
            let shape = batch.shape();
            let weights = batch.group.weights.expect("weights requested");
            let [n_samples, n_chan, n_corr] = shape;
            let mut written = Array3::<bool>::from_elem(shape, false);
            let mut corr_out =
                part_reset_corrected.map(|_| batch.group.values.expect("base values").to_owned());
            let mut model_out = part_write_model.map(|_| Array3::<Complex32>::zeros(shape));
            let mut any_written = false;
            for sample in 0..n_samples {
                if !weights
                    .slice(s![sample, .., ..])
                    .iter()
                    .any(|w| w.is_finite())
                {
                    continue;
                }
                any_written = true;
                for chan in 0..n_chan {
                    for corr in 0..n_corr {
                        written[[sample, chan, corr]] = true;
                        if let Some(model) = model_out.as_mut() {
                            model[[sample, chan, corr]] = corr_init[corr];
                        }
                    }
                }
            }
            if !any_written {
                continue;
            }
            let _ = &mut corr_out;
            let mut patches = Vec::with_capacity(target_indices.len());
            if let Some(corr) = corr_out.as_ref() {
                patches.push(PatchValues::Visibilities {
                    values: corr.view(),
                    written: Some(written.view()),
                });
            }
            if let Some(model) = model_out.as_ref() {
                patches.push(PatchValues::Visibilities {
                    values: model.view(),
                    written: Some(written.view()),
                });
            }
            updater.write(&batch, &patches)?;
        }
        updater.finish()?;
    }
    Ok(())
}
