// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn materialize_empty_main_table(
    input_path: &Path,
    row_count: usize,
    output_path: &Path,
    visibility: &VisibilityColumns,
    grammar: RowGrammar,
    spectra: &SpectrumProjection,
    legacy_partition: bool,
) -> Result<Table, MsTransformError> {
    let mut table = Table::open_metadata_for_construction(TableOptions::new(input_path), row_count)
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: output_path.display().to_string(),
            source: Box::new(source),
        })?;
    if grammar == RowGrammar::Transform {
        table.keywords_mut().remove("SORTED_TABLE");
        table.keywords_mut().remove("SORT_COLUMNS");
        table.set_info(TableInfo {
            table_type: "Measurement Set".into(),
            sub_type: "UVFITS".into(),
            readme: vec![
                "This is a MeasurementSet Table holding measurements from a Telescope".into(),
                "This is a measurement set Table holding astronomical observations".into(),
            ],
        });
    }
    let renamed_keywords = visibility
        .copies()
        .iter()
        .find(|copy| {
            copy.source != copy.output
                && (grammar != RowGrammar::Transform
                    || copy.source == OptionalMainColumn::CorrectedData)
        })
        .and_then(|copy| table.column_keywords(copy.source.name()).cloned());
    let projected_columns = table
        .schema()
        .into_iter()
        .flat_map(|schema| schema.columns())
        .filter(|column| {
            let name = column.name();
            (legacy_partition
                && !casa_ms::schema::main_table::REQUIRED_COLUMNS
                    .iter()
                    .any(|column| column.name == name)
                && !visibility.contains_output(name)
                && !spectra.output.contains(&name))
                || (is_visibility_column(name) && !visibility.contains_output(name))
                || (MAIN_SPECTRA.contains(&name) && !spectra.output.contains(&name))
        })
        .map(|column| column.name().to_string())
        .collect::<Vec<_>>();
    for column in projected_columns {
        table
            .remove_column_metadata_for_construction(&column)
            .map_err(|source| MsTransformError::MutateMeasurementSet {
                path: output_path.display().to_string(),
                source: Box::new(source),
            })?;
    }
    for column in [
        OptionalMainColumn::WeightSpectrum,
        OptionalMainColumn::SigmaSpectrum,
    ] {
        if spectra.output.contains(&column.name())
            && !table
                .schema()
                .is_some_and(|schema| schema.contains_column(column.name()))
        {
            table
                .add_column(casa_ms::column_schema(column.column_def()), None)
                .map_err(|source| MsTransformError::MutateMeasurementSet {
                    path: output_path.display().to_string(),
                    source: Box::new(source),
                })?;
        }
    }
    let mut arrays = vec![
        "FLAG",
        "FLAG_CATEGORY",
        "WEIGHT",
        "SIGMA",
        "WEIGHT_SPECTRUM",
        "SIGMA_SPECTRUM",
        "CORRECTED_WEIGHT_SPECTRUM",
    ];
    for copy in visibility.copies() {
        let name = copy.output.name();
        arrays.push(name);
        if !table
            .schema()
            .is_some_and(|schema| schema.contains_column(name))
        {
            table
                .add_column(casa_ms::column_schema(copy.output.column_def()), None)
                .map_err(|source| MsTransformError::MutateMeasurementSet {
                    path: output_path.display().to_string(),
                    source: Box::new(source),
                })?;
        }
        if copy.source != copy.output
            && let Some(source) = &renamed_keywords
        {
            let mut keywords = table.column_keywords(name).cloned().unwrap_or_default();
            for field in source.fields() {
                if grammar != RowGrammar::Transform
                    || matches!(field.value, Value::Scalar(ScalarValue::String(_)))
                {
                    keywords.upsert(field.name.clone(), field.value.clone());
                }
            }
            table.set_column_keywords(name, keywords);
        } else if grammar == RowGrammar::Transform
            && copy.output == OptionalMainColumn::ModelData
            && visibility.copies().len() > 1
        {
            // CASA constructs the independent MODEL_DATA column without input keywords.
            table.set_column_keywords(name, RecordValue::default());
        }
    }
    table
        .widen_array_metadata_for_construction(&arrays)
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: output_path.display().to_string(),
            source: Box::new(source),
        })?;
    Ok(table)
}

pub(super) fn gather_selected_main_column_overrides(
    (table, output): (&Table, &Table),
    selected_rows: &[usize],
    (output_path, options): (&Path, &MsTransformTaskOptions),
    batch_rows: usize,
    write_session: &mut MeasurementSetWriteSession,
    row_id_maps: &selection_metadata::RowIdMaps,
    (averaging_time, averaging_polarization, combining): (bool, bool, bool),
) -> Result<ColumnOverrides, MsTransformError> {
    let schema = output
        .schema()
        .ok_or_else(|| MsTransformError::MutateMeasurementSet {
            path: output_path.display().to_string(),
            source: Box::new(TableError::Schema(
                "MAIN table is missing schema metadata".to_string(),
            )),
        })?;
    let mut streamed = Vec::new();
    let mut eager = Vec::new();
    for column in schema.columns() {
        options.check_cancelled()?;
        let name = column.name();
        if is_deferred_visibility_column(name) {
            continue;
        }
        if (averaging_time && TIME_OUTPUT_SCALARS.contains(&name))
            || (averaging_polarization && name == "FLAG_ROW")
            || (combining && matches!(name, "EXPOSURE" | "FLAG_ROW"))
        {
            continue;
        }
        if matches!(column.column_type(), ColumnType::Scalar) {
            if is_remapped_scalar_column(name) {
                continue;
            }
            if let Some(stype) = column.data_type().and_then(streamed_scalar_type) {
                let id = write_session.scalar_column(name).map_err(|source| {
                    MsTransformError::WriteMeasurementSet {
                        path: output_path.display().to_string(),
                        reason: source.to_string(),
                    }
                })?;
                streamed.push(StreamedScalarColumnState {
                    name,
                    id,
                    batch: TypedScalarBatch::new(stype),
                    elapsed: Duration::ZERO,
                });
                continue;
            }
        }
        eager.push(column);
    }

    // An incremental manager can cache sibling values for the entire batch.
    // Target the size of that cache, the returned column, and row bookkeeping.
    let input_columns = table.schema().map_or(0, |schema| schema.columns().len());
    let bytes_per_row = input_columns
        .saturating_add(1)
        .saturating_mul(size_of::<Option<ScalarValue>>())
        .saturating_add(3 * size_of::<usize>());
    let batch_rows = batch_rows.min(casa_ms::TARGET_BATCH_BYTES / bytes_per_row);
    let mut use_coalesced = !streamed.is_empty();
    for rows in selected_rows.chunks(batch_rows.max(1)) {
        if use_coalesced
            && try_stage_coalesced_scalar_chunk(
                table,
                &mut streamed,
                rows,
                output_path,
                options,
                row_id_maps,
                write_session,
            )?
        {
            continue;
        }
        use_coalesced = false;
        for col in &mut streamed {
            options.check_cancelled()?;
            let started = Instant::now();
            stage_scalar_batch(
                table,
                col.name,
                rows,
                output_path,
                row_id_maps,
                write_session,
            )?;
            col.elapsed += started.elapsed();
            #[cfg(feature = "transform-test-hooks")]
            test_hooks::notify(test_hooks::Checkpoint::ScalarChunkStaged);
        }
    }
    for col in streamed {
        maybe_log_transform_progress(
            &format!("load_main_column_overrides/column/{}", col.name),
            col.elapsed,
            col.elapsed,
        );
    }

    let mut columns = ColumnOverrides::for_row_count(selected_rows.len());
    for column in eager {
        options.check_cancelled()?;
        let column_started_at = Instant::now();
        let name = column.name();
        match column.column_type() {
            ColumnType::Scalar => {
                let values = table
                    .column_accessor(name)
                    .and_then(|column| column.scalar_cells_owned_for_rows(selected_rows))
                    .map_err(|source| MsTransformError::MutateMeasurementSet {
                        path: output_path.display().to_string(),
                        source: Box::new(source),
                    })?;
                columns.insert_values(
                    name.to_string(),
                    values
                        .into_iter()
                        .map(|value| value.map(Value::Scalar))
                        .collect(),
                );
            }
            ColumnType::Array(_) => {
                let values = table
                    .column_accessor(name)
                    .and_then(|column| column.array_cells_owned(selected_rows))
                    .map_err(|source| MsTransformError::MutateMeasurementSet {
                        path: output_path.display().to_string(),
                        source: Box::new(source),
                    })?;
                columns.insert_values(
                    name.to_string(),
                    values
                        .into_iter()
                        .map(|value| value.map(Value::Array))
                        .collect(),
                );
            }
            ColumnType::Record => {
                let values = selected_rows
                    .iter()
                    .copied()
                    .map(|input_row| {
                        table
                            .column_accessor(name)
                            .and_then(|column| column.record_cell(input_row))
                            .map(|value| Some(Value::Record(value)))
                            .map_err(|source| MsTransformError::MutateMeasurementSet {
                                path: output_path.display().to_string(),
                                source: Box::new(source),
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                columns.insert_values(name.to_string(), values);
            }
        }
        maybe_log_transform_progress(
            &format!("load_main_column_overrides/column/{name}"),
            column_started_at.elapsed(),
            column_started_at.elapsed(),
        );
    }
    Ok(columns)
}

struct StreamedScalarColumnState<'a> {
    name: &'a str,
    id: ScalarColumnId,
    batch: TypedScalarBatch,
    elapsed: Duration,
}

enum TypedScalarBatch {
    Bool(Vec<bool>),
    Int32(Vec<i32>),
    Float32(Vec<f32>),
    Float64(Vec<f64>),
}

impl TypedScalarBatch {
    fn new(scalar_type: StreamedScalarType) -> Self {
        match scalar_type {
            StreamedScalarType::Bool => Self::Bool(Vec::new()),
            StreamedScalarType::Int32 => Self::Int32(Vec::new()),
            StreamedScalarType::Float32 => Self::Float32(Vec::new()),
            StreamedScalarType::Float64 => Self::Float64(Vec::new()),
        }
    }

    fn as_dest_mut<'a>(&'a mut self, column: &'a str) -> RequiredScalarColumnDestination<'a> {
        match self {
            Self::Bool(values) => RequiredScalarColumnDestination::new(
                column,
                RequiredScalarColumnValuesMut::Bool(values),
            ),
            Self::Int32(values) => RequiredScalarColumnDestination::new(
                column,
                RequiredScalarColumnValuesMut::Int32(values),
            ),
            Self::Float32(values) => RequiredScalarColumnDestination::new(
                column,
                RequiredScalarColumnValuesMut::Float32(values),
            ),
            Self::Float64(values) => RequiredScalarColumnDestination::new(
                column,
                RequiredScalarColumnValuesMut::Float64(values),
            ),
        }
    }

    fn as_i32_mut(&mut self) -> Option<&mut Vec<i32>> {
        match self {
            Self::Int32(values) => Some(values),
            _ => None,
        }
    }

    fn as_streamed(&self) -> StreamedScalarValues<'_> {
        match self {
            Self::Bool(values) => StreamedScalarValues::Bool(values),
            Self::Int32(values) => StreamedScalarValues::Int32(values),
            Self::Float32(values) => StreamedScalarValues::Float32(values),
            Self::Float64(values) => StreamedScalarValues::Float64(values),
        }
    }
}

fn try_stage_coalesced_scalar_chunk(
    table: &Table,
    streamed: &mut [StreamedScalarColumnState<'_>],
    rows: &[usize],
    output_path: &Path,
    options: &MsTransformTaskOptions,
    row_id_maps: &selection_metadata::RowIdMaps,
    write_session: &mut MeasurementSetWriteSession,
) -> Result<bool, MsTransformError> {
    let filled = {
        let mut destinations: Vec<_> = streamed
            .iter_mut()
            .map(|col| col.batch.as_dest_mut(col.name))
            .collect();
        table.required_scalar_columns_for_rows_into(rows, &mut destinations)
    };
    if filled.is_err() {
        return Ok(false);
    }
    for col in streamed {
        options.check_cancelled()?;
        let started = Instant::now();
        if let Some(ids) = row_id_maps.for_column(col.name) {
            let Some(values) = col.batch.as_i32_mut() else {
                return Err(scalar_i32(None, col.name, rows[0]).unwrap_err());
            };
            for old_id in values.iter_mut() {
                *old_id = *ids
                    .get(old_id)
                    .ok_or_else(|| MsTransformError::SpectralMetadata {
                        path: output_path.display().to_string(),
                        reason: format!(
                            "{} {old_id} is absent from the selected metadata",
                            col.name
                        ),
                    })?;
            }
        } else if col.name == "ARRAY_ID"
            && let Some(selection) = &row_id_maps.array
        {
            let Some(values) = col.batch.as_i32_mut() else {
                return Err(scalar_i32(None, col.name, rows[0]).unwrap_err());
            };
            for old_id in values.iter_mut() {
                *old_id = selection.reindex(*old_id).map_err(|source| {
                    MsTransformError::SpectralMetadata {
                        path: output_path.display().to_string(),
                        reason: source.to_string(),
                    }
                })?;
            }
        }
        write_session
            .push_scalar_column(col.id, col.batch.as_streamed())
            .map_err(|source| MsTransformError::WriteMeasurementSet {
                path: output_path.display().to_string(),
                reason: source.to_string(),
            })?;
        col.elapsed += started.elapsed();
        #[cfg(feature = "transform-test-hooks")]
        test_hooks::notify(test_hooks::Checkpoint::ScalarChunkStaged);
    }
    Ok(true)
}

fn stage_scalar_batch(
    table: &Table,
    name: &str,
    rows: &[usize],
    output_path: &Path,
    row_id_maps: &selection_metadata::RowIdMaps,
    write_session: &mut MeasurementSetWriteSession,
) -> Result<(), MsTransformError> {
    let id_map = row_id_maps.for_column(name);
    let array_selection = row_id_maps.array.as_ref().filter(|_| name == "ARRAY_ID");
    let values = table
        .column_accessor(name)
        .and_then(|column| column.scalar_cells_owned_for_rows(rows))
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: output_path.display().to_string(),
            source: Box::new(source),
        })?;
    for (row, value) in rows.iter().zip(values) {
        let value = match (id_map, array_selection) {
            (Some(ids), _) => {
                let old_id = scalar_i32(value.as_ref(), name, *row)?;
                let new_id =
                    ids.get(&old_id)
                        .ok_or_else(|| MsTransformError::SpectralMetadata {
                            path: output_path.display().to_string(),
                            reason: format!("{name} {old_id} is absent from the selected metadata"),
                        })?;
                Some(ScalarValue::Int32(*new_id))
            }
            (_, Some(selection)) => {
                let old_id = scalar_i32(value.as_ref(), name, *row)?;
                let new_id = selection.reindex(old_id).map_err(|source| {
                    MsTransformError::SpectralMetadata {
                        path: output_path.display().to_string(),
                        reason: source.to_string(),
                    }
                })?;
                Some(ScalarValue::Int32(new_id))
            }
            _ => value,
        };
        write_session
            .push_scalar_row(name, value)
            .map_err(|source| MsTransformError::WriteMeasurementSet {
                path: output_path.display().to_string(),
                reason: source.to_string(),
            })?;
    }
    Ok(())
}

pub(super) fn streamed_scalar_type(primitive_type: PrimitiveType) -> Option<StreamedScalarType> {
    match primitive_type {
        PrimitiveType::Bool => Some(StreamedScalarType::Bool),
        PrimitiveType::Int32 => Some(StreamedScalarType::Int32),
        PrimitiveType::Float32 => Some(StreamedScalarType::Float32),
        PrimitiveType::Float64 => Some(StreamedScalarType::Float64),
        _ => None,
    }
}

pub(super) fn transform_scalar_column_plans(table: &Table) -> Vec<MeasurementSetScalarColumnPlan> {
    table
        .schema()
        .into_iter()
        .flat_map(|schema| schema.columns())
        .filter(|column| {
            *column.column_type() == ColumnType::Scalar
                && !is_deferred_visibility_column(column.name())
        })
        .filter_map(|column| {
            Some(MeasurementSetScalarColumnPlan {
                name: column.name().to_string(),
                value_type: streamed_scalar_type(column.data_type()?)?,
            })
        })
        .collect()
}

pub(super) fn is_remapped_scalar_column(column: &str) -> bool {
    matches!(column, "DATA_DESC_ID" | "FIELD_ID")
}

pub(super) fn is_deferred_visibility_column(column: &str) -> bool {
    is_visibility_column(column)
        || [
            "FLAG",
            "FLAG_CATEGORY",
            "UVW",
            "WEIGHT",
            "SIGMA",
            "WEIGHT_SPECTRUM",
            "SIGMA_SPECTRUM",
            "CORRECTED_WEIGHT_SPECTRUM",
        ]
        .contains(&column)
}

pub(super) fn is_visibility_column(column: &str) -> bool {
    matches!(
        column,
        "DATA" | "CORRECTED_DATA" | "MODEL_DATA" | "FLOAT_DATA" | "LAG_DATA"
    )
}

pub(super) struct CompactSpectralMetadata {
    pub(super) ddid_map: BTreeMap<i32, i32>,
    pub(super) spw_map: BTreeMap<i32, i32>,
    pub(super) channel_bins: BTreeMap<i32, Vec<Vec<usize>>>,
}

pub(super) fn preserve_spectral_ids(
    input: &MeasurementSet,
    request: &MsTransformRequest,
    channel_bins: &BTreeMap<i32, Vec<Vec<usize>>>,
    ddid_to_spw: &BTreeMap<i32, i32>,
) -> Result<CompactSpectralMetadata, MsTransformError> {
    let name = SubtableId::SpectralWindow.name();
    let windows = input
        .spectral_window()
        .map_err(|source| MsTransformError::SpectralMetadata {
            path: request.input_ms.join(name).display().to_string(),
            reason: source.to_string(),
        })?;
    let source_path = windows
        .table()
        .path()
        .ok_or_else(|| MsTransformError::SpectralMetadata {
            path: request.input_ms.join(name).display().to_string(),
            reason: "resolved spectral window table has no persisted path".into(),
        })?;
    let rows = (0..windows.row_count()).collect::<Vec<_>>();
    rewrite_table_rows_with_variable_arrays(
        source_path,
        &request.output_ms.join(name),
        &rows,
        &["CHAN_FREQ", "CHAN_WIDTH", "RESOLUTION", "EFFECTIVE_BW"],
        |_, row| Ok(row),
    )?;
    Ok(CompactSpectralMetadata {
        ddid_map: ddid_to_spw.keys().map(|&id| (id, id)).collect(),
        spw_map: channel_bins.keys().map(|&id| (id, id)).collect(),
        channel_bins: channel_bins.clone(),
    })
}

pub(super) fn compact_spectral_subtables(
    input: &MeasurementSet,
    output_ms: &Path,
    channel_bins: &BTreeMap<i32, Vec<Vec<usize>>>,
    ddid_to_spw: &BTreeMap<i32, i32>,
    selection: &SpwSelection,
    correlations: Option<&CorrelationSelection>,
    grammar: RowGrammar,
) -> Result<CompactSpectralMetadata, MsTransformError> {
    let selected_spws = if grammar == RowGrammar::Transform {
        selected_spw_order(channel_bins, selection)
    } else {
        channel_bins.keys().copied().collect::<Vec<_>>()
    };
    let spw_map = selected_spws
        .iter()
        .enumerate()
        .map(|(new_id, old_id)| (*old_id, new_id as i32))
        .collect::<BTreeMap<_, _>>();
    let compact_channel_bins = selected_spws
        .iter()
        .enumerate()
        .map(|(new_id, old_id)| {
            (
                new_id as i32,
                channel_bins.get(old_id).cloned().unwrap_or_default(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    rewrite_table_rows_with_variable_arrays(
        subtable_copy::input_subtable_path(input, SubtableId::SpectralWindow)?,
        &output_ms.join(SubtableId::SpectralWindow.name()),
        &selected_spws
            .iter()
            .map(|spw| *spw as usize)
            .collect::<Vec<_>>(),
        &["CHAN_FREQ", "CHAN_WIDTH", "RESOLUTION", "EFFECTIVE_BW"],
        |_, row| Ok(spectral_metadata::remap_associations(row, &spw_map)),
    )?;

    // CASA uses getSPWDDIDList in expression order, including repeated
    // entries. MAIN refers to the last such entry. An omitted spw is '*'.
    let ordered_ddids = selection
        .data_description_ids()
        .iter()
        .map(|&id| id as i32)
        .filter(|&id| correlations.is_none_or(|selection| selection.axes(id).is_some()))
        .collect::<Vec<_>>();
    let ddid_map = ordered_ddids
        .iter()
        .enumerate()
        .map(|(new_id, old_id)| (*old_id, new_id as i32))
        .collect::<BTreeMap<_, _>>();
    let descriptions = subtable_copy::input_subtable_path(input, SubtableId::DataDescription)?;
    rewrite_selected_table_rows(
        descriptions,
        &output_ms.join(SubtableId::DataDescription.name()),
        &ordered_ddids
            .iter()
            .map(|ddid| *ddid as usize)
            .collect::<Vec<_>>(),
        |old_row, mut row| {
            let old_ddid = old_row as i32;
            let old_spw = ddid_to_spw.get(&old_ddid).copied().ok_or_else(|| {
                MsTransformError::SpectralMetadata {
                    path: descriptions.display().to_string(),
                    reason: format!("DATA_DESCRIPTION row {old_ddid} has no SPW mapping"),
                }
            })?;
            let new_spw = spw_map.get(&old_spw).copied().ok_or_else(|| {
                MsTransformError::SpectralMetadata {
                    path: output_ms
                        .join(SubtableId::DataDescription.name())
                        .display()
                        .to_string(),
                    reason: format!(
                        "DATA_DESCRIPTION row {old_ddid} references unselected SPW {old_spw}"
                    ),
                }
            })?;
            row.upsert(
                "SPECTRAL_WINDOW_ID",
                Value::Scalar(ScalarValue::Int32(new_spw)),
            );
            Ok(row)
        },
    )?;

    Ok(CompactSpectralMetadata {
        ddid_map,
        spw_map,
        channel_bins: compact_channel_bins,
    })
}

pub(super) fn selected_field_ids_for_rows(
    table: &Table,
    selected_rows: &[usize],
    output_path: &Path,
    work: TimeWork<'_>,
) -> Result<Vec<i32>, MsTransformError> {
    let mut fields = Vec::with_capacity(selected_rows.len());
    work.visit_output_keys(
        table,
        "FIELD_ID",
        selected_rows,
        |source| MsTransformError::MutateMeasurementSet {
            path: output_path.display().to_string(),
            source: Box::new(source),
        },
        |_, field| fields.push(field),
    )?;
    Ok(fields)
}

pub(super) fn rewrite_selected_table_rows<F>(
    source_path: &Path,
    destination_path: &Path,
    selected_rows: &[usize],
    rewrite: F,
) -> Result<(), MsTransformError>
where
    F: FnMut(usize, RecordValue) -> Result<RecordValue, MsTransformError>,
{
    rewrite_table_rows_with_variable_arrays(
        source_path,
        destination_path,
        selected_rows,
        &[],
        rewrite,
    )
}

pub(super) fn rewrite_table_rows_with_variable_arrays<F>(
    source_path: &Path,
    destination_path: &Path,
    selected_rows: &[usize],
    variable_arrays: &[&str],
    mut rewrite: F,
) -> Result<(), MsTransformError>
where
    F: FnMut(usize, RecordValue) -> Result<RecordValue, MsTransformError>,
{
    let source = Table::open(TableOptions::new(source_path)).map_err(|source| {
        MsTransformError::MutateMeasurementSet {
            path: source_path.display().to_string(),
            source: Box::new(source),
        }
    })?;
    if destination_path.exists() {
        fs::remove_dir_all(destination_path).map_err(|source| MsTransformError::PrepareOutput {
            path: destination_path.display().to_string(),
            reason: source.to_string(),
        })?;
    }
    source
        .shallow_copy(TableOptions::new(destination_path))
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: destination_path.display().to_string(),
            source: Box::new(source),
        })?;
    let mut destination = Table::open(TableOptions::new(destination_path)).map_err(|source| {
        MsTransformError::MutateMeasurementSet {
            path: destination_path.display().to_string(),
            source: Box::new(source),
        }
    })?;
    destination
        .widen_array_metadata_for_construction(variable_arrays)
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: destination_path.display().to_string(),
            source: Box::new(source),
        })?;
    let mut appender = destination.prepare_row_appender().map_err(|source| {
        MsTransformError::MutateMeasurementSet {
            path: destination_path.display().to_string(),
            source: Box::new(source),
        }
    })?;
    for indices in selected_rows.chunks(256) {
        let records =
            selection_metadata::read_subtable_rows(&source, indices).map_err(|source| {
                MsTransformError::MutateMeasurementSet {
                    path: source_path.display().to_string(),
                    source: Box::new(source),
                }
            })?;
        for (&row_index, row) in indices.iter().zip(records) {
            appender
                .append(rewrite(row_index, row)?)
                .map_err(|source| MsTransformError::MutateMeasurementSet {
                    path: destination_path.display().to_string(),
                    source: Box::new(source),
                })?;
        }
    }
    drop(appender);
    destination
        .prepare_write()
        .save(TableOptions::new(destination_path))
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: destination_path.display().to_string(),
            source: Box::new(source),
        })?;
    Ok(())
}
