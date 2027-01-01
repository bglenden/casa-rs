// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical creation shared by grid-based plans and row-native producers.
//! A row-native producer can supply flags, categories and weights as recorded
//! instead of reconstructing those columns from the logical observation flags.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, ScalarValue};
use casa_observation::ObservationError;
use casa_tables::{
    ColumnOverrides, StreamedScalarValues, streamed_tiled::StreamedTiledShapeValueType,
};
use ndarray::ArrayD;

use crate::observation_io::update::{request_error, storage};
use crate::write_session::{
    MeasurementSetArrayColumnPlan, MeasurementSetArrayShapePlan, MeasurementSetColumnStorage,
    MeasurementSetWritePlan, MeasurementSetWriteResources, MeasurementSetWriteSession,
    MeasurementSetWriteTelemetry, ScalarColumnId, VisibilityColumns,
    standard_main_scalar_column_plans,
};
use crate::{MeasurementSet, MeasurementSetBuilder, MsError, SubtableColumnOverrides};

/// The native MAIN cells of one acquisition. The producer's metadata must
/// supply the referenced subtable rows and the measure frames and units.
/// Boolean element flags, the row flag and each category are independent.
pub struct Msv2CreationRow<'a> {
    /// Antenna rows in stored baseline order.
    pub antennas: [i32; 2],
    /// Feed IDs of the two antennas.
    pub feeds: [i32; 2],
    /// Observing array number.
    pub array: i32,
    /// Row of DATA_DESCRIPTION.
    pub data_description: i32,
    /// Row of FIELD.
    pub field: i32,
    /// Row of OBSERVATION.
    pub observation: i32,
    /// Row of PROCESSOR, or -1 if the source does not name one.
    pub processor: i32,
    /// Scan number in the observing session.
    pub scan: i32,
    /// Row of STATE, or -1 if the source does not name one.
    pub state: i32,
    /// Time in seconds in MAIN's epoch frame.
    pub time: f64,
    /// Centroid in seconds in MAIN's epoch frame.
    pub time_centroid: f64,
    /// Integration interval in seconds.
    pub interval: f64,
    /// On-source exposure in seconds.
    pub exposure: f64,
    /// Row flag, independent of element and category flags.
    pub flagged: bool,
    /// UVW in metres in MAIN's UVW frame.
    pub uvw: [f64; 3],
    /// DATA, CORRECTED_DATA, MODEL_DATA, correlation × channel. An absent
    /// column is omitted from the acquisition and the write plan.
    pub visibilities: [Option<&'a ArrayValue>; 3],
    /// FLAG, correlation × channel.
    pub flags: &'a ArrayValue,
    /// FLAG_CATEGORY, correlation × channel × category, or an undefined cell.
    pub categories: Option<&'a ArrayValue>,
    /// Stored WEIGHT, per correlation.
    pub weight: &'a ArrayValue,
    /// Stored SIGMA, per correlation.
    pub sigma: &'a ArrayValue,
}

/// Writes MAIN's variable-shaped acquisition cells and scalar keys to a new
/// MSv2. All columns and row shapes are planned before their first write.
pub struct Msv2MainWriter {
    pub(super) session: MeasurementSetWriteSession<'static>,
    overrides: ColumnOverrides,
    recycled: Option<VisibilityColumns>,
    zeroed_visibility_columns: [Option<&'static str>; 2],
}

impl Msv2MainWriter {
    /// Write an MSv2 with no MAIN rows at the caller's private staging path.
    /// The producer configures MAIN metadata and subtables in `describe`,
    /// returning any generated subtable columns. MAIN uses its declared
    /// array dimensionality without creating any tiled visibility cubes.
    /// The caller publishes the completed stage.
    ///
    /// # Errors
    /// Returns the producer's error from `describe` or the mapped error
    /// from creating the descriptor or saving the configured set.
    pub fn write_empty<E>(
        path: &Path,
        builder: MeasurementSetBuilder,
        describe: impl FnOnce(&mut MeasurementSet) -> Result<SubtableColumnOverrides, E>,
        create_error: impl FnOnce(MsError) -> E,
        save_error: impl FnOnce(MsError) -> E,
    ) -> Result<(), E> {
        let mut ms = MeasurementSet::create(path, builder).map_err(create_error)?;
        let result = (|| {
            let generated = describe(&mut ms)?;
            ms.save_with_column_overrides(&ColumnOverrides::for_row_count(0), &generated)
                .map_err(save_error)
        })();
        if result.is_err() {
            drop(ms);
            let _ = std::fs::remove_dir_all(path);
        }
        result
    }

    /// Construct the metadata and start the MAIN writers at the caller's
    /// staging path. The caller populates metadata, then finalizes with
    /// [`Self::finish`] before publishing its stage.
    ///
    /// # Errors
    /// If the descriptor or planned writers cannot be created.
    pub fn create(
        path: &Path,
        builder: MeasurementSetBuilder,
        plan: MeasurementSetWritePlan,
    ) -> Result<(MeasurementSet, Self), ObservationError> {
        let ms = MeasurementSet::create(path, builder).map_err(storage)?;
        match Self::start(path, plan) {
            Ok(writer) => Ok((ms, writer)),
            Err(error) => {
                drop(ms);
                let _ = std::fs::remove_dir_all(path);
                Err(error)
            }
        }
    }

    /// Start the planned MAIN writers for an existing, unsaved creation
    /// descriptor at the staging path.
    ///
    /// # Errors
    /// If the planned writers cannot be created.
    pub fn start(path: &Path, plan: MeasurementSetWritePlan) -> Result<Self, ObservationError> {
        let mut overrides = ColumnOverrides::for_row_count(plan.row_count());
        for column in plan
            .columns()
            .iter()
            .filter(|c| c.storage_manager != MeasurementSetColumnStorage::Standard)
        {
            overrides.insert_deferred(&column.name);
        }
        let zeroed_visibility_columns = ["MODEL_DATA", "CORRECTED_DATA"].map(|name| {
            plan.columns()
                .iter()
                .any(|column| column.name == name)
                .then_some(name)
        });
        let session = MeasurementSetWriteSession::start(path, plan).map_err(storage)?;
        Ok(Self {
            session,
            overrides,
            recycled: None,
            zeroed_visibility_columns,
        })
    }

    /// Append an acquisition with independent row and sample flags, physical
    /// metadata keys, and per-correlation weights.
    ///
    /// # Errors
    /// If a cell's shape or value kind disagrees with the plan, or a column
    /// cannot be written. The caller then discards its staging product.
    pub fn push_acquisition(&mut self, row: Msv2CreationRow<'_>) -> Result<(), ObservationError> {
        let mut visibilities = [None; 3];
        for (slot, (column, value)) in visibilities.iter_mut().zip(
            ["DATA", "CORRECTED_DATA", "MODEL_DATA"]
                .into_iter()
                .zip(row.visibilities),
        ) {
            if let Some(value) = value {
                let ArrayValue::Complex32(array) = value else {
                    return Err(request_error(format!(
                        "MAIN.{column} requires a Complex32 array"
                    )));
                };
                *slot = Some((column, array));
            }
        }
        let ArrayValue::Bool(flags) = row.flags else {
            return Err(request_error("MAIN.FLAG requires a Bool array"));
        };
        let categories = match row.categories {
            None => None,
            Some(ArrayValue::Bool(array)) => Some(array),
            Some(_) => return Err(request_error("MAIN.FLAG_CATEGORY requires a Bool array")),
        };
        let ArrayValue::Float32(weight) = row.weight else {
            return Err(request_error("MAIN.WEIGHT requires a Float32 array"));
        };
        let ArrayValue::Float32(sigma) = row.sigma else {
            return Err(request_error("MAIN.SIGMA requires a Float32 array"));
        };

        let writer = &mut self.session;
        for (column, array) in visibilities.into_iter().flatten() {
            writer
                .push_complex32_row(column, array.shape(), &casa_order(array))
                .map_err(storage)?;
        }
        writer
            .push_bool_row("FLAG", flags.shape(), &casa_order(flags))
            .map_err(storage)?;
        match categories {
            Some(array) => writer
                .push_bool_row("FLAG_CATEGORY", array.shape(), &casa_order(array))
                .map_err(storage)?,
            None => writer
                .push_undefined_row("FLAG_CATEGORY")
                .map_err(storage)?,
        }
        for (column, array) in [("WEIGHT", weight), ("SIGMA", sigma)] {
            writer
                .push_f32_row(column, array.shape(), &casa_order(array))
                .map_err(storage)?;
        }
        writer
            .push_f64_row("UVW", &[3], &row.uvw)
            .map_err(storage)?;
        for (column, value) in [
            ("ANTENNA1", ScalarValue::Int32(row.antennas[0])),
            ("ANTENNA2", ScalarValue::Int32(row.antennas[1])),
            ("ARRAY_ID", ScalarValue::Int32(row.array)),
            ("DATA_DESC_ID", ScalarValue::Int32(row.data_description)),
            ("EXPOSURE", ScalarValue::Float64(row.exposure)),
            ("FEED1", ScalarValue::Int32(row.feeds[0])),
            ("FEED2", ScalarValue::Int32(row.feeds[1])),
            ("FIELD_ID", ScalarValue::Int32(row.field)),
            ("FLAG_ROW", ScalarValue::Bool(row.flagged)),
            ("INTERVAL", ScalarValue::Float64(row.interval)),
            ("OBSERVATION_ID", ScalarValue::Int32(row.observation)),
            ("PROCESSOR_ID", ScalarValue::Int32(row.processor)),
            ("SCAN_NUMBER", ScalarValue::Int32(row.scan)),
            ("STATE_ID", ScalarValue::Int32(row.state)),
            ("TIME", ScalarValue::Float64(row.time)),
            ("TIME_CENTROID", ScalarValue::Float64(row.time_centroid)),
        ] {
            writer
                .push_scalar_row(column, Some(value))
                .map_err(storage)?;
        }
        Ok(())
    }

    /// Resolve a scalar column once before sending producer batches.
    ///
    /// # Errors
    /// If the name does not identify a planned scalar column.
    pub fn scalar_column(&self, name: &str) -> Result<ScalarColumnId, ObservationError> {
        self.session.scalar_column(name).map_err(storage)
    }

    /// Append a contiguous run of a scalar column in native row order.
    ///
    /// # Errors
    /// If the column's type or remaining row count disagrees with the run.
    pub fn push_scalar_column(
        &mut self,
        column: ScalarColumnId,
        values: StreamedScalarValues<'_>,
    ) -> Result<(), ObservationError> {
        self.session
            .push_scalar_column(column, values)
            .map_err(storage)
    }

    /// Append one constant to every row of a contiguous scalar run.
    ///
    /// # Errors
    /// If the column's type or remaining row count disagrees with the run.
    pub fn push_repeated_scalar(
        &mut self,
        column: ScalarColumnId,
        value: ScalarValue,
        rows: usize,
    ) -> Result<(), ObservationError> {
        self.session
            .push_repeated_scalar(column, Some(value), rows)
            .map_err(storage)
    }

    /// Recycle an empty visibility batch. For variable-shaped batches, the
    /// writer is synchronous and can return its own last batch immediately.
    pub fn visibility_columns(&mut self, variable: bool) -> VisibilityColumns {
        if variable {
            self.recycled.take().unwrap_or_default()
        } else {
            self.session.visibility_columns()
        }
    }

    /// Submit a batch of DATA, UVW, flags and per-row weights. The regular
    /// visibility plan queues column batches; a variable plan accepts one
    /// correlation/channel shape per batch. This layout repeats row flags
    /// and weights over the cells, leaves FLAG_CATEGORY undefined, and
    /// initializes any planned MODEL_DATA or CORRECTED_DATA to zero.
    ///
    /// # Errors
    /// If the payload disagrees with the plan or cannot be written.
    pub fn send_visibility_columns(
        &mut self,
        batch: VisibilityColumns,
        variable: Option<(usize, usize)>,
    ) -> Result<(), ObservationError> {
        match variable {
            None => self.session.send_visibility_columns(batch).map_err(storage),
            Some(cell) => self.send_shape(batch, cell),
        }
    }

    fn send_shape(
        &mut self,
        mut batch: VisibilityColumns,
        (correlations, channels): (usize, usize),
    ) -> Result<(), ObservationError> {
        let samples = correlations
            .checked_mul(channels)
            .ok_or_else(|| request_error("visibility cell size overflows"))?;
        let rows = batch.row_count();
        let per_row_or_empty = |len: usize| len == 0 || len == rows;
        if rows.checked_mul(samples) != Some(batch.data.len())
            || rows != batch.uvw.len()
            || !per_row_or_empty(batch.weight.len())
            || !per_row_or_empty(batch.sigma.len())
        {
            return Err(request_error(
                "visibility batch does not match its declared shape",
            ));
        }
        if rows == 0 {
            self.recycled = Some(batch);
            return Ok(());
        }
        let shape = [correlations, channels];
        let mut flags = vec![false; samples];
        let mut weights = vec![0.; correlations];
        let zeros = if self.zeroed_visibility_columns.iter().any(Option::is_some) {
            vec![Complex32::default(); samples]
        } else {
            Vec::new()
        };
        for row in 0..rows {
            self.session
                .push_complex32_row(
                    "DATA",
                    &shape,
                    &batch.data[row * samples..(row + 1) * samples],
                )
                .map_err(storage)?;
            for name in self.zeroed_visibility_columns.into_iter().flatten() {
                self.session
                    .push_complex32_row(name, &shape, &zeros)
                    .map_err(storage)?;
            }
            flags.fill(batch.flag_row[row]);
            self.session
                .push_bool_row("FLAG", &shape, &flags)
                .map_err(storage)?;
            self.session
                .push_undefined_row("FLAG_CATEGORY")
                .map_err(storage)?;
            self.session
                .push_f64_row("UVW", &[3], &batch.uvw[row])
                .map_err(storage)?;
            for (name, values) in [("WEIGHT", &batch.weight), ("SIGMA", &batch.sigma)] {
                weights.fill(values.get(row).copied().unwrap_or(1.));
                self.session
                    .push_f32_row(name, &[correlations], &weights)
                    .map_err(storage)?;
            }
        }
        batch.data.clear();
        batch.flag_row.clear();
        batch.uvw.clear();
        batch.weight.clear();
        batch.sigma.clear();
        self.recycled = Some(batch);
        Ok(())
    }

    /// Install the streamed columns with the final metadata and return
    /// writer telemetry, before the caller publishes its staging product.
    ///
    /// # Errors
    /// If the plan's columns are incomplete or a write fails.
    pub fn finish(
        self,
        ms: &mut MeasurementSet,
    ) -> Result<MeasurementSetWriteTelemetry, ObservationError> {
        self.session
            .save_and_finish(ms, &self.overrides)
            .map_err(storage)
    }

    /// Finish MAIN alongside subtables with generated columns.
    ///
    /// # Errors
    /// If a planned column is incomplete or the final metadata cannot be
    /// written.
    pub fn finish_with_subtables(
        self,
        ms: &mut MeasurementSet,
        generated: &SubtableColumnOverrides,
    ) -> Result<MeasurementSetWriteTelemetry, ObservationError> {
        self.session
            .save_and_finish_with_subtables(ms, &self.overrides, generated)
            .map_err(storage)
    }
}

fn casa_order<T: Copy>(array: &ArrayD<T>) -> Cow<'_, [T]> {
    let casa_order = array.view().reversed_axes();
    match casa_order.to_slice() {
        Some(values) => Cow::Borrowed(values),
        None => Cow::Owned(casa_order.iter().copied().collect()),
    }
}

/// A producer's histogram of rows by (correlation count, channel count).
/// Its array-column plans share the standard casacore visibility tile
/// layout and keep the category count supplied by the producer.
pub fn msv2_array_columns(
    shapes: &BTreeMap<(usize, usize), usize>,
    data_columns: &[&str],
    telescope: &str,
    categories: usize,
) -> Result<Vec<MeasurementSetArrayColumnPlan>, ObservationError> {
    let mut by_correlations = BTreeMap::<usize, usize>::new();
    let mut active_shapes = Vec::with_capacity(shapes.len());
    let mut total = 0usize;
    for (&(correlations, channels), &rows) in shapes {
        if rows == 0 {
            continue;
        }
        total = total
            .checked_add(rows)
            .ok_or_else(|| request_error("MAIN row count overflow"))?;
        *by_correlations.entry(correlations).or_default() += rows;
        active_shapes.push(((correlations, channels), rows));
    }
    if total == 0 {
        return Err(request_error(
            "the source holds nothing to write as an MSv2 row",
        ));
    }
    let visibility: Vec<_> = active_shapes
        .iter()
        .map(|&((corr, chan), rows)| {
            MeasurementSetArrayShapePlan::visibility(corr, chan, rows, telescope)
        })
        .collect();
    let flag_category = active_shapes
        .iter()
        .map(|&((corr, chan), rows)| {
            MeasurementSetArrayShapePlan::flag_category(corr, chan, categories, rows, telescope)
        })
        .collect();
    let weight: Vec<_> = by_correlations
        .into_iter()
        .map(|(corr, rows)| MeasurementSetArrayShapePlan::weight(corr, rows, telescope))
        .collect();
    let uvw = MeasurementSetArrayShapePlan {
        cell_shape: vec![3],
        row_count: total,
        tile_shape: crate::ms::casa_uvw_tile_shape(&visibility[0].tile_shape),
    };
    let shaped = MeasurementSetColumnStorage::TiledShape;
    let column = |name: &str, value_type, shapes, storage_manager| MeasurementSetArrayColumnPlan {
        name: name.to_string(),
        value_type,
        shapes,
        storage_manager,
    };
    use StreamedTiledShapeValueType::{Bool, Complex32, Float32, Float64};
    let mut columns: Vec<_> = data_columns
        .iter()
        .map(|name| {
            let element = if name.ends_with("_SPECTRUM") {
                Float32
            } else {
                Complex32
            };
            column(name, element, visibility.clone(), shaped)
        })
        .collect();
    columns.extend([
        column("FLAG", Bool, visibility, shaped),
        column("FLAG_CATEGORY", Bool, flag_category, shaped),
        column(
            "UVW",
            Float64,
            vec![uvw],
            MeasurementSetColumnStorage::TiledColumn,
        ),
        column("WEIGHT", Float32, weight.clone(), shaped),
        column("SIGMA", Float32, weight, shaped),
    ]);
    Ok(columns)
}

/// Admit and plan the standard variable-shaped MAIN columns for `rows`.
///
/// # Errors
/// If the shape counts disagree with `rows` or the writers need more
/// memory than the resources allow.
pub fn msv2_main_plan(
    rows: usize,
    arrays: Vec<MeasurementSetArrayColumnPlan>,
    resources: MeasurementSetWriteResources,
) -> Result<MeasurementSetWritePlan, ObservationError> {
    MeasurementSetWritePlan::variable_array_creation(
        rows,
        arrays,
        standard_main_scalar_column_plans(),
        resources,
    )
    .map_err(storage)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{Msv2MainWriter, msv2_array_columns, msv2_main_plan};
    use crate::write_session::{
        MeasurementSetWritePlan, VisibilityColumns, standard_main_scalar_column_plans,
    };
    use crate::{MeasurementSetBuilder, OptionalMainColumn};
    use casa_core::Complex32;

    #[test]
    fn write_empty_removes_created_stage_when_describe_fails() {
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("empty.ms");
        let err = Msv2MainWriter::write_empty(
            &stage,
            MeasurementSetBuilder::new(),
            |_ms| Err::<_, String>("describe failed".into()),
            |e| e.to_string(),
            |e| e.to_string(),
        )
        .unwrap_err();
        assert_eq!(err, "describe failed");
        assert!(
            !stage.exists(),
            "failed write_empty must remove the newly created stage directory"
        );
    }

    #[test]
    fn msv2_array_columns_skips_zero_row_entries_and_rejects_empty_or_overflow() {
        let mut shapes = BTreeMap::new();
        shapes.insert((2, 4), 0);
        shapes.insert((4, 8), 5);
        let columns = msv2_array_columns(&shapes, &["DATA"], "VLA", 1).unwrap();
        let data = columns.iter().find(|c| c.name == "DATA").unwrap();
        assert_eq!(data.shapes.len(), 1);
        assert_eq!(data.shapes[0].cell_shape, vec![4, 8]);
        assert_eq!(data.shapes[0].row_count, 5);
        let weight = columns.iter().find(|c| c.name == "WEIGHT").unwrap();
        assert_eq!(weight.shapes.len(), 1);
        assert_eq!(weight.shapes[0].cell_shape, vec![4]);

        let empty = BTreeMap::from([((4, 8), 0)]);
        assert!(msv2_array_columns(&empty, &["DATA"], "VLA", 1).is_err());

        let overflow = BTreeMap::from([((2, 4), usize::MAX), ((4, 8), 1)]);
        assert!(msv2_array_columns(&overflow, &["DATA"], "VLA", 1).is_err());
    }

    #[test]
    fn send_shape_validates_weight_and_sigma_lengths_and_handles_empty_batch() {
        let root = tempfile::tempdir().unwrap();
        let stage = root.path().join("var.ms");
        let shapes = BTreeMap::from([((2, 3), 2)]);
        let columns = msv2_array_columns(&shapes, &["DATA"], "VLA", 1).unwrap();
        let resources = MeasurementSetWritePlan::variable_array_creation_resources(
            columns.len(),
            standard_main_scalar_column_plans().len(),
            1 << 20,
        )
        .unwrap();
        let plan = msv2_main_plan(2, columns, resources).unwrap();
        let builder = MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
        let (_ms, mut writer) = Msv2MainWriter::create(&stage, builder, plan).unwrap();

        // Empty batch succeeds cleanly and recycles.
        let empty = VisibilityColumns::default();
        writer.send_visibility_columns(empty, Some((2, 3))).unwrap();

        // Mismatched non-empty weight length must be rejected.
        let bad_weight = VisibilityColumns {
            data: vec![Complex32::default(); 12],
            flag_row: vec![false, false],
            uvw: vec![[0.0; 3], [0.0; 3]],
            weight: vec![1.0],
            sigma: Vec::new(),
        };
        assert!(
            writer
                .send_visibility_columns(bad_weight, Some((2, 3)))
                .is_err()
        );

        // Mismatched non-empty sigma length must be rejected.
        let bad_sigma = VisibilityColumns {
            data: vec![Complex32::default(); 12],
            flag_row: vec![false, false],
            uvw: vec![[0.0; 3], [0.0; 3]],
            weight: Vec::new(),
            sigma: vec![1.0, 2.0, 3.0],
        };
        assert!(
            writer
                .send_visibility_columns(bad_sigma, Some((2, 3)))
                .is_err()
        );
    }
}
