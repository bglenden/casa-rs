// SPDX-License-Identifier: LGPL-3.0-or-later
//! A geometry-only survey of a persisted observation.

use std::ops::ControlFlow;
use std::path::Path;

use casa_core::{ArrayValue, PrimitiveType, ScalarValue};
use casa_tables::{
    ArrayShapeContract, ColumnType, LockMode, LockOptions, SelectedArray1DCellsMut,
    SelectedReadFootprint, Table, TableOptions,
};

use super::msv2::{catalogue::require_units, held::table_opening_bytes};
use super::{ObservationError, is_msv4_store};
use crate::{MeasurementSet, MsError, SubtableId, TARGET_BATCH_BYTES};

/// The MSv2 source rows with the requested code and the first stored
/// spectral window's channel count. The simulation imager uses CASA's
/// original SOURCE row count, including repeated rows for one field.
/// `None` means the optional SOURCE subtable is absent.
/// # Errors
/// The MeasurementSet or requested subtable columns cannot be read.
pub fn msv2_source_count_and_channels(
    path: &Path,
    code: &str,
) -> Result<Option<(usize, i32)>, MsError> {
    let ms = MeasurementSet::open(path)?;
    let Some(source) = ms.subtable(SubtableId::Source) else {
        return Ok(None);
    };
    let codes = source.column_accessor("CODE")?;
    let mut sources = 0usize;
    for row in 0..source.row_count() {
        match codes.scalar_cell(row)? {
            ScalarValue::String(value) => {
                if value == code {
                    sources += 1;
                }
            }
            other => {
                return Err(MsError::ColumnTypeMismatch {
                    column: "CODE".to_owned(),
                    table: "SOURCE".to_owned(),
                    expected: "String scalar".to_owned(),
                    found: format!("{other:?}"),
                });
            }
        }
    }
    let channels = ms.spectral_window()?.num_chan(0)?;
    Ok(Some((sources, channels)))
}

/// Whether an MSv2 antenna table identifies the observation as total
/// power on its own: one antenna, or the first stored name contains TP.
/// # Errors
/// The MeasurementSet or its antenna names cannot be read.
pub fn msv2_total_power_antenna(path: &Path) -> Result<bool, MsError> {
    let ms = MeasurementSet::open(path)?;
    let antennas = ms.antenna()?;
    let count = antennas.row_count();
    let mut first_has_tp = false;
    for row in 0..count {
        let name = antennas.name(row)?;
        first_has_tp |= row == 0 && name.contains("TP");
    }
    Ok(count == 1 || first_has_tp)
}

/// Visit stored UVW triples in metres, including flagged samples. Order is
/// native to each store. MSv4 visits the `base` UVW, including its NaNs for
/// unwritten cells. MSv2 reads MAIN's packed UVW cells without opening the
/// subtables or assembling a time and baseline grid.
///
/// `budget` bounds the opening and one batch. `reserve` grants the total
/// bytes held in each phase against the caller's current policy. Requests
/// can decrease once an opening or batch releases its transient workspace.
///
/// # Errors
/// A store cannot be read, its geometry does not match the supported layout,
/// or the budget or reservation cannot admit a batch.
pub fn visit_stored_uvw(
    path: &Path,
    budget: usize,
    reserve: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    visit: &mut dyn FnMut([f64; 3]),
) -> Result<(), ObservationError> {
    visit_stored_uvw_until(path, budget, reserve, &mut |uvw| {
        visit(uvw);
        ControlFlow::Continue(())
    })
}

/// As [`visit_stored_uvw`], with successful early termination when the
/// visitor returns [`ControlFlow::Break`]. No further batches are read.
///
/// # Errors
/// As [`visit_stored_uvw`] for the part of the store visited.
pub fn visit_stored_uvw_until(
    path: &Path,
    budget: usize,
    reserve: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    visit: &mut dyn FnMut([f64; 3]) -> ControlFlow<()>,
) -> Result<(), ObservationError> {
    let mut grant = |required| {
        if required > budget {
            return Err(over_budget(required, budget));
        }
        reserve(required)
    };
    if is_msv4_store(path) {
        #[cfg(feature = "msv4")]
        return msv4_uvw(path, budget, &mut grant, visit);
        #[cfg(not(feature = "msv4"))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 store without casa-ms's msv4 feature",
        });
    }
    msv2_uvw(path, budget, &mut grant, visit)
}

fn over_budget(required: usize, budget: usize) -> ObservationError {
    ObservationError::OverBudget {
        what: "the stored UVW survey",
        required,
        budget,
    }
}

fn msv2_uvw(
    path: &Path,
    budget: usize,
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    visit: &mut dyn FnMut([f64; 3]) -> ControlFlow<()>,
) -> Result<(), ObservationError> {
    let table_error = |error: casa_tables::TableError| ObservationError::Storage(Box::new(error));
    let opening = table_opening_bytes(path);
    grant(opening)?;
    let table = Table::open_with_lock_attempts(
        TableOptions::new(path),
        LockOptions::new(LockMode::PermanentLocking).read_only(true),
        1,
    )
    .map_err(table_error)?;
    msv2_uvw_batches(&table, budget, opening, 0, grant, |_, uvw| {
        for &triple in uvw {
            if visit(triple).is_break() {
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    })
}

/// Read a held MAIN in bounded blocks of row numbers and packed triples.
/// The caller supplies the admitted opening and other fixed bytes and any
/// buffers that must coexist with each delivered row.
pub(super) fn msv2_uvw_batches(
    table: &Table,
    budget: usize,
    held: usize,
    additional_per_row: usize,
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    mut visit: impl FnMut(&[usize], &[[f64; 3]]) -> Result<ControlFlow<()>, ObservationError>,
) -> Result<(), ObservationError> {
    const COLUMN: &str = "UVW";
    const CELL: usize = size_of::<[f64; 3]>();
    let table_error = |error: casa_tables::TableError| ObservationError::Storage(Box::new(error));
    if table.row_count() == 0 {
        return Ok(());
    }
    let shape = table
        .schema()
        .and_then(|schema| schema.column(COLUMN))
        .filter(|column| column.data_type() == Some(PrimitiveType::Float64))
        .map(|column| column.column_type());
    let fixed_triples = match shape {
        Some(ColumnType::Array(ArrayShapeContract::Fixed { shape })) if shape == &[3] => true,
        Some(ColumnType::Array(ArrayShapeContract::Variable {
            ndim: Some(1) | None,
        })) => false,
        _ => return Err(invalid_uvw()),
    };
    let column = table.column_accessor(COLUMN).map_err(table_error)?;
    require_units(table, COLUMN, "m")?;
    let (footprint, workspace) = if fixed_triples {
        let tiles = table.array_column_tile_bytes(COLUMN).map_err(table_error)?;
        let workspace = tiles
            .unwrap_or(0)
            .checked_mul(2)
            .ok_or_else(|| over_budget(usize::MAX, budget))?;
        (table.selected_cell_read_footprint(COLUMN), workspace)
    } else {
        (
            SelectedReadFootprint::WholeCells,
            column.array_cell_read_buffer_bytes().map_err(table_error)?,
        )
    };
    let fixed = held
        .checked_add(workspace)
        .and_then(|bytes| bytes.checked_add(footprint.staging_fixed_bytes(CELL)?))
        .ok_or_else(|| over_budget(usize::MAX, budget))?;
    let output_bytes = CELL + size_of::<usize>();
    // The header pass drains before reading payloads. One selected shape
    // and its row bookkeeping fit within the charged whole-cell slot.
    let per_row = output_bytes
        .checked_add(
            footprint
                .staging_bytes_per_row(CELL)
                .ok_or_else(|| over_budget(usize::MAX, budget))?,
        )
        .and_then(|bytes| bytes.checked_add(additional_per_row))
        .ok_or_else(|| over_budget(usize::MAX, budget))?;
    let residual = budget
        .checked_sub(fixed)
        .ok_or_else(|| over_budget(fixed.saturating_add(per_row), budget))?;
    let batch = residual.min(TARGET_BATCH_BYTES.max(per_row));
    let rows = (batch / per_row).min(table.row_count());
    if rows == 0 {
        return Err(over_budget(fixed.saturating_add(per_row), budget));
    }
    let admitted = rows
        .checked_mul(per_row)
        .and_then(|bytes| fixed.checked_add(bytes))
        .ok_or_else(|| over_budget(usize::MAX, budget))?;
    grant(admitted)?;
    let mut row_ids = Vec::with_capacity(rows);
    let mut uvw = Vec::with_capacity(rows * 3);
    for first in (0..table.row_count()).step_by(rows) {
        row_ids.clear();
        row_ids.extend(first..first.saturating_add(rows).min(table.row_count()));
        uvw.clear();
        if fixed_triples {
            let shape = column
                .fill_array_cells_1d_typed_uncached(
                    &row_ids,
                    SelectedArray1DCellsMut::Float64(&mut uvw),
                )
                .map_err(table_error)?;
            if shape.axis0_count != 3 || shape.row_count != row_ids.len() {
                return Err(invalid_uvw());
            }
        } else {
            let shapes = column
                .array_shapes_uncached(&row_ids)
                .map_err(table_error)?;
            if shapes.len() != row_ids.len()
                || shapes.iter().any(|shape| shape.as_deref() != Some(&[3]))
            {
                return Err(invalid_uvw());
            }
            drop(shapes);
            for cell in column
                .array_cells_owned_uncached(&row_ids)
                .map_err(table_error)?
            {
                let Some(ArrayValue::Float64(cell)) = cell else {
                    return Err(invalid_uvw());
                };
                if cell.shape() != [3] {
                    return Err(invalid_uvw());
                }
                uvw.extend(cell.iter().copied());
            }
        }
        if uvw.len() != row_ids.len() * 3 {
            return Err(invalid_uvw());
        }
        if visit(&row_ids, uvw.as_chunks::<3>().0)?.is_break() {
            return Ok(());
        }
    }
    Ok(())
}

fn invalid_uvw() -> ObservationError {
    ObservationError::InvalidStore {
        reason: "MAIN.UVW must have one defined Float64 triple per row".to_string(),
    }
}

#[cfg(feature = "msv4")]
fn msv4_uvw(
    path: &Path,
    budget: usize,
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    visit: &mut dyn FnMut([f64; 3]) -> ControlFlow<()>,
) -> Result<(), ObservationError> {
    use super::{Msv4Observation, OpenOptions};
    use casa_observation::{
        AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, PartitionId,
        ReadEvent, Roles, TimeSelection, WeightRequest,
    };

    #[cfg(unix)]
    let root = SurveyRoot::capture(path)?;
    let mut reserve = |bytes| {
        #[cfg(unix)]
        root.verify()?;
        grant(bytes)?;
        #[cfg(unix)]
        root.verify()?;
        Ok(())
    };
    let observation = Msv4Observation::open_granted(path, &OpenOptions::default(), &mut reserve)?;
    let held = observation.held_bytes();
    reserve(held)?;
    let mut request = AccessRequest {
        partitions: vec![PartitionId(0)],
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: false,
            weights: false,
            uvw: true,
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: false,
        },
        weights: WeightRequest::Stored,
        channels: 0..1,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: 0,
    };
    for (index, partition) in observation.catalogue().partitions.iter().enumerate() {
        let id = PartitionId(
            u32::try_from(index).map_err(|_| ObservationError::InvalidStore {
                reason: "MSv4 partition count exceeds u32".into(),
            })?,
        );
        let fixed = held.checked_add(observation.stored_uvw_workspace_bytes(id)?);
        // This request delivers UVW and its mandatory time/field header.
        // Keep integrations whole, including those above the batch target.
        let per_time = partition
            .baselines
            .len()
            .checked_mul(size_of::<[f64; 3]>())
            .and_then(|bytes| bytes.checked_add(request.roles.time_bytes(0)));
        let (admitted_fixed, batch_bytes) = uvw_batch_budget(budget, fixed, per_time)?;
        request.batch_bytes = batch_bytes;
        let admitted = admitted_fixed
            .checked_add(batch_bytes)
            .ok_or_else(|| over_budget(usize::MAX, budget))?;
        reserve(admitted)?;
        request.partitions[0] = id;
        #[cfg(unix)]
        let mut traversal = observation.bind_held_uvw(&request)?;
        #[cfg(not(unix))]
        let mut traversal = observation.bind_read(&request)?;
        let mut buffers = BatchBuffers::with_envelope(traversal.estimate.peak_buffer_bytes());
        loop {
            let event = traversal.next(&mut buffers);
            // The cursor's objects are read beneath the captured fd. Also
            // refuse a removed or exchanged store before delivering a batch.
            #[cfg(unix)]
            root.verify()?;
            let Some(event) = event? else { break };
            if let ReadEvent::Batch(batch) = event {
                let uvw = batch.group.uvw.expect("UVW was requested").metres();
                for row in uvw.rows() {
                    if visit([row[0], row[1], row[2]]).is_break() {
                        return Ok(());
                    }
                }
            }
        }
    }
    Ok(())
}

/// Detect an exchange while acquiring the catalogue and before delivering
/// geometry. The retained handle keeps the original inode from being reused.
#[cfg(all(unix, feature = "msv4"))]
struct SurveyRoot<'a> {
    path: &'a Path,
    directory: std::fs::File,
    metadata: std::fs::Metadata,
}

#[cfg(all(unix, feature = "msv4"))]
impl<'a> SurveyRoot<'a> {
    fn capture(path: &'a Path) -> Result<Self, ObservationError> {
        let storage = |error: std::io::Error| ObservationError::Storage(Box::new(error));
        let directory = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
        let metadata = directory.metadata().map_err(storage)?;
        Ok(Self {
            path,
            directory,
            metadata,
        })
    }

    fn verify(&self) -> Result<(), ObservationError> {
        use std::os::unix::fs::MetadataExt;
        let identity =
            |root: &std::fs::Metadata| (root.dev(), root.ino(), root.ctime(), root.ctime_nsec());
        let expected = identity(&self.metadata);
        if self
            .directory
            .metadata()
            .is_ok_and(|held| identity(&held) == expected)
            && std::fs::metadata(self.path).is_ok_and(|now| identity(&now) == expected)
        {
            return Ok(());
        }
        Err(ObservationError::InvalidStore {
            reason: "the MSv4 directory changed during the stored UVW survey".into(),
        })
    }
}

#[cfg(feature = "msv4")]
fn uvw_batch_budget(
    budget: usize,
    fixed: Option<usize>,
    one_time: Option<usize>,
) -> Result<(usize, usize), ObservationError> {
    let (Some(fixed), Some(one_time)) = (fixed, one_time) else {
        return Err(over_budget(usize::MAX, budget));
    };
    let Some(required) = fixed.checked_add(one_time) else {
        return Err(over_budget(usize::MAX, budget));
    };
    if required > budget {
        return Err(over_budget(required, budget));
    }
    let residual = budget - fixed;
    Ok((fixed, residual.min(TARGET_BATCH_BYTES.max(one_time))))
}

#[cfg(test)]
mod tests {
    use casa_core::{RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};

    use super::*;

    #[cfg(feature = "msv4")]
    #[test]
    fn the_batch_target_allows_an_admitted_integration_larger_than_the_target() {
        let one_time = TARGET_BATCH_BYTES + 308;
        let fixed = 16 << 10;
        let required = fixed + one_time;
        assert_eq!(
            uvw_batch_budget(required, Some(fixed), Some(one_time)).unwrap(),
            (fixed, one_time)
        );
        assert!(matches!(
            uvw_batch_budget(required - 1, Some(fixed), Some(one_time)),
            Err(ObservationError::OverBudget { required: bytes, .. }) if bytes == required
        ));
        assert!(matches!(
            uvw_batch_budget(usize::MAX, None, Some(1)),
            Err(ObservationError::OverBudget { .. })
        ));
        assert!(matches!(
            uvw_batch_budget(usize::MAX, Some(0), None),
            Err(ObservationError::OverBudget { .. })
        ));
        assert!(matches!(
            uvw_batch_budget(usize::MAX, Some(usize::MAX), Some(1)),
            Err(ObservationError::OverBudget { .. })
        ));
    }

    #[test]
    fn msv2_uvw_batches_rejects_per_row_overflow_at_usize_max_budget() {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "UVW",
            PrimitiveType::Float64,
            vec![3],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ndarray::arr1(&[1.0, 2.0, 3.0]).into_dyn(),
                )),
            )]))
            .unwrap();
        let err = msv2_uvw_batches(
            &table,
            usize::MAX,
            0,
            usize::MAX,
            &mut |_| Ok(()),
            |_, _| Ok(ControlFlow::Continue(())),
        )
        .expect_err("overflowing additional_per_row must fail even at usize::MAX budget");
        assert!(
            matches!(err, ObservationError::OverBudget { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn msv2_source_count_propagates_non_string_code_column_error() {
        let root = tempfile::tempdir().unwrap();
        let ms_path = root.path().join("bad_source.ms");
        let ms = MeasurementSet::create(&ms_path, crate::MeasurementSetBuilder::new()).unwrap();
        drop(ms);
        let source_schema =
            TableSchema::new(vec![ColumnSchema::scalar("CODE", PrimitiveType::Int32)]).unwrap();
        let mut source = Table::with_schema(source_schema);
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "CODE",
                Value::Scalar(ScalarValue::Int32(7)),
            )]))
            .unwrap();
        let source_path = ms_path.join("SOURCE");
        source.save(TableOptions::new(&source_path)).unwrap();
        let mut reopened = MeasurementSet::open(&ms_path).unwrap();
        reopened.main_table_mut().keywords_mut().upsert(
            "SOURCE",
            Value::Scalar(ScalarValue::String(format!(
                "Table: {}",
                source_path.display()
            ))),
        );
        reopened.save().unwrap();
        let err = msv2_source_count_and_channels(&ms_path, "OBJ")
            .expect_err("non-string SOURCE.CODE must return an error");
        assert!(matches!(err, MsError::ColumnTypeMismatch { .. }), "{err:?}");
    }
}
