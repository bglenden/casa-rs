// SPDX-License-Identifier: LGPL-3.0-or-later
//! Field selection for calibration-table consumers.

use std::path::Path;

use casa_core::measures::direction::MDirection;
use casa_observation::ObservationError;
use casa_tables::{Table, TableOptions, TablePartNames};

use super::msv2::catalogue::require_units;
use super::msv2::held;
use super::update::storage;
use crate::derived::engine::resolve_direction_reference_selected;
use crate::selection::parser::{FieldSelectorRow, resolve_field_selector_rows};
use crate::subtables::{MsField, optional_bool, optional_i32, optional_string};
use crate::{MeasurementSet, MsError, MsResult};

/// Field selection in an existing observation's format.
pub enum FieldNamespace<'a> {
    /// Resolve selectors in the source MSv2's FIELD numbering.
    Msv2(Msv2FieldSelection<'a>),
    /// Resolve selectors in a calibration table and bind them to the processing set.
    Msv4(&'a Msv4FieldSelection),
}

/// A selector backed by the MSv2's FIELD subtable.
pub struct Msv2FieldSelection<'a>(&'a MeasurementSet);

impl Msv2FieldSelection<'_> {
    /// Return the MSv2 `FIELD` subtable held by this selection.
    #[must_use]
    pub fn field_subtable(&self) -> Option<&Table> {
        self.0.subtable(crate::SubtableId::Field)
    }

    /// Resolve a CASA selector to FIELD indices. Empty text selects every
    /// field and returns an empty list.
    ///
    /// # Errors
    /// When the selector or FIELD metadata is invalid.
    pub fn select(&self, selector: &str) -> MsResult<Vec<i32>> {
        self.0.resolve_field_selector(selector)
    }
}

/// The MSv4 field identities needed to validate calibration table selectors.
pub struct Msv4FieldSelection {
    fields: Vec<ObservationField>,
    kept: usize,
    budget: usize,
}

struct ObservationField {
    name: String,
    phase_centre: MDirection,
    tracks_ephemeris: bool,
}

struct CalibrationField {
    name: String,
    code: Option<String>,
    flagged: bool,
    fixed_direction: Option<MDirection>,
}

/// Open the field namespace of either store for `query`. MSv2 resolves
/// selectors over its FIELD subtable. MSv4 keeps its field identities and
/// releases the rest of the admitted catalogue before invoking the caller.
///
/// # Errors
/// When the store cannot be opened or the MSv4 catalogue cannot be admitted.
pub fn with_field_namespace<T>(
    source: &Path,
    query: impl FnOnce(FieldNamespace<'_>) -> T,
) -> Result<T, ObservationError> {
    if super::is_msv4_store(source) {
        #[cfg(all(feature = "msv4", unix))]
        {
            let fields =
                Msv4FieldSelection::open(source, super::creation::default_memory_bytes()?)?;
            return Ok(query(FieldNamespace::Msv4(&fields)));
        }
        #[cfg(not(all(feature = "msv4", unix)))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 field namespace without casa-ms's msv4 feature",
        });
    }
    let ms = MeasurementSet::open(source).map_err(storage)?;
    Ok(query(FieldNamespace::Msv2(Msv2FieldSelection(&ms))))
}

impl Msv4FieldSelection {
    #[cfg(all(feature = "msv4", unix))]
    fn open(source: &Path, budget: usize) -> Result<Self, ObservationError> {
        let what = "MSv4 field catalogue opening";
        let mut admit = |required| admit_checked(budget, Some(required), what).map(|_| ());
        let observation = super::Msv4Observation::open_granted(
            source,
            &super::OpenOptions::default(),
            &mut admit,
        )?;
        let catalogue = &observation.catalogue().fields;
        let kept = catalogue
            .len()
            .checked_mul(size_of::<ObservationField>())
            .and_then(|slots| {
                catalogue
                    .iter()
                    .try_fold(slots, |acc, field| acc.checked_add(field.name.len()))
            });
        let kept = admit_checked(budget, kept, what)?;
        admit_checked(budget, observation.held_bytes().checked_add(kept), what)?;
        let fields = catalogue
            .iter()
            .map(|field| ObservationField {
                name: field.name.clone(),
                phase_centre: field.phase_centre.clone(),
                tracks_ephemeris: field.ephemeris.is_some(),
            })
            .collect();
        Ok(Self {
            fields,
            kept,
            budget,
        })
    }

    /// Resolve a CASA selector in the calibration table's own FIELD
    /// numbering, requiring a unique MSv4 identity for every selected row.
    /// Empty text selects every calibration field and returns an empty list.
    ///
    /// # Errors
    /// When the FIELD subtable or selector is invalid, the fields cannot be
    /// matched uniquely, a selected identity moves with time, or the
    /// calibration FIELD read cannot be admitted.
    pub fn select(&self, directory: &Path, selector: &str) -> Result<Vec<i32>, ObservationError> {
        if selector.trim().is_empty() {
            return Ok(Vec::new());
        }
        let rows = self.read_calibration_fields(directory, selector)?;
        let fields: Vec<_> = rows
            .iter()
            .map(|field| FieldSelectorRow {
                name: &field.name,
                code: field.code.as_deref(),
                flagged: field.flagged,
            })
            .collect();
        let selected = resolve_field_selector_rows(&fields, selector).map_err(storage)?;
        for &id in &selected {
            let index = checked_row_index(id, rows.len(), directory)?;
            self.bind_field(&rows, index)?;
        }
        Ok(selected)
    }

    /// Verify that every field index in `ids` identifies a fixed field present
    /// in the MSv4 observation, reading the calibration table's `FIELD` subtable
    /// once under the admitted memory budget.
    ///
    /// # Errors
    /// When the calibration table's `FIELD` subtable is unreadable, an ID is
    /// negative or out of bounds, a selected field moves or cannot be bound
    /// uniquely to a fixed MSv4 field, or reading the calibration `FIELD`
    /// exceeds the memory budget.
    pub fn bind_ids(&self, directory: &Path, ids: &[i32]) -> Result<(), ObservationError> {
        if ids.is_empty() {
            return Ok(());
        }
        let rows = self.read_calibration_fields(directory, "")?;
        for &id in ids {
            let index = checked_row_index(id, rows.len(), directory)?;
            self.bind_field(&rows, index)?;
        }
        Ok(())
    }

    fn read_calibration_fields(
        &self,
        directory: &Path,
        selector: &str,
    ) -> Result<Vec<CalibrationField>, ObservationError> {
        let path = directory.join("FIELD");
        let what = "MSv4 calibration FIELD binding";
        let opening_bytes = admit_checked(
            self.budget,
            self.kept.checked_add(held::opening_bytes(&path)),
            what,
        )?;
        let layout = Table::immediate_part_names(&path, &path)
            .map_err(|error| storage(MsError::from(error)))?;
        if !matches!(layout, TablePartNames::Plain(_)) {
            return Err(ObservationError::Unsupported {
                what: "binding a calibration FIELD reference or concatenation to MSv4",
            });
        }
        let table = Table::open(TableOptions::new(path)).map_err(|e| storage(MsError::from(e)))?;
        if table.row_count() > i32::MAX as usize {
            return Err(ObservationError::InvalidStore {
                reason: "calibration FIELD row numbers exceed the signed selector range".to_owned(),
            });
        }
        let required = held::loaded_bytes(&table)
            .checked_mul(2)
            .and_then(|loaded| opening_bytes.checked_add(loaded))
            .and_then(|bytes| {
                binding_scratch_bytes(table.row_count(), selector)
                    .and_then(|scratch| bytes.checked_add(scratch))
            });
        admit_checked(self.budget, required, what)?;
        require_units(&table, "PHASE_DIR", "rad")?;
        let field = MsField::new(&table);
        (0..table.row_count())
            .map(|row| {
                Ok(CalibrationField {
                    name: field.name(row).map_err(storage)?,
                    code: optional_string(&table, row, "CODE").map_err(storage)?,
                    flagged: optional_bool(&table, row, "FLAG_ROW")
                        .map_err(storage)?
                        .unwrap_or_default(),
                    fixed_direction: fixed_direction(&table, &field, row)?,
                })
            })
            .collect()
    }

    fn bind_field(&self, rows: &[CalibrationField], id: usize) -> Result<(), ObservationError> {
        let field = &rows[id];
        let Some(direction) = &field.fixed_direction else {
            return Err(ObservationError::Unsupported {
                what: "binding a moving or polynomial calibration FIELD to an MSv4 field",
            });
        };
        let mut matched = None;
        for entry in self
            .fields
            .iter()
            .filter(|entry| names_agree(&entry.name, &field.name))
        {
            // An ephemeris-tracking field stores an offset here. Even a zero offset
            // cannot identify a fixed direction with the same value.
            if entry.tracks_ephemeris {
                return Err(ObservationError::Unsupported {
                    what: "binding an ephemeris-tracking MSv4 field to a calibration FIELD",
                });
            }
            if same_direction(&entry.phase_centre, direction) && matched.replace(entry).is_some() {
                return Err(ambiguous(&field.name));
            }
        }
        let Some(entry) = matched else {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "calibration table field {} is absent from the MSv4 store",
                    field.name
                ),
            });
        };
        if rows.iter().enumerate().any(|(row, other)| {
            row != id
                && names_agree(&entry.name, &other.name)
                && other
                    .fixed_direction
                    .as_ref()
                    .is_some_and(|centre| same_direction(&entry.phase_centre, centre))
        }) {
            return Err(ambiguous(&field.name));
        }
        Ok(())
    }
}

fn checked_row_index(
    id: i32,
    row_count: usize,
    directory: &Path,
) -> Result<usize, ObservationError> {
    usize::try_from(id)
        .ok()
        .filter(|&index| index < row_count)
        .ok_or_else(|| ObservationError::InvalidRequest {
            reason: format!(
                "calibration table field id {id} is absent from {}",
                directory.display()
            ),
        })
}

fn binding_scratch_bytes(rows: usize, selector: &str) -> Option<usize> {
    let terms = selector
        .bytes()
        .filter(|byte| *byte == b',')
        .count()
        .checked_add(1)?;
    // Each term can append every row. Account for the growing vector and
    // temporary matches, numeric ranges and two possible numeric aliases per row.
    let ids = terms.checked_add(4)?.checked_mul(3 * size_of::<i32>())?;
    let aliases = 2 * (size_of::<(i32, i32)>() + 4 * size_of::<usize>());
    let per_row = (size_of::<CalibrationField>() + size_of::<FieldSelectorRow>() + aliases)
        .checked_add(ids)?;
    rows.checked_mul(per_row)?
        .checked_add(terms.checked_mul(3 * size_of::<(i32, i32)>())?)?
        .checked_add(selector.len())
}

fn admit_checked(
    budget: usize,
    required: Option<usize>,
    what: &'static str,
) -> Result<usize, ObservationError> {
    match required {
        Some(bytes) if bytes <= budget => Ok(bytes),
        Some(bytes) => Err(ObservationError::OverBudget {
            what,
            required: bytes,
            budget,
        }),
        None => Err(ObservationError::OverBudget {
            what,
            required: usize::MAX,
            budget,
        }),
    }
}

pub(super) fn fixed_direction(
    table: &Table,
    field: &MsField<'_>,
    row: usize,
) -> Result<Option<MDirection>, ObservationError> {
    if field
        .ephemeris_id(row)
        .map_err(storage)?
        .is_some_and(|id| id >= 0)
    {
        return Ok(None);
    }
    if let Some(terms) = optional_i32(table, row, "NUM_POLY").map_err(storage)? {
        if terms < 0 {
            return Err(ObservationError::InvalidStore {
                reason: format!("FIELD NUM_POLY at row {row} is negative ({terms})"),
            });
        }
        if terms > 0 {
            return Ok(None);
        }
    }
    let phase_dir = field.phase_dir(row).map_err(storage)?;
    let casa_core::ArrayValue::Float64(values) = phase_dir else {
        return Err(ObservationError::InvalidStore {
            reason: format!("FIELD PHASE_DIR at row {row} is not a Float64 array"),
        });
    };
    if values.ndim() != 2 || values.shape()[0] != 2 || values.shape()[1] == 0 {
        return Err(ObservationError::InvalidStore {
            reason: format!(
                "FIELD PHASE_DIR at row {row} has shape {:?}; expected [2, N] with N >= 1",
                values.shape()
            ),
        });
    }
    if values.shape()[1] > 1 {
        return Ok(None);
    }
    let (lon, lat) = (values[[0, 0]], values[[1, 0]]);
    if !lon.is_finite() || !lat.is_finite() {
        return Err(ObservationError::InvalidStore {
            reason: format!("FIELD PHASE_DIR at row {row} contains a non-finite angle"),
        });
    }
    let frame =
        resolve_direction_reference_selected(table, "FIELD", "PHASE_DIR", row).map_err(storage)?;
    Ok(Some(MDirection::from_angles(lon, lat, frame)))
}

fn names_agree(msv4: &str, calibration: &str) -> bool {
    msv4 == calibration
        || msv4.rsplit_once('_').is_some_and(|(base, suffix)| {
            base == calibration
                && !suffix.is_empty()
                && suffix.bytes().all(|byte| byte.is_ascii_digit())
                && suffix.parse::<u32>().is_ok()
        })
}

pub(super) fn same_direction(a: &MDirection, b: &MDirection) -> bool {
    // Compare the unit vectors to allow roundoff from encoding the same
    // angles in the two stores, including longitude wrap.
    const ROUNDOFF: f64 = 8.0 * f64::EPSILON;
    a.refer() == b.refer()
        && a.cosines()
            .into_iter()
            .zip(b.cosines())
            .map(|(left, right)| (left - right).powi(2))
            .sum::<f64>()
            <= ROUNDOFF * ROUNDOFF
}

fn ambiguous(name: &str) -> ObservationError {
    ObservationError::InvalidRequest {
        reason: format!("calibration table field {name} has an ambiguous MSv4 identity"),
    }
}

#[cfg(all(test, feature = "msv4", unix))]
mod tests {
    use super::*;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};

    #[test]
    fn a_small_msv4_catalogue_does_not_admit_a_large_calibration_field_index() {
        let root = tempfile::tempdir().unwrap();
        let archive = include_bytes!("../../tests/fixtures/ms_trial/mssel_test_small.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(&archive[..]))
            .unpack(root.path())
            .unwrap();
        let source = root.path().join("mssel_test_small.ps.zarr");
        let mut opening_peak = 0;
        let observation = super::super::Msv4Observation::open_granted(
            &source,
            &super::super::OpenOptions::default(),
            &mut |required| {
                opening_peak = opening_peak.max(required);
                Ok(())
            },
        )
        .unwrap();
        let budget = opening_peak.max(observation.held_bytes()) + (128 << 10);
        let selected = &observation.catalogue().fields[0];
        let (lon, lat) = selected.phase_centre.as_angles();
        let fields = Msv4FieldSelection::open(&source, budget).unwrap();

        let directory = root.path().join("caltable");
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("FIELD");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![2, 1]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let record = |name: String| {
            RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String(name))),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[lon], [lat]]).into_dyn(),
                    )),
                ),
            ])
        };
        table.add_row(record(selected.name.clone())).unwrap();
        table.save(TableOptions::new(&path)).unwrap();
        assert_eq!(fields.select(&directory, "0").unwrap(), [0]);
        assert!(fields.bind_ids(&directory, &[]).is_ok());
        assert!(fields.bind_ids(&directory, &[0]).is_ok());
        assert!(matches!(
            fields.bind_ids(&directory, &[1]),
            Err(ObservationError::InvalidRequest { .. })
        ));
        assert!(matches!(
            fields.bind_ids(&directory, &[-1]),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let mismatched_dir = root.path().join("mismatched_dir");
        std::fs::create_dir(&mismatched_dir).unwrap();
        let mut mismatched_table = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("NAME", PrimitiveType::String),
                ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![2, 1]),
            ])
            .unwrap(),
        );
        mismatched_table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "NAME",
                    Value::Scalar(ScalarValue::String(selected.name.clone())),
                ),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[lon + 0.1], [lat]]).into_dyn(),
                    )),
                ),
            ]))
            .unwrap();
        mismatched_table
            .save(TableOptions::new(mismatched_dir.join("FIELD")))
            .unwrap();
        assert!(matches!(
            fields.bind_ids(&mismatched_dir, &[0]),
            Err(ObservationError::InvalidRequest { .. })
        ));

        let moving_dir = root.path().join("moving_dir");
        std::fs::create_dir(&moving_dir).unwrap();
        let mut moving_table = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("NAME", PrimitiveType::String),
                ColumnSchema::scalar("NUM_POLY", PrimitiveType::Int32),
                ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![2, 1]),
            ])
            .unwrap(),
        );
        moving_table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "NAME",
                    Value::Scalar(ScalarValue::String(selected.name.clone())),
                ),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[lon], [lat]]).into_dyn(),
                    )),
                ),
            ]))
            .unwrap();
        moving_table
            .save(TableOptions::new(moving_dir.join("FIELD")))
            .unwrap();
        assert!(matches!(
            fields.bind_ids(&moving_dir, &[0]),
            Err(ObservationError::Unsupported { .. })
        ));

        let ephem_fields = Msv4FieldSelection {
            fields: vec![ObservationField {
                name: selected.name.clone(),
                phase_centre: selected.phase_centre.clone(),
                tracks_ephemeris: true,
            }],
            kept: fields.kept,
            budget: fields.budget,
        };
        assert!(matches!(
            ephem_fields.bind_ids(&directory, &[0]),
            Err(ObservationError::Unsupported { .. })
        ));

        let unselected = budget / binding_scratch_bytes(1, "0").unwrap() + 1;
        for _ in 0..unselected {
            table.add_row(record("unselected".to_owned())).unwrap();
        }
        table.save(TableOptions::new(&path)).unwrap();
        assert!(matches!(
            fields.select(&directory, "0"),
            Err(ObservationError::OverBudget {
                what: "MSv4 calibration FIELD binding",
                required,
                budget: admitted,
            }) if required > admitted && admitted == budget
        ));
        assert!(matches!(
            fields.bind_ids(&directory, &[0]),
            Err(ObservationError::OverBudget {
                what: "MSv4 calibration FIELD binding",
                required,
                budget: admitted,
            }) if required > admitted && admitted == budget
        ));
    }

    #[test]
    fn names_agree_rejects_signed_and_non_digit_suffixes() {
        assert!(names_agree("3C286", "3C286"));
        assert!(names_agree("3C286_0", "3C286"));
        assert!(names_agree("3C286_12", "3C286"));
        assert!(!names_agree("3C286_+0", "3C286"));
        assert!(!names_agree("3C286_-1", "3C286"));
        assert!(!names_agree("3C286_", "3C286"));
        assert!(!names_agree("3C286_abc", "3C286"));
    }

    #[test]
    fn admit_checked_and_scratch_bytes_reject_overflow_at_usize_max() {
        assert!(binding_scratch_bytes(usize::MAX, "0").is_none());
        assert!(matches!(
            admit_checked(usize::MAX, None, "test"),
            Err(ObservationError::OverBudget {
                required: usize::MAX,
                budget: usize::MAX,
                ..
            })
        ));
        assert_eq!(admit_checked(10, Some(10), "test").unwrap(), 10);
    }

    #[test]
    fn fixed_direction_rejects_negative_num_poly_and_non_finite_angles() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("NUM_POLY", PrimitiveType::Int32),
            ColumnSchema::array_fixed("PHASE_DIR", PrimitiveType::Float64, vec![2, 1]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("neg".into()))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(-1))),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[0.1], [0.2]]).into_dyn(),
                    )),
                ),
            ]))
            .unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("nan".into()))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ndarray::arr2(&[[f64::NAN], [0.2]]).into_dyn(),
                    )),
                ),
            ]))
            .unwrap();
        let field = MsField::new(&table);
        assert!(matches!(
            fixed_direction(&table, &field, 0),
            Err(ObservationError::InvalidStore { .. })
        ));
        assert!(matches!(
            fixed_direction(&table, &field, 1),
            Err(ObservationError::InvalidStore { .. })
        ));
    }
}
