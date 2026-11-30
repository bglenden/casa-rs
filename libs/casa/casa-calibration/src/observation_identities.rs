// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared MSv4-to-caltable physical entity identity validation.

use std::collections::BTreeSet;
use std::path::Path;

use casa_core::{ScalarValue, Value};
use casa_ms::observation_io::{NamespaceRows, ObservationError};
use casa_ms::{MeasurementSet, SubtableId};
use casa_tables::{Table, TableOptions};

use crate::rerefant::{names_agree, same_antenna};

/// Failure validating that caltable subtable rows describe the same physical
/// MSv4 entities at matching ordinals.
#[derive(Debug)]
pub(crate) enum CalIdentityError {
    Observation(ObservationError),
    Mismatch { axis: &'static str, reason: String },
}

impl From<ObservationError> for CalIdentityError {
    fn from(error: ObservationError) -> Self {
        Self::Observation(error)
    }
}

impl CalIdentityError {
    pub(crate) fn into_invalid_request(self) -> ObservationError {
        match self {
            Self::Observation(error) => error,
            Self::Mismatch { axis, reason } => ObservationError::InvalidRequest {
                reason: format!("incompatible MSv4 calibration {axis} identity: {reason}"),
            },
        }
    }
}

/// Open a calibration subtable following any keyword `TableRef` or path string.
pub(crate) fn open_caltable_subtable(
    table: &Table,
    owner: &Path,
    name: &str,
) -> Result<Table, ObservationError> {
    let reference = match table.keywords().get(name) {
        Some(Value::TableRef(value) | Value::Scalar(ScalarValue::String(value))) => Some(value),
        _ => None,
    };
    let path = reference
        .map(|link| casa_tables::add_directory(link, owner))
        .unwrap_or_else(|| owner.join(name));
    Table::open(TableOptions::new(path)).map_err(|error| ObservationError::Storage(Box::new(error)))
}

fn obs_subtable<'a>(
    ms: &'a MeasurementSet,
    id: SubtableId,
    axis: &'static str,
) -> Result<&'a Table, CalIdentityError> {
    ms.subtable(id).ok_or_else(|| CalIdentityError::Mismatch {
        axis,
        reason: format!("the observation has no {id:?} subtable"),
    })
}

/// Verify that every referenced `FIELD`, `ANTENNA`, and `SPECTRAL_WINDOW` index
/// exists in both the observation subtable and calibration subtable and names
/// the same physical fixed-field, antenna, or spectral-window entity.
#[expect(
    clippy::too_many_arguments,
    reason = "identity checks inspect three axes with an optional pre-opened FIELD table"
)]
pub(crate) fn validate_msv4_subtable_identities(
    ms: &MeasurementSet,
    table: &Table,
    owner: &Path,
    field_table: Option<&Table>,
    fields: &BTreeSet<usize>,
    antennas: &BTreeSet<usize>,
    windows: &BTreeSet<usize>,
    allow_middle_channel: bool,
) -> Result<(), CalIdentityError> {
    if !fields.is_empty() {
        let obs_field = obs_subtable(ms, SubtableId::Field, "field")?;
        let owned_field = if field_table.is_none() {
            Some(open_caltable_subtable(table, owner, "FIELD")?)
        } else {
            None
        };
        let cal_field = field_table.unwrap_or_else(|| owned_field.as_ref().expect("opened field"));
        for &field in fields {
            if field >= obs_field.row_count() || field >= cal_field.row_count() {
                return Err(CalIdentityError::Mismatch {
                    axis: "field",
                    reason: format!("field {field} referenced by caltable is absent in one input"),
                });
            }
            if !NamespaceRows::same_fixed_field(obs_field, cal_field, field)? {
                return Err(CalIdentityError::Mismatch {
                    axis: "field",
                    reason: format!(
                        "field {field} does not describe the calibration field in that row"
                    ),
                });
            }
        }
    }

    if !antennas.is_empty() {
        let obs_antenna = obs_subtable(ms, SubtableId::Antenna, "antenna")?;
        let cal_antenna = open_caltable_subtable(table, owner, "ANTENNA")?;
        for &antenna in antennas {
            if antenna >= obs_antenna.row_count() || antenna >= cal_antenna.row_count() {
                return Err(CalIdentityError::Mismatch {
                    axis: "antenna",
                    reason: format!(
                        "antenna {antenna} referenced by caltable is absent in one input"
                    ),
                });
            }
            let expected = NamespaceRows::antenna_at(obs_antenna, antenna)?;
            let actual = NamespaceRows::antenna_at(&cal_antenna, antenna)?;
            if !same_antenna(&expected, &actual, 0.0) || !names_agree(&expected, &actual) {
                return Err(CalIdentityError::Mismatch {
                    axis: "antenna",
                    reason: format!(
                        "antenna {antenna} ({}) does not describe calibration antenna {}",
                        expected.name, actual.name
                    ),
                });
            }
        }
    }

    if !windows.is_empty() {
        let obs_spw = obs_subtable(ms, SubtableId::SpectralWindow, "spectral-window")?;
        let cal_spw = open_caltable_subtable(table, owner, "SPECTRAL_WINDOW")?;
        let obs_reader = NamespaceRows::spectral_window_reader(obs_spw)?;
        let cal_reader = NamespaceRows::spectral_window_reader(&cal_spw)?;
        for &spw in windows {
            if spw >= obs_spw.row_count() || spw >= cal_spw.row_count() {
                return Err(CalIdentityError::Mismatch {
                    axis: "spectral-window",
                    reason: format!(
                        "spectral window {spw} required for estimation is absent in one input"
                    ),
                });
            }
            let expected = obs_reader(spw)?;
            let actual = cal_reader(spw)?;
            if !expected.matches_persisted_name(&actual, spw)
                || (!expected.describes_solution_axis(&actual)
                    && !(allow_middle_channel && expected.describes_middle_channel_axis(&actual)))
            {
                return Err(CalIdentityError::Mismatch {
                    axis: "spectral-window",
                    reason: format!(
                        "spectral window {spw} ({}) does not describe calibration window {}",
                        expected.name, actual.name
                    ),
                });
            }
        }
    }

    Ok(())
}
