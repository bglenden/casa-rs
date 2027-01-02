// SPDX-License-Identifier: LGPL-3.0-or-later
//! Contiguous integration runs in native acquisition order.

use std::ops::Range;

use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, TableError};

use crate::MeasurementSet;

/// The largest packed block used while projecting integration identities.
pub const INTEGRATION_SCAN_BYTES: usize = 256 << 10;
const ROWS_PER_BLOCK: usize = 1024;

/// Contiguous acquisitions in one held MSv2 generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Msv2Acquisitions(pub(super) Range<usize>);

impl Msv2Acquisitions {
    /// Number of acquisitions in this span.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.0.len()
    }

    /// Join the immediately following span without filling a gap.
    pub fn join(&mut self, next: &Self) -> bool {
        if self.0.end != next.0.start || next.0.end < next.0.start {
            return false;
        }
        self.0.end = next.0.end;
        true
    }

    /// Native ordinals for the remaining legacy query and append APIs.
    #[doc(hidden)]
    pub fn legacy_rows(&self) -> Range<usize> {
        self.0.clone()
    }
}

/// An integration in native acquisition order, with all its rows contiguous.
#[derive(Clone, Debug, PartialEq)]
pub struct Msv2Integration {
    /// Acquisitions in this integration.
    pub acquisitions: Msv2Acquisitions,
    /// The array setup used in the integration.
    pub array: i32,
    /// The observation that contains the integration.
    pub observation: i32,
    /// The persisted scan number.
    pub scan: i32,
    /// Index in the opened field catalogue.
    field: i32,
    /// Index in the opened channel/correlation setup catalogue.
    description: i32,
    /// Integration time in seconds in MAIN's stored epoch reference.
    pub time_s: f64,
}

impl Msv2Integration {
    /// The field slot in an opened catalogue of `count` fields.
    ///
    /// # Errors
    /// The acquisition refers to a missing field.
    pub fn field_slot(&self, count: usize) -> Result<usize, String> {
        self.slot(self.field, count, "FIELD_ID")
    }

    /// The channel/correlation setup slot in an opened catalogue.
    ///
    /// # Errors
    /// The acquisition refers to a missing setup.
    pub fn description_slot(&self, count: usize) -> Result<usize, String> {
        self.slot(self.description, count, "DATA_DESC_ID")
    }

    fn slot(&self, value: i32, count: usize, column: &str) -> Result<usize, String> {
        usize::try_from(value)
            .ok()
            .filter(|&index| index < count)
            .ok_or_else(|| {
                format!(
                    "MAIN row {} has {column} {value}, which does not exist",
                    self.acquisitions.0.start
                )
            })
    }
}

/// Visit persisted integration runs without building a time/baseline grid.
/// The caller holds the already-open MAIN and budgets
/// [`INTEGRATION_SCAN_BYTES`] for a batch. Runs spanning a block boundary
/// arrive once, in physical acquisition order.
///
/// # Errors
/// MAIN's integration identity columns cannot be read or contain non-finite times.
pub fn visit_msv2_integrations(
    ms: &MeasurementSet,
    mut visit: impl FnMut(Msv2Integration),
) -> Result<(), TableError> {
    let table = ms.main_table();
    let rows = table.row_count();
    let block_cap = rows.min(ROWS_PER_BLOCK);
    let mut ranges = Vec::with_capacity(block_cap);
    let mut columns: [Vec<i32>; 5] = std::array::from_fn(|_| Vec::with_capacity(block_cap));
    let mut times = Vec::with_capacity(block_cap);
    let mut pending: Option<([i32; 5], f64, Range<usize>)> = None;
    let mut emit = |(identity, time_s, acquisitions): ([i32; 5], _, _)| {
        let [array, observation, scan, field, description] = identity;
        visit(Msv2Integration {
            acquisitions: Msv2Acquisitions(acquisitions),
            array,
            observation,
            scan,
            field,
            description,
            time_s,
        });
    };
    for first in (0..rows).step_by(ROWS_PER_BLOCK) {
        ranges.clear();
        ranges.extend(first..rows.min(first.saturating_add(ROWS_PER_BLOCK)));
        for column in &mut columns {
            column.clear();
        }
        times.clear();
        let [array, observation, scan, field, description] = &mut columns;
        let mut destinations = [
            RequiredScalarColumnDestination::new(
                "ARRAY_ID",
                RequiredScalarColumnValuesMut::Int32(array),
            ),
            RequiredScalarColumnDestination::new(
                "OBSERVATION_ID",
                RequiredScalarColumnValuesMut::Int32(observation),
            ),
            RequiredScalarColumnDestination::new(
                "SCAN_NUMBER",
                RequiredScalarColumnValuesMut::Int32(scan),
            ),
            RequiredScalarColumnDestination::new(
                "FIELD_ID",
                RequiredScalarColumnValuesMut::Int32(field),
            ),
            RequiredScalarColumnDestination::new(
                "DATA_DESC_ID",
                RequiredScalarColumnValuesMut::Int32(description),
            ),
            RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(&mut times),
            ),
        ];
        table.required_scalar_columns_for_rows_into(&ranges, &mut destinations)?;
        let expected = ranges.len();
        for (name, len) in [
            ("ARRAY_ID", columns[0].len()),
            ("OBSERVATION_ID", columns[1].len()),
            ("SCAN_NUMBER", columns[2].len()),
            ("FIELD_ID", columns[3].len()),
            ("DATA_DESC_ID", columns[4].len()),
            ("TIME", times.len()),
        ] {
            if len != expected {
                return Err(TableError::Storage(format!(
                    "MAIN {name} returned {len} values for {expected} requested rows"
                )));
            }
        }
        for (offset, (&row, &time_s)) in ranges.iter().zip(&times).enumerate() {
            if !time_s.is_finite() {
                return Err(TableError::Storage(format!(
                    "MAIN row {row} has non-finite TIME {time_s}"
                )));
            }
            let next_row = row
                .checked_add(1)
                .ok_or_else(|| TableError::Storage("MAIN row index overflow".to_string()))?;
            let identity = std::array::from_fn(|column| columns[column][offset]);
            if let Some((last, time, acquisitions)) = &mut pending
                && *last == identity
                && time.to_bits() == time_s.to_bits()
            {
                acquisitions.end = next_row;
                continue;
            }
            if let Some(previous) = pending.replace((identity, time_s, row..next_row)) {
                emit(previous);
            }
        }
    }
    if let Some(last) = pending {
        emit(last);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use casa_core::{ScalarValue, Value};
    use casa_simulation::synthetic::{Antenna, Field, ObservationRequest, generate_unflagged};

    use super::*;

    fn fixture(root: &std::path::Path) -> std::path::PathBuf {
        let mut request = ObservationRequest::vla_ppdisk(
            root.join("unused.fits"),
            root.join("integrations.ms"),
            vec![
                Antenna::vla("VLA01", "N01", [-1_601_185.4, -5_041_977.5, 3_554_875.9]),
                Antenna::vla("VLA02", "N02", [-1_601_085.4, -5_041_977.5, 3_554_875.9]),
                Antenna::vla("VLA03", "N03", [-1_601_185.4, -5_041_877.5, 3_554_875.9]),
            ],
        );
        request.predict_model = false;
        request.duration_seconds = 20.0;
        request.integration_seconds = 10.0;
        request.fields = vec![Field {
            name: "target".to_string(),
            phase_center_rad: [0.5, -0.25],
        }];
        generate_unflagged(&request).expect("simulate");
        request.output_ms
    }

    #[test]
    fn visit_msv2_integrations_rejects_non_finite_time_and_preserves_signed_zero() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut ms = MeasurementSet::open(&path).expect("open");
            ms.main_table_mut()
                .cell_accessor_mut(0, "TIME")
                .expect("cell")
                .set(Value::Scalar(ScalarValue::Float64(bad)))
                .expect("set bad time");
            let err = visit_msv2_integrations(&ms, |_| {}).expect_err("reject non-finite TIME");
            assert!(err.to_string().contains("non-finite TIME"), "{err}");
        }

        let mut ms = MeasurementSet::open(&path).expect("open");
        ms.main_table_mut()
            .cell_accessor_mut(0, "TIME")
            .expect("cell")
            .set(Value::Scalar(ScalarValue::Float64(-0.0)))
            .expect("set -0.0");
        ms.main_table_mut()
            .cell_accessor_mut(1, "TIME")
            .expect("cell")
            .set(Value::Scalar(ScalarValue::Float64(0.0)))
            .expect("set +0.0");
        let mut seen = Vec::new();
        visit_msv2_integrations(&ms, |integration| seen.push(integration)).expect("visit");
        assert!(seen.len() >= 2);
        assert_eq!(seen[0].acquisitions, Msv2Acquisitions(0..1));
        assert_eq!(seen[0].time_s.to_bits(), (-0.0_f64).to_bits());
        assert_eq!(seen[1].acquisitions, Msv2Acquisitions(1..2));
        assert_eq!(seen[1].time_s.to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn acquisitions_join_refuses_gap_and_inverted_span() {
        let mut span = Msv2Acquisitions(2..5);
        assert!(!span.join(&Msv2Acquisitions(6..8)));
        #[allow(clippy::reversed_empty_ranges)]
        let inverted = Msv2Acquisitions(5..3);
        assert!(!span.join(&inverted));
        assert_eq!(span, Msv2Acquisitions(2..5));
        assert!(span.join(&Msv2Acquisitions(5..9)));
        assert_eq!(span, Msv2Acquisitions(2..9));
    }
}
