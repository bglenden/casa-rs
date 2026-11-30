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
        if self.0.end != next.0.start {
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
/// MAIN's integration identity columns cannot be read.
pub fn visit_msv2_integrations(
    ms: &MeasurementSet,
    mut visit: impl FnMut(Msv2Integration),
) -> Result<(), TableError> {
    let table = ms.main_table();
    let rows = table.row_count();
    let mut ranges = Vec::with_capacity(rows.min(ROWS_PER_BLOCK));
    let mut columns: [Vec<i32>; 5] = Default::default();
    let mut times = Vec::new();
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
        ranges.extend(first..rows.min(first + ROWS_PER_BLOCK));
        for column in &mut columns {
            column.clear();
        }
        times.clear();
        let [array, observation, scan, field, description] = &mut columns;
        table.required_scalar_columns_for_rows_into(
            &ranges,
            &mut [
                ("ARRAY_ID", array),
                ("OBSERVATION_ID", observation),
                ("SCAN_NUMBER", scan),
                ("FIELD_ID", field),
                ("DATA_DESC_ID", description),
            ]
            .map(|(name, values)| {
                RequiredScalarColumnDestination::new(
                    name,
                    RequiredScalarColumnValuesMut::Int32(values),
                )
            })
            .into_iter()
            .chain(std::iter::once(RequiredScalarColumnDestination::new(
                "TIME",
                RequiredScalarColumnValuesMut::Float64(&mut times),
            )))
            .collect::<Vec<_>>(),
        )?;
        for (offset, (&row, &time_s)) in ranges.iter().zip(&times).enumerate() {
            let identity = std::array::from_fn(|column| columns[column][offset]);
            if let Some((last, time, acquisitions)) = &mut pending
                && *last == identity
                && *time == time_s
            {
                acquisitions.end = row + 1;
                continue;
            }
            if let Some(previous) = pending.replace((identity, time_s, row..row + 1)) {
                emit(previous);
            }
        }
    }
    if let Some(last) = pending {
        emit(last);
    }
    Ok(())
}
