// SPDX-License-Identifier: LGPL-3.0-or-later
//! Laws of MSv2/MSv4 conversion and format-equivalence across the boundary.

#[cfg(unix)]
#[path = "convert.rs"]
mod convert;
#[cfg(unix)]
#[path = "creation.rs"]
mod creation;
#[cfg(unix)]
#[path = "ephemeris.rs"]
mod ephemeris;
#[cfg(unix)]
#[path = "fields.rs"]
mod fields;
#[cfg(unix)]
#[path = "geometry_inputs.rs"]
mod geometry_inputs;
#[cfg(unix)]
#[path = "namespace.rs"]
mod namespace;
#[cfg(unix)]
#[path = "receptors.rs"]
mod receptors;
#[cfg(unix)]
#[path = "review_regressions.rs"]
mod review_regressions;

#[path = "../../../../casacore/casa-ms/tests/common/observation.rs"]
mod trial;

use std::path::Path;
use trial::{by_scan, fixture, open_both, per_times, request, samples, three_scans};

/// Two days of a body near RA 10°, Dec −20°, 1 AU away and receding:
/// MJD, RA and DEC (degrees), Rho (AU) and RadVel (AU a day).
pub(crate) const COMET: [casa_test_support::ephemeris_table::EphemerisRow; 3] = [
    [58_999.0, 10.0, -20.0, 1.0, 0.001],
    [59_000.0, 10.1, -20.05, 1.001, 0.002],
    [59_001.0, 10.2, -20.1, 1.002, 0.003],
];

/// Make field `row` of the MSv2 at `path` follow ephemeris `ids[row]`
/// (−1 for none), each id's table holding [`COMET`].
pub(crate) fn follow_ephemerides(path: &Path, ids: &[i32]) {
    let mut ms = casa_ms::MeasurementSet::open(path).expect("ms");
    let reference_time = ms
        .main_table()
        .cell_accessor(0, "TIME")
        .unwrap()
        .scalar()
        .unwrap()
        .clone();
    let field = ms.subtable_mut(casa_ms::SubtableId::Field).expect("FIELD");
    field
        .add_column(
            casa_tables::ColumnSchema::scalar("EPHEMERIS_ID", casa_core::PrimitiveType::Int32),
            Some(casa_core::Value::Scalar(casa_core::ScalarValue::Int32(-1))),
        )
        .expect("EPHEMERIS_ID");
    for (row, id) in ids.iter().enumerate() {
        if *id >= 0 {
            field
                .fill_column_range(
                    "TIME",
                    casa_tables::RowRange::new(row, row + 1),
                    casa_core::Value::Scalar(reference_time.clone()),
                )
                .unwrap();
        }
        field
            .fill_column_range(
                "EPHEMERIS_ID",
                casa_tables::RowRange::new(row, row + 1),
                casa_core::Value::Scalar(casa_core::ScalarValue::Int32(*id)),
            )
            .expect("an ephemeris id");
    }
    ms.save().expect("save");
    drop(ms);
    let mut written = std::collections::BTreeSet::new();
    for id in ids.iter().copied().filter(|id| *id >= 0) {
        if written.insert(id) {
            casa_test_support::ephemeris_table::write_field_ephemeris(
                path,
                id,
                &format!("COMET{id}"),
                &COMET,
            );
        }
    }
}
