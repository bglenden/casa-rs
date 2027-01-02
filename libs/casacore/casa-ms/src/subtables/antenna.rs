// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed wrapper for the ANTENNA subtable.
//!
//! Provides read access to antenna positions, names, stations, and dish
//! diameters. The mutable variant additionally supports writing.
//!
//! Cf. C++ `MSAntennaColumns` / `MSAntenna`.

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::Table;
use ndarray::{IxDyn, arr1};

use crate::error::{MsError, MsResult};
use crate::schema::SubtableId;
use crate::subtables::{
    SubTable, get_array, get_bool, get_f64, get_string, optional_array, optional_i32, set_array,
    set_scalar,
};

/// Return CASA's observatory-relative longitude, latitude and radius offsets
/// in metres from two ITRF positions.
pub fn antenna_observatory_offsets(antenna: [f64; 3], observatory: [f64; 3]) -> [f64; 3] {
    let spherical = |[x, y, z]: [f64; 3]| {
        let radius = (x * x + y * y + z * z).sqrt();
        let latitude = if radius == 0.0 {
            0.0
        } else {
            (z / radius).clamp(-1.0, 1.0).asin()
        };
        (y.atan2(x), latitude, radius)
    };
    let (longitude, latitude, radius) = spherical(antenna);
    let (obs_longitude, obs_latitude, obs_radius) = spherical(observatory);
    [
        (longitude - obs_longitude) * obs_radius * obs_latitude.cos(),
        (latitude - obs_latitude) * obs_radius,
        radius - obs_radius,
    ]
}

/// Read-only typed wrapper for the ANTENNA subtable.
///
/// Cf. C++ `MSAntennaColumns`.
pub struct MsAntenna<'a> {
    table: &'a Table,
}

impl<'a> MsAntenna<'a> {
    /// Wrap an existing table as an ANTENNA subtable.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Number of antenna rows.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Antenna name (e.g. `"VLA22"`, `"CA03"`).
    pub fn name(&self, row: usize) -> MsResult<String> {
        get_string(self.table, row, "NAME")
    }

    /// Station (antenna pad) name.
    pub fn station(&self, row: usize) -> MsResult<String> {
        get_string(self.table, row, "STATION")
    }

    /// Antenna type (e.g. `"GROUND-BASED"`).
    pub fn antenna_type(&self, row: usize) -> MsResult<String> {
        get_string(self.table, row, "TYPE")
    }

    /// Mount type (e.g. `"ALT-AZ"`, `"EQUATORIAL"`).
    pub fn mount(&self, row: usize) -> MsResult<String> {
        get_string(self.table, row, "MOUNT")
    }

    /// Antenna position as `[x, y, z]` in meters (ITRF).
    pub fn position(&self, row: usize) -> MsResult<[f64; 3]> {
        extract_f64_3(get_array(self.table, row, "POSITION")?, "POSITION")
    }

    /// Axes offset of mount to feed reference point, `[x, y, z]` in meters.
    pub fn offset(&self, row: usize) -> MsResult<[f64; 3]> {
        extract_f64_3(get_array(self.table, row, "OFFSET")?, "OFFSET")
    }

    /// Physical diameter of the dish in meters.
    pub fn dish_diameter(&self, row: usize) -> MsResult<f64> {
        get_f64(self.table, row, "DISH_DIAMETER")
    }

    /// Row flag.
    pub fn flag_row(&self, row: usize) -> MsResult<bool> {
        get_bool(self.table, row, "FLAG_ROW")
    }

    /// Mean Keplerian orbit elements (optional, 6 elements).
    pub fn mean_orbit(&self, row: usize) -> MsResult<Option<&ArrayValue>> {
        optional_array(self.table, row, "MEAN_ORBIT")
    }

    /// Orbit ID (optional).
    pub fn orbit_id(&self, row: usize) -> MsResult<Option<i32>> {
        optional_i32(self.table, row, "ORBIT_ID")
    }

    /// Phased array ID (optional).
    pub fn phased_array_id(&self, row: usize) -> MsResult<Option<i32>> {
        optional_i32(self.table, row, "PHASED_ARRAY_ID")
    }
}

impl SubTable for MsAntenna<'_> {
    fn id() -> SubtableId {
        SubtableId::Antenna
    }
    fn table(&self) -> &Table {
        self.table
    }
}

/// Mutable typed wrapper for the ANTENNA subtable.
///
/// Cf. C++ `MSAntennaColumns` (write methods).
pub struct MsAntennaMut<'a> {
    table: &'a mut Table,
}

impl<'a> MsAntennaMut<'a> {
    /// Wrap an existing mutable table as an ANTENNA subtable.
    pub fn new(table: &'a mut Table) -> Self {
        Self { table }
    }

    /// Get an immutable view.
    pub fn as_ref(&self) -> MsAntenna<'_> {
        MsAntenna { table: self.table }
    }

    /// Number of antenna rows.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Set the antenna name.
    pub fn put_name(&mut self, row: usize, name: &str) -> MsResult<()> {
        set_scalar(
            self.table,
            row,
            "NAME",
            ScalarValue::String(name.to_string()),
        )
    }

    /// Set the station name.
    pub fn put_station(&mut self, row: usize, station: &str) -> MsResult<()> {
        set_scalar(
            self.table,
            row,
            "STATION",
            ScalarValue::String(station.to_string()),
        )
    }

    /// Set the antenna type.
    pub fn put_type(&mut self, row: usize, antenna_type: &str) -> MsResult<()> {
        set_scalar(
            self.table,
            row,
            "TYPE",
            ScalarValue::String(antenna_type.to_string()),
        )
    }

    /// Set the mount type.
    pub fn put_mount(&mut self, row: usize, mount: &str) -> MsResult<()> {
        set_scalar(
            self.table,
            row,
            "MOUNT",
            ScalarValue::String(mount.to_string()),
        )
    }

    /// Set the antenna position `[x, y, z]` in meters.
    pub fn put_position(&mut self, row: usize, pos: [f64; 3]) -> MsResult<()> {
        set_array(
            self.table,
            row,
            "POSITION",
            ArrayValue::Float64(arr1(&pos).into_dyn()),
        )
    }

    /// Set the axes offset `[x, y, z]` in meters.
    pub fn put_offset(&mut self, row: usize, offset: [f64; 3]) -> MsResult<()> {
        set_array(
            self.table,
            row,
            "OFFSET",
            ArrayValue::Float64(arr1(&offset).into_dyn()),
        )
    }

    /// Set the dish diameter in meters.
    pub fn put_dish_diameter(&mut self, row: usize, diameter: f64) -> MsResult<()> {
        set_scalar(
            self.table,
            row,
            "DISH_DIAMETER",
            ScalarValue::Float64(diameter),
        )
    }

    /// Set the row flag.
    pub fn put_flag_row(&mut self, row: usize, flag: bool) -> MsResult<()> {
        set_scalar(self.table, row, "FLAG_ROW", ScalarValue::Bool(flag))
    }

    /// Add a new antenna row with all required fields.
    #[allow(clippy::too_many_arguments)]
    pub fn add_antenna(
        &mut self,
        name: &str,
        station: &str,
        antenna_type: &str,
        mount: &str,
        position: [f64; 3],
        offset: [f64; 3],
        dish_diameter: f64,
    ) -> MsResult<usize> {
        use casa_core::{RecordField, RecordValue};

        let pos_arr = ArrayValue::Float64(arr1(&position).into_dyn());
        let off_arr = ArrayValue::Float64(arr1(&offset).into_dyn());

        let row = RecordValue::new(vec![
            RecordField::new(
                "DISH_DIAMETER",
                Value::Scalar(ScalarValue::Float64(dish_diameter)),
            ),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new(
                "MOUNT",
                Value::Scalar(ScalarValue::String(mount.to_string())),
            ),
            RecordField::new("NAME", Value::Scalar(ScalarValue::String(name.to_string()))),
            RecordField::new("OFFSET", Value::Array(off_arr)),
            RecordField::new("POSITION", Value::Array(pos_arr)),
            RecordField::new(
                "STATION",
                Value::Scalar(ScalarValue::String(station.to_string())),
            ),
            RecordField::new(
                "TYPE",
                Value::Scalar(ScalarValue::String(antenna_type.to_string())),
            ),
        ]);

        let idx = self.table.row_count();
        self.table.add_row(row)?;
        Ok(idx)
    }
}

impl SubTable for MsAntennaMut<'_> {
    fn id() -> SubtableId {
        SubtableId::Antenna
    }
    fn table(&self) -> &Table {
        self.table
    }
}

// ---- helpers ----

fn extract_f64_3(arr: &ArrayValue, column: &str) -> MsResult<[f64; 3]> {
    match arr {
        ArrayValue::Float64(a) => {
            if a.shape() != [3] {
                return Err(MsError::ColumnTypeMismatch {
                    column: column.to_string(),
                    table: "ANTENNA".to_string(),
                    expected: "Float64 array with shape [3]".to_string(),
                    found: format!("Float64 array with shape {:?}", a.shape()),
                });
            }
            Ok([a[IxDyn(&[0])], a[IxDyn(&[1])], a[IxDyn(&[2])]])
        }
        other => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: "ANTENNA".to_string(),
            expected: "Float64 array".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;

    fn make_antenna_table() -> Table {
        let schema = build_table_schema(schema::antenna::REQUIRED_COLUMNS).expect("valid schema");
        Table::with_schema(schema)
    }

    #[test]
    fn add_and_read_antenna() {
        let mut table = make_antenna_table();
        let mut ant = MsAntennaMut::new(&mut table);

        let idx = ant
            .add_antenna(
                "VLA01",
                "N01",
                "GROUND-BASED",
                "ALT-AZ",
                [100.0, 200.0, 300.0],
                [0.0, 0.0, 0.0],
                25.0,
            )
            .expect("add_antenna");
        assert_eq!(idx, 0);

        let r = ant.as_ref();
        assert_eq!(r.row_count(), 1);
        assert_eq!(r.name(0).unwrap(), "VLA01");
        assert_eq!(r.station(0).unwrap(), "N01");
        assert_eq!(r.antenna_type(0).unwrap(), "GROUND-BASED");
        assert_eq!(r.mount(0).unwrap(), "ALT-AZ");
        assert_eq!(r.position(0).unwrap(), [100.0, 200.0, 300.0]);
        assert_eq!(r.offset(0).unwrap(), [0.0, 0.0, 0.0]);
        assert_eq!(r.dish_diameter(0).unwrap(), 25.0);
        assert!(!r.flag_row(0).unwrap());
    }

    #[test]
    fn optional_columns_return_none() {
        let mut table = make_antenna_table();
        let mut ant = MsAntennaMut::new(&mut table);
        ant.add_antenna("A", "S", "T", "M", [0.0; 3], [0.0; 3], 10.0)
            .unwrap();
        let r = ant.as_ref();
        assert_eq!(r.orbit_id(0).unwrap(), None);
        assert_eq!(r.phased_array_id(0).unwrap(), None);
        assert!(r.mean_orbit(0).unwrap().is_none());
    }

    #[test]
    fn put_updates_values() {
        let mut table = make_antenna_table();
        let mut ant = MsAntennaMut::new(&mut table);
        ant.add_antenna("OLD", "S", "T", "M", [0.0; 3], [0.0; 3], 10.0)
            .unwrap();
        ant.put_name(0, "NEW").unwrap();
        ant.put_dish_diameter(0, 42.0).unwrap();
        assert_eq!(ant.as_ref().name(0).unwrap(), "NEW");
        assert_eq!(ant.as_ref().dish_diameter(0).unwrap(), 42.0);
    }

    #[test]
    fn position_and_offset_validate_shape_and_accept_strided_1d() {
        use casa_core::{PrimitiveType, RecordField, RecordValue};
        use casa_tables::{ColumnSchema, TableSchema};
        use ndarray::{ArrayD, s};

        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("POSITION", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("OFFSET", PrimitiveType::Float64, None),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let bad_2d =
            ArrayValue::Float64(ArrayD::from_shape_vec(vec![1, 3], vec![1.0, 2.0, 3.0]).unwrap());
        let bad_col =
            ArrayValue::Float64(ArrayD::from_shape_vec(vec![3, 1], vec![4.0, 5.0, 6.0]).unwrap());
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("OFFSET", Value::Array(bad_col)),
                RecordField::new("POSITION", Value::Array(bad_2d)),
            ]))
            .unwrap();

        let ant = MsAntenna::new(&table);
        assert!(matches!(
            ant.position(0),
            Err(MsError::ColumnTypeMismatch { ref column, .. }) if column == "POSITION"
        ));
        assert!(matches!(
            ant.offset(0),
            Err(MsError::ColumnTypeMismatch { ref column, .. }) if column == "OFFSET"
        ));

        let non_contig = ArrayD::from_shape_vec(vec![6], vec![10.0, 99.0, 20.0, 88.0, 30.0, 77.0])
            .unwrap()
            .slice_move(s![..;2])
            .into_dyn();
        assert!(non_contig.as_slice().is_none());
        set_array(&mut table, 0, "POSITION", ArrayValue::Float64(non_contig)).unwrap();
        assert_eq!(
            MsAntenna::new(&table).position(0).unwrap(),
            [10.0, 20.0, 30.0]
        );
    }

    #[test]
    fn optional_columns_reject_oob_rows_and_observatory_offsets_clamp_poles() {
        let mut table = make_antenna_table();
        let mut ant = MsAntennaMut::new(&mut table);
        ant.add_antenna("A", "S", "T", "M", [0.0; 3], [0.0; 3], 10.0)
            .unwrap();
        let r = ant.as_ref();
        assert!(matches!(
            r.orbit_id(1),
            Err(MsError::InvalidIndex {
                index: 1,
                max: 1,
                ..
            })
        ));
        assert!(matches!(
            r.phased_array_id(1),
            Err(MsError::InvalidIndex {
                index: 1,
                max: 1,
                ..
            })
        ));
        assert!(matches!(
            r.mean_orbit(1),
            Err(MsError::InvalidIndex {
                index: 1,
                max: 1,
                ..
            })
        ));

        let pole = [0.0, 0.0, 6_356_752.314_2];
        let offsets = antenna_observatory_offsets(pole, pole);
        assert!(offsets.iter().all(|v| v.is_finite()));
        assert_eq!(offsets, [0.0, 0.0, 0.0]);
    }
}
