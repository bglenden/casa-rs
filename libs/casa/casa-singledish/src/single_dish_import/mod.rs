// SPDX-License-Identifier: LGPL-3.0-or-later
//! Conversion of single-dish instrument formats into MeasurementSet v2.

mod asap;
mod metadata;
mod nro;
mod polarization;
mod writer;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use casa_core::Value;
use casa_tables::{Table, TableOptions};

pub use asap::read_asap;
pub use nro::read_nro;
use polarization::Basis;

use casa_ms::{MeasurementSet, MsError, MsResult};

/// A decoded single-dish scan and the casacore tables it depends on.
pub struct ImportedScanTable {
    /// Spectra and metadata in MeasurementSet v2 form.
    pub measurement_set: MeasurementSet,
    /// The source files and linked tables to protect during publication.
    pub input_tables: Vec<PathBuf>,
    auxiliary_tables: Vec<(String, Table)>,
}

impl ImportedScanTable {
    /// Write the MeasurementSet and instrument-specific tables into a staging directory.
    ///
    /// # Errors
    /// Returns a storage error when any table cannot be written. The caller
    /// can discard the stage before publishing it.
    pub fn write_stage(&mut self, path: &Path) -> MsResult<()> {
        for (name, _) in &self.auxiliary_tables {
            if !is_safe_subtable_name(name) {
                return Err(MsError::InvalidInput(format!(
                    "Invalid auxiliary table name {name:?}"
                )));
            }
        }
        let previous_keywords = self.measurement_set.main_table().keywords().clone();
        for (name, _) in &self.auxiliary_tables {
            self.measurement_set
                .main_table_mut()
                .keywords_mut()
                .upsert(name, Value::TableRef(format!("././{name}")));
        }
        if let Err(error) = self.measurement_set.save_as_standard(path) {
            *self.measurement_set.main_table_mut().keywords_mut() = previous_keywords;
            return Err(error);
        }
        for (name, table) in &self.auxiliary_tables {
            if let Err(error) = table.save(TableOptions::new(path.join(name))) {
                let _ = std::fs::remove_dir_all(path);
                *self.measurement_set.main_table_mut().keywords_mut() = previous_keywords;
                return Err(error.into());
            }
        }
        Ok(())
    }
}

fn is_safe_subtable_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(_)), None)
    )
}

struct Antenna {
    name: String,
    station: String,
    position: [f64; 3],
    diameter: f64,
}

fn antenna_diameter(name: &str) -> f64 {
    let name = name.to_ascii_uppercase();
    let bare = name.trim_end_matches(|c: char| c.is_ascii_digit());
    if bare.len() != name.len() {
        if ["DV", "DA", "PM"]
            .iter()
            .any(|suffix| bare.ends_with(suffix))
        {
            return 12.0;
        }
        if bare.ends_with("CM") {
            return 7.0;
        }
    }
    [
        ("GBT", 104.9),
        ("MOPRA", 22.0),
        ("PKS", 64.0),
        ("PARKS", 64.0),
        ("TIDBINBILLA", 70.0),
        ("CEDUNA", 30.0),
        ("HOBART", 26.0),
        ("APEX", 12.0),
        ("ASTE", 10.0),
        ("NRO", 45.0),
    ]
    .into_iter()
    .find_map(|(marker, size)| name.contains(marker).then_some(size))
    .unwrap_or_default()
}

struct Window {
    channels: usize,
    frame: i32,
    reference_channel: f64,
    reference_frequency: f64,
    increment: f64,
}

struct ImportHeader {
    antenna: Vec<Antenna>,
    direction_frame: &'static str,
    telescope: String,
    observer: String,
    project: String,
    range: [f64; 2],
    data_unit: String,
    windows: BTreeMap<i32, Window>,
}

struct Field {
    id: i32,
    name: String,
    source_id: i32,
    time: f64,
    direction: Direction,
}

struct Source {
    id: i32,
    name: String,
    window: i32,
    time: f64,
    interval: f64,
    direction: [f64; 2],
    proper_motion: [f64; 2],
    rest_frequencies: Vec<f64>,
    transitions: Vec<String>,
    velocity: f64,
}

#[derive(Clone, Copy)]
struct Direction {
    position: [f64; 2],
    rate: [f64; 2],
}

#[derive(Clone, Copy, Debug)]
struct Weather([f32; 5]);

struct Integration {
    time: f64,
    interval: f64,
    scan: i32,
    antenna: i32,
    field: i32,
    feed: i32,
    window: i32,
    basis: Basis,
    state: (&'static str, i32),
    direction: Direction,
    weather: Option<Weather>,
}

struct Plane {
    index: usize,
    data: Vec<f32>,
    flag: Option<Vec<bool>>,
    flag_row: bool,
    system_temperature: Vec<f32>,
    calibration_temperature: Vec<f32>,
}

struct RawIntegration {
    row: Integration,
    plane: Plane,
}

type IntegrationKey = (i32, i32, i32, i32, Basis, &'static str);

#[derive(Default)]
struct TimeGroups {
    order: HashMap<IntegrationKey, usize>,
    current: BTreeMap<usize, (Integration, BTreeMap<usize, Plane>)>,
}

impl TimeGroups {
    fn push(&mut self, input: RawIntegration) -> MsResult<()> {
        let RawIntegration { row, plane } = input;
        let key = (
            row.antenna,
            row.field,
            row.feed,
            row.window,
            row.basis,
            row.state.0,
        );
        let next = self.order.len();
        let rank = *self.order.entry(key).or_insert(next);
        match self.current.entry(rank) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((row, BTreeMap::from([(plane.index, plane)])));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let (coordinates, planes) = entry.get_mut();
                if let std::collections::btree_map::Entry::Vacant(hand) = planes.entry(plane.index)
                {
                    hand.insert(plane);
                    *coordinates = row;
                } else {
                    return Err(MsError::InvalidInput(format!(
                        "Duplicate polarization plane {} at time {}, feed {}, window {}",
                        plane.index, row.time, row.feed, row.window,
                    )));
                }
            }
        }
        Ok(())
    }

    fn flush(
        &mut self,
        writer: &mut writer::Writer,
        mut channels_for: impl FnMut(i32) -> MsResult<usize>,
    ) -> MsResult<()> {
        for (row, planes) in std::mem::take(&mut self.current).into_values() {
            let channels = channels_for(row.window)?;
            writer.write(&row, planes, channels)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::PrimitiveType;
    use casa_ms::{MeasurementSetBuilder, OptionalMainColumn};
    use casa_tables::{ColumnSchema, TableSchema};

    #[test]
    fn write_stage_rejects_unsafe_aux_name_and_rolls_back_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let ms = MeasurementSet::create_memory(
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::FloatData),
        )
        .unwrap();
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("A", PrimitiveType::Int32)]).unwrap();
        let aux = Table::with_schema(schema);
        let mut imported = ImportedScanTable {
            measurement_set: ms,
            input_tables: Vec::new(),
            auxiliary_tables: vec![(String::from("../escape"), aux)],
        };
        let stage = dir.path().join("stage.ms");
        assert!(imported.write_stage(&stage).is_err());
        assert!(!stage.exists());
        assert!(
            imported
                .measurement_set
                .main_table()
                .keywords()
                .get("../escape")
                .is_none()
        );

        // A regular file as parent fails save_as_standard and restores keywords.
        let file_parent = dir.path().join("file_parent");
        std::fs::write(&file_parent, b"x").unwrap();
        let under_file = file_parent.join("stage.ms");
        imported.auxiliary_tables[0].0 = String::from("NRO_ARRAY");
        assert!(imported.write_stage(&under_file).is_err());
        assert!(
            imported
                .measurement_set
                .main_table()
                .keywords()
                .get("NRO_ARRAY")
                .is_none()
        );

        // Colliding auxiliary name 'table.dat' fails after save_as_standard, removes the
        // partial stage directory, and restores the in-memory main-table keywords.
        imported.auxiliary_tables[0].0 = String::from("table.dat");
        assert!(imported.write_stage(&stage).is_err());
        assert!(!stage.exists());
        assert!(
            imported
                .measurement_set
                .main_table()
                .keywords()
                .get("table.dat")
                .is_none()
        );
    }

    #[test]
    fn polarization_correlations_and_antenna_diameters() {
        assert_eq!(
            Basis::Linear.correlations(&[0, 1, 2, 3]).unwrap(),
            vec![(9, 0), (10, 2), (11, 3), (12, 1)]
        );
        assert_eq!(
            Basis::Circular.correlations(&[0, 1, 2, 3]).unwrap(),
            vec![(5, 0), (6, 2), (7, 3), (8, 1)]
        );
        assert_eq!(
            Basis::Stokes.correlations(&[0, 1, 2, 3]).unwrap(),
            vec![(1, 0), (2, 1), (3, 2), (4, 3)]
        );
        assert_eq!(
            Basis::LinearPolarization.correlations(&[0, 1]).unwrap(),
            vec![(29, 0), (32, 1)]
        );
        assert!(Basis::Linear.correlations(&[0, 1, 2]).is_err());
        assert!(Basis::Stokes.correlations(&[0, 1]).is_err());
        assert!(Basis::LinearPolarization.correlations(&[1]).is_err());
        assert!(Basis::parse("unknown").is_err());

        assert_eq!(antenna_diameter("DV01"), 12.0);
        assert_eq!(antenna_diameter("CM02"), 7.0);
        assert_eq!(antenna_diameter("NRO"), 45.0);
        assert_eq!(antenna_diameter("ASTE"), 10.0);
        assert_eq!(antenna_diameter("PARKS"), 64.0);
        assert_eq!(antenna_diameter("PARKES"), 0.0);
    }
}
