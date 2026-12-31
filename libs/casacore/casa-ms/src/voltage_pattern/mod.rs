// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read the default telescope record in a table saved by CASA VPManager.

use std::path::{Path, PathBuf};

use casa_core::{
    RecordValue, ScalarValue, Value,
    measures::direction_from_record,
    quanta::{Quantity, Unit},
};
use casa_numerics::PrimaryBeam;
use casa_tables::{Table, TableOptions, add_directory};

mod antresp;
mod curves;
mod manager;
pub use antresp::{
    AntennaFunctionType, AntennaResponseRow, create_antenna_responses, lookup_response_image,
    observatory_antenna_responses_path, read_antenna_responses,
};
pub use curves::{radial_curve_storage, radial_lookup};
pub use manager::{VpManager, VpRadialOptions};

/// Failure to read a saved voltage-pattern table or interpret its record.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct VoltagePatternError(String);

impl VoltagePatternError {
    fn read(error: impl ToString) -> Self {
        Self(error.to_string())
    }
}

/// The root of a CASA VPManager table and its telescope defaults subtable.
pub struct VoltagePatternTable {
    root: Table,
    defaults: PathBuf,
}

pub(crate) struct LoadedVpTable {
    pub(crate) definitions: Vec<RecordValue>,
    pub(crate) defaults: Vec<(String, i32)>,
}

impl VoltagePatternTable {
    /// Estimate peak bytes needed to open one VPManager table. The caller
    /// holds this reservation while its decoded records are in use.
    ///
    /// # Errors
    /// The table header or directory entries could not be read.
    pub fn reading_bytes(path: &Path) -> Result<u64, VoltagePatternError> {
        let rows = Table::rows_on_disk(path).map_err(VoltagePatternError::read)? as u64;
        let mut bytes = rows.saturating_mul(4096).saturating_add(64 << 10);
        for entry in std::fs::read_dir(path).map_err(VoltagePatternError::read)? {
            let metadata = entry
                .and_then(|entry| entry.metadata())
                .map_err(VoltagePatternError::read)?;
            if metadata.is_file() {
                bytes = bytes.saturating_add(metadata.len().saturating_mul(4));
            }
        }
        Ok(bytes)
    }

    /// Open the descriptions and locate the defaults table via its CASA
    /// keyword. This does not open the defaults table.
    ///
    /// # Errors
    /// The root table is unreadable or has no `VPLIST_DEFAULTS` table keyword.
    pub fn open(path: &Path) -> Result<Self, VoltagePatternError> {
        let root = Table::open(TableOptions::new(path)).map_err(VoltagePatternError::read)?;
        let Some(Value::TableRef(reference)) = root.keywords().get("VPLIST_DEFAULTS") else {
            return Err(VoltagePatternError::read(
                "missing VPLIST_DEFAULTS subtable",
            ));
        };
        let defaults = add_directory(reference, path);
        Ok(Self { root, defaults })
    }

    /// Estimate peak bytes needed to read the defaults subtable.
    ///
    /// # Errors
    /// The defaults subtable cannot be sized.
    pub fn defaults_reading_bytes(&self) -> Result<u64, VoltagePatternError> {
        Self::reading_bytes(&self.defaults)
    }

    /// Read all VP definitions after checking the saved default indices.
    ///
    /// # Errors
    /// A definition or default row is unreadable, or a default index is invalid.
    pub fn definitions(&self) -> Result<Vec<RecordValue>, VoltagePatternError> {
        self.load_definitions_and_defaults()
            .map(|loaded| loaded.definitions)
    }

    pub(crate) fn load_definitions_and_defaults(
        &self,
    ) -> Result<LoadedVpTable, VoltagePatternError> {
        let defaults =
            Table::open(TableOptions::new(&self.defaults)).map_err(VoltagePatternError::read)?;
        let mut default_rows = Vec::with_capacity(defaults.row_count());
        for row in 0..defaults.row_count() {
            let ScalarValue::String(name) = default_cell(&defaults, row, "tel_and_anttype")? else {
                return Err(VoltagePatternError::read(
                    "VPLIST_DEFAULTS.tel_and_anttype is not a string",
                ));
            };
            let index = default_index(&defaults, row)?;
            if index < -1 || usize::try_from(index).is_ok_and(|i| i >= self.root.row_count()) {
                return Err(VoltagePatternError::read(
                    "VPLIST_DEFAULTS selects an absent beam",
                ));
            }
            default_rows.push((name.clone(), index));
        }
        let definitions = (0..self.root.row_count())
            .map(|row| self.definition(row))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(LoadedVpTable {
            definitions,
            defaults: default_rows,
        })
    }

    /// Copy the root and the defaults subtable into an independently owned table.
    /// The caller can update the returned copy and save it at `path`.
    ///
    /// # Errors
    /// The table could not be read or copied.
    pub fn copy_to(&self, path: &Path) -> Result<Table, VoltagePatternError> {
        let defaults =
            Table::open(TableOptions::new(&self.defaults)).map_err(VoltagePatternError::read)?;
        let output_defaults = path.join("VPLIST_DEFAULTS");
        self.root
            .deep_copy(TableOptions::new(path))
            .map_err(VoltagePatternError::read)?;
        defaults
            .deep_copy(TableOptions::new(&output_defaults))
            .map_err(VoltagePatternError::read)?;
        let mut copy = Table::open(TableOptions::new(path)).map_err(VoltagePatternError::read)?;
        copy.keywords_mut()
            .upsert("VPLIST_DEFAULTS", Value::table_ref("././VPLIST_DEFAULTS"));
        Ok(copy)
    }

    /// Read the last matching default row, as `VPManager::loadfromtable`
    /// updates the telescope map. A saved index of `-1` selects a built-in
    /// pattern and returns `None`.
    ///
    /// # Errors
    /// The telescope default is missing, invalid, or names an unreadable row.
    pub fn default_record(
        &self,
        telescope: &str,
    ) -> Result<Option<RecordValue>, VoltagePatternError> {
        let defaults =
            Table::open(TableOptions::new(&self.defaults)).map_err(VoltagePatternError::read)?;
        let mut selected = None;
        for row in 0..defaults.row_count() {
            let name = default_cell(&defaults, row, "tel_and_anttype")?;
            if matches!(name, ScalarValue::String(name) if name == telescope) {
                selected = Some(default_index(&defaults, row)?);
            }
        }
        let selected = selected.ok_or_else(|| {
            VoltagePatternError::read(format!("no default for telescope {telescope}"))
        })?;
        if selected == -1 {
            return Ok(None);
        }
        let index = usize::try_from(selected).map_err(VoltagePatternError::read)?;
        if index >= self.root.row_count() {
            return Err(VoltagePatternError::read(
                "VPLIST_DEFAULTS selects an absent beam",
            ));
        }
        self.definition(index).map(Some)
    }

    fn definition(&self, row: usize) -> Result<RecordValue, VoltagePatternError> {
        self.root
            .cell_accessor(row, "pbdescription")
            .and_then(|cell| cell.record())
            .map_err(VoltagePatternError::read)
    }
}

fn default_cell<'a>(
    table: &'a Table,
    row: usize,
    column: &str,
) -> Result<&'a ScalarValue, VoltagePatternError> {
    table
        .cell_accessor(row, column)
        .and_then(|cell| cell.scalar())
        .map_err(VoltagePatternError::read)
}

fn default_index(table: &Table, row: usize) -> Result<i32, VoltagePatternError> {
    match default_cell(table, row, "vplistnum")? {
        ScalarValue::Int32(index) => Ok(*index),
        _ => Err(VoltagePatternError::read(
            "VPLIST_DEFAULTS.vplistnum is not an integer",
        )),
    }
}

/// Decode the circular Gaussian and Airy laws shared by imaging and
/// simulation. CASA stores radii at the record's reference frequency.
/// The result scales them to the arcmin-GHz argument of PBMath1D.
///
/// # Errors
/// The record is invalid or names a law other than `GAUSS` or `AIRY`.
pub fn radial_pattern(record: &RecordValue) -> Result<PrimaryBeam, VoltagePatternError> {
    let Some(Value::Scalar(ScalarValue::String(name))) = record.get("name") else {
        return Err(VoltagePatternError::read("missing string name"));
    };
    let (radius, ghz) = reference_radius(record)?;
    match name.as_str() {
        "AIRY" => {
            let diameter = quantity(record, "dishdiam", "m")?;
            let blockage = quantity(record, "blockagediam", "m")?;
            if !diameter.is_finite()
                || diameter <= 0.
                || !blockage.is_finite()
                || blockage < 0.
                || blockage >= diameter
            {
                return Err(VoltagePatternError::read(
                    "invalid dish or blockage diameter",
                ));
            }
            Ok(PrimaryBeam::Airy {
                dish_diameter_m: diameter,
                blockage_diameter_m: blockage,
                maximum_radius_arcmin_ghz: radius,
            })
        }
        "GAUSS" => {
            let width = quantity(record, "halfwidth", "arcmin")? * ghz;
            if !width.is_finite() || width <= 0. {
                return Err(VoltagePatternError::read(
                    "Gaussian HWHM must be finite and positive",
                ));
            }
            let Some(Value::Scalar(ScalarValue::Bool(is_voltage))) = record.get("isthisvp") else {
                return Err(VoltagePatternError::read("missing boolean isthisvp"));
            };
            Ok(PrimaryBeam::Gaussian {
                half_width_arcmin_ghz: width,
                maximum_radius_arcmin_ghz: radius,
                is_voltage: *is_voltage,
            })
        }
        _ => Err(VoltagePatternError::read(format!(
            "saved radial law {name} (#1307)"
        ))),
    }
}

fn reference_radius(record: &RecordValue) -> Result<(f64, f64), VoltagePatternError> {
    let ghz = quantity(record, "reffreq", "GHz")?;
    let radius = quantity(record, "maxrad", "arcmin")? * ghz;
    if !ghz.is_finite() || ghz <= 0. || !radius.is_finite() || radius <= 0. {
        return Err(VoltagePatternError::read(
            "reference frequency and support must be finite and positive",
        ));
    }
    Ok((radius, ghz))
}

/// Read a stored radial pattern's squint in tangent-angle radians and Hz.
/// An omitted or zero direction leaves the beam centre unchanged.
///
/// # Errors
/// A supplied direction or reference frequency is invalid.
pub fn radial_squint(record: &RecordValue) -> Result<Option<([f64; 2], f64)>, VoltagePatternError> {
    let Some(direction) = record.get("squintdir") else {
        return Ok(None);
    };
    let Value::Record(direction) = direction else {
        return Err(VoltagePatternError::read(
            "squintdir must be a direction record",
        ));
    };
    let direction = direction_from_record(direction).map_err(VoltagePatternError::read)?;
    // PBMath reads a signed tangent offset, even when the direction was
    // serialized with its longitude in [0, 2π).
    let [x, y, _] = direction.cosines();
    let offset = [y.atan2(x), direction.latitude_rad()];
    if !offset.iter().all(|value| value.is_finite()) {
        return Err(VoltagePatternError::read(
            "invalid radial beam squint or reference frequency",
        ));
    }
    if offset == [0.; 2] {
        return Ok(None);
    }
    let frequency = quantity(record, "squintreffreq", "Hz")?;
    if !frequency.is_finite() || frequency <= 0. {
        return Err(VoltagePatternError::read(
            "invalid radial beam squint or reference frequency",
        ));
    }
    Ok(Some((offset, frequency)))
}

fn quantity(record: &RecordValue, field: &str, unit: &str) -> Result<f64, VoltagePatternError> {
    let Some(Value::Record(value)) = record.get(field) else {
        return Err(VoltagePatternError::read(format!(
            "missing quantity {field}"
        )));
    };
    let number = match value.get("value") {
        Some(Value::Scalar(ScalarValue::Float64(n))) => *n,
        Some(Value::Scalar(ScalarValue::Float32(n))) => f64::from(*n),
        Some(Value::Scalar(ScalarValue::Int32(n))) => f64::from(*n),
        Some(Value::Scalar(ScalarValue::Int64(n))) => *n as f64,
        _ => {
            return Err(VoltagePatternError::read(format!(
                "non-scalar quantity {field}"
            )));
        }
    };
    let Some(Value::Scalar(ScalarValue::String(saved_unit))) = value.get("unit") else {
        return Err(VoltagePatternError::read("missing string unit"));
    };
    Quantity::new(number, saved_unit)
        .and_then(|q| q.get_value_in(&Unit::new(unit)?))
        .map_err(VoltagePatternError::read)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::direction_to_record;
    use casa_core::{PrimitiveType, RecordField};
    use casa_tables::{ColumnSchema, TableSchema};

    fn qty(value: ScalarValue, unit: &str) -> Value {
        Value::Record(RecordValue::new(vec![
            RecordField::new("value", Value::Scalar(value)),
            RecordField::new("unit", Value::Scalar(ScalarValue::String(unit.into()))),
        ]))
    }

    #[test]
    fn voltage_pattern_table_resolves_sibling_table_ref_and_relocatable_copy() {
        let tmp = tempfile::tempdir().unwrap();
        let vp_path = tmp.path().join("beam.vp");
        let sibling_defaults = tmp.path().join("shared_defaults");

        let mut vp = VpManager::new();
        let opts = VpRadialOptions {
            telescope: "ALMA".into(),
            maxrad: "1.5deg".into(),
            reffreq: "1.0GHz".into(),
            ..VpRadialOptions::default()
        };
        let beam = vp.setpbairy(&opts, "12m", "0.75m").unwrap();
        vp.saveastable(&vp_path).unwrap();

        // Relocate VPLIST_DEFAULTS beside beam.vp and point root via casacore `./` sibling form.
        std::fs::rename(vp_path.join("VPLIST_DEFAULTS"), &sibling_defaults).unwrap();
        let mut root = Table::open(TableOptions::new(&vp_path)).unwrap();
        root.keywords_mut()
            .upsert("VPLIST_DEFAULTS", Value::table_ref("./shared_defaults"));
        root.save(TableOptions::new(&vp_path)).unwrap();

        let opened = VoltagePatternTable::open(&vp_path).unwrap();
        assert_eq!(opened.default_record("ALMA").unwrap(), Some(beam.clone()));
        assert_eq!(opened.default_record("VLA").unwrap(), None);
        assert!(opened.defaults_reading_bytes().unwrap() > 0);

        let copied_path = tmp.path().join("copied.vp");
        let copy = opened.copy_to(&copied_path).unwrap();
        assert_eq!(
            copy.keywords().get("VPLIST_DEFAULTS"),
            Some(&Value::table_ref("././VPLIST_DEFAULTS"))
        );
        copy.save(TableOptions::new(&copied_path)).unwrap();
        let moved_copy = tmp.path().join("moved_copy.vp");
        std::fs::rename(&copied_path, &moved_copy).unwrap();
        let reopened = VoltagePatternTable::open(&moved_copy).unwrap();
        assert_eq!(reopened.default_record("ALMA").unwrap(), Some(beam));
    }

    #[test]
    fn definitions_rejects_out_of_range_default_indices() {
        let tmp = tempfile::tempdir().unwrap();
        let vp_path = tmp.path().join("bad.vp");
        let root_schema = TableSchema::new(vec![
            ColumnSchema::scalar("telescope", PrimitiveType::String),
            ColumnSchema::scalar("antenna", PrimitiveType::Int32),
            ColumnSchema::record("pbdescription"),
        ])
        .unwrap();
        let mut root = Table::with_schema(root_schema);
        root.keywords_mut()
            .upsert("VPLIST_DEFAULTS", Value::table_ref("././VPLIST_DEFAULTS"));
        root.save(TableOptions::new(&vp_path)).unwrap();

        let def_schema = TableSchema::new(vec![
            ColumnSchema::scalar("tel_and_anttype", PrimitiveType::String),
            ColumnSchema::scalar("vplistnum", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut defs = Table::with_schema(def_schema);
        defs.add_row(RecordValue::new(vec![
            RecordField::new("tel_and_anttype", ScalarValue::String("ALMA".into()).into()),
            RecordField::new("vplistnum", ScalarValue::Int32(0).into()),
        ]))
        .unwrap();
        defs.save(TableOptions::new(vp_path.join("VPLIST_DEFAULTS")))
            .unwrap();

        let table = VoltagePatternTable::open(&vp_path).unwrap();
        assert!(table.definitions().is_err());
        assert!(table.default_record("ALMA").is_err());
    }

    #[test]
    fn radial_pattern_decodes_airy_and_gauss_with_mixed_scalar_types_and_rejects_invalid() {
        let airy = RecordValue::new(vec![
            RecordField::new("name", ScalarValue::String("AIRY".into()).into()),
            RecordField::new("dishdiam", qty(ScalarValue::Int32(12), "m")),
            RecordField::new("blockagediam", qty(ScalarValue::Float32(75.0), "cm")),
            RecordField::new("maxrad", qty(ScalarValue::Float64(1.5), "deg")),
            RecordField::new("reffreq", qty(ScalarValue::Float64(1000.0), "MHz")),
        ]);
        let beam = radial_pattern(&airy).unwrap();
        assert_eq!(
            beam,
            PrimaryBeam::Airy {
                dish_diameter_m: 12.0,
                blockage_diameter_m: 0.75,
                maximum_radius_arcmin_ghz: 90.0,
            }
        );

        let mut bad_blockage = airy.clone();
        bad_blockage.upsert("blockagediam", qty(ScalarValue::Float64(12.0), "m"));
        assert!(radial_pattern(&bad_blockage).is_err());

        let gauss = RecordValue::new(vec![
            RecordField::new("name", ScalarValue::String("GAUSS".into()).into()),
            RecordField::new("halfwidth", qty(ScalarValue::Float64(600.0), "arcsec")),
            RecordField::new("maxrad", qty(ScalarValue::Float64(30.0), "arcmin")),
            RecordField::new("reffreq", qty(ScalarValue::Float64(2.0), "GHz")),
            RecordField::new("isthisvp", ScalarValue::Bool(true).into()),
        ]);
        assert_eq!(
            radial_pattern(&gauss).unwrap(),
            PrimaryBeam::Gaussian {
                half_width_arcmin_ghz: 20.0,
                maximum_radius_arcmin_ghz: 60.0,
                is_voltage: true,
            }
        );
    }

    #[test]
    fn radial_squint_preserves_signed_offset_and_rejects_nonfinite_direction() {
        let dir = MDirection::from_angles(
            (-2.0_f64 / 60.0).to_radians(),
            (1.0_f64 / 60.0).to_radians(),
            DirectionRef::AZEL,
        );
        let rec = RecordValue::new(vec![
            RecordField::new("squintdir", direction_to_record(&dir).into()),
            RecordField::new("squintreffreq", qty(ScalarValue::Float64(1.4), "GHz")),
        ]);
        let (offset, freq_hz) = radial_squint(&rec).unwrap().unwrap();
        assert!((offset[0] - (-2.0_f64 / 60.0).to_radians()).abs() < 1e-12);
        assert!((offset[1] - (1.0_f64 / 60.0).to_radians()).abs() < 1e-12);
        assert!((freq_hz - 1.4e9).abs() < 1e-3);

        // Zero squint returns None even without squintreffreq.
        let zero = MDirection::from_angles(0.0, 0.0, DirectionRef::AZEL);
        let zero_rec = RecordValue::new(vec![RecordField::new(
            "squintdir",
            direction_to_record(&zero).into(),
        )]);
        assert_eq!(radial_squint(&zero_rec).unwrap(), None);

        // NaN direction fails before reading squintreffreq.
        let nan_dir = MDirection::from_angles(f64::NAN, 0.0, DirectionRef::AZEL);
        let nan_rec = RecordValue::new(vec![RecordField::new(
            "squintdir",
            direction_to_record(&nan_dir).into(),
        )]);
        let err = radial_squint(&nan_rec).unwrap_err().to_string();
        assert!(err.contains("invalid radial beam squint"), "{err}");
    }

    #[test]
    fn create_antenna_responses_writes_uint32_channel_keeps_elevation_bins_and_multi_subbands() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("resp");
        std::fs::create_dir(&dir).unwrap();
        let files = [
            "ALMA_0_DV__0._0._360._0._22.5_45._100._105._110._GHz_ticra_2007_EFP.im",
            "ALMA_0_DV__0._0._360._0._22.5_45._80._90._100._GHz_ticra_2007_EFP.im",
            "ALMA_0_DV__0._0._360._45._67.5_90._80._95._110._GHz_ticra_2007_EFP.im",
            "ALMA_0_DA__0._0._360._0._45._90._80._95._110._GHz_ticra_v2_VP.im",
        ];
        for file in files {
            std::fs::write(dir.join(file), b"").unwrap();
        }
        let n_rows = create_antenna_responses(
            &dir,
            "2011-02-02-12:00",
            &["band1".into(), "band2".into()],
            &["80GHz".into(), "110GHz".into()],
            &["110GHz".into(), "230GHz".into()],
        )
        .unwrap();
        assert_eq!(n_rows, 3);

        let tab = Table::open(TableOptions::new(dir.join("AntennaResponses"))).unwrap();
        assert_eq!(
            tab.schema()
                .unwrap()
                .column("FUNCTION_CHANNEL")
                .unwrap()
                .data_type(),
            Some(PrimitiveType::UInt32)
        );

        let rows = read_antenna_responses(&dir.join("AntennaResponses")).unwrap();
        let dv_low = rows
            .iter()
            .find(|r| r.antenna_type == "DV" && r.valid_center_max_rad[1] < 1.0)
            .unwrap();
        assert_eq!(dv_low.num_subbands, 2);
        assert!((dv_low.nominal_freq_hz[0] - 90e9).abs() < 1.0);
        assert!((dv_low.nominal_freq_hz[1] - 105e9).abs() < 1.0);
        assert_eq!(dv_low.band_name, vec!["band1", "band1"]);

        assert!(
            create_antenna_responses(
                &dir,
                "",
                &["b1".into()],
                &["80GHz".into()],
                &["110GHz".into()]
            )
            .is_err()
        );
    }

    #[test]
    fn direction_bounds_and_lookup_handle_collapsed_360_wrap_nan_and_first_subband() {
        use super::antresp::direction_within_bounds;
        assert!(direction_within_bounds(
            30.0_f64.to_radians(),
            60.0_f64.to_radians(),
            [0.0, 0.0],
            [0.0, std::f64::consts::FRAC_PI_2],
        ));
        assert!(!direction_within_bounds(
            f64::NAN,
            60.0_f64.to_radians(),
            [0.0, 0.0],
            [std::f64::consts::TAU, std::f64::consts::FRAC_PI_2],
        ));
        assert!(direction_within_bounds(
            5.0_f64.to_radians(),
            45.0_f64.to_radians(),
            [350.0_f64.to_radians(), 0.0],
            [10.0_f64.to_radians(), std::f64::consts::FRAC_PI_2],
        ));
        assert!(direction_within_bounds(
            std::f64::consts::TAU - 1e-12,
            45.0_f64.to_radians(),
            [0.0, 0.0],
            [1.0, std::f64::consts::FRAC_PI_2],
        ));

        let row = AntennaResponseRow {
            beam_id: 0,
            name: "ALMA".into(),
            beam_number: 0,
            start_time_s: 100.0,
            antenna_type: String::new(),
            receiver_type: String::new(),
            num_subbands: 2,
            band_name: vec!["b1".into(), "b2".into()],
            subband_min_freq_hz: vec![80e9, 110e9],
            subband_max_freq_hz: vec![110e9, 230e9],
            center_rad: [0.0, std::f64::consts::FRAC_PI_2],
            center_ref: DirectionRef::AZEL.casacore_code(),
            valid_center_min_rad: [0.0, 0.0],
            valid_center_max_rad: [0.0, std::f64::consts::FRAC_PI_2],
            function_type: vec![
                AntennaFunctionType::Efp as i32,
                AntennaFunctionType::Internal as i32,
            ],
            function_name: vec!["low.im".into(), "high.im".into()],
            function_channel: vec![0, 0],
            nominal_freq_hz: vec![95e9, 170e9],
            response_rotation_offset_deg: vec![0.0, 0.0],
        };
        let rows = [row];
        assert!(
            lookup_response_image(
                &rows,
                "ALMA",
                Some(200.0),
                Some(100e9),
                None,
                "XY",
                None,
                "",
                0
            )
            .is_none()
        );
        assert!(
            lookup_response_image(
                &rows,
                "ALMA",
                Some(f64::NAN),
                Some(100e9),
                None,
                "",
                None,
                "",
                0
            )
            .is_none()
        );
        assert!(
            lookup_response_image(
                &rows,
                "ALMA",
                Some(200.0),
                Some(f64::NAN),
                None,
                "",
                None,
                "",
                0
            )
            .is_none()
        );
        let (_, sb) = lookup_response_image(
            &rows,
            "ALMA",
            Some(200.0),
            Some(110e9),
            None,
            "",
            Some([30.0_f64.to_radians(), 60.0_f64.to_radians()]),
            "",
            0,
        )
        .unwrap();
        assert_eq!(sb, 0);
        let (_, sb_int) = lookup_response_image(
            &rows,
            "ALMA",
            Some(200.0),
            Some(0.0),
            Some(AntennaFunctionType::Internal),
            "",
            None,
            "",
            0,
        )
        .unwrap();
        assert_eq!(sb_int, 1);
    }

    #[test]
    fn parsers_validate_measure_frames_and_reject_invalid_tokens() {
        use super::antresp::{
            parse_direction, parse_epoch_seconds, parse_freq_measure, resolve_obs_azel_rad,
        };
        use casa_core::measures::frequency::FrequencyRef;

        assert_eq!(
            AntennaFunctionType::parse("VPMAN").unwrap(),
            AntennaFunctionType::VpMan
        );
        assert_eq!(
            AntennaFunctionType::parse("NA").unwrap(),
            AntennaFunctionType::Na
        );
        assert!(parse_freq_measure("J2000 100GHz").is_err());
        assert!(parse_freq_measure("").is_err());
        let (hz, fref) = parse_freq_measure("GEO 100GHz").unwrap();
        assert!((hz - 100e9).abs() < 1.0);
        assert_eq!(fref, FrequencyRef::GEO);

        assert!(parse_epoch_seconds("").is_err());
        let t_utc = parse_epoch_seconds("UTC 2009/07/24/10:00:00").unwrap();
        let t_plain = parse_epoch_seconds("2009/07/24/10:00:00").unwrap();
        assert!((t_utc - t_plain).abs() < 1e-6);

        assert!(parse_direction("BOGUS 30deg 60deg", DirectionRef::AZEL).is_err());
        let d = parse_direction("AZEL -2arcmin 1arcmin", DirectionRef::J2000).unwrap();
        assert_eq!(d.refer(), DirectionRef::AZEL);
        let d_sw = parse_direction("AZELSW 10deg 45deg", DirectionRef::AZEL).unwrap();
        let [az, el] = resolve_obs_azel_rad(&d_sw, "ALMA", None).unwrap();
        assert!((az.to_degrees() - 190.0).abs() < 1e-9);
        assert!((el.to_degrees() - 45.0).abs() < 1e-9);
    }

    #[test]
    fn dopb_false_and_reference_precedence_persistence_and_userdefault_rules() {
        use casa_core::ArrayValue;

        fn str_field<'a>(rec: &'a RecordValue, field: &str) -> Option<&'a str> {
            match rec.get(field) {
                Some(Value::Scalar(ScalarValue::String(s))) => Some(s.as_str()),
                _ => None,
            }
        }
        let mut vp = VpManager::new();
        let opts_off = VpRadialOptions {
            telescope: "ALMA".into(),
            dopb: false,
            squintdir: "AZEL -2arcmin 1arcmin".into(),
            ..VpRadialOptions::default()
        };
        let gauss = vp.setpbgauss(&opts_off, "20arcmin").unwrap();
        assert_eq!(vp.getuserdefault("ALMA", ""), -1);
        assert_eq!(vp.getuserdefault("ALMA", "DV"), -1);
        let Some(Value::Record(sdir)) = gauss.get("squintdir") else {
            panic!("missing squintdir");
        };
        assert_eq!(str_field(sdir, "refer"), Some("AZEL"));
        assert!(vp.setuserdefault(0, "VLA", "").is_err());
        vp.setuserdefault(0, "ALMA", "DV").unwrap();
        let dv_rec = vp.getvp("ALMA", "DV", "", "", "").unwrap().unwrap();
        assert_eq!(
            dv_rec.get("dopb"),
            Some(&Value::Scalar(ScalarValue::Bool(true)))
        );

        let tmp = tempfile::tempdir().unwrap();
        let resp_dir = tmp.path().join("resp");
        std::fs::create_dir(&resp_dir).unwrap();
        for f in [
            "ALMA_0_DV__0._90._180._0._45._90._80._100._110._GHz_c_EFP.im",
            "ALMA_0_DV__0._90._180._0._45._90._110._200._230._GHz_c_EFP.im",
        ] {
            std::fs::write(resp_dir.join(f), b"").unwrap();
        }
        vp.createantresp(
            &resp_dir,
            "2011-02-02-12:00",
            &["b1".into(), "b2".into()],
            &["80GHz".into(), "110GHz".into()],
            &["110GHz".into(), "230GHz".into()],
        )
        .unwrap();

        let opts_on = VpRadialOptions {
            telescope: "ALMA".into(),
            dopb: true,
            ..Default::default()
        };
        vp.setpbairy(&opts_on, "", "").unwrap();
        vp.setpbantresptable("ALMA", "", true, &resp_dir.join("AntennaResponses"))
            .unwrap();
        assert_eq!(vp.getuserdefault("ALMA", ""), 2);
        assert_eq!(
            vp.numvps(
                "ALMA",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 90deg 45deg"
            )
            .unwrap(),
            1
        );
        assert_eq!(
            vp.numvps(
                "ALMA",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 270deg 45deg"
            )
            .unwrap(),
            0
        );

        let saved = tmp.path().join("ref.tab");
        vp.saveastable(&saved).unwrap();
        let mut reloaded = VpManager::new();
        reloaded.loadfromtable(&saved).unwrap();
        // Specific ("ALMA", "DV") default still takes precedence over global REFERENCE.
        let dv_override = reloaded
            .getvp(
                "ALMA",
                "DV",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 90deg 45deg",
            )
            .unwrap()
            .unwrap();
        assert_eq!(str_field(&dv_override, "name"), Some("GAUSS"));
        // Removing the per-antenna override falls back to the saved global REFERENCE.
        reloaded.setuserdefault(-2, "ALMA", "DV").unwrap();
        let img = reloaded
            .getvp(
                "ALMA",
                "DV",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 90deg 45deg",
            )
            .unwrap()
            .unwrap();
        assert_eq!(str_field(&img, "name"), Some("IMAGE"));

        let multi = reloaded
            .getvps(
                "ALMA",
                &["DV01".into(), "DV02".into()],
                "2012/01/01/00:00",
                "2012/01/01/01:00",
                "TOPO 100GHz",
                "TOPO 200GHz",
                "AZEL 90deg 45deg",
            )
            .unwrap();
        assert!(
            multi.get("uniquebeam_0").is_some()
                && multi.get("uniquebeam_1").is_some()
                && multi.get("uniquebeam_2").is_none()
        );
        let Some(Value::Array(ArrayValue::Int32(bidx))) = multi.get("beamindex") else {
            panic!("expected Int32 beamindex");
        };
        assert_eq!(bidx.shape(), &[2, 2]);
        assert_eq!(bidx.as_slice().unwrap(), &[0, 1, 0, 1]);

        reloaded.setuserdefault(-1, "ALMA", "").unwrap();
        assert!(reloaded.summarizevps(false).contains(" * ALMA: AIRY"));
        let canned = reloaded
            .getvp(
                "ALMA",
                "",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 90deg 45deg",
            )
            .unwrap()
            .unwrap();
        assert_eq!(str_field(&canned, "name"), Some("COMMONPB"));
    }
}
