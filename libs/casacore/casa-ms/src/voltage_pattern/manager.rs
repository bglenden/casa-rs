// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateful CASA `vpmanager` engine (`VpManager`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::direction_to_record;
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
use ndarray::ArrayD;

use super::antresp::{
    AntennaFunctionType, AntennaResponseRow, create_antenna_responses, lookup_response_image,
    observatory_antenna_responses_path, parse_direction_azel_rad, parse_epoch_seconds,
    parse_freq_hz, read_antenna_responses,
};
use super::{VoltagePatternError, VoltagePatternTable};

/// Built-in CASA telescopes and their canned PB classes (`tel_and_anttype` -> `-1`).
const CANNED_TELESCOPES: [(&str, &str, bool); 41] = [
    ("ACA", "AIRY", true),
    ("ALMA", "AIRY", false),
    ("ALMASD", "AIRY", true),
    ("ATA", "AIRY", true),
    ("ATCA", "INVERSE POLYNOMIAL", true),
    ("ATCA_16", "INVERSE POLYNOMIAL", true),
    ("ATCA_C", "INVERSE POLYNOMIAL", true),
    ("ATCA_C_RI", "NUMERIC", true),
    ("ATCA_K", "INVERSE POLYNOMIAL", true),
    ("ATCA_L1", "INVERSE POLYNOMIAL", true),
    ("ATCA_L2", "POLYNOMIAL", true),
    ("ATCA_L3", "POLYNOMIAL", true),
    ("ATCA_Q", "INVERSE POLYNOMIAL", true),
    ("ATCA_S", "INVERSE POLYNOMIAL", true),
    ("ATCA_W", "INVERSE POLYNOMIAL", true),
    ("ATCA_X", "INVERSE POLYNOMIAL", true),
    ("EVLA", "POLYNOMIAL", true),
    ("GBT", "POLYNOMIAL", true),
    ("GMRT", "NUMERIC", true),
    ("HATCREEK", "GAUSSIAN", true),
    ("IRAM30M", "AIRY", true),
    ("IRAMPDB", "AIRY", true),
    ("NGVLA", "AIRY", true),
    ("NRAO12M", "NUMERIC", true),
    ("OVRO", "NUMERIC", true),
    ("SMA", "NUMERIC", true),
    ("UNKNOWN", "NUMERIC", true),
    ("VLA", "POLYNOMIAL", true),
    ("VLA_2NULL", "AIRY", true),
    ("VLA_4", "AIRY", true),
    ("VLA_C", "AIRY", true),
    ("VLA_INVERSE", "INVERSE POLYNOMIAL", true),
    ("VLA_K", "AIRY", true),
    ("VLA_L", "AIRY", true),
    ("VLA_NVSS", "AIRY", true),
    ("VLA_P", "AIRY", true),
    ("VLA_Q", "AIRY", true),
    ("VLA_U", "AIRY", true),
    ("VLA_X", "AIRY", true),
    ("WSRT", "COSINE POLYNOMIAL", true),
    ("WSRT_LOW", "COSINE POLYNOMIAL", true),
];

/// Shared squint and radial support parameters for analytic `setpb*` definitions.
#[derive(Debug, Clone)]
pub struct VpRadialOptions {
    /// Telescope key (`"OTHER"` resolves to `othertelescope`).
    pub telescope: String,
    /// Telescope name used when `telescope == "OTHER"`.
    pub othertelescope: String,
    /// Apply primary beam correction.
    pub dopb: bool,
    /// Maximum radial extent quantity (e.g. `"1.784deg"`).
    pub maxrad: String,
    /// Reference frequency quantity (e.g. `"1.0GHz"`).
    pub reffreq: String,
    /// `"PB"` (primary beam) vs `"VP"` (voltage pattern).
    pub isthispb: String,
    /// Squint direction quantity string (empty for `[0, 0]` J2000).
    pub squintdir: String,
    /// Squint reference frequency quantity (empty defaults to `"1.0GHz"`).
    pub squintreffreq: String,
    /// Apply squint correction.
    pub dosquint: bool,
    /// Parallactic angle increment quantity (empty defaults to `"720.0deg"`).
    pub paincrement: String,
    /// Use azimuthally symmetric beam.
    pub usesymmetricbeam: bool,
}

impl Default for VpRadialOptions {
    fn default() -> Self {
        Self {
            telescope: "VLA".to_string(),
            othertelescope: String::new(),
            dopb: true,
            maxrad: "0.8deg".to_string(),
            reffreq: "1.0GHz".to_string(),
            isthispb: "PB".to_string(),
            squintdir: String::new(),
            squintreffreq: "1.0GHz".to_string(),
            dosquint: false,
            paincrement: "720.0deg".to_string(),
            usesymmetricbeam: false,
        }
    }
}

#[derive(Debug, Clone)]
struct AntRespRegistration {
    #[allow(dead_code)]
    path: PathBuf,
    dopb: bool,
    rows: Vec<AntennaResponseRow>,
}

/// Stateful voltage-pattern & primary-beam manager matching CASA's `vpmanager`.
#[derive(Debug, Clone)]
pub struct VpManager {
    vplist: Vec<RecordValue>,
    defaults: BTreeMap<(String, String), i32>,
    antresp_tables: BTreeMap<String, AntRespRegistration>,
}

impl Default for VpManager {
    fn default() -> Self {
        Self::new()
    }
}

impl VpManager {
    /// Create a fresh [`VpManager`] populated with CASA's built-in canned telescope defaults.
    pub fn new() -> Self {
        let mut mgr = Self {
            vplist: Vec::new(),
            defaults: BTreeMap::new(),
            antresp_tables: BTreeMap::new(),
        };
        mgr.reset();
        mgr
    }

    /// Reinitialize the VP database, clearing all user VPs and restoring canned defaults.
    pub fn reset(&mut self) {
        self.vplist.clear();
        self.defaults.clear();
        self.antresp_tables.clear();
        for (tel, _, _) in CANNED_TELESCOPES {
            self.defaults.insert((tel.to_string(), String::new()), -1);
        }
    }

    /// Select a built-in canned primary beam model (`COMMONPB`, `isVP=1`).
    #[allow(clippy::too_many_arguments)]
    pub fn setcannedpb(
        &mut self,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        commonpb: &str,
        dosquint: bool,
        paincrement: &str,
        usesymmetricbeam: bool,
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(telescope, othertelescope);
        let common = if commonpb.is_empty() || commonpb.eq_ignore_ascii_case("DEFAULT") {
            tel.clone()
        } else {
            commonpb.to_string()
        };
        let pa = if paincrement.trim().is_empty() {
            quantity_record(720.0, "deg")
        } else {
            parse_quantity_record(paincrement)?
        };
        let rec = RecordValue::new(vec![
            RecordField::new("commonpb", ScalarValue::String(common).into()),
            RecordField::new("dopb", ScalarValue::Bool(dopb).into()),
            RecordField::new("dosquint", ScalarValue::Bool(dosquint).into()),
            RecordField::new("isVP", ScalarValue::Int32(1).into()),
            RecordField::new("name", ScalarValue::String("COMMONPB".into()).into()),
            RecordField::new("paincrement", pa.into()),
            RecordField::new("telescope", ScalarValue::String(tel.clone()).into()),
            RecordField::new(
                "usesymmetricbeam",
                ScalarValue::Bool(usesymmetricbeam).into(),
            ),
        ]);
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define an Airy disk voltage pattern (`AIRY`, `isVP=2`).
    pub fn setpbairy(
        &mut self,
        opts: &VpRadialOptions,
        dishdiam: &str,
        blockagediam: &str,
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "AIRY", 2)?;
        rec.upsert("dishdiam", parse_quantity_record(dishdiam)?.into());
        rec.upsert("blockagediam", parse_quantity_record(blockagediam)?.into());
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define a Gaussian primary beam / voltage pattern (`GAUSS`, `isVP=3`).
    ///
    /// Note: when `opts.isthispb` is `"PB"` (case-insensitive), CASA stores
    /// half the supplied `halfwidth` (`isthisvp = false`).
    pub fn setpbgauss(
        &mut self,
        opts: &VpRadialOptions,
        halfwidth: &str,
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "GAUSS", 3)?;
        let hw = parse_quantity_record(halfwidth)?;
        let is_pb = !opts.isthispb.eq_ignore_ascii_case("VP");
        let hw = if is_pb {
            let v = match hw.get("value") {
                Some(Value::Scalar(ScalarValue::Float64(val))) => *val * 0.5,
                _ => 0.0,
            };
            let u = match hw.get("unit") {
                Some(Value::Scalar(ScalarValue::String(u))) => u.clone(),
                _ => "deg".to_string(),
            };
            quantity_record(v, &u)
        } else {
            hw
        };
        rec.upsert("halfwidth", hw.into());
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define an even-power polynomial beam (`POLY`, `isVP=4`).
    pub fn setpbpoly(
        &mut self,
        opts: &VpRadialOptions,
        coeff: &[f64],
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "POLY", 4)?;
        rec.upsert("coeff", f64_array_value(coeff));
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define an inverse even-power polynomial beam (`IPOLY`, `isVP=5`).
    pub fn setpbinvpoly(
        &mut self,
        opts: &VpRadialOptions,
        coeff: &[f64],
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "IPOLY", 5)?;
        rec.upsert("coeff", f64_array_value(coeff));
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define a cosine-power polynomial beam (`COSPOLY`, `isVP=6`).
    pub fn setpbcospoly(
        &mut self,
        opts: &VpRadialOptions,
        coeff: &[f64],
        scale: &[f64],
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "COSPOLY", 6)?;
        rec.upsert("coeff", f64_array_value(coeff));
        rec.upsert("scale", f64_array_value(scale));
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define a numeric sample-grid beam (`NUMERIC`, `isVP=7`).
    pub fn setpbnumeric(
        &mut self,
        opts: &VpRadialOptions,
        vect: &[f64],
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(&opts.telescope, &opts.othertelescope);
        let mut rec = build_radial_common_fields(opts, &tel, "NUMERIC", 7)?;
        rec.upsert("vect", f64_array_value(vect));
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Define an image-based E-Jones pattern (`IMAGE`, `isVP=8`).
    #[allow(clippy::too_many_arguments)]
    pub fn setpbimage(
        &mut self,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        realimage: &str,
        imagimage: &str,
        compleximage: &str,
        antnames: &[String],
    ) -> Result<RecordValue, VoltagePatternError> {
        let tel = resolve_telescope_name(telescope, othertelescope);
        let names = if antnames.is_empty() {
            vec!["*".to_string()]
        } else {
            antnames.to_vec()
        };
        let mut fields = vec![
            RecordField::new("antennanames", ArrayValue::from_string_vec(names).into()),
            RecordField::new("dopb", ScalarValue::Bool(dopb).into()),
        ];
        if !compleximage.is_empty() {
            fields.push(RecordField::new(
                "compleximage",
                ScalarValue::String(compleximage.to_string()).into(),
            ));
        } else {
            fields.push(RecordField::new(
                "imagimage",
                ScalarValue::String(imagimage.to_string()).into(),
            ));
            fields.push(RecordField::new(
                "realimage",
                ScalarValue::String(realimage.to_string()).into(),
            ));
        }
        fields.push(RecordField::new("isVP", ScalarValue::Int32(8).into()));
        fields.push(RecordField::new("isthisvp", ScalarValue::Bool(true).into()));
        fields.push(RecordField::new(
            "name",
            ScalarValue::String("IMAGE".into()).into(),
        ));
        fields.push(RecordField::new(
            "telescope",
            ScalarValue::String(tel.clone()).into(),
        ));
        let rec = RecordValue::new(fields);
        self.push_definition(&tel, String::new(), rec.clone());
        Ok(rec)
    }

    /// Register an `AntennaResponses` lookup table for `telescope`.
    ///
    /// # Errors
    /// Returns an error if `antresppath` cannot be opened as an `AntennaResponses` table.
    pub fn setpbantresptable(
        &mut self,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        antresppath: &Path,
    ) -> Result<bool, VoltagePatternError> {
        let tel = resolve_telescope_name(telescope, othertelescope);
        let rows = read_antenna_responses(antresppath)?;
        self.antresp_tables.insert(
            tel,
            AntRespRegistration {
                path: antresppath.to_path_buf(),
                dopb,
                rows,
            },
        );
        Ok(true)
    }

    /// Set (or remove when `vplistnum == -2`) the default VP entry for `(telescope, anttype)`.
    ///
    /// # Errors
    /// Returns an error if `vplistnum` is `< -2` or `>= vplist.len()`.
    pub fn setuserdefault(
        &mut self,
        vplistnum: i32,
        telescope: &str,
        anttype: &str,
    ) -> Result<bool, VoltagePatternError> {
        let key = (telescope.to_string(), anttype.to_string());
        if vplistnum == -2 {
            self.defaults.remove(&key);
            return Ok(true);
        }
        if vplistnum == -1 {
            self.defaults.insert(key, -1);
            return Ok(true);
        }
        let idx = usize::try_from(vplistnum)
            .ok()
            .filter(|&i| i < self.vplist.len())
            .ok_or_else(|| {
                VoltagePatternError::read(format!("vplistnum {vplistnum} out of bounds"))
            })?;
        self.defaults.insert(key, idx as i32);
        Ok(true)
    }

    /// Get the active VP index for `(telescope, anttype)`, or `-2` if unset.
    pub fn getuserdefault(&self, telescope: &str, anttype: &str) -> i32 {
        self.defaults
            .get(&(telescope.to_string(), anttype.to_string()))
            .copied()
            .unwrap_or(-2)
    }

    /// List available antenna types for `telescope` (from user defaults and any registered `AntennaResponses`).
    pub fn getanttypes(
        &self,
        telescope: &str,
        obstime: &str,
        freq: &str,
        obsdirection: &str,
    ) -> Result<Vec<String>, VoltagePatternError> {
        let mut types = BTreeSet::new();
        for (tel, ant) in self.defaults.keys() {
            if tel == telescope {
                types.insert(ant.clone());
            }
        }
        if let Some(reg) = self.antresp_tables.get(telescope) {
            let t = (!obstime.trim().is_empty())
                .then(|| parse_epoch_seconds(obstime))
                .transpose()?;
            let f = (!freq.trim().is_empty())
                .then(|| parse_freq_hz(freq))
                .transpose()?;
            let d = (!obsdirection.trim().is_empty())
                .then(|| parse_direction_azel_rad(obsdirection))
                .transpose()?;
            for row in &reg.rows {
                if row_matches(row, telescope, t, f, d).is_some() {
                    types.insert(row.antenna_type.clone());
                }
            }
        }
        Ok(types.into_iter().collect())
    }

    /// Count active voltage patterns matching `(telescope, obstime, freq, obsdirection)`.
    pub fn numvps(
        &self,
        telescope: &str,
        obstime: &str,
        freq: &str,
        obsdirection: &str,
    ) -> Result<i32, VoltagePatternError> {
        let t = (!obstime.trim().is_empty())
            .then(|| parse_epoch_seconds(obstime))
            .transpose()?;
        let f = (!freq.trim().is_empty())
            .then(|| parse_freq_hz(freq))
            .transpose()?;
        let d = (!obsdirection.trim().is_empty())
            .then(|| parse_direction_azel_rad(obsdirection))
            .transpose()?;

        if let Some(reg) = self.antresp_tables.get(telescope) {
            let mut distinct = BTreeSet::new();
            for row in &reg.rows {
                if row_matches(row, telescope, t, f, d).is_some() {
                    distinct.insert((row.antenna_type.clone(), row.beam_number));
                }
            }
            for ((tel, ant), &idx) in &self.defaults {
                if tel == telescope && idx >= 0 {
                    distinct.insert((ant.clone(), 0));
                }
            }
            return Ok(distinct.len() as i32);
        }

        let count = self
            .defaults
            .iter()
            .filter(|((tel, _), _)| tel == telescope)
            .count();
        Ok(count as i32)
    }

    /// Resolve a single voltage pattern record for `(telescope, antennatype, obstime, freq, obsdirection)`.
    pub fn getvp(
        &self,
        telescope: &str,
        antennatype: &str,
        obstime: &str,
        freq: &str,
        obsdirection: &str,
    ) -> Result<Option<RecordValue>, VoltagePatternError> {
        // 1. Specific user default for (telescope, antennatype)
        if !antennatype.is_empty()
            && let Some(&idx) = self
                .defaults
                .get(&(telescope.to_string(), antennatype.to_string()))
        {
            if idx >= 0 {
                return Ok(self.vplist.get(idx as usize).cloned());
            }
            if idx == -1 {
                return Ok(Some(canned_vp_record(telescope)));
            }
        }

        // 2. Global user-defined VP for (telescope, "") (idx >= 0) overrides AntennaResponses
        if let Some(&idx) = self.defaults.get(&(telescope.to_string(), String::new()))
            && idx >= 0
        {
            return Ok(self.vplist.get(idx as usize).cloned());
        }

        // 3. Registered AntennaResponses table for telescope
        if let Some(reg) = self.antresp_tables.get(telescope) {
            let t = (!obstime.trim().is_empty())
                .then(|| parse_epoch_seconds(obstime))
                .transpose()?;
            let f = (!freq.trim().is_empty())
                .then(|| parse_freq_hz(freq))
                .transpose()?;
            let d = (!obsdirection.trim().is_empty())
                .then(|| parse_direction_azel_rad(obsdirection))
                .transpose()?;
            let resolved_type = if antennatype.is_empty() {
                ""
            } else {
                antennatype
            };
            if let Some((row, sb)) =
                lookup_response_image(&reg.rows, telescope, t, f, None, resolved_type, d, "", 0)
            {
                return Ok(Some(antresp_to_image_record(row, sb, reg.dopb)));
            }
            return Ok(None);
        }

        // 4. Built-in canned fallback (-1)
        if let Some(&idx) = self.defaults.get(&(telescope.to_string(), String::new()))
            && idx == -1
        {
            return Ok(Some(canned_vp_record(telescope)));
        }
        Ok(None)
    }

    /// Resolve unique beams for a list of antenna names (`uniquebeam_0`, ..., `beamindex`),
    /// returning an empty record if any antenna cannot be resolved.
    #[allow(clippy::too_many_arguments)]
    pub fn getvps(
        &self,
        telescope: &str,
        antennas: &[String],
        obstimestart: &str,
        _obstimeend: &str,
        minfreq: &str,
        _maxfreq: &str,
        obsdirection: &str,
    ) -> Result<RecordValue, VoltagePatternError> {
        if antennas.is_empty() {
            return Ok(RecordValue::default());
        }
        let known_types = self.getanttypes(telescope, obstimestart, minfreq, obsdirection)?;
        let mut unique_beams: Vec<RecordValue> = Vec::new();
        let mut beam_indices: Vec<usize> = Vec::with_capacity(antennas.len());

        for ant in antennas {
            let ant_type = match_antenna_type(ant, &known_types);
            let Some(vp) = self.getvp(telescope, &ant_type, obstimestart, minfreq, obsdirection)?
            else {
                return Ok(RecordValue::default());
            };
            let pos = if let Some(idx) = unique_beams.iter().position(|existing| existing == &vp) {
                idx
            } else {
                unique_beams.push(vp);
                unique_beams.len() - 1
            };
            beam_indices.push(pos);
        }

        let mut fields = Vec::with_capacity(unique_beams.len() + 1);
        let mut pairs = Vec::with_capacity(beam_indices.len() * 2);
        for (ant_idx, &beam_idx) in beam_indices.iter().enumerate() {
            pairs.push(ant_idx as i32);
            pairs.push(beam_idx as i32);
        }
        let beamindex =
            ArrayD::from_shape_vec(vec![beam_indices.len(), 2], pairs).expect("beamindex matrix");
        fields.push(RecordField::new(
            "beamindex",
            Value::Array(ArrayValue::Int32(beamindex)),
        ));
        for (i, beam) in unique_beams.into_iter().enumerate() {
            fields.push(RecordField::new(
                format!("uniquebeam_{i}"),
                Value::Record(beam),
            ));
        }
        Ok(RecordValue::new(fields))
    }

    /// Save the current VP list and defaults table to `tablename` in CASA's casacore table format.
    pub fn saveastable(&self, tablename: &Path) -> Result<bool, VoltagePatternError> {
        // CASA stores the zero-based VP list index in the Int antenna column.
        // Check the last index before replacing an existing table.
        if self.vplist.len().saturating_sub(1) > i32::MAX as usize {
            return Err(VoltagePatternError::read("VP list index exceeds Int range"));
        }
        if tablename.exists() {
            std::fs::remove_dir_all(tablename).map_err(VoltagePatternError::read)?;
        }
        let root_schema = TableSchema::new(vec![
            ColumnSchema::scalar("telescope", PrimitiveType::String),
            ColumnSchema::scalar("antenna", PrimitiveType::Int32),
            ColumnSchema::record("pbdescription"),
        ])
        .map_err(VoltagePatternError::read)?;
        let mut root = Table::with_schema(root_schema);
        for (index, rec) in self.vplist.iter().enumerate() {
            let tel = match rec.get("telescope") {
                Some(Value::Scalar(ScalarValue::String(s))) => s.clone(),
                _ => String::new(),
            };
            root.add_row(RecordValue::new(vec![
                RecordField::new("antenna", ScalarValue::Int32(index as i32).into()),
                RecordField::new("pbdescription", Value::Record(rec.clone())),
                RecordField::new("telescope", ScalarValue::String(tel).into()),
            ]))
            .map_err(VoltagePatternError::read)?;
        }

        let def_schema = TableSchema::new(vec![
            ColumnSchema::scalar("tel_and_anttype", PrimitiveType::String),
            ColumnSchema::scalar("vplistnum", PrimitiveType::Int32),
        ])
        .map_err(VoltagePatternError::read)?;
        let mut def_table = Table::with_schema(def_schema);
        for ((tel, ant), &num) in &self.defaults {
            let key = if ant.is_empty() {
                tel.clone()
            } else {
                format!("{tel} {ant}")
            };
            def_table
                .add_row(RecordValue::new(vec![
                    RecordField::new("tel_and_anttype", ScalarValue::String(key).into()),
                    RecordField::new("vplistnum", ScalarValue::Int32(num).into()),
                ]))
                .map_err(VoltagePatternError::read)?;
        }

        let defaults_dir = tablename.join("VPLIST_DEFAULTS");
        root.keywords_mut()
            .upsert("VPLIST_DEFAULTS", Value::table_ref("././VPLIST_DEFAULTS"));
        root.save(TableOptions::new(tablename))
            .map_err(VoltagePatternError::read)?;
        def_table
            .save(TableOptions::new(&defaults_dir))
            .map_err(VoltagePatternError::read)?;
        Ok(true)
    }

    /// Load VP definitions and defaults from a table previously saved with [`Self::saveastable`].
    pub fn loadfromtable(&mut self, tablename: &Path) -> Result<bool, VoltagePatternError> {
        let vp_table = VoltagePatternTable::open(tablename)?;
        let defs = vp_table.definitions()?;
        let root = Table::open(TableOptions::new(tablename)).map_err(VoltagePatternError::read)?;
        let Some(Value::TableRef(rel)) = root.keywords().get("VPLIST_DEFAULTS") else {
            return Err(VoltagePatternError::read(
                "missing VPLIST_DEFAULTS subtable",
            ));
        };
        let defaults_path = if Path::new(rel).is_absolute() {
            PathBuf::from(rel)
        } else {
            tablename.join(rel)
        };
        let def_table =
            Table::open(TableOptions::new(&defaults_path)).map_err(VoltagePatternError::read)?;

        self.vplist = defs;
        self.defaults.clear();
        for r in 0..def_table.row_count() {
            let key = match def_table
                .cell_accessor(r, "tel_and_anttype")
                .and_then(|c| c.scalar())
                .map_err(VoltagePatternError::read)?
            {
                ScalarValue::String(s) => s.clone(),
                _ => continue,
            };
            let num = match def_table
                .cell_accessor(r, "vplistnum")
                .and_then(|c| c.scalar())
                .map_err(VoltagePatternError::read)?
            {
                ScalarValue::Int32(v) => *v,
                _ => continue,
            };
            let (tel, ant) = key.split_once(' ').unwrap_or((key.as_str(), ""));
            self.defaults
                .insert((tel.to_string(), ant.to_string()), num);
        }
        Ok(true)
    }

    /// Format a human-readable summary of internally and externally defined VPs.
    pub fn summarizevps(&self, verbose: bool) -> String {
        let mut out = String::from(
            "Voltage patterns internally defined in CASA (* = global default for this telescope):\n  Telescope: Class\n",
        );
        for (tel, class, default_star) in CANNED_TELESCOPES {
            let is_default = self
                .defaults
                .get(&(tel.to_string(), String::new()))
                .is_some_and(|&v| v == -1 && default_star);
            let star = if is_default { "*" } else { " " };
            let _ = writeln!(out, " {star} {tel}: {class}");
        }
        out.push_str("\nExternally defined voltage patterns (* = global default for this telescope):\nVP#     Tel        VP Type \n");
        for (idx, rec) in self.vplist.iter().enumerate() {
            let tel = match rec.get("telescope") {
                Some(Value::Scalar(ScalarValue::String(s))) => s.as_str(),
                _ => "",
            };
            let kind = match rec.get("name") {
                Some(Value::Scalar(ScalarValue::String(s))) => s.as_str(),
                _ => "",
            };
            let is_default = self
                .defaults
                .iter()
                .any(|((t, _), &v)| t == tel && v == idx as i32);
            let star = if is_default { "*" } else { " " };
            let _ = writeln!(
                out,
                "{idx:<4}{star} {tel:<10} {kind} (used for antenna types any)"
            );
            if verbose {
                let _ = writeln!(out, "{rec:?}");
            }
        }
        out
    }

    /// Create an `AntennaResponses` table inside `imdir` from response `.im` filenames.
    pub fn createantresp(
        &self,
        imdir: &Path,
        starttime: &str,
        bandnames: &[String],
        bandminfreq: &[String],
        bandmaxfreq: &[String],
    ) -> Result<usize, VoltagePatternError> {
        create_antenna_responses(imdir, starttime, bandnames, bandminfreq, bandmaxfreq)
    }

    /// Look up a response image path for the given observatory and observing parameters.
    #[allow(clippy::too_many_arguments)]
    pub fn getrespimagename(
        &self,
        telescope: &str,
        starttime: &str,
        frequency: &str,
        functype: &str,
        anttype: &str,
        azimuth: &str,
        elevation: &str,
        rectype: &str,
        beamnumber: i32,
    ) -> Result<String, VoltagePatternError> {
        let rows: Vec<AntennaResponseRow> = if let Some(reg) = self.antresp_tables.get(telescope) {
            reg.rows.clone()
        } else if let Some(path) = observatory_antenna_responses_path(telescope) {
            read_antenna_responses(&path)?
        } else {
            return Err(VoltagePatternError::read(format!(
                "no AntennaResponses table available for telescope {telescope}"
            )));
        };

        let t = (!starttime.trim().is_empty())
            .then(|| parse_epoch_seconds(starttime))
            .transpose()?;
        let f = (!frequency.trim().is_empty())
            .then(|| parse_freq_hz(frequency))
            .transpose()?;
        let ft = if functype.trim().is_empty() || functype.eq_ignore_ascii_case("ANY") {
            None
        } else {
            Some(AntennaFunctionType::parse(functype)?)
        };
        let rad = Unit::new("rad").expect("rad");
        let az = Quantity::read(azimuth)
            .map_err(VoltagePatternError::read)?
            .get_value_in(&rad)
            .map_err(VoltagePatternError::read)?;
        let el = Quantity::read(elevation)
            .map_err(VoltagePatternError::read)?
            .get_value_in(&rad)
            .map_err(VoltagePatternError::read)?;

        let Some((row, sb)) = lookup_response_image(
            &rows,
            telescope,
            t,
            f,
            ft,
            anttype,
            Some([az, el]),
            rectype,
            beamnumber,
        ) else {
            return Err(VoltagePatternError::read(format!(
                "no matching response image for {telescope} {anttype} at {frequency}"
            )));
        };
        row.function_name
            .get(sb)
            .cloned()
            .ok_or_else(|| VoltagePatternError::read("subband image missing"))
    }

    fn push_definition(&mut self, telescope: &str, anttype: String, rec: RecordValue) {
        let idx = self.vplist.len() as i32;
        self.vplist.push(rec);
        self.defaults.insert((telescope.to_string(), anttype), idx);
    }
}

fn resolve_telescope_name(telescope: &str, othertelescope: &str) -> String {
    if telescope.eq_ignore_ascii_case("OTHER") && !othertelescope.trim().is_empty() {
        othertelescope.trim().to_string()
    } else {
        telescope.trim().to_string()
    }
}

fn build_radial_common_fields(
    opts: &VpRadialOptions,
    tel: &str,
    name: &str,
    is_vp: i32,
) -> Result<RecordValue, VoltagePatternError> {
    let squint_dir = if opts.squintdir.trim().is_empty() {
        MDirection::from_angles(0.0, 0.0, DirectionRef::J2000)
    } else {
        let [lon, lat] = parse_direction_azel_rad(&opts.squintdir)?;
        MDirection::from_angles(lon, lat, DirectionRef::J2000)
    };
    let squint_freq = if opts.squintreffreq.trim().is_empty() {
        quantity_record(1.0, "GHz")
    } else {
        parse_quantity_record(&opts.squintreffreq)?
    };
    let pa = if opts.paincrement.trim().is_empty() {
        quantity_record(720.0, "deg")
    } else {
        parse_quantity_record(&opts.paincrement)?
    };
    let maxrad = if opts.maxrad.trim().is_empty() {
        quantity_record(0.8, "deg")
    } else {
        parse_quantity_record(&opts.maxrad)?
    };
    let reffreq = if opts.reffreq.trim().is_empty() {
        quantity_record(1.0, "GHz")
    } else {
        parse_quantity_record(&opts.reffreq)?
    };
    let isthisvp = opts.isthispb.eq_ignore_ascii_case("VP");
    Ok(RecordValue::new(vec![
        RecordField::new("dopb", ScalarValue::Bool(opts.dopb).into()),
        RecordField::new("dosquint", ScalarValue::Bool(opts.dosquint).into()),
        RecordField::new("isVP", ScalarValue::Int32(is_vp).into()),
        RecordField::new("isthisvp", ScalarValue::Bool(isthisvp).into()),
        RecordField::new("maxrad", maxrad.into()),
        RecordField::new("name", ScalarValue::String(name.to_string()).into()),
        RecordField::new("paincrement", pa.into()),
        RecordField::new("reffreq", reffreq.into()),
        RecordField::new("squintdir", direction_to_record(&squint_dir).into()),
        RecordField::new("squintreffreq", squint_freq.into()),
        RecordField::new("telescope", ScalarValue::String(tel.to_string()).into()),
        RecordField::new(
            "usesymmetricbeam",
            ScalarValue::Bool(opts.usesymmetricbeam).into(),
        ),
    ]))
}

fn canned_vp_record(telescope: &str) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new(
            "commonpb",
            ScalarValue::String(telescope.to_string()).into(),
        ),
        RecordField::new("dopb", ScalarValue::Bool(true).into()),
        RecordField::new("dosquint", ScalarValue::Bool(false).into()),
        RecordField::new("isVP", ScalarValue::Int32(1).into()),
        RecordField::new("name", ScalarValue::String("COMMONPB".into()).into()),
        RecordField::new("paincrement", quantity_record(10.0, "deg").into()),
        RecordField::new(
            "telescope",
            ScalarValue::String(telescope.to_string()).into(),
        ),
        RecordField::new("usesymmetricbeam", ScalarValue::Bool(false).into()),
    ])
}

fn antresp_to_image_record(row: &AntennaResponseRow, sb: usize, dopb: bool) -> RecordValue {
    let channel = row.function_channel.get(sb).copied().unwrap_or(0);
    let fmin = row.subband_min_freq_hz.get(sb).copied().unwrap_or(0.0);
    let fmax = row.subband_max_freq_hz.get(sb).copied().unwrap_or(0.0);
    let nom = row.nominal_freq_hz.get(sb).copied().unwrap_or(0.0);
    let path = row.function_name.get(sb).cloned().unwrap_or_default();
    let ftype = row.function_type.get(sb).copied().unwrap_or(2);
    let mut fields = vec![RecordField::new(
        "channel",
        ScalarValue::Int32(channel).into(),
    )];
    if ftype == AntennaFunctionType::Vp as i32 {
        fields.push(RecordField::new(
            "realimage",
            ScalarValue::String(path).into(),
        ));
    } else {
        fields.push(RecordField::new(
            "compleximage",
            ScalarValue::String(path).into(),
        ));
    }
    fields.push(RecordField::new("dopb", ScalarValue::Bool(dopb).into()));
    fields.push(RecordField::new("isVP", ScalarValue::Int32(8).into()));
    fields.push(RecordField::new("isthisvp", ScalarValue::Bool(true).into()));
    fields.push(RecordField::new(
        "maxvalidfreq",
        ScalarValue::Float64(fmax).into(),
    ));
    fields.push(RecordField::new(
        "minvalidfreq",
        ScalarValue::Float64(fmin).into(),
    ));
    fields.push(RecordField::new(
        "name",
        ScalarValue::String("IMAGE".into()).into(),
    ));
    fields.push(RecordField::new(
        "reffreq",
        ScalarValue::Float64(nom).into(),
    ));
    fields.push(RecordField::new(
        "telescope",
        ScalarValue::String(row.name.clone()).into(),
    ));
    RecordValue::new(fields)
}

fn row_matches(
    row: &AntennaResponseRow,
    telescope: &str,
    t: Option<f64>,
    f: Option<f64>,
    d: Option<[f64; 2]>,
) -> Option<usize> {
    if !row.name.eq_ignore_ascii_case(telescope) {
        return None;
    }
    if let Some(time) = t
        && row.start_time_s > time
    {
        return None;
    }
    if let Some([az, el]) = d {
        let min_el = row.valid_center_min_rad[1];
        let max_el = row.valid_center_max_rad[1];
        if el < min_el - 1e-9 || el > max_el + 1e-9 {
            return None;
        }
        let _ = az;
    }
    if let Some(freq) = f {
        return row
            .subband_min_freq_hz
            .iter()
            .zip(row.subband_max_freq_hz.iter())
            .position(|(&lo, &hi)| freq >= lo && freq <= hi);
    }
    Some(0)
}

fn match_antenna_type(ant: &str, known_types: &[String]) -> String {
    let mut best: Option<&str> = None;
    for candidate in known_types {
        if !candidate.is_empty()
            && ant.starts_with(candidate.as_str())
            && best.is_none_or(|b| candidate.len() > b.len())
        {
            best = Some(candidate.as_str());
        }
    }
    if let Some(matched) = best {
        return matched.to_string();
    }
    let alpha: String = ant
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    if alpha.is_empty() {
        ant.to_string()
    } else {
        alpha
    }
}

fn quantity_record(value: f64, unit: &str) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("unit", ScalarValue::String(unit.to_string()).into()),
        RecordField::new("value", ScalarValue::Float64(value).into()),
    ])
}

fn parse_quantity_record(text: &str) -> Result<RecordValue, VoltagePatternError> {
    let q = Quantity::read(text).map_err(VoltagePatternError::read)?;
    Ok(quantity_record(q.value(), q.unit().name()))
}

fn f64_array_value(vals: &[f64]) -> Value {
    Value::Array(ArrayValue::Float64(
        ArrayD::from_shape_vec(vec![vals.len()], vals.to_vec()).expect("1D f64 array"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_vp_indices_follow_list_order_across_telescopes() {
        let mut vp = VpManager::new();
        let mut beams = Vec::new();
        for (telescope, dish) in [("ALMA", "11m"), ("VLA", "25m"), ("ALMA", "12m")] {
            let opts = VpRadialOptions {
                telescope: telescope.into(),
                ..VpRadialOptions::default()
            };
            beams.push(vp.setpbairy(&opts, dish, "0.75m").unwrap());
        }
        vp.setuserdefault(0, "ALMA", "DV").unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let saved = tmp.path().join("saved.tab");
        vp.saveastable(&saved).unwrap();
        let moved = tmp.path().join("moved.tab");
        std::fs::rename(saved, &moved).unwrap();

        let root = Table::open(TableOptions::new(&moved)).unwrap();
        assert_eq!(root.row_count(), beams.len());
        for (row, expected) in [0, 1, 2].into_iter().enumerate() {
            assert_eq!(
                root.row_accessor().scalar_cell(row, "antenna").unwrap(),
                &ScalarValue::Int32(expected)
            );
        }
        // A bare name would resolve against CASA's working directory.
        assert_eq!(
            root.keywords().get("VPLIST_DEFAULTS"),
            Some(&Value::table_ref("././VPLIST_DEFAULTS"))
        );
        let mut loaded = VpManager::new();
        loaded.loadfromtable(&moved).unwrap();
        assert_eq!(
            loaded.getvp("ALMA", "DV", "", "", "").unwrap().as_ref(),
            Some(&beams[0])
        );
        assert_eq!(
            loaded.getvp("ALMA", "", "", "", "").unwrap().as_ref(),
            Some(&beams[2])
        );
    }

    #[test]
    fn vpmanager_canned_airy_save_load_and_antresp_workflow() {
        let mut vp = VpManager::new();
        assert!(vp.summarizevps(false).contains("VLA: POLYNOMIAL"));

        let vla = vp
            .getvp(
                "VLA",
                "",
                "1999/07/24/10:00:00",
                "TOPO 30GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            vla.get("commonpb"),
            Some(&Value::Scalar(ScalarValue::String("VLA".into())))
        );
        assert_eq!(
            vp.numvps(
                "VLA",
                "1999/07/24/10:00:00",
                "TOPO 30GHz",
                "AZEL 30deg 60deg"
            )
            .unwrap(),
            1
        );

        let opts = VpRadialOptions {
            telescope: "ALMA".into(),
            maxrad: "1.784deg".into(),
            reffreq: "1.0GHz".into(),
            ..VpRadialOptions::default()
        };
        vp.setpbairy(&opts, "11m", "0.75m").unwrap();
        let id1 = vp.getuserdefault("ALMA", "");
        assert_eq!(id1, 0);
        vp.setpbairy(&opts, "12m", "1.0m").unwrap();
        let id2 = vp.getuserdefault("ALMA", "");
        vp.setuserdefault(id1, "ALMA", "DV").unwrap();
        vp.setuserdefault(id2, "ALMA", "PM").unwrap();

        let dv = vp
            .getvp(
                "ALMA",
                "DV",
                "2009/07/24/10:00:00",
                "TOPO 100GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            dv.get("name"),
            Some(&Value::Scalar(ScalarValue::String("AIRY".into())))
        );
        let types = vp.getanttypes("ALMA", "", "", "").unwrap();
        assert!(types.contains(&"".to_string()));
        assert!(types.contains(&"DV".to_string()));
        vp.setuserdefault(-2, "ALMA", "").unwrap();
        assert!(
            !vp.getanttypes("ALMA", "", "", "")
                .unwrap()
                .contains(&"".to_string())
        );

        // saveastable / loadfromtable roundtrip
        let tmp = tempfile::tempdir().unwrap();
        let saved = tmp.path().join("mydefs.tab");
        vp.saveastable(&saved).unwrap();
        vp.reset();
        vp.loadfromtable(&saved).unwrap();
        let pm = vp.getvp("ALMA", "PM", "", "", "").unwrap().unwrap();
        assert_eq!(
            pm.get("name"),
            Some(&Value::Scalar(ScalarValue::String("AIRY".into())))
        );

        // createantresp + setpbantresptable + getvps + numvps
        let resp_dir = tmp.path().join("resp");
        std::fs::create_dir(&resp_dir).unwrap();
        assert!(
            vp.createantresp(
                &resp_dir,
                "2011-02-02-12:00",
                &["b1".into(), "b2".into()],
                &["80GHz".into(), "110GHz".into()],
                &["110GHz".into(), "230GHz".into()],
            )
            .is_err()
        );
        for ant in ["DV", "DA", "PM"] {
            for (f1, f2, f3) in [("80.", "100.", "110."), ("110.", "200.", "230.")] {
                std::fs::write(
                    resp_dir.join(format!(
                        "ALMA_0_{ant}__0._0._360._0._45._90._{f1}_{f2}_{f3}_GHz_ticra2007_EFP.im"
                    )),
                    b"",
                )
                .unwrap();
            }
        }
        // Faulty band lower edge fails
        assert!(
            vp.createantresp(
                &resp_dir,
                "2011-02-02-12:00",
                &["b1".into(), "b2".into()],
                &["83GHz".into(), "110GHz".into()],
                &["110GHz".into(), "230GHz".into()],
            )
            .is_err()
        );
        let created = vp
            .createantresp(
                &resp_dir,
                "2011-02-02-12:00",
                &["b1".into(), "b2".into()],
                &["80GHz".into(), "110GHz".into()],
                &["110GHz".into(), "230GHz".into()],
            )
            .unwrap();
        assert_eq!(created, 3);

        vp.reset();
        vp.setpbantresptable("ALMA", "", true, &resp_dir.join("AntennaResponses"))
            .unwrap();
        assert_eq!(
            vp.numvps(
                "ALMA",
                "2012/01/01/00:00",
                "TOPO 100GHz",
                "AZEL 30deg 60deg"
            )
            .unwrap(),
            3
        );
        assert_eq!(
            vp.numvps(
                "ALMA",
                "2012/01/01/00:00",
                "TOPO 1000GHz",
                "AZEL 30deg 60deg"
            )
            .unwrap(),
            0
        );
        let beams = vp
            .getvps(
                "ALMA",
                &["DV15".into(), "DA45".into(), "PM02".into()],
                "2012/01/01/00:00",
                "2012/01/01/01:00",
                "TOPO 100GHz",
                "TOPO 101GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap();
        assert!(beams.get("uniquebeam_2").is_some());
        let missing = vp
            .getvps(
                "ALMA",
                &["DV15".into(), "XY45".into()],
                "2012/01/01/00:00",
                "2012/01/01/01:00",
                "TOPO 100GHz",
                "TOPO 101GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap();
        assert!(missing.is_empty());
        assert!(
            vp.getrespimagename(
                "ALMA2",
                "2011/01/01/10:00",
                "100GHz",
                "AIF",
                "DV",
                "0deg",
                "0deg",
                "",
                0
            )
            .is_err()
        );
    }
}
