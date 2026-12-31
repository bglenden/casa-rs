// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stateful CASA `vpmanager` engine (`VpManager`).

use std::borrow::Cow;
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
    matching_antenna_types, observatory_antenna_responses_path, parse_direction,
    parse_epoch_seconds, parse_freq_measure, read_antenna_responses, resolve_obs_azel_rad,
    resolve_obs_topo_freq_hz,
};
use super::{VoltagePatternError, VoltagePatternTable};

/// Built-in CASA telescopes and their canned PB classes (`tel_and_anttype` -> `-1`).
const CANNED_TELESCOPES: [(&str, &str); 41] = [
    ("ACA", "AIRY"),
    ("ALMA", "AIRY"),
    ("ALMASD", "AIRY"),
    ("ATA", "AIRY"),
    ("ATCA", "INVERSE POLYNOMIAL"),
    ("ATCA_16", "INVERSE POLYNOMIAL"),
    ("ATCA_C", "INVERSE POLYNOMIAL"),
    ("ATCA_C_RI", "NUMERIC"),
    ("ATCA_K", "INVERSE POLYNOMIAL"),
    ("ATCA_L1", "INVERSE POLYNOMIAL"),
    ("ATCA_L2", "POLYNOMIAL"),
    ("ATCA_L3", "POLYNOMIAL"),
    ("ATCA_Q", "INVERSE POLYNOMIAL"),
    ("ATCA_S", "INVERSE POLYNOMIAL"),
    ("ATCA_W", "INVERSE POLYNOMIAL"),
    ("ATCA_X", "INVERSE POLYNOMIAL"),
    ("EVLA", "POLYNOMIAL"),
    ("GBT", "POLYNOMIAL"),
    ("GMRT", "NUMERIC"),
    ("HATCREEK", "GAUSSIAN"),
    ("IRAM30M", "AIRY"),
    ("IRAMPDB", "AIRY"),
    ("NGVLA", "AIRY"),
    ("NRAO12M", "NUMERIC"),
    ("OVRO", "NUMERIC"),
    ("SMA", "NUMERIC"),
    ("UNKNOWN", "NUMERIC"),
    ("VLA", "POLYNOMIAL"),
    ("VLA_2NULL", "AIRY"),
    ("VLA_4", "AIRY"),
    ("VLA_C", "AIRY"),
    ("VLA_INVERSE", "INVERSE POLYNOMIAL"),
    ("VLA_K", "AIRY"),
    ("VLA_L", "AIRY"),
    ("VLA_NVSS", "AIRY"),
    ("VLA_P", "AIRY"),
    ("VLA_Q", "AIRY"),
    ("VLA_U", "AIRY"),
    ("VLA_X", "AIRY"),
    ("WSRT", "COSINE POLYNOMIAL"),
    ("WSRT_LOW", "COSINE POLYNOMIAL"),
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

/// Stateful voltage-pattern & primary-beam manager matching CASA's `vpmanager`.
#[derive(Debug, Clone)]
pub struct VpManager {
    vplist: Vec<RecordValue>,
    defaults: BTreeMap<(String, String), i32>,
    antresp_cache: BTreeMap<PathBuf, Vec<AntennaResponseRow>>,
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
            antresp_cache: BTreeMap::new(),
        };
        mgr.reset();
        mgr
    }

    /// Reinitialize the VP database, clearing all user VPs and restoring canned defaults.
    pub fn reset(&mut self) {
        self.vplist.clear();
        self.defaults.clear();
        self.antresp_cache.clear();
        for (tel, _) in CANNED_TELESCOPES {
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
        self.push_definition(&tel, dopb, rec.clone())?;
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
        rec.upsert("isthisvp", ScalarValue::Bool(false).into());
        let dish = if dishdiam.trim().is_empty() {
            quantity_record(25.0, "m")
        } else {
            parse_quantity_record(dishdiam)?
        };
        let blockage = if blockagediam.trim().is_empty() {
            quantity_record(2.5, "m")
        } else {
            parse_quantity_record(blockagediam)?
        };
        rec.upsert("dishdiam", dish.into());
        rec.upsert("blockagediam", blockage.into());
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        let q = if halfwidth.trim().is_empty() {
            Quantity::new(0.5, "deg").map_err(VoltagePatternError::read)?
        } else {
            Quantity::read(halfwidth).map_err(VoltagePatternError::read)?
        };
        if !q.value().is_finite() {
            return Err(VoltagePatternError::read(format!(
                "non-finite halfwidth {halfwidth:?}"
            )));
        }
        let is_pb = opts.isthispb.eq_ignore_ascii_case("PB");
        let value = if is_pb { q.value() * 0.5 } else { q.value() };
        rec.upsert("halfwidth", quantity_record(value, q.unit().name()).into());
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        self.push_definition(&tel, opts.dopb, rec.clone())?;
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
        self.push_definition(&tel, dopb, rec.clone())?;
        Ok(rec)
    }

    /// Register an `AntennaResponses` lookup table for `telescope` as a `REFERENCE` entry.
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
        let rec = RecordValue::new(vec![
            RecordField::new(
                "antresppath",
                ScalarValue::String(antresppath.to_string_lossy().into_owned()).into(),
            ),
            RecordField::new("dopb", ScalarValue::Bool(dopb).into()),
            RecordField::new("isVP", ScalarValue::Int32(0).into()),
            RecordField::new("name", ScalarValue::String("REFERENCE".into()).into()),
            RecordField::new("telescope", ScalarValue::String(tel.clone()).into()),
        ]);
        self.push_definition(&tel, dopb, rec)?;
        self.antresp_cache.insert(antresppath.to_path_buf(), rows);
        Ok(true)
    }

    /// Set (or remove when `vplistnum == -2`) the default VP entry for `(telescope, anttype)`.
    ///
    /// # Errors
    /// Returns an error if `vplistnum` is `< -2`, `>= vplist.len()`, or names a VP for a different telescope.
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
        if let Some(rec_tel) = record_str(&self.vplist[idx], "telescope") {
            let (rec_tel_base, _) = rec_tel.split_once(' ').unwrap_or((rec_tel, ""));
            if rec_tel_base != telescope {
                return Err(VoltagePatternError::read(format!(
                    "entry {vplistnum} does not point to a valid VP for {telescope}"
                )));
            }
        }
        self.vplist[idx].upsert("dopb", ScalarValue::Bool(true).into());
        self.defaults.insert(key, idx as i32);
        Ok(true)
    }

    /// Get the active VP index for `(telescope, anttype)`, falling back to global `(telescope, "")`, or `-2` if unset.
    pub fn getuserdefault(&self, telescope: &str, anttype: &str) -> i32 {
        if let Some(&idx) = self
            .defaults
            .get(&(telescope.to_string(), anttype.to_string()))
        {
            return idx;
        }
        if !anttype.is_empty()
            && let Some(&idx) = self.defaults.get(&(telescope.to_string(), String::new()))
        {
            return idx;
        }
        -2
    }

    /// List available antenna types for `telescope` (from user defaults or active `AntennaResponses`).
    pub fn getanttypes(
        &self,
        telescope: &str,
        obstime: &str,
        freq: &str,
        obsdirection: &str,
    ) -> Result<Vec<String>, VoltagePatternError> {
        let global = self
            .defaults
            .get(&(telescope.to_string(), String::new()))
            .copied()
            .unwrap_or(-2);
        if global == -1 {
            return Ok(vec![String::new()]);
        }
        if global >= 0
            && let Some(rec) = self.vplist.get(global as usize)
            && is_reference_record(rec)
        {
            let rows = self.resolve_reference_rows(rec)?;
            let query = parse_obs_query(telescope, obstime, freq, obsdirection)?;
            return Ok(matching_antenna_types(
                &rows,
                telescope,
                query.time_s,
                query.freq_hz,
                query.azel,
            )
            .into_iter()
            .collect());
        }
        let mut types = BTreeSet::new();
        for (tel, ant) in self.defaults.keys() {
            if tel == telescope {
                types.insert(ant.clone());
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
        let types = self.getanttypes(telescope, obstime, freq, obsdirection)?;
        i32::try_from(types.len()).map_err(VoltagePatternError::read)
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
        let idx = self.getuserdefault(telescope, antennatype);
        if idx == -2 {
            return Ok(None);
        }
        if idx == -1 {
            return Ok(Some(canned_vp_record(telescope, false)));
        }
        let Some(rec) = self.vplist.get(idx as usize) else {
            return Ok(None);
        };
        if !is_reference_record(rec) {
            return Ok(Some(rec.clone()));
        }
        let rows = self.resolve_reference_rows(rec)?;
        let query = parse_obs_query(telescope, obstime, freq, obsdirection)?;
        let dopb = match rec.get("dopb") {
            Some(Value::Scalar(ScalarValue::Bool(b))) => *b,
            _ => true,
        };
        let Some((row, sb)) = lookup_response_image(
            &rows,
            telescope,
            query.time_s,
            query.freq_hz,
            None,
            antennatype,
            query.azel,
            "",
            0,
        ) else {
            return Ok(None);
        };
        Ok(antresp_to_record(row, sb, dopb))
    }

    /// Resolve unique beams for a list of antenna names (`uniquebeam_0`, ..., `beamindex`),
    /// returning an empty record if any antenna cannot be resolved or changes over time.
    #[allow(clippy::too_many_arguments)]
    pub fn getvps(
        &self,
        telescope: &str,
        antennas: &[String],
        obstimestart: &str,
        obstimeend: &str,
        minfreq: &str,
        maxfreq: &str,
        obsdirection: &str,
    ) -> Result<RecordValue, VoltagePatternError> {
        if antennas.is_empty() || (antennas.len() == 1 && antennas[0].is_empty()) {
            return Ok(RecordValue::default());
        }
        let check_time_dep = if !obstimestart.trim().is_empty() && !obstimeend.trim().is_empty() {
            let t0 = parse_epoch_seconds(obstimestart)?;
            let t1 = parse_epoch_seconds(obstimeend)?;
            t0 < t1
        } else {
            false
        };
        let second_freq = if maxfreq.trim().is_empty() {
            minfreq
        } else {
            maxfreq
        };
        let freqs = [minfreq, second_freq];
        let mut known_set: BTreeSet<String> = self
            .getanttypes(telescope, obstimestart, minfreq, obsdirection)?
            .into_iter()
            .collect();
        if second_freq != minfreq {
            known_set.extend(self.getanttypes(
                telescope,
                obstimestart,
                second_freq,
                obsdirection,
            )?);
        }
        let known_types: Vec<String> = known_set.into_iter().collect();

        let mut unique_beams: Vec<RecordValue> = Vec::new();
        let mut beam_pairs: Vec<i32> = Vec::with_capacity(antennas.len() * 2);

        for ant in antennas {
            let ant_type = match_antenna_type(ant, &known_types);
            for freq_s in freqs {
                let Some(vp) =
                    self.getvp(telescope, &ant_type, obstimestart, freq_s, obsdirection)?
                else {
                    return Ok(RecordValue::default());
                };
                if check_time_dep {
                    let vp_end =
                        self.getvp(telescope, &ant_type, obstimeend, freq_s, obsdirection)?;
                    if vp_end.as_ref() != Some(&vp) {
                        return Ok(RecordValue::default());
                    }
                }
                let pos =
                    if let Some(idx) = unique_beams.iter().position(|existing| existing == &vp) {
                        idx
                    } else {
                        unique_beams.push(vp);
                        unique_beams.len() - 1
                    };
                beam_pairs.push(i32::try_from(pos).map_err(VoltagePatternError::read)?);
            }
        }

        let mut fields = Vec::with_capacity(unique_beams.len() + 1);
        let beamindex =
            ArrayD::from_shape_vec(vec![antennas.len(), 2], beam_pairs).expect("beamindex matrix");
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
        if tablename.as_os_str().is_empty() {
            return Err(VoltagePatternError::read("tablename must not be empty"));
        }
        // CASA stores the zero-based VP list index in the Int antenna column.
        if self.vplist.len().saturating_sub(1) > i32::MAX as usize {
            return Err(VoltagePatternError::read("VP list index exceeds Int range"));
        }
        let root_schema = TableSchema::new(vec![
            ColumnSchema::scalar("telescope", PrimitiveType::String),
            ColumnSchema::scalar("antenna", PrimitiveType::Int32),
            ColumnSchema::record("pbdescription"),
        ])
        .map_err(VoltagePatternError::read)?;
        let mut root = Table::with_schema(root_schema);
        for (index, rec) in self.vplist.iter().enumerate() {
            let tel = record_str(rec, "telescope").unwrap_or("").to_string();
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

        root.keywords_mut()
            .upsert("VPLIST_DEFAULTS", Value::table_ref("././VPLIST_DEFAULTS"));

        // Build both tables completely before removing any pre-existing target.
        if let Ok(meta) = std::fs::symlink_metadata(tablename) {
            if meta.is_dir() {
                std::fs::remove_dir_all(tablename).map_err(VoltagePatternError::read)?;
            } else {
                std::fs::remove_file(tablename).map_err(VoltagePatternError::read)?;
            }
        }
        let defaults_dir = tablename.join("VPLIST_DEFAULTS");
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
        let loaded = vp_table.load_definitions_and_defaults()?;
        let mut new_defaults = BTreeMap::new();
        for (key, num) in loaded.defaults {
            let (tel, ant) = key.split_once(' ').unwrap_or((key.as_str(), ""));
            new_defaults.insert((tel.to_string(), ant.to_string()), num);
        }
        self.vplist = loaded.definitions;
        self.defaults = new_defaults;
        self.antresp_cache.clear();
        Ok(true)
    }

    /// Format a human-readable summary of internally and externally defined VPs.
    pub fn summarizevps(&self, verbose: bool) -> String {
        let mut out = String::from(
            "Voltage patterns internally defined in CASA (* = global default for this telescope):\n  Telescope: Class\n",
        );
        for (tel, class) in CANNED_TELESCOPES {
            let is_default = self
                .defaults
                .get(&(tel.to_string(), String::new()))
                .is_some_and(|&v| v == -1);
            let star = if is_default { "*" } else { " " };
            let _ = writeln!(out, " {star} {tel}: {class}");
        }
        out.push_str(
            "\nExternally defined voltage patterns (* = global default for this telescope):\n",
        );
        if self.vplist.is_empty() {
            out.push_str("\tNone\n");
            return out;
        }
        out.push_str("VP#     Tel        VP Type \n");
        for (idx, rec) in self.vplist.iter().enumerate() {
            let tel = record_str(rec, "telescope").unwrap_or("");
            let kind = record_str(rec, "name").unwrap_or("");
            let is_global_default = self
                .defaults
                .get(&(tel.to_string(), String::new()))
                .is_some_and(|&v| v == idx as i32);
            let star = if is_global_default { "*" } else { " " };
            if kind == "REFERENCE" {
                let path = record_str(rec, "antresppath").unwrap_or("");
                let _ = writeln!(out, "{idx:<4}{star} {tel:<10} {kind}: {path}");
            } else {
                let mut used_types = Vec::new();
                for ((t, ant), &v) in &self.defaults {
                    if t == tel && v == idx as i32 {
                        if ant.is_empty() {
                            used_types.push("any".to_string());
                        } else {
                            used_types.push(format!("\"{ant}\""));
                        }
                    }
                }
                let _ = writeln!(
                    out,
                    "{idx:<4}{star} {tel:<10} {kind} (used for antenna types {})",
                    used_types.join(", ")
                );
            }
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
        let rows: Cow<'_, [AntennaResponseRow]> =
            if let Some(ref_rec) = self.active_reference_record(telescope) {
                self.resolve_reference_rows(ref_rec)?
            } else if let Some(path) = observatory_antenna_responses_path(telescope) {
                Cow::Owned(read_antenna_responses(&path)?)
            } else {
                return Err(VoltagePatternError::read(format!(
                    "no AntennaResponses table available for telescope {telescope}"
                )));
            };

        let t = (!starttime.trim().is_empty())
            .then(|| parse_epoch_seconds(starttime))
            .transpose()?;
        let f = (!frequency.trim().is_empty())
            .then(|| parse_freq_measure(frequency))
            .transpose()?
            .map(|(hz, fref)| resolve_obs_topo_freq_hz(hz, fref, telescope, t, None));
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
        if !az.is_finite() || !el.is_finite() {
            return Err(VoltagePatternError::read(
                "azimuth and elevation must be finite",
            ));
        }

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

    fn push_definition(
        &mut self,
        telescope: &str,
        dopb: bool,
        rec: RecordValue,
    ) -> Result<(), VoltagePatternError> {
        let idx = i32::try_from(self.vplist.len()).map_err(VoltagePatternError::read)?;
        self.vplist.push(rec);
        if dopb {
            self.defaults
                .insert((telescope.to_string(), String::new()), idx);
        }
        Ok(())
    }

    fn active_reference_record(&self, telescope: &str) -> Option<&RecordValue> {
        let idx = self
            .defaults
            .get(&(telescope.to_string(), String::new()))
            .copied()?;
        let rec = self.vplist.get(usize::try_from(idx).ok()?)?;
        is_reference_record(rec).then_some(rec)
    }

    fn resolve_reference_rows(
        &self,
        rec: &RecordValue,
    ) -> Result<Cow<'_, [AntennaResponseRow]>, VoltagePatternError> {
        let path_str = record_str(rec, "antresppath").ok_or_else(|| {
            VoltagePatternError::read("REFERENCE record missing string antresppath")
        })?;
        let path = Path::new(path_str);
        if let Some(cached) = self.antresp_cache.get(path) {
            return Ok(Cow::Borrowed(cached.as_slice()));
        }
        Ok(Cow::Owned(read_antenna_responses(path)?))
    }
}

fn record_str<'a>(rec: &'a RecordValue, field: &str) -> Option<&'a str> {
    match rec.get(field) {
        Some(Value::Scalar(ScalarValue::String(s))) => Some(s.as_str()),
        _ => None,
    }
}

fn is_reference_record(rec: &RecordValue) -> bool {
    record_str(rec, "name") == Some("REFERENCE")
}

struct ObsQuery {
    time_s: Option<f64>,
    freq_hz: Option<f64>,
    azel: Option<[f64; 2]>,
}

fn parse_obs_query(
    telescope: &str,
    obstime: &str,
    freq: &str,
    obsdirection: &str,
) -> Result<ObsQuery, VoltagePatternError> {
    let time_s = (!obstime.trim().is_empty())
        .then(|| parse_epoch_seconds(obstime))
        .transpose()?;
    let dir = (!obsdirection.trim().is_empty())
        .then(|| parse_direction(obsdirection, DirectionRef::AZEL))
        .transpose()?;
    let azel = dir
        .as_ref()
        .map(|d| resolve_obs_azel_rad(d, telescope, time_s))
        .transpose()?;
    let freq_hz = (!freq.trim().is_empty())
        .then(|| parse_freq_measure(freq))
        .transpose()?
        .map(|(hz, fref)| resolve_obs_topo_freq_hz(hz, fref, telescope, time_s, dir.as_ref()));
    Ok(ObsQuery {
        time_s,
        freq_hz,
        azel,
    })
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
        parse_direction(&opts.squintdir, DirectionRef::J2000)?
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
    let isthisvp = !opts.isthispb.eq_ignore_ascii_case("PB");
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

fn canned_vp_record(telescope: &str, include_isthisvp: bool) -> RecordValue {
    let mut fields = vec![
        RecordField::new(
            "commonpb",
            ScalarValue::String(telescope.to_string()).into(),
        ),
        RecordField::new("dopb", ScalarValue::Bool(true).into()),
        RecordField::new("dosquint", ScalarValue::Bool(false).into()),
        RecordField::new("isVP", ScalarValue::Int32(1).into()),
    ];
    if include_isthisvp {
        fields.push(RecordField::new(
            "isthisvp",
            ScalarValue::Bool(false).into(),
        ));
    }
    fields.extend([
        RecordField::new("name", ScalarValue::String("COMMONPB".into()).into()),
        RecordField::new("paincrement", quantity_record(10.0, "deg").into()),
        RecordField::new(
            "telescope",
            ScalarValue::String(telescope.to_string()).into(),
        ),
        RecordField::new("usesymmetricbeam", ScalarValue::Bool(false).into()),
    ]);
    RecordValue::new(fields)
}

fn antresp_to_record(row: &AntennaResponseRow, sb: usize, dopb: bool) -> Option<RecordValue> {
    let ftype = row
        .function_type
        .get(sb)
        .copied()
        .and_then(AntennaFunctionType::from_code)?;
    match ftype {
        AntennaFunctionType::Na | AntennaFunctionType::Aif => return None,
        AntennaFunctionType::VpMan => return Some(canned_vp_record(&row.name, true)),
        AntennaFunctionType::Efp | AntennaFunctionType::Vp | AntennaFunctionType::Internal => {}
    }
    let channel = row.function_channel.get(sb).copied().unwrap_or(0);
    let fmin = row.subband_min_freq_hz.get(sb).copied().unwrap_or(0.0);
    let fmax = row.subband_max_freq_hz.get(sb).copied().unwrap_or(0.0);
    let nom = row.nominal_freq_hz.get(sb).copied().unwrap_or(0.0);
    let path = row.function_name.get(sb).cloned().unwrap_or_default();
    let image_field = if ftype == AntennaFunctionType::Vp {
        "realimage"
    } else {
        "compleximage"
    };
    Some(RecordValue::new(vec![
        RecordField::new("channel", ScalarValue::Int32(channel).into()),
        RecordField::new(image_field, ScalarValue::String(path).into()),
        RecordField::new("dopb", ScalarValue::Bool(dopb).into()),
        RecordField::new("isVP", ScalarValue::Int32(8).into()),
        RecordField::new("isthisvp", ScalarValue::Bool(true).into()),
        RecordField::new("maxvalidfreq", ScalarValue::Float64(fmax).into()),
        RecordField::new("minvalidfreq", ScalarValue::Float64(fmin).into()),
        RecordField::new("name", ScalarValue::String("IMAGE".into()).into()),
        RecordField::new("reffreq", ScalarValue::Float64(nom).into()),
        RecordField::new("telescope", ScalarValue::String(row.name.clone()).into()),
    ]))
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
    if !q.value().is_finite() {
        return Err(VoltagePatternError::read(format!(
            "non-finite quantity {text:?}"
        )));
    }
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
        assert!(
            vp.getanttypes(
                "ALMA",
                "2012/01/01/00:00",
                "TOPO 1000GHz",
                "AZEL 30deg 60deg"
            )
            .unwrap()
            .is_empty()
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

    #[test]
    fn antresp_function_types_and_getvps_time_change_handling() {
        let make_row = |beam_id, start_time_s, ftypes: Vec<i32>, fnames: Vec<&str>| {
            let n = ftypes.len();
            AntennaResponseRow {
                beam_id,
                name: "ALMA".into(),
                beam_number: 0,
                start_time_s,
                antenna_type: "DV".into(),
                receiver_type: String::new(),
                num_subbands: n as i32,
                band_name: vec!["b1".into(); n],
                subband_min_freq_hz: vec![80e9; n],
                subband_max_freq_hz: vec![110e9; n],
                center_rad: [0.0, 0.0],
                center_ref: DirectionRef::AZEL.casacore_code(),
                valid_center_min_rad: [0.0, 0.0],
                valid_center_max_rad: [std::f64::consts::TAU, std::f64::consts::FRAC_PI_2],
                function_type: ftypes,
                function_name: fnames.into_iter().map(String::from).collect(),
                function_channel: vec![0; n],
                nominal_freq_hz: vec![95e9; n],
                response_rotation_offset_deg: vec![0.0; n],
            }
        };
        let row = make_row(
            0,
            0.0,
            vec![
                AntennaFunctionType::Na as i32,
                AntennaFunctionType::Aif as i32,
                AntennaFunctionType::VpMan as i32,
                AntennaFunctionType::Vp as i32,
            ],
            vec!["na", "aif.im", "", "vp.im"],
        );
        assert!(antresp_to_record(&row, 0, true).is_none());
        assert!(antresp_to_record(&row, 1, true).is_none());
        assert_eq!(
            record_str(&antresp_to_record(&row, 2, true).unwrap(), "name"),
            Some("COMMONPB")
        );
        assert_eq!(
            record_str(&antresp_to_record(&row, 3, true).unwrap(), "realimage"),
            Some("vp.im")
        );

        // Time-changing beam between obstimestart and obstimeend returns empty.
        let mut mgr = VpManager::new();
        let fake_path = PathBuf::from("/virtual/AntennaResponses");
        let t1 = parse_epoch_seconds("2012/01/01/00:00").unwrap();
        let t2 = parse_epoch_seconds("2012/01/01/02:00").unwrap();
        let r1 = make_row(
            0,
            t1,
            vec![AntennaFunctionType::Efp as i32],
            vec!["early.im"],
        );
        let r2 = make_row(
            1,
            t2,
            vec![AntennaFunctionType::Efp as i32],
            vec!["late.im"],
        );
        mgr.antresp_cache.insert(fake_path.clone(), vec![r1, r2]);
        let ref_rec = RecordValue::new(vec![
            RecordField::new(
                "antresppath",
                ScalarValue::String(fake_path.to_string_lossy().into_owned()).into(),
            ),
            RecordField::new("dopb", ScalarValue::Bool(true).into()),
            RecordField::new("isVP", ScalarValue::Int32(0).into()),
            RecordField::new("name", ScalarValue::String("REFERENCE".into()).into()),
            RecordField::new("telescope", ScalarValue::String("ALMA".into()).into()),
        ]);
        mgr.push_definition("ALMA", true, ref_rec).unwrap();

        let stable = mgr
            .getvps(
                "ALMA",
                &["DV01".into()],
                "2012/01/01/00:30",
                "2012/01/01/01:30",
                "TOPO 100GHz",
                "TOPO 100GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap();
        assert!(stable.get("uniquebeam_0").is_some());
        let changed = mgr
            .getvps(
                "ALMA",
                &["DV01".into()],
                "2012/01/01/00:30",
                "2012/01/01/03:00",
                "TOPO 100GHz",
                "TOPO 100GHz",
                "AZEL 30deg 60deg",
            )
            .unwrap();
        assert!(changed.is_empty());
    }
}
