// SPDX-License-Identifier: LGPL-3.0-or-later
//! Relational merge of raw `ASDM_*` subtables across MSv2 inputs (#2765).
//!
//! Produces a single consistent set of conventional `ASDM_*` subtables by:
//! - Inventorying all 74 upstream CASA ASDM tables (71 from `ASDMTables.cc` /
//!   `Name2Table.cc` plus 3 legacy tables and column variants from
//!   `asdmCasaSaxHandler.cc`) across 36 identifier domains (28 `Tag` domains
//!   and 8 integer-ID domains).
//! - Deduplicating genuinely shared entities across distinct input namespaces
//!   via topological ordering and strongly-connected-component partition
//!   refinement (handling self-references, swapped tag numbers, polymorphic
//!   tags, and the `SpectralWindow <-> Doppler <-> Source` cycle), while never
//!   collapsing distinct entities within a single input or opaque zero-payload
//!   tables (`ASDM_OBSERVATION`, legacy `ASDM_BEAM`).
//! - Remapping colliding local tags and integer IDs across all scalar and
//!   array reference columns, preserving cross-table joins even when optional
//!   parent tables (such as `ASDM_SPECTRALWINDOW` in W49A/M100 or
//!   `ASDM_CALDATA`/`ASDM_CALREDUCTION` in M100) are absent from all inputs.
//! - Retaining complete row-level provenance (`CASA_RS_ASDM_PROVENANCE` v2
//!   record on MAIN plus `CASA_RS_ASDM_PROVENANCE_ROWS` subtable) and
//!   losslessly migrating legacy 1.1 separated inputs (`CASA_RS_INPUT_*_ASDM_*`)
//!   and composing repeated merges of v2 outputs.
//! - Rejecting unrecognized `ASDM_*` tables, incompatible schemas, unresolved
//!   references, duplicate/conflicting primary keys, non-local/linked/nested
//!   tables, and malformed provenance before publication.
//! - Doing zero work and allocating zero buffers when no input carries ASDM
//!   tables or provenance.

mod canonical;
mod merge;
mod provenance;
mod registry;

use std::path::Path;

use casa_core::RecordValue;
use casa_observation::ObservationError;

use super::{Loss, inputs::Input, memory::Ledger, msv2_ancillary::Msv2InputMapping};
use crate::SubtableId;
use crate::observation_io::update::request_error;

/// MAIN record keyword recording merged ASDM input and provenance metadata.
pub const ASDM_PROVENANCE_KEYWORD: &str = "CASA_RS_ASDM_PROVENANCE";

/// MAIN table-reference keyword and local subtable name holding row-level ASDM provenance.
pub const ASDM_PROVENANCE_ROWS_TABLE: &str = "CASA_RS_ASDM_PROVENANCE_ROWS";

/// Whether a keyword denotes a raw conventional `ASDM_*` subtable.
#[must_use]
pub fn is_raw_asdm_table(name: &str) -> bool {
    name.starts_with("ASDM_")
        && name.len() > 5
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

/// Whether a keyword denotes a legacy 1.1 separated per-input ASDM table
/// (`CASA_RS_INPUT_<n>_ASDM_<NAME>`).
#[must_use]
pub fn is_separated_asdm_table(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("CASA_RS_INPUT_") else {
        return false;
    };
    let Some((digits, suffix)) = rest.split_once('_') else {
        return false;
    };
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && is_raw_asdm_table(suffix)
}

/// Whether a MAIN subtable keyword is managed by the ASDM relational merger
/// (conventional `ASDM_*`, legacy separated `CASA_RS_INPUT_<n>_ASDM_*`, or
/// the row-level provenance table `CASA_RS_ASDM_PROVENANCE_ROWS`).
#[must_use]
pub fn is_asdm_managed_table(name: &str) -> bool {
    is_raw_asdm_table(name) || is_separated_asdm_table(name) || name == ASDM_PROVENANCE_ROWS_TABLE
}

fn is_asdm_keyword(name: &str) -> bool {
    is_asdm_managed_table(name)
        || name == ASDM_PROVENANCE_KEYWORD
        || name.starts_with("CASA_RS_INPUT_")
}

/// Whether MAIN keywords contain any ASDM tables or ASDM provenance metadata.
#[must_use]
pub(super) fn has_asdm_metadata(keywords: &RecordValue) -> bool {
    keywords.fields().iter().any(|f| is_asdm_keyword(&f.name))
}

/// Whether MAIN keywords carry legacy 1.1 separated ASDM namespaces awaiting migration.
#[must_use]
pub(super) fn has_separated_asdm(keywords: &RecordValue) -> bool {
    if keywords
        .fields()
        .iter()
        .any(|f| f.name.starts_with("CASA_RS_INPUT_"))
    {
        return true;
    }
    matches!(
        keywords.get(ASDM_PROVENANCE_KEYWORD),
        Some(casa_core::Value::Record(rec)) if rec.get("VERSION").is_none()
    )
}

fn input_keywords(input: &Input) -> &RecordValue {
    input
        .msv2()
        .expect("MSv2")
        .measurement_set()
        .main_table()
        .keywords()
}

/// Validate ASDM inputs during planning, admit estimated working memory, and
/// clear managed ASDM tables from the uncarried-table loss list.
pub(super) fn plan(
    inputs: &[Input],
    losses: &mut Vec<Loss>,
    ledger: &mut Ledger,
) -> Result<(), ObservationError> {
    if !inputs.iter().any(|i| has_asdm_metadata(input_keywords(i))) {
        return Ok(());
    }
    let mut namespaces = Vec::new();
    for input in inputs {
        let ms = input.msv2().expect("MSv2").measurement_set();
        let keywords = ms.main_table().keywords();
        if !has_asdm_metadata(keywords) {
            continue;
        }
        let obs_rows = ms
            .subtable(SubtableId::Observation)
            .map_or(0, |t| t.row_count());
        let obs_end = i32::try_from(obs_rows)
            .map_err(|_| request_error("OBSERVATION row count overflow (#2765)"))?;
        let obs_pairs: Vec<(i32, i32)> = (0..obs_end).map(|i| (i, i)).collect();
        let mapping = Msv2InputMapping::from_planning(&input.path, keywords, obs_pairs);
        namespaces.extend(provenance::expand_inputs(&[mapping], Some(ledger))?);
    }
    // Validate cross-input schema compatibility early, before MAIN writing begins.
    merge::check_schemas(&namespaces)?;
    losses.retain(|loss| !matches!(loss, Loss::Table(name) if is_asdm_managed_table(name)));
    Ok(())
}

/// Relationally merge ASDM subtables from `inputs` into `stage`, removing any
/// stale separated keywords from `main` and writing merged `ASDM_*` tables and
/// v2 provenance (`CASA_RS_ASDM_PROVENANCE` + `CASA_RS_ASDM_PROVENANCE_ROWS`).
pub(super) fn write(
    main: &mut RecordValue,
    stage: &Path,
    inputs: &[Msv2InputMapping<'_>],
) -> Result<(), ObservationError> {
    if !inputs.iter().any(|i| has_asdm_metadata(i.keywords)) {
        return Ok(());
    }
    let namespaces = provenance::expand_inputs(inputs, None)?;
    if namespaces.is_empty() {
        return Ok(());
    }
    // Remove stale ASDM / separated / provenance keywords inherited from a
    // copied first input (e.g. physical concat migrating a 1.1 separated MS).
    let stale: Vec<String> = main
        .fields()
        .iter()
        .filter(|f| is_asdm_keyword(&f.name))
        .map(|f| f.name.clone())
        .collect();
    for key in stale {
        main.remove(&key);
    }
    let row_mappings = merge::merge_namespaces(main, stage, &namespaces)?;
    provenance::write_provenance(main, stage, &namespaces, &row_mappings)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_observation::ObservationError;
    use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    use super::{
        ASDM_PROVENANCE_KEYWORD, ASDM_PROVENANCE_ROWS_TABLE, Ledger, Msv2InputMapping, provenance,
        write,
    };

    fn text(v: &str) -> Value {
        Value::Scalar(ScalarValue::String(v.to_owned()))
    }

    fn int(v: i32) -> Value {
        Value::Scalar(ScalarValue::Int32(v))
    }

    fn float_arr(values: &[f64]) -> Value {
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[values.len()]), values.to_vec()).unwrap(),
        ))
    }

    fn str_arr(values: &[&str]) -> Value {
        let owned: Vec<String> = values.iter().map(|s| (*s).to_owned()).collect();
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[owned.len()]), owned).unwrap(),
        ))
    }

    fn str_arr_2d(rows: usize, cols: usize, values: &[&str]) -> Value {
        let owned: Vec<String> = values.iter().map(|s| (*s).to_owned()).collect();
        Value::Array(ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[rows, cols]), owned).unwrap(),
        ))
    }

    fn row(fields: Vec<(&str, Value)>) -> RecordValue {
        RecordValue::new(
            fields
                .into_iter()
                .map(|(k, v)| RecordField::new(k, v))
                .collect(),
        )
    }

    struct FakeMs {
        dir: PathBuf,
        keywords: RecordValue,
    }

    impl FakeMs {
        fn new(root: &Path, name: &str) -> Self {
            let dir = root.join(name);
            std::fs::create_dir_all(&dir).unwrap();
            Self {
                dir,
                keywords: RecordValue::default(),
            }
        }

        fn add_table(&mut self, kw: &str, cols: Vec<ColumnSchema>, rows: Vec<RecordValue>) {
            let mut table = Table::with_schema(TableSchema::new(cols).unwrap());
            for r in rows {
                table.add_row(r).unwrap();
            }
            table.save(TableOptions::new(self.dir.join(kw))).unwrap();
            self.keywords
                .upsert(kw, Value::table_ref(format!("././{kw}")));
        }

        fn mapping(&self) -> Msv2InputMapping<'_> {
            Msv2InputMapping::from_planning(&self.dir, &self.keywords, vec![(0, 0)])
        }
    }

    fn run_write(inputs: &[&FakeMs], stage: &Path) -> Result<RecordValue, ObservationError> {
        let mappings: Vec<Msv2InputMapping<'_>> = inputs.iter().map(|m| m.mapping()).collect();
        let mut main = RecordValue::default();
        write(&mut main, stage, &mappings)?;
        Ok(main)
    }

    fn open_table(dir: &Path, name: &str) -> Table {
        Table::open(TableOptions::new(dir.join(name))).unwrap()
    }

    fn str_cell(table: &Table, r: usize, col: &str) -> String {
        match table.row_accessor().row(r).unwrap().get(col) {
            Some(Value::Scalar(ScalarValue::String(s))) => s.clone(),
            other => panic!("{col} row {r}: expected string, got {other:?}"),
        }
    }

    fn i32_cell(table: &Table, r: usize, col: &str) -> i32 {
        match table.row_accessor().row(r).unwrap().get(col) {
            Some(Value::Scalar(ScalarValue::Int32(v))) => *v,
            other => panic!("{col} row {r}: expected i32, got {other:?}"),
        }
    }

    fn bool_cell(table: &Table, r: usize, col: &str) -> bool {
        match table.row_accessor().row(r).unwrap().get(col) {
            Some(Value::Scalar(ScalarValue::Bool(v))) => *v,
            other => panic!("{col} row {r}: expected bool, got {other:?}"),
        }
    }

    #[test]
    fn f1_in_scc_optional_tag_sentinels_and_whitespace_merge_cleanly() {
        let root = tempfile::tempdir().unwrap();
        let make = |label: &str, assoc: &str| {
            let mut ms = FakeMs::new(root.path(), label);
            ms.add_table(
                "ASDM_STATION",
                vec![
                    ColumnSchema::scalar("stationId", PrimitiveType::String),
                    ColumnSchema::scalar("name", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("stationId", text("Station_0")),
                    ("name", text("PAD1")),
                ])],
            );
            ms.add_table(
                "ASDM_ANTENNA",
                vec![
                    ColumnSchema::scalar("antennaId", PrimitiveType::String),
                    ColumnSchema::scalar("stationId", PrimitiveType::String),
                    ColumnSchema::scalar("assocAntennaId", PrimitiveType::String),
                    ColumnSchema::scalar("name", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("antennaId", text("Antenna_0")),
                    ("stationId", text("Station_0")),
                    ("assocAntennaId", text(assoc)),
                    ("name", text("DV01")),
                ])],
            );
            ms
        };
        let ms_empty = make("a.ms", "");
        let ms_null = make("b.ms", "null_0");
        let ms_spaces = make("c.ms", "  ");
        let stage = root.path().join("out_sentinels");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&ms_empty, &ms_null, &ms_spaces], &stage).unwrap();

        let ants = open_table(&stage, "ASDM_ANTENNA");
        assert_eq!(ants.row_count(), 3);
        assert_eq!(str_cell(&ants, 0, "assocAntennaId"), "");
        assert_eq!(str_cell(&ants, 1, "assocAntennaId"), "null_0");
        assert_eq!(str_cell(&ants, 2, "assocAntennaId"), "  ");

        // Whitespace around a valid self-reference normalizes and deduplicates.
        let ms_ws = make("ws.ms", "  Antenna_0  ");
        let ms_clean = make("clean.ms", "Antenna_0");
        let stage2 = root.path().join("out_ws");
        std::fs::create_dir_all(&stage2).unwrap();
        run_write(&[&ms_ws, &ms_clean], &stage2).unwrap();
        let ants2 = open_table(&stage2, "ASDM_ANTENNA");
        assert_eq!(ants2.row_count(), 1);
        assert_eq!(str_cell(&ants2, 0, "assocAntennaId"), "Antenna_0");
    }

    #[test]
    fn f1_in_scc_optional_array_shapes_and_sentinels_do_not_crash() {
        let root = tempfile::tempdir().unwrap();
        let spw_cols = || {
            vec![
                ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
                ColumnSchema::array_variable("assocSpectralWindowId", PrimitiveType::String, None),
            ]
        };
        let mut ms1 = FakeMs::new(root.path(), "a.ms");
        ms1.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text("SPW")),
            ])],
        );
        let mut ms2 = FakeMs::new(root.path(), "b.ms");
        ms2.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text("SPW")),
                ("assocSpectralWindowId", str_arr(&[])),
            ])],
        );
        let mut ms3 = FakeMs::new(root.path(), "c.ms");
        ms3.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text("SPW")),
                ("assocSpectralWindowId", str_arr(&["", "SpectralWindow_0"])),
            ])],
        );
        let mut ms4 = FakeMs::new(root.path(), "d.ms");
        ms4.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text("SPW")),
                ("assocSpectralWindowId", str_arr(&["SpectralWindow_0"])),
            ])],
        );
        let mut ms5 = FakeMs::new(root.path(), "e.ms");
        ms5.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![row(vec![
                ("spectralWindowId", text("SpectralWindow_0")),
                ("name", text("SPW")),
                (
                    "assocSpectralWindowId",
                    str_arr_2d(1, 1, &["SpectralWindow_0"]),
                ),
            ])],
        );
        let stage = root.path().join("out");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&ms1, &ms2, &ms3, &ms4, &ms5], &stage).unwrap();
        let spws = open_table(&stage, "ASDM_SPECTRALWINDOW");
        assert_eq!(spws.row_count(), 5);
        assert!(
            spws.row_accessor()
                .row(0)
                .unwrap()
                .get("assocSpectralWindowId")
                .is_none()
        );
        assert!(
            spws.row_accessor()
                .row(1)
                .unwrap()
                .get("assocSpectralWindowId")
                .is_some()
        );
    }

    #[test]
    fn f1_in_scc_int_sentinels_and_legacy_string_pk_formats_preserve_output_ids() {
        let root = tempfile::tempdir().unwrap();
        let make_scc = |label: &str, doppler_id: i32| {
            let mut ms = FakeMs::new(root.path(), label);
            ms.add_table(
                "ASDM_SPECTRALWINDOW",
                vec![
                    ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                    ColumnSchema::scalar("name", PrimitiveType::String),
                    ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
                ],
                vec![row(vec![
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("name", text("SPW")),
                    ("dopplerId", int(doppler_id)),
                ])],
            );
            ms.add_table(
                "ASDM_SOURCE",
                vec![
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                    ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
                    ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                    ColumnSchema::scalar("sourceName", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("sourceId", int(0)),
                    ("timeInterval", float_arr(&[10.0, 5.0])),
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("sourceName", text("S")),
                ])],
            );
            ms.add_table(
                "ASDM_DOPPLER",
                vec![
                    ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                    ColumnSchema::scalar("velDef", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("dopplerId", int(1)),
                    ("sourceId", int(0)),
                    ("velDef", text("RADIO")),
                ])],
            );
            ms
        };
        let a = make_scc("a.ms", -1);
        let b = make_scc("b.ms", 0);
        let stage = root.path().join("out_int");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&a, &b], &stage).unwrap();
        let spws = open_table(&stage, "ASDM_SPECTRALWINDOW");
        assert_eq!(spws.row_count(), 2);
        assert_eq!(i32_cell(&spws, 0, "dopplerId"), -1);
        assert_eq!(i32_cell(&spws, 1, "dopplerId"), 0);

        // Legacy string-keyed ASDM_EPHEMERIS: "Ephemeris_0" vs bare "0" must not crash,
        // and OUTPUT_ID in provenance must match the actual written PK string (F1 + F3).
        let mut e1 = FakeMs::new(root.path(), "e1.ms");
        e1.add_table(
            "ASDM_EPHEMERIS",
            vec![
                ColumnSchema::scalar("ephemerisId", PrimitiveType::String),
                ColumnSchema::scalar("origin", PrimitiveType::String),
            ],
            vec![row(vec![
                ("ephemerisId", text("Ephemeris_0")),
                ("origin", text("JPL")),
            ])],
        );
        let mut e2 = FakeMs::new(root.path(), "e2.ms");
        e2.add_table(
            "ASDM_EPHEMERIS",
            vec![
                ColumnSchema::scalar("ephemerisId", PrimitiveType::String),
                ColumnSchema::scalar("origin", PrimitiveType::String),
            ],
            vec![row(vec![
                ("ephemerisId", text("0")),
                ("origin", text("JPL")),
            ])],
        );
        let stage_e = root.path().join("out_eph");
        std::fs::create_dir_all(&stage_e).unwrap();
        run_write(&[&e1, &e2], &stage_e).unwrap();
        let eph = open_table(&stage_e, "ASDM_EPHEMERIS");
        assert_eq!(eph.row_count(), 2);
        assert_eq!(str_cell(&eph, 0, "ephemerisId"), "Ephemeris_0");
        assert_eq!(str_cell(&eph, 1, "ephemerisId"), "1");
        let prov = open_table(&stage_e, ASDM_PROVENANCE_ROWS_TABLE);
        assert_eq!(str_cell(&prov, 0, "OUTPUT_ID"), "Ephemeris_0");
        assert_eq!(str_cell(&prov, 1, "OUTPUT_ID"), "1");
    }

    #[test]
    fn f2_intra_namespace_split_propagates_to_dependent_scc_class() {
        let root = tempfile::tempdir().unwrap();
        let spw_cols = || {
            vec![
                ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
                ColumnSchema::scalar("imageSpectralWindowId", PrimitiveType::String),
            ]
        };
        let mut a = FakeMs::new(root.path(), "a.ms");
        a.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![
                row(vec![
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("name", text("USB")),
                    ("imageSpectralWindowId", text("")),
                ]),
                row(vec![
                    ("spectralWindowId", text("SpectralWindow_1")),
                    ("name", text("USB")),
                    ("imageSpectralWindowId", text("")),
                ]),
                row(vec![
                    ("spectralWindowId", text("SpectralWindow_2")),
                    ("name", text("LSB")),
                    ("imageSpectralWindowId", text("SpectralWindow_0")),
                ]),
            ],
        );
        let mut b = FakeMs::new(root.path(), "b.ms");
        b.add_table(
            "ASDM_SPECTRALWINDOW",
            spw_cols(),
            vec![
                row(vec![
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("name", text("USB")),
                    ("imageSpectralWindowId", text("")),
                ]),
                row(vec![
                    ("spectralWindowId", text("SpectralWindow_1")),
                    ("name", text("LSB")),
                    ("imageSpectralWindowId", text("SpectralWindow_0")),
                ]),
            ],
        );
        let stage = root.path().join("out");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&a, &b], &stage).unwrap();

        let spws = open_table(&stage, "ASDM_SPECTRALWINDOW");
        assert_eq!(spws.row_count(), 5);
        // Row 2 is a's LSB pointing to a's SPW_0; row 4 is b's LSB pointing to b's remapped USB.
        let a_usb = str_cell(&spws, 0, "spectralWindowId");
        let a_lsb_img = str_cell(&spws, 2, "imageSpectralWindowId");
        let b_usb = str_cell(&spws, 3, "spectralWindowId");
        let b_lsb_img = str_cell(&spws, 4, "imageSpectralWindowId");
        assert_eq!(a_lsb_img, a_usb);
        assert_eq!(b_lsb_img, b_usb);
        assert_ne!(a_usb, b_usb);
    }

    #[test]
    fn f3_rejects_duplicate_identical_composite_pk_in_multi_row_entity() {
        let root = tempfile::tempdir().unwrap();
        let mut ms = FakeMs::new(root.path(), "dup_src.ms");
        ms.add_table(
            "ASDM_SOURCE",
            vec![
                ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
                ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                ColumnSchema::scalar("sourceName", PrimitiveType::String),
            ],
            vec![
                row(vec![
                    ("sourceId", int(0)),
                    ("timeInterval", float_arr(&[10.0, 5.0])),
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("sourceName", text("3C286")),
                ]),
                row(vec![
                    ("sourceId", int(0)),
                    ("timeInterval", float_arr(&[10.0, 5.0])),
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("sourceName", text("3C286")),
                ]),
            ],
        );
        let stage = root.path().join("out");
        std::fs::create_dir_all(&stage).unwrap();
        let err = run_write(&[&ms], &stage).unwrap_err().to_string();
        assert!(
            err.contains("conflicting composite primary key in ASDM_SOURCE"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn f4_v1_rejects_stored_kw_traversal_and_symlink_before_open() {
        let root = tempfile::tempdir().unwrap();
        // Create an outside table that would be opened if stored_kw bypassed containment.
        let outside = root.path().join("outside_station");
        let mut ext = Table::with_schema(
            TableSchema::new(vec![ColumnSchema::scalar(
                "stationId",
                PrimitiveType::String,
            )])
            .unwrap(),
        );
        ext.add_row(row(vec![("stationId", text("Station_0"))]))
            .unwrap();
        ext.save(TableOptions::new(&outside)).unwrap();

        for bad_kw in [
            outside.to_str().unwrap(),
            "../outside_station",
            "ANTENNA",
            "CASA_RS_INPUT_0_ASDM_STATION",
            "CASA_RS_INPUT_2_ASDM_ANTENNA",
        ] {
            let mut ms = FakeMs::new(root.path(), "v1_bad.ms");
            ms.keywords
                .upsert(bad_kw, Value::table_ref(bad_kw.to_owned()));
            let mut obs = RecordValue::default();
            obs.upsert("OBSERVATION_0", int(0));
            let mut tables = RecordValue::default();
            tables.upsert("ASDM_STATION", text(bad_kw));
            let mut entry = RecordValue::default();
            entry.upsert("MS", text("orig.ms"));
            entry.upsert("OBSERVATIONS", Value::Record(obs));
            entry.upsert("TABLES", Value::Record(tables));
            let mut prov = RecordValue::default();
            prov.upsert("INPUT_1", Value::Record(entry));
            ms.keywords
                .upsert(ASDM_PROVENANCE_KEYWORD, Value::Record(prov));
            let err = provenance::expand_inputs(&[ms.mapping()], None)
                .err()
                .expect("crafted stored_kw must fail")
                .to_string();
            assert!(
                err.contains("invalid stored ASDM table keyword"),
                "bad_kw={bad_kw}: got {err}"
            );
        }

        // Direct open_local_asdm_table rejects non-normal stored_dir_name and symlinks before open.
        let err = provenance::open_local_asdm_table(
            root.path(),
            outside.to_str().unwrap(),
            outside.to_str().unwrap(),
            "ASDM_STATION",
        )
        .err()
        .unwrap()
        .to_string();
        assert!(err.contains("non-local ASDM table"), "got {err}");

        #[cfg(unix)]
        {
            let ms_dir = root.path().join("sym.ms");
            let sub = ms_dir.join("ASDM_STATION");
            std::fs::create_dir_all(&sub).unwrap();
            std::os::unix::fs::symlink(outside.join("table.dat"), sub.join("table.dat")).unwrap();
            let err = provenance::open_local_asdm_table(
                &ms_dir,
                "ASDM_STATION",
                "././ASDM_STATION",
                "ASDM_STATION",
            )
            .err()
            .unwrap()
            .to_string();
            assert!(err.contains("non-flat ASDM table"), "got {err}");
        }
    }

    #[test]
    fn f6_unbacked_optional_zero_reserves_zero_against_required_fk() {
        let root = tempfile::tempdir().unwrap();
        let make = |label: &str, fname: &str| {
            let mut ms = FakeMs::new(root.path(), label);
            ms.add_table(
                "ASDM_FIELD",
                vec![
                    ColumnSchema::scalar("fieldId", PrimitiveType::String),
                    ColumnSchema::scalar("fieldName", PrimitiveType::String),
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                ],
                vec![row(vec![
                    ("fieldId", text("Field_0")),
                    ("fieldName", text(fname)),
                    ("sourceId", int(0)),
                ])],
            );
            ms.add_table(
                "ASDM_DOPPLER",
                vec![
                    ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                    ColumnSchema::scalar("velDef", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("dopplerId", int(0)),
                    ("sourceId", int(0)),
                    ("velDef", text("RADIO")),
                ])],
            );
            ms
        };
        let a = make("a.ms", "F1");
        let b = make("b.ms", "F2");
        let stage = root.path().join("out");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&a, &b], &stage).unwrap();

        let fields = open_table(&stage, "ASDM_FIELD");
        let doppler = open_table(&stage, "ASDM_DOPPLER");
        assert_eq!(i32_cell(&fields, 0, "sourceId"), 0);
        assert_eq!(i32_cell(&fields, 1, "sourceId"), 0);
        assert_eq!(i32_cell(&doppler, 0, "sourceId"), 1);
        assert_eq!(i32_cell(&doppler, 1, "sourceId"), 2);
    }

    #[test]
    fn f7_and_f8_reject_malformed_provenance_and_over_budget_before_read() {
        let root = tempfile::tempdir().unwrap();

        // Non-TableRef ASDM_* keyword rejected.
        let mut non_ref = FakeMs::new(root.path(), "non_ref.ms");
        non_ref.keywords.upsert("ASDM_STATION", text("not-a-ref"));
        let err = provenance::expand_inputs(&[non_ref.mapping()], None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("invalid ASDM table keyword"), "got {err}");

        // Non-canonical INPUT_01 / OBSERVATION_+0 rejected.
        let mut bad_keys = FakeMs::new(root.path(), "bad_keys.ms");
        let mut prov = RecordValue::default();
        prov.upsert("INPUT_01", Value::Record(RecordValue::default()));
        bad_keys
            .keywords
            .upsert(ASDM_PROVENANCE_KEYWORD, Value::Record(prov));
        let err = provenance::expand_inputs(&[bad_keys.mapping()], None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("invalid input key INPUT_01"), "got {err}");

        // Build a valid v2 merged output, then test F8 over-budget rejection and F7 corruptions.
        let mut valid_a = FakeMs::new(root.path(), "va.ms");
        valid_a.add_table(
            "ASDM_STATION",
            vec![
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("stationId", text("Station_0")),
                ("name", text("PAD1")),
            ])],
        );
        let merged_dir = root.path().join("merged.ms");
        std::fs::create_dir_all(&merged_dir).unwrap();
        let merged_kw = run_write(&[&valid_a], &merged_dir).unwrap();

        // F8: tiny ledger rejects v2 input with OverBudget.
        let mut tiny = Ledger::new(1);
        let map = Msv2InputMapping::from_planning(&merged_dir, &merged_kw, vec![(0, 0)]);
        assert!(matches!(
            provenance::expand_inputs(&[map], Some(&mut tiny)),
            Err(ObservationError::OverBudget { .. })
        ));

        // F7: duplicate (INPUT_INDEX, TABLE_NAME, SOURCE_ROW) in provenance rows rejected.
        let mut dup_rows = open_table(&merged_dir, ASDM_PROVENANCE_ROWS_TABLE);
        let first_row = dup_rows.row_accessor().row(0).unwrap().clone();
        dup_rows.add_row(first_row).unwrap();
        dup_rows
            .save(TableOptions::new(
                merged_dir.join(ASDM_PROVENANCE_ROWS_TABLE),
            ))
            .unwrap();
        let map = Msv2InputMapping::from_planning(&merged_dir, &merged_kw, vec![(0, 0)]);
        let err = provenance::expand_inputs(&[map], None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("duplicate source row mapping"), "got {err}");
    }

    #[test]
    fn f9_append_leaf_multiset_union_preserves_max_multiplicity() {
        let root = tempfile::tempdir().unwrap();
        let make_hist = |label: &str, copies: usize| {
            let mut ms = FakeMs::new(root.path(), label);
            let rows = (0..copies)
                .map(|_| row(vec![("command", text("mode='manual'"))]))
                .collect();
            ms.add_table(
                "ASDM_FLAGCMD",
                vec![ColumnSchema::scalar("command", PrimitiveType::String)],
                rows,
            );
            ms
        };
        let a = make_hist("a.ms", 2);
        let b = make_hist("b.ms", 3);
        let c = make_hist("c.ms", 1);
        let stage = root.path().join("out");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&a, &b, &c], &stage).unwrap();

        let cmds = open_table(&stage, "ASDM_FLAGCMD");
        assert_eq!(cmds.row_count(), 3);
        let prov = open_table(&stage, ASDM_PROVENANCE_ROWS_TABLE);
        assert_eq!(prov.row_count(), 6);
        let dedup_flags: Vec<bool> = (0..prov.row_count())
            .map(|r| bool_cell(&prov, r, "DEDUPLICATED"))
            .collect();
        // a: [false, false], b: [true, true, false], c: [true]
        assert_eq!(dedup_flags, vec![false, false, true, true, false, true]);
    }

    #[test]
    fn f2_multi_domain_scc_split_and_f3_sourceparameter_dup_and_f7_obs_keys() {
        let root = tempfile::tempdir().unwrap();

        // F2 across the 4-domain SCC: ns 0 has two indistinguishable Source rows (0, 1)
        // referenced by Doppler 0; ns 1 has one Source row (0) referenced by Doppler 0.
        let make_cycle = |label: &str, two_sources: bool| {
            let mut ms = FakeMs::new(root.path(), label);
            ms.add_table(
                "ASDM_SPECTRALWINDOW",
                vec![
                    ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                    ColumnSchema::scalar("name", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("name", text("SPW0")),
                ])],
            );
            let mut src_rows = vec![row(vec![
                ("sourceId", int(0)),
                ("timeInterval", float_arr(&[10.0, 5.0])),
                ("spectralWindowId", text("SpectralWindow_0")),
                ("sourceName", text("S1")),
            ])];
            if two_sources {
                src_rows.push(row(vec![
                    ("sourceId", int(1)),
                    ("timeInterval", float_arr(&[10.0, 5.0])),
                    ("spectralWindowId", text("SpectralWindow_0")),
                    ("sourceName", text("S1")),
                ]));
            }
            ms.add_table(
                "ASDM_SOURCE",
                vec![
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                    ColumnSchema::array_variable("timeInterval", PrimitiveType::Float64, Some(1)),
                    ColumnSchema::scalar("spectralWindowId", PrimitiveType::String),
                    ColumnSchema::scalar("sourceName", PrimitiveType::String),
                ],
                src_rows,
            );
            ms.add_table(
                "ASDM_DOPPLER",
                vec![
                    ColumnSchema::scalar("dopplerId", PrimitiveType::Int32),
                    ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                    ColumnSchema::scalar("velDef", PrimitiveType::String),
                ],
                vec![row(vec![
                    ("dopplerId", int(0)),
                    ("sourceId", int(0)),
                    ("velDef", text("RADIO")),
                ])],
            );
            ms
        };
        let a = make_cycle("cyc_a.ms", true);
        let b = make_cycle("cyc_b.ms", false);
        let stage = root.path().join("out_cyc");
        std::fs::create_dir_all(&stage).unwrap();
        run_write(&[&a, &b], &stage).unwrap();
        let srcs = open_table(&stage, "ASDM_SOURCE");
        let dops = open_table(&stage, "ASDM_DOPPLER");
        assert_eq!(srcs.row_count(), 3);
        assert_eq!(dops.row_count(), 2);
        assert_eq!(
            i32_cell(&dops, 0, "sourceId"),
            i32_cell(&srcs, 0, "sourceId")
        );
        assert_eq!(
            i32_cell(&dops, 1, "sourceId"),
            i32_cell(&srcs, 2, "sourceId")
        );
        assert_ne!(
            i32_cell(&dops, 0, "sourceId"),
            i32_cell(&dops, 1, "sourceId")
        );

        // F3: ASDM_SOURCEPARAMETER duplicate identical PK within one input rejected.
        let mut sp = FakeMs::new(root.path(), "dup_sp.ms");
        sp.add_table(
            "ASDM_SOURCEPARAMETER",
            vec![
                ColumnSchema::scalar("sourceParameterId", PrimitiveType::Int32),
                ColumnSchema::scalar("sourceId", PrimitiveType::Int32),
                ColumnSchema::scalar("numFreq", PrimitiveType::Int32),
            ],
            vec![
                row(vec![
                    ("sourceParameterId", int(0)),
                    ("sourceId", int(0)),
                    ("numFreq", int(4)),
                ]),
                row(vec![
                    ("sourceParameterId", int(0)),
                    ("sourceId", int(0)),
                    ("numFreq", int(4)),
                ]),
            ],
        );
        let stage_sp = root.path().join("out_sp");
        std::fs::create_dir_all(&stage_sp).unwrap();
        let err = run_write(&[&sp], &stage_sp).unwrap_err().to_string();
        assert!(
            err.contains("conflicting composite primary key in ASDM_SOURCEPARAMETER"),
            "got {err}"
        );

        // F7: OBSERVATION_+0 and OBSERVATION_-1 keys rejected in provenance.
        for bad_obs in ["OBSERVATION_+0", "OBSERVATION_00", "OBSERVATION_-1"] {
            let mut ms = FakeMs::new(root.path(), "bad_obs.ms");
            let mut obs = RecordValue::default();
            obs.upsert(bad_obs, int(0));
            let mut entry = RecordValue::default();
            entry.upsert("MS", text("orig.ms"));
            entry.upsert("OBSERVATIONS", Value::Record(obs));
            entry.upsert("TABLES", Value::Record(RecordValue::default()));
            let mut prov = RecordValue::default();
            prov.upsert("INPUT_1", Value::Record(entry));
            ms.keywords
                .upsert(ASDM_PROVENANCE_KEYWORD, Value::Record(prov));
            let err = provenance::expand_inputs(&[ms.mapping()], None)
                .err()
                .unwrap()
                .to_string();
            assert!(
                err.contains("invalid OBSERVATIONS key"),
                "bad_obs={bad_obs}: got {err}"
            );
        }

        // F7: v2 provenance missing OUTPUT_ID column rejected.
        let mut valid = FakeMs::new(root.path(), "v2_src.ms");
        valid.add_table(
            "ASDM_STATION",
            vec![
                ColumnSchema::scalar("stationId", PrimitiveType::String),
                ColumnSchema::scalar("name", PrimitiveType::String),
            ],
            vec![row(vec![
                ("stationId", text("Station_0")),
                ("name", text("PAD1")),
            ])],
        );
        let v2_dir = root.path().join("v2_missing_outid.ms");
        std::fs::create_dir_all(&v2_dir).unwrap();
        let v2_kw = run_write(&[&valid], &v2_dir).unwrap();
        let mut bad_prov = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("INPUT_INDEX", PrimitiveType::Int32),
                ColumnSchema::scalar("SOURCE_MS", PrimitiveType::String),
                ColumnSchema::scalar("TABLE_NAME", PrimitiveType::String),
                ColumnSchema::scalar("SOURCE_ROW", PrimitiveType::Int32),
                ColumnSchema::scalar("OUTPUT_ROW", PrimitiveType::Int32),
                ColumnSchema::scalar("SOURCE_ID", PrimitiveType::String),
                ColumnSchema::scalar("DEDUPLICATED", PrimitiveType::Bool),
            ])
            .unwrap(),
        );
        bad_prov
            .add_row(row(vec![
                ("INPUT_INDEX", int(1)),
                ("SOURCE_MS", text("v2_src.ms")),
                ("TABLE_NAME", text("ASDM_STATION")),
                ("SOURCE_ROW", int(0)),
                ("OUTPUT_ROW", int(0)),
                ("SOURCE_ID", text("Station_0")),
                ("DEDUPLICATED", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        bad_prov
            .save(TableOptions::new(v2_dir.join(ASDM_PROVENANCE_ROWS_TABLE)))
            .unwrap();
        let map = Msv2InputMapping::from_planning(&v2_dir, &v2_kw, vec![(0, 0)]);
        let err = provenance::expand_inputs(&[map], None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("missing or invalid OUTPUT_ID"), "got {err}");
    }
}
