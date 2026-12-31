// SPDX-License-Identifier: LGPL-3.0-or-later
//! Write a casacore MeasurementSet from UVFITS visibility groups.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::{ScalarValue, Value};
use casa_tables::publication::rename_without_replacing;
use casa_tables::{TableInfo, TableOptions};
use fitsio::FitsFile;

use super::groups::{GroupMetadata, VisibilityGroups, open_file};
use super::import_columns::{ImportColumns, MainRow, MainSamples, Spectra};
use super::invalid;
use super::metadata::{Extensions, Header};
use super::uvfits_ms::write_metadata;
use crate::schema::main_table::OptionalMainColumn;
use crate::subtable_rows::string_array;
use crate::{MeasurementSet, MeasurementSetBuilder, MsResult, SubtableId};

/// Options that change a UVFITS import's persisted MeasurementSet layout.
#[derive(Clone, Copy, Debug, Default)]
pub struct UvFitsImportOptions {
    /// Zero uses the ordinary spectral-line tiles. Other values use the
    /// short-row tiles used for mosaics.
    pub observation_type: i32,
    /// Use the telescope-specific antenna name scheme when defined.
    pub new_antenna_names: bool,
}

/// Convert UVFITS visibilities, flags, weights and AIPS subtables to MSv2.
/// The named MeasurementSet is created only after the conversion completes.
///
/// # Errors
/// The input cannot be read or has incompatible visibility metadata, the
/// output already exists, or the converted MeasurementSet cannot be saved.
pub fn import_uvfits(input: &Path, output: &Path, options: UvFitsImportOptions) -> MsResult<()> {
    if output.as_os_str().is_empty() || output.file_name().is_none() {
        return Err(invalid(
            "No UVFITS output MeasurementSet path was specified",
        ));
    }
    if output.symlink_metadata().is_ok() || output.try_exists().map_err(invalid)? {
        return Err(invalid(format!(
            "UVFITS output already exists: {} - user does not want to remove it.",
            output.display()
        )));
    }
    let mut fits = open_file(input)?;
    let mut groups = VisibilityGroups::open(&mut fits)?;
    let header = Header::read(&mut fits, groups.binary_hdu())?;
    let extensions = Extensions::read(&mut fits, &header, groups.layout())?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let payload = tempfile::tempdir_in(parent).map_err(invalid)?;
    let staging = payload.path().join("visibility.ms");
    std::fs::create_dir(&staging).map_err(invalid)?;
    let mut ms = MeasurementSet::create_staged(
        &staging,
        MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .with_main_column(OptionalMainColumn::WeightSpectrum)
            .with_optional_subtable(SubtableId::Source),
    )?;
    let table = ms.main_table_mut();
    table.set_info(TableInfo {
        table_type: "MeasurementSet".to_owned(),
        sub_type: "UVFITS".to_owned(),
        readme: vec![
            "This is a measurement set Table holding astronomical observations".to_owned(),
        ],
    });
    let mut flag_keywords = table
        .column_keywords("FLAG_CATEGORY")
        .cloned()
        .unwrap_or_default();
    flag_keywords.upsert(
        "CATEGORY",
        string_array(&["FLAG_CMD", "ORIGINAL", "USER"], vec![3]),
    );
    table.set_column_keywords("FLAG_CATEGORY", flag_keywords);
    let layout = groups.layout();
    let rows = groups
        .count()
        .checked_mul(layout.windows)
        .ok_or_else(|| invalid("UVFITS row count overflow"))?;
    let visibility = [layout.corr.len(), layout.frequency.length];
    let tile = import_tiles(&header, &groups, options);
    let categories = defines_flag_category(rows, visibility, groups.binary_hdu().is_some());
    let mut columns = ImportColumns::start(
        &staging,
        rows,
        visibility,
        tile,
        categories,
        Spectra::Weight,
    )?;
    let usage = write_groups(&mut columns, &mut fits, &mut groups, &extensions)?;
    write_metadata(
        &mut ms,
        &header,
        groups.layout(),
        &extensions,
        &usage,
        options,
    )?;
    let system_power = staging.join("SYSPOWER");
    if extensions.system_power.is_some() {
        ms.main_table_mut().keywords_mut().upsert(
            "SYSPOWER",
            Value::TableRef(casa_tables::strip_directory(&system_power, &staging)),
        );
    }
    columns.finish(&mut ms, &staging)?;
    if let Some(table) = &extensions.system_power {
        table.save(TableOptions::new(&system_power))?;
    }
    drop(ms);
    rename_without_replacing(&staging, output).map_err(invalid)
}

fn defines_flag_category(rows: usize, visibility: [usize; 2], binary: bool) -> bool {
    // Casacore populates FLAG_CATEGORY in the binary and row-wise readers.
    // The random-groups reader switches to row-wise on large MAIN payloads.
    let estimate_kib = (rows / 1024)
        .saturating_mul(visibility[0])
        .saturating_mul(visibility[1])
        .saturating_mul(16);
    let host_kib =
        crate::selection::system_physical_memory_bytes().map_or(usize::MAX, |n| n / 1024);
    binary || estimate_kib >= host_kib.min(1_000_000)
}

fn import_tiles(
    header: &Header,
    groups: &VisibilityGroups,
    options: UvFitsImportOptions,
) -> Vec<usize> {
    let correlations = groups.layout().corr.len();
    let channels = groups.layout().frequency.length;
    if options.observation_type == 0 {
        return crate::ms::casa_visibility_tile_shape(correlations, channels, &header.telescope);
    }
    let rows = crate::ms::casa_interferometer_count(&header.telescope);
    let channel_tile = (131_072 / correlations / rows).clamp(1, channels);
    vec![correlations, channel_tile, rows]
}

#[derive(Default)]
pub(super) struct Usage {
    pub(super) windows: usize,
    pub(super) occurrences: Vec<(i32, i32, f64)>,
}

#[derive(Default)]
struct Scan {
    number: i32,
    last_field: Option<i32>,
    last_frequency: Option<i32>,
    previous_time: Option<f64>,
}

impl Scan {
    fn record(&mut self, group: &GroupMetadata) {
        let gap = self.previous_time.map_or(0.0, |prev| group.time - prev);
        if self.last_field != Some(group.field)
            || self.last_frequency != Some(group.frequency)
            || gap > 300.0
        {
            self.number += 1;
            self.last_field = Some(group.field);
            self.last_frequency = Some(group.frequency);
        }
        self.previous_time = Some(group.time);
    }
}

fn write_groups(
    columns: &mut ImportColumns,
    fits: &mut FitsFile,
    groups: &mut VisibilityGroups,
    extensions: &Extensions,
) -> MsResult<Usage> {
    let mut scans = BTreeMap::<i32, Scan>::new();
    let mut used = Usage::default();
    let mut seen = BTreeSet::new();
    let mut last_time: Option<f64> = None;
    let mut inferred: Option<f64> = None;
    let mut inferred_rows = 0;
    for index in 0..groups.count() {
        let (group, layout, samples) = groups.read(fits, index)?;
        if group
            .antennas
            .iter()
            .any(|antenna| !extensions.array.antennas.contains_key(antenna))
        {
            return Err(invalid(
                "A UVFITS visibility antenna is absent from its AN table",
            ));
        }
        let scan = scans.entry(group.array).or_default();
        scan.record(&group);
        if let Some(prev) = last_time {
            let gap = group.time - prev;
            if gap > 0.01 {
                inferred = Some(inferred.map_or(gap, |current| current.min(gap)));
            }
        }
        last_time = Some(group.time);
        let field = if let Some(sources) = &extensions.sources {
            if !sources.contains_key(&group.field) {
                return Err(invalid(format!(
                    "UVFITS source {} is absent from its SU table",
                    group.field + 1
                )));
            }
            group.field
        } else {
            0
        };
        let first_window = match &extensions.spectral {
            Some(spectral) => spectral.first_window(group.frequency).ok_or_else(|| {
                invalid(format!(
                    "UVFITS frequency selection {} is missing its FQ metadata",
                    group.frequency + 1
                ))
            })?,
            None => {
                if group.frequency != 0 || layout.windows != 1 {
                    return Err(invalid(format!(
                        "UVFITS spectral window {} is missing its FQ metadata",
                        group.frequency
                    )));
                }
                0
            }
        };
        for window in 0..layout.windows {
            let band = first_window
                .checked_add(window)
                .ok_or_else(|| invalid("UVFITS spectral window index overflow"))?;
            used.windows = used.windows.max(band + 1);
            let band = i32::try_from(band).map_err(invalid)?;
            if seen.insert((field, band)) {
                used.occurrences.push((field, band, group.time));
            }
            let values = layout.visibility(samples, window);
            columns.append(
                MainRow {
                    antennas: group.antennas,
                    uvw: group.uvw,
                    time: group.time,
                    centroid: group.time,
                    interval: group.interval,
                    array: group.array,
                    field,
                    window: band,
                    scan: scan.number,
                },
                MainSamples {
                    data: &values.data,
                    flags: &values.flag,
                    weight: &values.weight,
                    sigma: &values.sigma,
                    weight_spectrum: Some(&values.weight_spectrum),
                    sigma_spectrum: None,
                },
            )?;
            if group.interval.is_none() {
                inferred_rows += 1;
            }
        }
    }
    if inferred_rows > 0 {
        let interval = inferred.map_or(0.0, |gap| (100.0 * gap + 0.5).floor() / 100.0);
        for name in ["INTERVAL", "EXPOSURE"] {
            let id = columns.writer.scalar_column(name).map_err(invalid)?;
            columns
                .writer
                .push_repeated_scalar(id, Some(ScalarValue::Float64(interval)), inferred_rows)
                .map_err(invalid)?;
        }
    }
    Ok(used)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::ArrayValue;

    fn card_str(key: &str, val: &str) -> [u8; 80] {
        let mut buf = [b' '; 80];
        let text = format!("{key:<8}= '{val}'");
        let bytes = text.as_bytes();
        buf[..bytes.len().min(80)].copy_from_slice(&bytes[..bytes.len().min(80)]);
        buf
    }

    fn card_raw(key: &str, val: &str) -> [u8; 80] {
        let mut buf = [b' '; 80];
        let text = format!("{key:<8}= {val:>20}");
        let bytes = text.as_bytes();
        buf[..bytes.len().min(80)].copy_from_slice(&bytes[..bytes.len().min(80)]);
        buf
    }

    fn fits_block(mut data: Vec<u8>) -> Vec<u8> {
        let rem = data.len() % 2880;
        if rem != 0 {
            data.resize(data.len() + (2880 - rem), 0);
        }
        data
    }

    fn header_block(cards: &[[u8; 80]]) -> Vec<u8> {
        let mut out = Vec::with_capacity((cards.len() + 1) * 80);
        for card in cards {
            out.extend_from_slice(card);
        }
        let mut end = [b' '; 80];
        end[..3].copy_from_slice(b"END");
        out.extend_from_slice(&end);
        let rem = out.len() % 2880;
        if rem != 0 {
            out.resize(out.len() + (2880 - rem), b' ');
        }
        out
    }

    fn bintable_hdu(
        extname: &str,
        row_bytes: usize,
        rows: usize,
        cols: &[(&str, &str)],
        extra: &[[u8; 80]],
        payload: Vec<u8>,
    ) -> Vec<u8> {
        let mut cards = vec![
            card_str("XTENSION", "BINTABLE"),
            card_raw("BITPIX", "8"),
            card_raw("NAXIS", "2"),
            card_raw("NAXIS1", &row_bytes.to_string()),
            card_raw("NAXIS2", &rows.to_string()),
            card_raw("PCOUNT", "0"),
            card_raw("GCOUNT", "1"),
            card_raw("TFIELDS", &cols.len().to_string()),
            card_str("EXTNAME", extname),
        ];
        for (idx, &(name, form)) in cols.iter().enumerate() {
            let n = idx + 1;
            cards.push(card_str(&format!("TTYPE{n}"), name));
            cards.push(card_str(&format!("TFORM{n}"), form));
        }
        cards.extend_from_slice(extra);
        let mut out = header_block(&cards);
        out.extend_from_slice(&fits_block(payload));
        out
    }

    fn minimal_an_hdu(nostas: &[i32]) -> Vec<u8> {
        // Minimal AIPS AN omitting optional POLAA/POLAB/ARRAYX/ARRAYY/ARRAYZ.
        let cols = [
            ("ANNAME", "8A"),
            ("STABXYZ", "3D"),
            ("NOSTA", "1J"),
            ("MNTSTA", "1J"),
            ("STAXOF", "1E"),
        ];
        let mut payload = Vec::new();
        for &n in nostas {
            payload.extend_from_slice(format!("ANT{n:<5}").as_bytes());
            for v in [10.0_f64 * f64::from(n), 20.0, 30.0] {
                payload.extend_from_slice(&v.to_be_bytes());
            }
            payload.extend_from_slice(&n.to_be_bytes());
            payload.extend_from_slice(&0_i32.to_be_bytes());
            payload.extend_from_slice(&0.0_f32.to_be_bytes());
        }
        bintable_hdu(
            "AIPS AN",
            44,
            nostas.len(),
            &cols,
            &[card_str("ARRNAM", "TEST"), card_str("TIMSYS", "UTC")],
            payload,
        )
    }

    fn random_groups_primary(
        bitpix: i32,
        n_if: usize,
        groups: usize,
        extra_keys: &[[u8; 80]],
        payload: Vec<u8>,
    ) -> Vec<u8> {
        let mut cards = vec![
            card_raw("SIMPLE", "T"),
            card_raw("BITPIX", &bitpix.to_string()),
            card_raw("NAXIS", "7"),
            card_raw("NAXIS1", "0"),
            card_raw("NAXIS2", "3"),
            card_raw("NAXIS3", "1"),
            card_raw("NAXIS4", "2"),
            card_raw("NAXIS5", &n_if.to_string()),
            card_raw("NAXIS6", "1"),
            card_raw("NAXIS7", "1"),
            card_raw("GROUPS", "T"),
            card_raw("PCOUNT", "7"),
            card_raw("GCOUNT", &groups.to_string()),
            card_raw("EXTEND", "T"),
            card_str("TELESCOP", "TEST"),
            card_str("OBJECT", "SRC0"),
            card_str("DATE-OBS", "2005-09-11"),
            card_str("CTYPE2", "COMPLEX"),
            card_raw("CRVAL2", "1.0"),
            card_raw("CRPIX2", "1.0"),
            card_raw("CDELT2", "1.0"),
            card_str("CTYPE3", "STOKES"),
            card_raw("CRVAL3", "-1.0"),
            card_raw("CRPIX3", "1.0"),
            card_raw("CDELT3", "-1.0"),
            card_str("CTYPE4", "FREQ"),
            card_raw("CRVAL4", "1.0E9"),
            card_raw("CRPIX4", "1.0"),
            card_raw("CDELT4", "1.0E6"),
            card_str("CTYPE5", "IF"),
            card_raw("CRVAL5", "1.0"),
            card_raw("CRPIX5", "1.0"),
            card_raw("CDELT5", "1.0"),
            card_str("CTYPE6", "RA"),
            card_raw("CRVAL6", "180.0"),
            card_raw("CRPIX6", "1.0"),
            card_raw("CDELT6", "1.0"),
            card_str("CTYPE7", "DEC"),
            card_raw("CRVAL7", "30.0"),
            card_raw("CRPIX7", "1.0"),
            card_raw("CDELT7", "1.0"),
            card_str("PTYPE1", "UU"),
            card_str("PTYPE2", "VV"),
            card_str("PTYPE3", "WW"),
            card_str("PTYPE4", "DATE"),
            card_str("PTYPE5", "DATE"),
            card_str("PTYPE6", "BASELINE"),
            card_str("PTYPE7", "FREQSEL"),
        ];
        cards.extend_from_slice(extra_keys);
        let mut out = header_block(&cards);
        out.extend_from_slice(&fits_block(payload));
        out
    }

    #[test]
    fn import_single_timestamp_skips_unrelated_hdus_and_preserves_restfreq() {
        let tmp = tempfile::tempdir().unwrap();
        let mut group = Vec::new();
        for v in [
            1e-7_f32,
            2e-7,
            3e-7,
            2_453_624.0,
            0.5,
            258.0,
            1.0, // params
            1.0,
            2.0,
            4.0, // ch0
            3.0,
            4.0,
            -9.0, // ch1
        ] {
            group.extend_from_slice(&v.to_be_bytes());
        }
        let mut raw = random_groups_primary(-32, 1, 1, &[card_raw("RESTFREQ", "1.42E9")], group);
        // Unrelated extensions whose EXTNAME contains "AN" / "SY" / "SU" must be skipped.
        raw.extend_from_slice(&bintable_hdu(
            "BANDPASS",
            4,
            1,
            &[("VAL", "1E")],
            &[],
            1.0_f32.to_be_bytes().to_vec(),
        ));
        raw.extend_from_slice(&bintable_hdu(
            "SYSCAL",
            4,
            1,
            &[("VAL", "1E")],
            &[],
            1.0_f32.to_be_bytes().to_vec(),
        ));
        raw.extend_from_slice(&minimal_an_hdu(&[1, 2]));
        let fits_path = tmp.path().join("single.uvfits");
        std::fs::write(&fits_path, raw).unwrap();
        let ms_path = tmp.path().join("single.ms");
        import_uvfits(&fits_path, &ms_path, UvFitsImportOptions::default()).unwrap();

        let ms = MeasurementSet::open(&ms_path).unwrap();
        let main = ms.main_table();
        assert_eq!(main.row_count(), 1);
        assert_eq!(f64_cell(main, 0, "INTERVAL"), 0.0);
        assert_eq!(f64_cell(main, 0, "EXPOSURE"), 0.0);
        let source = ms.subtable(SubtableId::Source).unwrap();
        let ArrayValue::Float64(rf) = source
            .cell_accessor(0, "REST_FREQUENCY")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("expected f64 REST_FREQUENCY");
        };
        assert!((rf[[0]] - 1.42e9).abs() < 1.0);

        // Verify binary_extension seeks independently when called from primary HDU.
        let mut fits = open_file(&fits_path).unwrap();
        fits.primary_hdu().unwrap();
        let an_hdu = super::super::groups::binary_extension(&mut fits, 3).unwrap();
        assert_eq!(an_hdu.number, 3);
    }

    fn f64_cell(table: &casa_tables::Table, row: usize, column: &str) -> f64 {
        match table.cell_accessor(row, column).unwrap().scalar().unwrap() {
            ScalarValue::Float64(value) => *value,
            other => panic!("expected Float64 in {column}, got {other:?}"),
        }
    }

    fn i32_cell(table: &casa_tables::Table, row: usize, column: &str) -> i32 {
        match table.cell_accessor(row, column).unwrap().scalar().unwrap() {
            ScalarValue::Int32(value) => *value,
            other => panic!("expected Int32 in {column}, got {other:?}"),
        }
    }

    #[test]
    fn import_reordered_gapped_fq_sideband_and_per_if_source_restfreq() {
        let tmp = tempfile::tempdir().unwrap();
        let mut payload = Vec::new();
        // Group 0: FREQSEL=1, Group 1: FREQSEL=3 (gapped + reordered in FQ!)
        for (idx, freqsel) in [(0, 1.0_f32), (1, 3.0_f32)] {
            for v in [
                0.0_f32,
                0.0,
                0.0,
                2_453_624.0,
                0.5 + idx as f32 * 0.001,
                258.0,
                freqsel,
                // IF 0 (2 ch), IF 1 (2 ch)
                1.0,
                0.0,
                2.0,
                2.0,
                0.0,
                2.0,
                3.0,
                0.0,
                2.0,
                4.0,
                0.0,
                2.0,
            ] {
                payload.extend_from_slice(&v.to_be_bytes());
            }
        }
        let mut raw = random_groups_primary(-32, 2, 2, &[], payload);
        raw.extend_from_slice(&minimal_an_hdu(&[1, 2]));
        // AIPS FQ with FRQSEL=3 FIRST, FRQSEL=1 SECOND, and SIDEBAND=[-1, 1] with positive CH WIDTH.
        let fq_cols = [
            ("FRQSEL", "1J"),
            ("IF FREQ", "2D"),
            ("CH WIDTH", "2D"),
            ("TOTAL BANDWIDTH", "2D"),
            ("SIDEBAND", "2J"),
        ];
        let mut fq_data = Vec::new();
        for (frqsel, offsets, sidebands) in [
            (3_i32, [30.0e6_f64, 40.0e6], [-1_i32, 1]),
            (1_i32, [10.0e6_f64, 20.0e6], [-1_i32, 1]),
        ] {
            fq_data.extend_from_slice(&frqsel.to_be_bytes());
            for v in offsets {
                fq_data.extend_from_slice(&v.to_be_bytes());
            }
            for v in [1.0e6_f64, 1.0e6] {
                fq_data.extend_from_slice(&v.to_be_bytes());
            }
            for v in [2.0e6_f64, 2.0e6] {
                fq_data.extend_from_slice(&v.to_be_bytes());
            }
            for s in sidebands {
                fq_data.extend_from_slice(&s.to_be_bytes());
            }
        }
        raw.extend_from_slice(&bintable_hdu("AIPS FQ", 60, 2, &fq_cols, &[], fq_data));
        // AIPS SU with distinct per-IF RESTFREQ and LSRVEL.
        let su_cols = [
            ("ID. NO.", "1J"),
            ("SOURCE", "16A"),
            ("QUAL", "1J"),
            ("CALCODE", "4A"),
            ("RAEPO", "1D"),
            ("DECEPO", "1D"),
            ("RAAPP", "1D"),
            ("DECAPP", "1D"),
            ("PMRA", "1D"),
            ("PMDEC", "1D"),
            ("EPOCH", "1D"),
            ("RESTFREQ", "2D"),
            ("LSRVEL", "2D"),
        ];
        let mut su_data = Vec::new();
        su_data.extend_from_slice(&1_i32.to_be_bytes());
        su_data.extend_from_slice(b"MULTI_IF        ");
        su_data.extend_from_slice(&0_i32.to_be_bytes());
        su_data.extend_from_slice(b"    ");
        for v in [180.0_f64, 30.0, 180.0, 30.0, 0.0, 0.0, 2000.0] {
            su_data.extend_from_slice(&v.to_be_bytes());
        }
        for v in [100.0e9_f64, 200.0e9, 1000.0, 2000.0] {
            su_data.extend_from_slice(&v.to_be_bytes());
        }
        raw.extend_from_slice(&bintable_hdu(
            "AIPS SU",
            116,
            1,
            &su_cols,
            &[card_raw("NO_IF", "2")],
            su_data,
        ));
        let fits_path = tmp.path().join("fq_su.uvfits");
        std::fs::write(&fits_path, raw).unwrap();
        let ms_path = tmp.path().join("fq_su.ms");
        import_uvfits(&fits_path, &ms_path, UvFitsImportOptions::default()).unwrap();

        let ms = MeasurementSet::open(&ms_path).unwrap();
        let spw = ms.subtable(SubtableId::SpectralWindow).unwrap();
        assert_eq!(spw.row_count(), 4);
        // Sorted by FRQSEL: FRQSEL=1 -> SPW 0,1 (+10MHz, +20MHz); FRQSEL=3 -> SPW 2,3 (+30MHz, +40MHz).
        assert_eq!(f64_cell(spw, 0, "REF_FREQUENCY"), 1.01e9);
        assert_eq!(f64_cell(spw, 1, "REF_FREQUENCY"), 1.02e9);
        assert_eq!(f64_cell(spw, 2, "REF_FREQUENCY"), 1.03e9);
        assert_eq!(f64_cell(spw, 3, "REF_FREQUENCY"), 1.04e9);
        assert_eq!(i32_cell(spw, 0, "NET_SIDEBAND"), -1);
        assert_eq!(i32_cell(spw, 1, "NET_SIDEBAND"), 1);

        let src = ms.subtable(SubtableId::Source).unwrap();
        assert_eq!(src.row_count(), 4);
        for (row, (exp_rf, exp_vel)) in [
            (100.0e9, 1000.0),
            (200.0e9, 2000.0),
            (100.0e9, 1000.0),
            (200.0e9, 2000.0),
        ]
        .into_iter()
        .enumerate()
        {
            let ArrayValue::Float64(rf) = src
                .cell_accessor(row, "REST_FREQUENCY")
                .unwrap()
                .array()
                .unwrap()
            else {
                panic!("expected f64 REST_FREQUENCY");
            };
            let ArrayValue::Float64(vel) =
                src.cell_accessor(row, "SYSVEL").unwrap().array().unwrap()
            else {
                panic!("expected f64 SYSVEL");
            };
            assert_eq!(rf[[0]], exp_rf);
            assert_eq!(vel[[0]], exp_vel);
        }
    }

    #[test]
    fn import_bitpix16_blank_and_binary_duplicate_date_with_inttim() {
        let tmp = tempfile::tempdir().unwrap();
        // 1) BITPIX=16 with BLANK=-32768 on ch1 real component.
        let mut g16 = Vec::new();
        for v in [
            0_i16, 0, 0, 0, 0, 258, 1, // params (PZERO4 provides JD)
            10, 20, 4, // ch0: valid
            -32768, 0, 5, // ch1: BLANK real -> must be flagged!
        ] {
            g16.extend_from_slice(&v.to_be_bytes());
        }
        let mut raw16 = random_groups_primary(
            16,
            1,
            1,
            &[
                card_raw("BLANK", "-32768"),
                card_raw("BSCALE", "0.5"),
                card_raw("BZERO", "0.0"),
                card_raw("PZERO4", "2453624.5"),
            ],
            g16,
        );
        raw16.extend_from_slice(&minimal_an_hdu(&[1, 2]));
        let f16 = tmp.path().join("blank16.uvfits");
        std::fs::write(&f16, raw16).unwrap();
        let ms16 = tmp.path().join("blank16.ms");
        import_uvfits(&f16, &ms16, UvFitsImportOptions::default()).unwrap();
        let ms = MeasurementSet::open(&ms16).unwrap();
        let ArrayValue::Bool(flags) = ms
            .main_table()
            .cell_accessor(0, "FLAG")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("expected bool FLAG");
        };
        assert!(!flags[[0, 0]]);
        assert!(flags[[0, 1]]);

        // 2) Legacy AIPS UV binary table with TWO "DATE" columns and INTTIM.
        let primary = header_block(&[
            card_raw("SIMPLE", "T"),
            card_raw("BITPIX", "8"),
            card_raw("NAXIS", "2"),
            card_raw("NAXIS1", "777777701"),
            card_raw("NAXIS2", "0"),
            card_raw("EXTEND", "T"),
        ]);
        let uv_cols = [
            ("UU", "1D"),
            ("VV", "1D"),
            ("WW", "1D"),
            ("DATE", "1D"),
            ("DATE", "1D"),
            ("BASELINE", "1E"),
            ("INTTIM", "1D"),
            ("VISIBILITIES", "3E"),
        ];
        let mut uv_data = Vec::new();
        for v in [0.0_f64, 0.0, 0.0, 2_453_624.5, 0.25] {
            uv_data.extend_from_slice(&v.to_be_bytes());
        }
        uv_data.extend_from_slice(&258.0_f32.to_be_bytes());
        uv_data.extend_from_slice(&12.5_f64.to_be_bytes());
        for v in [1.0_f32, 2.0, 3.0] {
            uv_data.extend_from_slice(&v.to_be_bytes());
        }
        let uv_extra = [
            card_str("TELESCOP", "TEST"),
            card_str("DATE-OBS", "2005-09-11"),
            card_str("TDIM8", " (3,1,1,1,1,1) "),
            card_str("1CTYP8", "COMPLEX"),
            card_raw("1CRVL8", "1.0"),
            card_raw("1CRPX8", "1.0"),
            card_raw("1CDLT8", "1.0"),
            card_str("2CTYP8", "STOKES"),
            card_raw("2CRVL8", "-1.0"),
            card_raw("2CRPX8", "1.0"),
            card_raw("2CDLT8", "-1.0"),
            card_str("3CTYP8", "FREQ"),
            card_raw("3CRVL8", "1.0E9"),
            card_raw("3CRPX8", "1.0"),
            card_raw("3CDLT8", "1.0E6"),
            card_str("4CTYP8", "IF"),
            card_raw("4CRVL8", "1.0"),
            card_raw("4CRPX8", "1.0"),
            card_raw("4CDLT8", "1.0"),
            card_str("5CTYP8", "RA"),
            card_raw("5CRVL8", "10.0"),
            card_raw("5CRPX8", "1.0"),
            card_raw("5CDLT8", "1.0"),
            card_str("6CTYP8", "DEC"),
            card_raw("6CRVL8", "20.0"),
            card_raw("6CRPX8", "1.0"),
            card_raw("6CDLT8", "1.0"),
        ];
        let mut raw_bin = primary;
        raw_bin.extend_from_slice(&bintable_hdu(
            "AIPS UV", 64, 1, &uv_cols, &uv_extra, uv_data,
        ));
        raw_bin.extend_from_slice(&minimal_an_hdu(&[1, 2]));
        let fbin = tmp.path().join("bin_two_dates.uvfits");
        std::fs::write(&fbin, raw_bin).unwrap();
        let ms_bin = tmp.path().join("bin_two_dates.ms");
        import_uvfits(&fbin, &ms_bin, UvFitsImportOptions::default()).unwrap();
        let ms = MeasurementSet::open(&ms_bin).unwrap();
        let main = ms.main_table();
        assert_eq!(f64_cell(main, 0, "TIME"), (53_624.0 + 0.25) * 86_400.0);
        assert_eq!(f64_cell(main, 0, "INTERVAL"), 12.5);
    }

    #[test]
    fn import_rejects_oom_ids_truncated_and_bad_paths_with_clean_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let mut group = Vec::new();
        for v in [
            0.0_f32,
            0.0,
            0.0,
            2_453_624.0,
            0.5,
            258.0,
            1.0,
            1.0,
            2.0,
            4.0,
            3.0,
            4.0,
            4.0,
        ] {
            group.extend_from_slice(&v.to_be_bytes());
        }
        // 1) Huge NOSTA OOM bomb must be rejected cleanly without leaving staging dirs.
        let mut oom_an = random_groups_primary(-32, 1, 1, &[], group.clone());
        oom_an.extend_from_slice(&minimal_an_hdu(&[2_000_000_000]));
        let oom_path = tmp.path().join("oom_an.uvfits");
        std::fs::write(&oom_path, &oom_an).unwrap();
        let out_dir = tmp.path().join("work");
        std::fs::create_dir(&out_dir).unwrap();
        assert!(
            import_uvfits(
                &oom_path,
                &out_dir.join("out.ms"),
                UvFitsImportOptions::default()
            )
            .is_err()
        );
        assert_eq!(std::fs::read_dir(&out_dir).unwrap().count(), 0);

        // 2) Truncated payload rejected cleanly.
        let trunc_path = tmp.path().join("trunc.uvfits");
        std::fs::write(&trunc_path, &oom_an[..2880]).unwrap();
        assert!(
            import_uvfits(
                &trunc_path,
                &out_dir.join("trunc.ms"),
                UvFitsImportOptions::default()
            )
            .is_err()
        );
        assert_eq!(std::fs::read_dir(&out_dir).unwrap().count(), 0);

        // 3) Empty output path rejected up front.
        assert!(import_uvfits(&oom_path, Path::new(""), UvFitsImportOptions::default()).is_err());

        // 4) Per-subarray Scan tracks independent previous_time.
        let mut scan_a = Scan::default();
        let mut scan_b = Scan::default();
        let meta = |time, array| GroupMetadata {
            time,
            antennas: [0, 1],
            array,
            field: 0,
            frequency: 0,
            uvw: [0.0; 3],
            interval: None,
        };
        scan_a.record(&meta(1000.0, 0));
        scan_b.record(&meta(5000.0, 1));
        scan_a.record(&meta(1010.0, 0));
        scan_b.record(&meta(5010.0, 1));
        assert_eq!(scan_a.number, 1);
        assert_eq!(scan_b.number, 1);
    }
}
