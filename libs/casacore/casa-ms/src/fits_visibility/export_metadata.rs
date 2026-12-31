// SPDX-License-Identifier: LGPL-3.0-or-later
//! AIPS frequency, antenna and source extension tables for UVFITS output.

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::EpochRef;
use casa_core::measures::{
    MEpoch, MPosition, MeasFrame, MeasuresProvider, MjdHighPrec, PositionRef,
};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_tables::Table;
use fitsio::FitsFile;
use fitsio::hdu::FitsHdu;
use fitsio::tables::{ColumnDataType as Type, ColumnDescription, WritesCol};

use super::export_calibration::{write_system_calibration, write_weather};
use super::export_layout::{
    MAX_F32_EXACT_INT, OutputLayout, checked_row_index, f64_cell, has_column, i32_cell, subtable,
};
use super::invalid;
use super::uvfits_export::{UvFitsExportOptions, fits_date};
use crate::derived::engine::resolve_direction_reference;
use crate::{MeasurementSet, MsResult, SubtableId};

pub(super) struct ExportHeader {
    pub(super) telescope: String,
    pub(super) observer: String,
    pub(super) object: String,
    pub(super) epoch: f64,
    pub(super) epoch_reference: EpochRef,
    pub(super) direction_deg: [f64; 2],
    pub(super) antenna_numbers: Vec<i32>,
    separate_baselines: bool,
    pub(super) time: f64,
    pub(super) rest_frequency: f64,
    pub(super) measures: Option<Arc<dyn MeasuresProvider>>,
}

impl ExportHeader {
    pub(super) fn read(ms: &MeasurementSet, layout: &OutputLayout) -> MsResult<Self> {
        let obs = subtable(ms, SubtableId::Observation)?;
        if obs.row_count() == 0 {
            return Err(invalid("OBSERVATION subtable is empty"));
        }
        let telescope = string_cell(obs, 0, "TELESCOPE_NAME")?.to_owned();
        let antenna = subtable(ms, SubtableId::Antenna)?;
        if antenna.row_count() == 0 {
            return Err(invalid("ANTENNA subtable is empty"));
        }
        let antenna_count = i32::try_from(antenna.row_count())
            .ok()
            .filter(|&count| count <= MAX_F32_EXACT_INT)
            .ok_or_else(|| invalid("ANTENNA subtable exceeds UVFITS antenna limit"))?;
        let numbers = (0..antenna.row_count())
            .map(|row| {
                let name = string_cell(antenna, row, "NAME")?;
                let parse = if telescope.contains("VLA") {
                    name.trim_start_matches(|c: char| !c.is_ascii_digit())
                } else {
                    name
                };
                Ok(parse.parse::<i32>().ok())
            })
            .collect::<MsResult<Option<Vec<_>>>>()?;
        let antenna_numbers = match numbers {
            Some(numbers)
                if numbers
                    .iter()
                    .all(|&number| (1..=MAX_F32_EXACT_INT).contains(&number))
                    && numbers
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == numbers.len() =>
            {
                numbers
            }
            _ => (1..=antenna_count).collect(),
        };
        let field = subtable(ms, SubtableId::Field)?;
        if field.row_count() == 0 {
            return Err(invalid("FIELD subtable is empty"));
        }
        let (header_field, object, direction_deg) = if layout.multi {
            (0, "MULTI".to_owned(), [0.0; 2])
        } else {
            let row = checked_row_index(layout.field, field.row_count(), "field")?;
            let mut angles = direction_degrees(field, row)?;
            angles[0] = angles[0].rem_euclid(360.0);
            (row, string_cell(field, row, "NAME")?.to_owned(), angles)
        };
        let epoch = epoch_from_direction_ref(field_direction_ref(field, "PHASE_DIR", header_field));
        let rest_frequency = ms
            .subtable(SubtableId::Source)
            .filter(|source| source.row_count() > 0)
            .map_or(0.0, |source| {
                optional_array_first(source, 0, "REST_FREQUENCY")
            });
        let first_row = layout
            .rows
            .iter()
            .map(|row| row.index)
            .min()
            .expect("export has rows");
        let time = f64_cell(ms.main_table(), first_row, "TIME")?;
        if !time.is_finite() {
            return Err(invalid("Non-finite observation TIME in MeasurementSet"));
        }
        let epoch_reference = measure_ref(ms.main_table(), "TIME")
            .parse::<EpochRef>()
            .unwrap_or(EpochRef::UTC);
        let max_antenna = antenna_numbers.iter().copied().max().unwrap_or(0);
        let max_array = layout.rows.iter().map(|row| row.array).max().unwrap_or(0);
        // Packed BASELINE = 256*a1 + a2 + 0.01*array overflows into a2 for array >= 100
        // and loses f32 subarray precision (ULP >= 0.00390625) when a1 >= 128 and array > 0.
        let separate_baselines =
            max_antenna >= 256 || max_array >= 100 || (max_array > 0 && max_antenna >= 128);
        Ok(Self {
            telescope,
            observer: string_cell(obs, 0, "OBSERVER")?.to_owned(),
            object,
            epoch,
            epoch_reference,
            direction_deg,
            antenna_numbers,
            separate_baselines,
            time,
            rest_frequency,
            measures: fits_measures(),
        })
    }

    pub(super) fn frame(&self, time: f64, reference: EpochRef) -> MsResult<MeasFrame> {
        let mjd = time / 86_400.0;
        let mut frame =
            MeasFrame::new().with_epoch(MEpoch::new(MjdHighPrec::from_mjd(mjd), reference));
        if let Some(measures) = &self.measures {
            frame = frame.with_measures(Arc::clone(measures));
        }
        if frame.dut1_for_mjd(mjd)?.is_none() {
            frame = frame.with_dut1(0.0);
        }
        Ok(frame)
    }

    pub(super) fn separate_baselines(&self) -> bool {
        self.separate_baselines
    }
}

#[cfg(not(test))]
pub(super) fn fits_measures() -> Option<Arc<dyn MeasuresProvider>> {
    use casa_measures::MeasuresRuntime;
    use std::sync::Mutex;

    // Catalogs are immutable for the lifetime of a runtime. Keep one provider
    // across exports, and follow a newly selected data root on the next call.
    static RUNTIME: Mutex<Option<Arc<MeasuresRuntime>>> = Mutex::new(None);
    let root = MeasuresRuntime::discover_candidates()
        .ok()?
        .into_iter()
        .find(|candidate| candidate.complete)?
        .path
        .canonicalize()
        .ok()?;
    let mut current = RUNTIME.lock().ok()?;
    if let Some(runtime) = current.as_ref()
        && runtime.root() == root
    {
        return Some(runtime.clone());
    }
    let runtime = Arc::new(MeasuresRuntime::open(root, Default::default()).ok()?);
    *current = Some(runtime.clone());
    Some(runtime)
}

#[cfg(test)]
pub(super) fn fits_measures() -> Option<Arc<dyn MeasuresProvider>> {
    crate::open_measures_runtime().ok()
}

pub(super) fn write_extensions(
    fits: &mut FitsFile,
    ms: &MeasurementSet,
    layout: &OutputLayout,
    metadata: &ExportHeader,
    options: &UvFitsExportOptions<'_>,
) -> MsResult<()> {
    write_frequency(fits, layout, &metadata.telescope)?;
    write_antenna(fits, ms, layout, metadata, options.writestation)?;
    if layout.multi || layout.astron_bin_width.is_some() {
        write_source(fits, ms, layout, metadata)?;
    }
    if options.writesyscal {
        write_system_calibration(fits, ms, layout, metadata)?;
    }
    write_weather(fits, ms, metadata)
}

fn write_frequency(fits: &mut FitsFile, layout: &OutputLayout, telescope: &str) -> MsResult<()> {
    let count = if layout.combine {
        layout.windows.len()
    } else {
        1
    };
    let hdu = create_table(
        fits,
        "AIPS FQ",
        &[
            ("FRQSEL", Type::Int, 1, ""),
            ("IF FREQ", Type::Double, count, "HZ"),
            ("CH WIDTH", Type::Float, count, "HZ"),
            ("TOTAL BANDWIDTH", Type::Float, count, "HZ"),
            ("SIDEBAND", Type::Int, count, ""),
        ],
    )?;
    hdu.write_key(fits, "EXTVER", 1).map_err(invalid)?;
    hdu.write_key(fits, "NO_IF", count as i32)
        .map_err(invalid)?;
    let ids = if layout.combine {
        vec![1]
    } else {
        (1..=layout.windows.len() as i32).collect()
    };
    let offsets = layout
        .windows
        .iter()
        .map(|window| {
            if matches!(telescope, "IRAM PDB" | "IRAM_PDB") {
                0.0
            } else {
                window.frequency - layout.reference
            }
        })
        .collect::<Vec<_>>();
    let increments = layout
        .windows
        .iter()
        .map(|window| {
            (if telescope == "ALMA" {
                layout.step.abs().copysign(window.increment)
            } else {
                layout.step
            }) as f32
        })
        .collect::<Vec<_>>();
    let bandwidths = layout
        .windows
        .iter()
        .map(|window| window.bandwidth as f32)
        .collect::<Vec<_>>();
    let sidebands = layout
        .windows
        .iter()
        .map(|window| {
            if telescope == "ALMA" {
                if window.increment < 0.0 { -1 } else { 1 }
            } else {
                window.sideband
            }
        })
        .collect::<Vec<_>>();
    put(&hdu, fits, "FRQSEL", &ids)?;
    put(&hdu, fits, "IF FREQ", &offsets)?;
    put(&hdu, fits, "CH WIDTH", &increments)?;
    put(&hdu, fits, "TOTAL BANDWIDTH", &bandwidths)?;
    put(&hdu, fits, "SIDEBAND", &sidebands)
}

fn write_antenna(
    fits: &mut FitsFile,
    ms: &MeasurementSet,
    layout: &OutputLayout,
    meta: &ExportHeader,
    station: bool,
) -> MsResult<()> {
    let antenna = subtable(ms, SubtableId::Antenna)?;
    let obs = subtable(ms, SubtableId::Observation)?;
    let names = fingerprints(antenna, "NAME")?;
    let stations = fingerprints(antenna, "STATION")?;
    let names = if (station || all_equal(&names)) && !all_equal(&stations) {
        stations
    } else {
        names
    };
    let frame = measure_ref(antenna, "POSITION")
        .parse::<PositionRef>()
        .unwrap_or(PositionRef::ITRF);
    let feeds = relevant_feeds(ms, layout)?;
    let cells = antenna_cells(antenna, frame, &feeds)?;
    for array in 0..obs.row_count() {
        let telescope = string_cell(obs, array, "TELESCOPE_NAME")?;
        let hdu = create_table(
            fits,
            "AIPS AN",
            &[
                ("ANNAME", Type::String, 8, ""),
                ("STABXYZ", Type::Double, 3, "METERS"),
                ("ORBPARM", Type::Double, 0, ""),
                ("NOSTA", Type::Int, 1, ""),
                ("MNTSTA", Type::Int, 1, ""),
                ("STAXOF", Type::Float, 1, "METERS"),
                ("POLTYA", Type::String, 1, ""),
                ("POLAA", Type::Float, 1, "DEGREES"),
                ("POLCALA", Type::Float, 1, ""),
                ("POLTYB", Type::String, 1, ""),
                ("POLAB", Type::Float, 1, "DEGREES"),
                ("POLCALB", Type::Float, 1, ""),
                ("DIAMETER", Type::Float, 1, ""),
            ],
        )?;
        hdu.write_key(fits, "EXTVER", (array + 1) as i32)
            .map_err(invalid)?;
        write_antenna_keywords(fits, &hdu, telescope, layout.reference, meta)?;
        put_strings(&hdu, fits, "ANNAME", &names)?;
        put(&hdu, fits, "STABXYZ", &cells.positions)?;
        put(&hdu, fits, "NOSTA", &meta.antenna_numbers)?;
        put(&hdu, fits, "MNTSTA", &cells.mounts)?;
        put(&hdu, fits, "STAXOF", &cells.offsets)?;
        put(&hdu, fits, "DIAMETER", &cells.diameters)?;
        for (index, suffix) in ["A", "B"].into_iter().enumerate() {
            put_strings(
                &hdu,
                fits,
                &format!("POLTY{suffix}"),
                &cells.polarizations[index],
            )?;
            put(&hdu, fits, &format!("POLA{suffix}"), &cells.angles[index])?;
            put(
                &hdu,
                fits,
                &format!("POLCAL{suffix}"),
                &vec![0.0f32; names.len()],
            )?;
        }
    }
    Ok(())
}

fn write_antenna_keywords(
    fits: &mut FitsFile,
    hdu: &FitsHdu,
    telescope: &str,
    reference: f64,
    meta: &ExportHeader,
) -> MsResult<()> {
    let time = MjdHighPrec::from_mjd(meta.time / 86_400.0);
    let epoch = MEpoch::new(time, meta.epoch_reference);
    let frame = meta.frame(meta.time, meta.epoch_reference)?;
    let utc = epoch.convert_to(EpochRef::UTC, &frame).map_err(invalid)?;
    let utc_val = utc.value();
    let (iat_utc, start) = match epoch.convert_to(EpochRef::TAI, &frame) {
        Ok(tai) => {
            let tai_val = tai.value();
            let diff =
                ((tai_val.day() - utc_val.day()) + (tai_val.frac() - utc_val.frac())) * 86_400.0;
            (diff, tai_val.day())
        }
        Err(_) => (0.0, utc_val.day()),
    };
    let (x, y) = frame
        .polar_motion_for_mjd(utc_val.day())?
        .unwrap_or((0.0, 0.0));
    let polar_m = |arcseconds: f64| 6_356_752.31 * (arcseconds / 3600.0).to_radians();
    let dut1 = frame.dut1_for_mjd(utc_val.as_mjd())?.unwrap_or(0.0);
    let gst = [start, start + 1.0].map(|day| {
        MEpoch::new(MjdHighPrec::from_mjd(day), EpochRef::UTC)
            .convert_to(EpochRef::GMST1, &frame)
            .map(|value| value.value())
    });
    let [gst, next] = gst;
    let gst = gst.map_err(invalid)?;
    let next = next.map_err(invalid)?;
    let degrees = 360.0 * ((next.day() - gst.day()) + (next.frac() - gst.frac()));
    for (key, value) in [
        ("ARRAYX", 0.0),
        ("ARRAYY", 0.0),
        ("ARRAYZ", 0.0),
        ("GSTIA0", 360.0 * gst.frac()),
        ("DEGPDY", degrees),
        ("FREQ", reference),
        ("POLARX", polar_m(x)),
        ("POLARY", polar_m(y)),
        ("UT1UTC", dut1),
        ("IATUTC", iat_utc),
    ] {
        hdu.write_key(fits, key, value).map_err(invalid)?;
    }
    for (key, value) in [("NUMORB", 0), ("NOPCAL", 0)] {
        hdu.write_key(fits, key, value).map_err(invalid)?;
    }
    let date = fits_date(meta.time);
    let reference = meta.epoch_reference.to_string();
    for (key, value) in [
        ("RDATE", date.as_str()),
        ("TIMSYS", reference.as_str()),
        ("ARRNAM", telescope),
        ("POLTYPE", " "),
        ("XYZHAND", "RIGHT"),
        ("FRAME", "ITRF"),
    ] {
        hdu.write_key(fits, key, value).map_err(invalid)?;
    }
    Ok(())
}

type Feed = [(String, f32); 2];

fn relevant_feeds(ms: &MeasurementSet, layout: &OutputLayout) -> MsResult<BTreeMap<i32, Feed>> {
    let table = subtable(ms, SubtableId::Feed)?;
    let angle_units = quantum_units(table, "RECEPTOR_ANGLE");
    let degrees = Unit::new("deg").map_err(invalid)?;
    let mut feeds = BTreeMap::new();
    for row in 0..table.row_count() {
        let id = i32_cell(table, row, "ANTENNA_ID")?;
        let spw = i32_cell(table, row, "SPECTRAL_WINDOW_ID")?;
        if feeds.contains_key(&id)
            || (spw >= 0 && !layout.windows.iter().any(|window| window.id == spw))
        {
            continue;
        }
        let ArrayValue::String(types) = table.cell_accessor(row, "POLARIZATION_TYPE")?.array()?
        else {
            return Err(invalid("Invalid feed polarization type"));
        };
        let angles = numeric_array(table, row, "RECEPTOR_ANGLE")?;
        let mut hands = std::array::from_fn(|_| (" ".to_owned(), 0.0));
        for (index, (hand, pol)) in hands.iter_mut().zip(types.iter()).enumerate() {
            let angle = angles.get(index).copied().unwrap_or(0.0);
            let unit = angle_units
                .get(index)
                .or_else(|| angle_units.first())
                .map_or("rad", String::as_str);
            let deg = Quantity::new(angle, unit)
                .and_then(|value| value.get_value_in(&degrees))
                .unwrap_or_else(|_| angle.to_degrees());
            *hand = (pol.as_str().to_owned(), deg as f32);
        }
        feeds.insert(id, hands);
    }
    Ok(feeds)
}

#[derive(Default)]
struct AntennaCells {
    positions: Vec<f64>,
    mounts: Vec<i32>,
    offsets: Vec<f32>,
    diameters: Vec<f32>,
    polarizations: [Vec<String>; 2],
    angles: [Vec<f32>; 2],
}

fn antenna_cells(
    table: &Table,
    frame: PositionRef,
    feeds: &BTreeMap<i32, Feed>,
) -> MsResult<AntennaCells> {
    let mut cells = AntennaCells::default();
    for row in 0..table.row_count() {
        let position = numeric_array(table, row, "POSITION")?;
        let [x, y, z]: [f64; 3] = position
            .try_into()
            .map_err(|_| invalid("Invalid antenna position shape"))?;
        let position = match frame {
            PositionRef::ITRF => MPosition::new_itrf(x, y, z),
            PositionRef::WGS84 => MPosition::new_wgs84(x, y, z),
        };
        cells.positions.extend(
            position
                .convert_to(PositionRef::ITRF)
                .map_err(invalid)?
                .values(),
        );
        let mount = string_cell(table, row, "MOUNT")?.to_uppercase();
        let names = [
            "ALT-AZ+NASMYTH-R",
            "ALT-AZ+NASMYTH-L",
            "ALT-AZ+BWG-R",
            "ALT-AZ+BWG-L",
            "ALT-AZ",
            "EQUATORIAL",
            "ORBIT",
            "X-Y",
            "BIZARRE",
        ];
        cells.mounts.push(
            names
                .iter()
                .position(|name| mount.contains(name))
                .map_or(9, |index| [4, 5, 6, 7, 0, 1, 2, 3, 8][index]),
        );
        cells.offsets.push(
            numeric_array(table, row, "OFFSET")?
                .first()
                .copied()
                .unwrap_or_default() as f32,
        );
        cells
            .diameters
            .push(f64_cell(table, row, "DISH_DIAMETER")? as f32);
        for index in 0..2 {
            let feed = feeds.get(&(row as i32)).map(|hands| &hands[index]);
            cells.polarizations[index]
                .push(feed.map_or_else(|| " ".to_owned(), |value| value.0.clone()));
            cells.angles[index].push(feed.map_or(0.0, |value| value.1));
        }
    }
    Ok(cells)
}

fn write_source(
    fits: &mut FitsFile,
    ms: &MeasurementSet,
    layout: &OutputLayout,
    meta: &ExportHeader,
) -> MsResult<()> {
    let field = subtable(ms, SubtableId::Field)?;
    let fields = fingerprints(field, "NAME")?;
    let truncated_names = fields
        .iter()
        .map(|name| fits_string_key(name, 20))
        .collect::<Vec<_>>();
    let width = layout.windows.len();
    let hdu = create_table(
        fits,
        "AIPS SU",
        &[
            ("ID. NO.", Type::Int, 1, ""),
            ("SOURCE", Type::String, 20, ""),
            ("QUAL", Type::Int, 1, ""),
            ("CALCODE", Type::String, 4, ""),
            ("IFLUX", Type::Float, width, "JY"),
            ("QFLUX", Type::Float, width, "JY"),
            ("UFLUX", Type::Float, width, "JY"),
            ("VFLUX", Type::Float, width, "JY"),
            ("FREQOFF", Type::Double, width, "HZ"),
            ("BANDWIDTH", Type::Double, 1, "HZ"),
            ("RAEPO", Type::Double, 1, "DEGREES"),
            ("DECEPO", Type::Double, 1, "DEGREES"),
            ("EPOCH", Type::Double, 1, "YEARS"),
            ("RAAPP", Type::Double, 1, "DEGREES"),
            ("DECAPP", Type::Double, 1, "DEGREES"),
            ("LSRVEL", Type::Double, width, "M/SEC"),
            ("RESTFREQ", Type::Double, width, "HZ"),
            ("PMRA", Type::Double, 1, "DEG/DAY"),
            ("PMDEC", Type::Double, 1, "DEG/DAY"),
        ],
    )?;
    hdu.write_key(fits, "EXTVER", 1).map_err(invalid)?;
    hdu.write_key(fits, "NO_IF", width as i32)
        .map_err(invalid)?;
    hdu.write_key(fits, "FREQID", 1).map_err(invalid)?;
    if layout.astron_bin_width.is_some() {
        let spectral = subtable(ms, SubtableId::SpectralWindow)?;
        for (keyword, column) in [
            ("VELTYP", "NFRA_VELOCDEFINITION"),
            ("VELDEF", "NFRA_CONVERSIONTYPE"),
        ] {
            if has_column(spectral, column) && spectral.is_cell_defined(0, column)? {
                hdu.write_key(
                    fits,
                    keyword,
                    string_cell(spectral, 0, column)?.to_ascii_uppercase(),
                )
                .map_err(invalid)?;
            }
        }
    }
    let sources = ms.subtable(SubtableId::Source);
    let mut source_rows = BTreeMap::new();
    if let Some(table) = sources {
        for index in 0..table.row_count() {
            if let Ok(source_id) = i32_cell(table, index, "SOURCE_ID") {
                source_rows.entry(source_id).or_insert(index);
            }
        }
    }
    let mut cells = SourceCells::default();
    for (&id, &number) in &layout.fields {
        let row = checked_row_index(id, fields.len(), "field")?;
        let name = &fields[row];
        let key = &truncated_names[row];
        cells.ids.push(number);
        cells.names.push(name.clone());
        cells.qualifiers.push(
            if truncated_names.iter().filter(|other| *other == key).count() > 1 {
                id
            } else {
                0
            },
        );
        let direction_ref = field_direction_ref(field, "PHASE_DIR", row);
        cells.epochs.push(epoch_from_direction_ref(direction_ref));
        cells.directions.push(direction_degrees(field, row)?);
        cells
            .apparent
            .push(apparent_directions(field, row, direction_ref, meta)?);
        let source_id = i32_cell(field, row, "SOURCE_ID")?;
        let source = sources.zip(source_rows.get(&source_id).copied());
        cells.record_source(source, width)?;
    }
    cells.write(fits, &hdu, width, layout.windows[0].bandwidth)
}

#[derive(Default)]
struct SourceCells {
    ids: Vec<i32>,
    names: Vec<String>,
    qualifiers: Vec<i32>,
    codes: Vec<String>,
    epochs: Vec<f64>,
    directions: Vec<[f64; 2]>,
    apparent: Vec<[f64; 2]>,
    frequencies: Vec<f64>,
    velocities: Vec<f64>,
    motion: Vec<[f64; 2]>,
}

impl SourceCells {
    fn record_source(&mut self, source: Option<(&Table, usize)>, width: usize) -> MsResult<()> {
        if let Some((table, row)) = source {
            self.codes.push(string_cell(table, row, "CODE")?.to_owned());
            self.motion.push(proper_motion(table, row)?);
            self.frequencies.extend(std::iter::repeat_n(
                optional_array_first(table, row, "REST_FREQUENCY"),
                width,
            ));
            self.velocities.extend(std::iter::repeat_n(
                optional_array_first(table, row, "SYSVEL"),
                width,
            ));
        } else {
            self.codes.push(String::new());
            self.motion.push([0.0; 2]);
            self.frequencies.extend(std::iter::repeat_n(0.0, width));
            self.velocities.extend(std::iter::repeat_n(0.0, width));
        }
        Ok(())
    }

    fn write(
        self,
        fits: &mut FitsFile,
        hdu: &FitsHdu,
        width: usize,
        bandwidth: f64,
    ) -> MsResult<()> {
        let count = self.ids.len();
        let cells = width
            .checked_mul(count)
            .ok_or_else(|| invalid("AIPS SU table size overflow"))?;
        put(hdu, fits, "ID. NO.", &self.ids)?;
        put_strings(hdu, fits, "SOURCE", &self.names)?;
        put(hdu, fits, "QUAL", &self.qualifiers)?;
        put_strings(hdu, fits, "CALCODE", &self.codes)?;
        let flux = vec![0.0f32; cells];
        for name in ["IFLUX", "QFLUX", "UFLUX", "VFLUX"] {
            put(hdu, fits, name, &flux)?;
        }
        put(hdu, fits, "FREQOFF", &vec![0.0f64; cells])?;
        put(hdu, fits, "BANDWIDTH", &vec![bandwidth; count])?;
        put(hdu, fits, "EPOCH", &self.epochs)?;
        put(hdu, fits, "RESTFREQ", &self.frequencies)?;
        put(hdu, fits, "LSRVEL", &self.velocities)?;
        for (columns, pairs) in [
            (["RAEPO", "DECEPO"], self.directions),
            (["RAAPP", "DECAPP"], self.apparent),
            (["PMRA", "PMDEC"], self.motion),
        ] {
            for (index, name) in columns.into_iter().enumerate() {
                put(
                    hdu,
                    fits,
                    name,
                    &pairs.iter().map(|pair| pair[index]).collect::<Vec<_>>(),
                )?;
            }
        }
        Ok(())
    }
}

fn proper_motion(table: &Table, row: usize) -> MsResult<[f64; 2]> {
    let column = "PROPER_MOTION";
    if !has_column(table, column) || !table.is_cell_defined(row, column)? {
        return Ok([0.0; 2]);
    }
    let motion = numeric_array(table, row, column)?;
    let mut values = [0.0; 2];
    let units = quantum_units(table, column);
    let degrees_per_day = Unit::new("deg/d").map_err(invalid)?;
    for (axis, (output, input)) in values.iter_mut().zip(motion).enumerate() {
        let unit = units
            .get(axis)
            .or_else(|| units.first())
            .map_or("rad/s", String::as_str);
        // CASA treats a value with unrecognized or incompatible units as deg/d.
        *output = Quantity::new(input, unit)
            .and_then(|value| value.get_value_in(&degrees_per_day))
            .unwrap_or(input);
    }
    Ok(values)
}

pub(super) fn field_direction_ref(table: &Table, column: &str, row: usize) -> DirectionRef {
    resolve_direction_reference(table, "FIELD", column, row).unwrap_or(DirectionRef::J2000)
}

fn epoch_from_direction_ref(reference: DirectionRef) -> f64 {
    if reference.as_str().contains("1950") {
        1950.0
    } else {
        2000.0
    }
}

pub(super) fn direction_radians(table: &Table, row: usize, column: &str) -> MsResult<[f64; 2]> {
    let ArrayValue::Float64(value) = table.cell_accessor(row, column)?.array()? else {
        return Err(invalid(format!(
            "Invalid direction column {column} in FIELD"
        )));
    };
    if value.ndim() != 2 || value.shape()[0] != 2 || value.shape()[1] == 0 {
        return Err(invalid(format!(
            "Invalid direction shape in FIELD {column}"
        )));
    }
    let angles = [value[[0, 0]], value[[1, 0]]];
    if !angles[0].is_finite() || !angles[1].is_finite() {
        return Err(invalid(format!("Non-finite direction in FIELD {column}")));
    }
    Ok(angles)
}

fn direction_degrees(table: &Table, row: usize) -> MsResult<[f64; 2]> {
    Ok(direction_radians(table, row, "PHASE_DIR")?.map(f64::to_degrees))
}

fn apparent_directions(
    table: &Table,
    row: usize,
    reference: DirectionRef,
    meta: &ExportHeader,
) -> MsResult<[f64; 2]> {
    let angles = direction_radians(table, row, "PHASE_DIR")?;
    let direction = MDirection::from_angles(angles[0], angles[1], reference);
    let time = f64_cell(table, row, "TIME")?;
    if !time.is_finite() {
        return Err(invalid("Non-finite TIME in FIELD subtable"));
    }
    let reference = measure_ref(table, "TIME")
        .parse::<EpochRef>()
        .unwrap_or(meta.epoch_reference);
    let frame = meta.frame(time, reference)?;
    let direction = direction
        .convert_to(DirectionRef::APP, &frame)
        .map_err(invalid)?;
    let (ra, dec) = direction.as_angles();
    Ok([ra.sin().atan2(ra.cos()).to_degrees(), dec.to_degrees()])
}

pub(super) fn quantum_units(table: &Table, column: &str) -> Vec<String> {
    match table
        .column_keywords(column)
        .and_then(|record| record.get("QuantumUnits"))
    {
        Some(Value::Array(ArrayValue::String(units))) => units
            .iter()
            .filter(|unit| !unit.is_empty())
            .cloned()
            .collect(),
        Some(Value::Scalar(ScalarValue::String(unit))) if !unit.is_empty() => vec![unit.clone()],
        _ => Vec::new(),
    }
}

fn fits_string_key(value: &str, width: usize) -> &[u8] {
    let bytes = value.as_bytes();
    let truncated = &bytes[..bytes.len().min(width)];
    let end = truncated
        .iter()
        .rposition(|&byte| byte != b' ')
        .map_or(0, |index| index + 1);
    &truncated[..end]
}

fn optional_array_first(table: &Table, row: usize, column: &str) -> f64 {
    if has_column(table, column) {
        numeric_array(table, row, column)
            .ok()
            .and_then(|values| values.first().copied())
            .unwrap_or_default()
    } else {
        0.0
    }
}

fn all_equal(values: &[String]) -> bool {
    values.windows(2).all(|pair| pair[0] == pair[1])
}

fn fingerprints(table: &Table, column: &str) -> MsResult<Vec<String>> {
    (0..table.row_count())
        .map(|row| string_cell(table, row, column).map(str::to_owned))
        .collect()
}

fn numeric_array(table: &Table, row: usize, column: &str) -> MsResult<Vec<f64>> {
    match table.cell_accessor(row, column)?.array()? {
        ArrayValue::Float64(value) => Ok(value.iter().copied().collect()),
        _ => Err(invalid(format!(
            "Invalid floating point array column {column}"
        ))),
    }
}

fn string_cell<'a>(table: &'a Table, row: usize, column: &str) -> MsResult<&'a str> {
    match table.cell_accessor(row, column)?.scalar()? {
        ScalarValue::String(value) => Ok(value),
        _ => Err(invalid(format!("Invalid string column {column}"))),
    }
}

pub(super) fn measure_ref<'a>(table: &'a Table, column: &str) -> &'a str {
    match table
        .column_keywords(column)
        .and_then(|keywords| keywords.get("MEASINFO"))
    {
        Some(Value::Record(info)) => match info.get("Ref") {
            Some(Value::Scalar(ScalarValue::String(reference))) => reference,
            _ => "",
        },
        _ => "",
    }
}

pub(super) fn create_table(
    fits: &mut FitsFile,
    name: &str,
    columns: &[(&str, Type, usize, &str)],
) -> MsResult<FitsHdu> {
    let descriptors = columns
        .iter()
        .map(|&(name, kind, count, _)| {
            ColumnDescription::new(name)
                .with_type(kind)
                .that_repeats(count)
                .create()
                .map_err(invalid)
        })
        .collect::<MsResult<Vec<_>>>()?;
    let hdu = fits.create_table(name, &descriptors).map_err(invalid)?;
    for (index, &(_, _, _, units)) in columns.iter().enumerate() {
        if !units.is_empty() {
            hdu.write_key(fits, &format!("TUNIT{}", index + 1), units)
                .map_err(invalid)?;
        }
    }
    Ok(hdu)
}

pub(super) fn put<T: WritesCol>(
    hdu: &FitsHdu,
    fits: &mut FitsFile,
    column: &str,
    values: &[T],
) -> MsResult<()> {
    hdu.write_col(fits, column, values)
        .map(|_| ())
        .map_err(invalid)
}

/// Write a fixed-width string column after rejecting interior NUL bytes,
/// avoiding a `CString::into_raw` leak in `fitsio-0.21.10`'s `WritesCol` impl.
fn put_strings(
    hdu: &FitsHdu,
    fits: &mut FitsFile,
    column: &str,
    values: &[String],
) -> MsResult<()> {
    if values.iter().any(|value| value.as_bytes().contains(&0)) {
        return Err(invalid(format!(
            "FITS string column {column} contains an interior NUL byte"
        )));
    }
    put(hdu, fits, column, values)
}

#[cfg(test)]
mod tests {
    use super::super::uvfits_export::export_uvfits;
    use super::super::uvfits_export::test_support::{
        add_field, add_main_row, add_spw, base_ms, default_options, set_column_keyword,
    };
    use super::*;
    use crate::subtable_rows::{f64_array, i32_array, s, string_array, subtable_mut};
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::ColumnSchema;

    fn add_phase_dir_varrefcol(ms: &mut MeasurementSet, codes: &[i32]) {
        let field = subtable_mut(ms, SubtableId::Field).unwrap();
        field
            .add_column(
                ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::Int32),
                Some(Value::Scalar(ScalarValue::Int32(0))),
            )
            .unwrap();
        for (row, &code) in codes.iter().enumerate() {
            field
                .row_accessor_mut()
                .set_cell(row, "PhaseDir_Ref", Value::Scalar(ScalarValue::Int32(code)))
                .unwrap();
        }
        let measinfo = Value::Record(RecordValue::new(vec![
            RecordField::new("type", s("direction")),
            RecordField::new("VarRefCol", s("PhaseDir_Ref")),
            RecordField::new("TabRefTypes", string_array(&["J2000", "B1950"], vec![2])),
            RecordField::new("TabRefCodes", i32_array(&[0, 3], vec![2])),
        ]));
        set_column_keyword(field, "PHASE_DIR", "MEASINFO", measinfo);
    }

    #[test]
    fn single_source_header_uses_selected_field_and_varrefcol_epoch() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "CALIB", 10.0, 20.0);
        add_field(&mut ms, "TARGET_B1950", 30.0, -20.0);
        add_phase_dir_varrefcol(&mut ms, &[0, 3]);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        add_main_row(&mut ms, 5.0e9 + 10.0, [0, 1], 0, 1, 0, 2, 2);

        let mut opts = default_options();
        opts.selection.msselect = Some("FIELD_ID == 1".to_owned());
        let layout = OutputLayout::resolve(&ms, &opts).unwrap();
        let header = ExportHeader::read(&ms, &layout).unwrap();
        assert_eq!(header.object, "TARGET_B1950");
        assert!((header.direction_deg[0] - 30.0).abs() < 1e-12);
        assert!((header.direction_deg[1] + 20.0).abs() < 1e-12);
        assert_eq!(header.epoch, 1950.0);
    }

    #[test]
    fn separate_baselines_triggers_on_subarray_overflow_and_ant128_precision() {
        for (ant_names, array, expected) in [
            (["1", "2"], 0, false),
            (["1", "127"], 5, false),
            (["128", "129"], 0, false),
            (["128", "129"], 6, true),
            (["1", "2"], 100, true),
            (["256", "2"], 0, true),
        ] {
            let mut ms = base_ms(&ant_names, &[]);
            add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
            add_field(&mut ms, "SRC", 0.0, 0.0);
            add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, array, 2, 2);
            let layout = OutputLayout::resolve(&ms, &default_options()).unwrap();
            let header = ExportHeader::read(&ms, &layout).unwrap();
            assert_eq!(
                header.separate_baselines(),
                expected,
                "ant={ant_names:?} array={array}"
            );
        }
    }

    #[test]
    fn write_source_emits_per_field_epoch_and_20byte_truncated_qualifiers() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "LONG_SOURCE_PREFIX20_ALPHA", 15.0, 10.0);
        add_field(&mut ms, "LONG_SOURCE_PREFIX20_BETA", 15.0, 10.0);
        add_phase_dir_varrefcol(&mut ms, &[0, 3]);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        add_main_row(&mut ms, 5.0e9 + 10.0, [0, 1], 0, 1, 0, 2, 2);

        let dir = tempfile::tempdir().unwrap();
        let fits_path = dir.path().join("multi.uvfits");
        let mut opts = default_options();
        opts.multisource = true;
        export_uvfits(&ms, &fits_path, &opts).unwrap();

        let mut fits = FitsFile::open(&fits_path).unwrap();
        let su = fits.hdu("AIPS SU").unwrap();
        let epochs: Vec<f64> = su.read_col(&mut fits, "EPOCH").unwrap();
        let quals: Vec<i32> = su.read_col(&mut fits, "QUAL").unwrap();
        let raapp: Vec<f64> = su.read_col(&mut fits, "RAAPP").unwrap();
        assert_eq!(epochs, vec![2000.0, 1950.0]);
        assert_eq!(quals, vec![0, 1]);
        // B1950->APP precession adds ~0.6-0.8 deg in RA relative to J2000 at the same coords.
        assert!((raapp[1] - raapp[0]).abs() > 0.3);
    }

    #[test]
    fn relevant_feeds_honors_degree_units_and_keeps_second_polarization() {
        let mut ms = base_ms(&["1", "2"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 0.0, 0.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        let feed = subtable_mut(&mut ms, SubtableId::Feed).unwrap();
        set_column_keyword(
            feed,
            "RECEPTOR_ANGLE",
            "QuantumUnits",
            string_array(&["deg"], vec![1]),
        );
        feed.row_accessor_mut()
            .set_cell(0, "RECEPTOR_ANGLE", f64_array(&[45.0], vec![1]))
            .unwrap();
        let layout = OutputLayout::resolve(&ms, &default_options()).unwrap();
        let feeds = relevant_feeds(&ms, &layout).unwrap();
        assert_eq!(feeds[&0][0].0, "X");
        assert!((feeds[&0][0].1 - 45.0).abs() < 1e-4);
        assert_eq!(feeds[&0][1].0, "Y");
        assert_eq!(feeds[&0][1].1, 0.0);
    }

    #[test]
    fn put_strings_rejects_interior_nul_and_empty_subtables_error_cleanly() {
        let mut ms = base_ms(&["A\0B", "2"], &[]);
        add_spw(&mut ms, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut ms, "SRC", 0.0, 0.0);
        add_main_row(&mut ms, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        let dir = tempfile::tempdir().unwrap();
        let err =
            export_uvfits(&ms, &dir.path().join("nul.uvfits"), &default_options()).unwrap_err();
        assert!(err.to_string().contains("NUL"));

        let mut empty_ant = base_ms(&[], &[]);
        add_spw(&mut empty_ant, 2, 1.4e9, 1.0e6, 0);
        add_field(&mut empty_ant, "SRC", 0.0, 0.0);
        add_main_row(&mut empty_ant, 5.0e9, [0, 1], 0, 0, 0, 2, 2);
        let err = export_uvfits(
            &empty_ant,
            &dir.path().join("empty.uvfits"),
            &default_options(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("ANTENNA subtable is empty"));
    }
}
