// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read ATNF Spectral Analysis Package scan tables.

mod asap_row;
mod intent;
mod setup;
mod sources;

use std::collections::HashMap;
use std::path::Path;

use casa_core::{RecordValue, Value};
use casa_tables::{Table, TableOptions};

use self::asap_row::{
    finite_doubles, finite_number, flags, floats, integer, invalid, number, optional_floats,
    string, subtable,
};
use super::{
    Basis, Direction, ImportedScanTable, Integration, Plane, RawIntegration, TimeGroups, Weather,
    metadata, writer::Writer,
};
use casa_ms::{MsResult, OptionalMainColumn};

const DAY: f64 = 86400.0;

/// Read a CASA/ASAP scan table, combining its polarization planes into
/// single-dish integrations with the corresponding MeasurementSet metadata.
///
/// In parallel mode the independent scan-table records are decoded in
/// parallel. Integration and subtable order are the same in both modes.
///
/// # Errors
/// Returns a format error if the scan table cannot be read or contains an
/// unsupported polarization combination, missing cells or inconsistent axes.
pub fn read_asap(path: &Path, parallel: bool) -> MsResult<ImportedScanTable> {
    let table = Table::open(TableOptions::new(path))?;
    if table.row_count() == 0 {
        return Err(invalid("nonempty scan table"));
    }
    let rows = (0..table.row_count())
        .map(|index| table.row_accessor().row(index))
        .collect::<Result<Vec<_>, _>>()?;
    let keywords = table.keywords();
    let mut input_tables = if table.is_reference_table()? {
        table.cache_plain_table_paths()?
    } else {
        vec![path.to_path_buf()]
    };
    let owner = input_tables.first().map_or(path, |path| path.as_path());
    let setup = setup::header(owner, &table, &rows)?;
    let molecules = subtable(owner, keywords, "MOLECULES")?;
    let weather = subtable(owner, keywords, "WEATHER")?;
    let tcal = subtable(owner, keywords, "TCAL")?;
    let linked = keywords
        .fields()
        .iter()
        .filter_map(|field| match &field.value {
            Value::TableRef(reference) => Some(casa_tables::add_directory(reference, owner)),
            _ => None,
        })
        .collect::<Vec<_>>();
    input_tables.extend(linked);
    let (sources, names) = sources::split_sources(&rows, &molecules)?;
    let (fields, field_ids) = sources::fields(&rows, &names)?;
    let decoder = Decoder {
        weather: tag_rows(&weather)?,
        tcal: tag_rows(&tcal)?,
        field_ids,
        basis: Basis::parse(string(keywords, "POLTYPE")?)?,
    };
    let mut samples = decoder.decode(&rows, parallel)?;
    samples.sort_by(|a, b| {
        a.row
            .time
            .total_cmp(&b.row.time)
            .then_with(|| a.row.feed.cmp(&b.row.feed))
            .then_with(|| a.row.window.cmp(&b.row.window))
            .then_with(|| a.plane.index.cmp(&b.plane.index))
    });
    let cross_hands =
        decoder.basis.has_parallel_hands() && samples.iter().any(|sample| sample.plane.index == 3);
    let column = if cross_hands {
        OptionalMainColumn::Data
    } else {
        OptionalMainColumn::FloatData
    };
    let ms = metadata::create(&setup, column, &fields, &sources)?;
    let mut writer = Writer::new(ms, column);
    let mut groups = TimeGroups::default();
    let mut time = None;
    let mut weather = Weather([0.; 5]);
    let channels_for = |window| {
        setup
            .windows
            .get(&window)
            .map(|entry| entry.channels)
            .ok_or_else(|| invalid("IFNO"))
    };
    for mut sample in samples {
        if time != Some(sample.row.time) {
            groups.flush(&mut writer, channels_for)?;
            time = Some(sample.row.time);
        }
        weather = sample.row.weather.unwrap_or(weather);
        sample.row.weather = Some(weather);
        groups.push(sample)?;
    }
    groups.flush(&mut writer, channels_for)?;
    Ok(ImportedScanTable {
        measurement_set: writer.finish()?,
        input_tables,
        auxiliary_tables: Vec::new(),
    })
}

struct Decoder<'a> {
    weather: HashMap<i32, &'a RecordValue>,
    tcal: HashMap<i32, &'a RecordValue>,
    field_ids: HashMap<String, i32>,
    basis: Basis,
}

impl Decoder<'_> {
    fn decode(&self, rows: &[&RecordValue], parallel: bool) -> MsResult<Vec<RawIntegration>> {
        let mut samples = if parallel && rows.len() > 1 {
            let workers = std::thread::available_parallelism()
                .map_or(2, usize::from)
                .clamp(2, 8);
            std::thread::scope(|scope| {
                let tasks = rows
                    .chunks(rows.len().div_ceil(workers))
                    .map(|chunk| scope.spawn(move || self.decode_chunk(chunk)))
                    .collect::<Vec<_>>();
                let mut result = Vec::with_capacity(rows.len());
                for task in tasks {
                    result.extend(task.join().map_err(|_| invalid("parallel reader"))??);
                }
                Ok::<_, casa_ms::MsError>(result)
            })?
        } else {
            self.decode_chunk(rows)?
        };
        samples.retain(|sample| {
            sample.row.time.is_finite()
                && sample.row.time > 0.
                && sample.row.interval.is_finite()
                && sample.row.interval > 0.
                && sample.row.scan >= 0
                && sample.row.feed >= 0
                && sample.row.window >= 0
        });
        Ok(samples)
    }

    fn decode_chunk(&self, rows: &[&RecordValue]) -> MsResult<Vec<RawIntegration>> {
        rows.iter().map(|row| self.record(row)).collect()
    }

    fn record(&self, row: &RecordValue) -> MsResult<RawIntegration> {
        let weather = self
            .weather
            .get(&integer(row, "WEATHER_ID")?)
            .map(|record| read_weather(record))
            .transpose()?;
        let tcal = self
            .tcal
            .get(&integer(row, "TCAL_ID")?)
            .map(|record| floats(record, "TCAL"))
            .transpose()?
            .unwrap_or_default();
        let index = usize::try_from(integer(row, "POLNO")?).map_err(|_| invalid("POLNO"))?;
        let time = finite_number(row, "TIME")? * DAY;
        if !time.is_finite() {
            return Err(invalid("TIME"));
        }
        let interval = finite_number(row, "INTERVAL")?;
        let field = self
            .field_ids
            .get(string(row, "FIELDNAME")?)
            .copied()
            .ok_or_else(|| invalid("FIELDNAME"))?;
        Ok(RawIntegration {
            row: Integration {
                time: if time == 0.0 { 0.0 } else { time },
                interval,
                scan: integer(row, "SCANNO")?,
                antenna: 0,
                field,
                feed: integer(row, "BEAMNO")?,
                window: integer(row, "IFNO")?,
                basis: self.basis,
                state: intent::state(integer(row, "SRCTYPE")?),
                direction: direction(row, "DIRECTION")?,
                weather,
            },
            plane: Plane {
                index,
                data: floats(row, "SPECTRA")?,
                flag: Some(flags(row, "FLAGTRA")?),
                flag_row: integer(row, "FLAGROW")? != 0,
                system_temperature: optional_floats(row, "TSYS")?,
                calibration_temperature: tcal,
            },
        })
    }
}

fn read_weather(record: &RecordValue) -> MsResult<Weather> {
    Ok(Weather([
        number(record, "TEMPERATURE")? as f32,
        number(record, "PRESSURE")? as f32,
        number(record, "HUMIDITY")? as f32,
        number(record, "WINDSPEED")? as f32,
        number(record, "WINDAZ")? as f32,
    ]))
}

fn direction(row: &RecordValue, name: &str) -> MsResult<Direction> {
    Ok(Direction {
        position: finite_doubles(row, name)?
            .try_into()
            .map_err(|_| invalid(name))?,
        rate: if row.get("SCANRATE").is_some() {
            finite_doubles(row, "SCANRATE")?
                .try_into()
                .map_err(|_| invalid("SCANRATE"))?
        } else {
            [0.; 2]
        },
    })
}

fn tag_rows(table: &Table) -> MsResult<HashMap<i32, &RecordValue>> {
    (0..table.row_count())
        .map(|index| {
            let row = table.row_accessor().row(index)?;
            Ok((integer(row, "ID")?, row))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ArrayValue, Complex32, PrimitiveType, RecordField, ScalarValue};
    use casa_ms::SubTable;
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::ArrayD;

    fn f64_vec(values: &[f64]) -> Value {
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![values.len()], values.to_vec()).unwrap(),
        ))
    }

    fn f32_vec(values: &[f32]) -> Value {
        Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(vec![values.len()], values.to_vec()).unwrap(),
        ))
    }

    fn u8_vec(values: &[u8]) -> Value {
        Value::Array(ArrayValue::UInt8(
            ArrayD::from_shape_vec(vec![values.len()], values.to_vec()).unwrap(),
        ))
    }

    fn write_subtables(root: &Path, refval: f64, increment: f64) {
        let mut freq = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("ID", PrimitiveType::Int32),
                ColumnSchema::scalar("REFPIX", PrimitiveType::Float64),
                ColumnSchema::scalar("REFVAL", PrimitiveType::Float64),
                ColumnSchema::scalar("INCREMENT", PrimitiveType::Float64),
            ])
            .unwrap(),
        );
        freq.keywords_mut().upsert(
            "BASEFRAME",
            Value::Scalar(ScalarValue::String(String::from("LSRK"))),
        );
        freq.add_row(RecordValue::new(vec![
            RecordField::new("ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("REFPIX", Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new("REFVAL", Value::Scalar(ScalarValue::Float64(refval))),
            RecordField::new("INCREMENT", Value::Scalar(ScalarValue::Float64(increment))),
        ]))
        .unwrap();
        freq.save(TableOptions::new(root.join("FREQUENCIES")))
            .unwrap();

        let mut mol = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("ID", PrimitiveType::Int32),
                ColumnSchema::array_variable("RESTFREQUENCY", PrimitiveType::Float64, Some(1)),
                ColumnSchema::array_variable("NAME", PrimitiveType::String, Some(1)),
            ])
            .unwrap(),
        );
        mol.add_row(RecordValue::new(vec![
            RecordField::new("ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("RESTFREQUENCY", f64_vec(&[115.271e9])),
            RecordField::new(
                "NAME",
                Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(vec![1], vec![String::from("CO")]).unwrap(),
                )),
            ),
        ]))
        .unwrap();
        mol.save(TableOptions::new(root.join("MOLECULES"))).unwrap();

        let mut weather = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("ID", PrimitiveType::Int32),
                ColumnSchema::scalar("TEMPERATURE", PrimitiveType::Float32),
                ColumnSchema::scalar("PRESSURE", PrimitiveType::Float32),
                ColumnSchema::scalar("HUMIDITY", PrimitiveType::Float32),
                ColumnSchema::scalar("WINDSPEED", PrimitiveType::Float32),
                ColumnSchema::scalar("WINDAZ", PrimitiveType::Float32),
            ])
            .unwrap(),
        );
        weather
            .add_row(RecordValue::new(vec![
                RecordField::new("ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("TEMPERATURE", Value::Scalar(ScalarValue::Float32(280.0))),
                RecordField::new("PRESSURE", Value::Scalar(ScalarValue::Float32(1010.0))),
                RecordField::new("HUMIDITY", Value::Scalar(ScalarValue::Float32(50.0))),
                RecordField::new("WINDSPEED", Value::Scalar(ScalarValue::Float32(3.0))),
                RecordField::new("WINDAZ", Value::Scalar(ScalarValue::Float32(1.5))),
            ]))
            .unwrap();
        weather
            .save(TableOptions::new(root.join("WEATHER")))
            .unwrap();

        let mut tcal = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("ID", PrimitiveType::Int32),
                ColumnSchema::array_variable("TCAL", PrimitiveType::Float32, Some(1)),
            ])
            .unwrap(),
        );
        tcal.add_row(RecordValue::new(vec![
            RecordField::new("ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TCAL", f32_vec(&[200.0])),
        ]))
        .unwrap();
        tcal.save(TableOptions::new(root.join("TCAL"))).unwrap();
    }

    fn base_asap_table(poltype: &str) -> Table {
        let mut table = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::scalar("SCANNO", PrimitiveType::Int32),
                ColumnSchema::scalar("BEAMNO", PrimitiveType::Int32),
                ColumnSchema::scalar("IFNO", PrimitiveType::Int32),
                ColumnSchema::scalar("POLNO", PrimitiveType::Int32),
                ColumnSchema::scalar("FREQ_ID", PrimitiveType::Int32),
                ColumnSchema::scalar("MOLECULE_ID", PrimitiveType::Int32),
                ColumnSchema::scalar("WEATHER_ID", PrimitiveType::Int32),
                ColumnSchema::scalar("TCAL_ID", PrimitiveType::Int32),
                ColumnSchema::scalar("SRCTYPE", PrimitiveType::Int32),
                ColumnSchema::scalar("FLAGROW", PrimitiveType::Int32),
                ColumnSchema::scalar("TIME", PrimitiveType::Float64),
                ColumnSchema::scalar("INTERVAL", PrimitiveType::Float64),
                ColumnSchema::scalar("SRCVELOCITY", PrimitiveType::Float64),
                ColumnSchema::scalar("SRCNAME", PrimitiveType::String),
                ColumnSchema::scalar("FIELDNAME", PrimitiveType::String),
                ColumnSchema::array_variable("DIRECTION", PrimitiveType::Float64, Some(1)),
                ColumnSchema::array_variable("SCANRATE", PrimitiveType::Float64, Some(1)),
                ColumnSchema::array_variable("SRCDIRECTION", PrimitiveType::Float64, Some(1)),
                ColumnSchema::array_variable("SRCPROPERMOTION", PrimitiveType::Float64, Some(1)),
                ColumnSchema::array_variable("SPECTRA", PrimitiveType::Float32, Some(1)),
                ColumnSchema::array_variable("FLAGTRA", PrimitiveType::UInt8, Some(1)),
                ColumnSchema::array_variable("TSYS", PrimitiveType::Float32, Some(1)),
            ])
            .unwrap(),
        );
        let kw = table.keywords_mut();
        kw.upsert(
            "AntennaName",
            Value::Scalar(ScalarValue::String(String::from("ALMA//DV01@A001"))),
        );
        kw.upsert("AntennaPosition", f64_vec(&[2.2e6, -5.4e6, -2.4e6]));
        kw.upsert(
            "Observer",
            Value::Scalar(ScalarValue::String(String::from("obs"))),
        );
        kw.upsert(
            "Project",
            Value::Scalar(ScalarValue::String(String::from("proj"))),
        );
        kw.upsert(
            "FluxUnit",
            Value::Scalar(ScalarValue::String(String::from("K"))),
        );
        kw.upsert(
            "POLTYPE",
            Value::Scalar(ScalarValue::String(String::from(poltype))),
        );
        for sub in ["FREQUENCIES", "MOLECULES", "WEATHER", "TCAL"] {
            kw.upsert(sub, Value::TableRef(format!("././{sub}")));
        }
        table
    }

    fn asap_row(
        time: f64,
        interval: f64,
        ifno: i32,
        polno: i32,
        field: &str,
        spectra: &[f32],
        flags: &[u8],
    ) -> RecordValue {
        RecordValue::new(vec![
            RecordField::new("SCANNO", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("BEAMNO", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("IFNO", Value::Scalar(ScalarValue::Int32(ifno))),
            RecordField::new("POLNO", Value::Scalar(ScalarValue::Int32(polno))),
            RecordField::new("FREQ_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("MOLECULE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("WEATHER_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TCAL_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("SRCTYPE", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAGROW", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
            RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(interval))),
            RecordField::new("SRCVELOCITY", Value::Scalar(ScalarValue::Float64(0.0))),
            RecordField::new(
                "SRCNAME",
                Value::Scalar(ScalarValue::String(String::from("SRC"))),
            ),
            RecordField::new(
                "FIELDNAME",
                Value::Scalar(ScalarValue::String(String::from(field))),
            ),
            RecordField::new("DIRECTION", f64_vec(&[1.0, 0.5])),
            RecordField::new("SCANRATE", f64_vec(&[0.01, 0.02])),
            RecordField::new("SRCDIRECTION", f64_vec(&[1.0, 0.5])),
            RecordField::new("SRCPROPERMOTION", f64_vec(&[0.0, 0.0])),
            RecordField::new("SPECTRA", f32_vec(spectra)),
            RecordField::new("FLAGTRA", u8_vec(flags)),
            RecordField::new("TSYS", f32_vec(&[120.0])),
        ])
    }

    #[test]
    fn read_asap_full_pol_serial_parallel_and_field_id_parity() {
        let dir = tempfile::tempdir().unwrap();
        let scan = dir.path().join("full.asap");
        let mut table = base_asap_table("linear");
        for pol in 0..4 {
            let mut flag = [0u8, 0];
            if pol == 3 {
                flag[1] = 1;
            }
            table
                .add_row(asap_row(
                    58000.0,
                    2.0,
                    0,
                    pol,
                    "AAA",
                    &[(pol + 1) as f32, (pol + 10) as f32],
                    &flag,
                ))
                .unwrap();
        }
        table
            .add_row(asap_row(
                58000.001,
                2.0,
                0,
                0,
                "ZZZ__0",
                &[5.0, 6.0],
                &[0, 0],
            ))
            .unwrap();
        table.save(TableOptions::new(&scan)).unwrap();
        write_subtables(&scan, 100.0e9, 1.0e6);

        let serial = read_asap(&scan, false).unwrap();
        let parallel = read_asap(&scan, true).unwrap();
        assert_eq!(serial.measurement_set.row_count(), 2);
        assert_eq!(parallel.measurement_set.row_count(), 2);

        let row0 = serial
            .measurement_set
            .main_table()
            .row_accessor()
            .row(0)
            .unwrap();
        let Some(Value::Array(ArrayValue::Complex32(data))) = row0.get("DATA") else {
            panic!("expected DATA");
        };
        assert_eq!(data[[0, 0]], Complex32::new(1.0, 0.0));
        assert_eq!(data[[1, 0]], Complex32::new(3.0, 4.0));
        assert_eq!(data[[2, 0]], Complex32::new(3.0, -4.0));
        assert_eq!(data[[3, 0]], Complex32::new(2.0, 0.0));

        // Cross-hand flags are OR'd across planes 2 and 3.
        let Some(Value::Array(ArrayValue::Bool(flags))) = row0.get("FLAG") else {
            panic!("expected FLAG");
        };
        assert!(!flags[[0, 1]]);
        assert!(flags[[1, 1]]);
        assert!(flags[[2, 1]]);
        assert!(!flags[[3, 1]]);

        // CASA parity: AAA claimed ID 0 before ZZZ__0.
        let field_table = serial.measurement_set.field().unwrap();
        assert_eq!(field_table.row_count(), 2);
        assert_eq!(
            field_table
                .table()
                .row_accessor()
                .row(0)
                .unwrap()
                .get("NAME"),
            Some(&Value::Scalar(ScalarValue::String(String::from("AAA"))))
        );
        assert_eq!(
            field_table
                .table()
                .row_accessor()
                .row(1)
                .unwrap()
                .get("NAME"),
            Some(&Value::Scalar(ScalarValue::String(String::from("ZZZ"))))
        );
    }

    #[test]
    fn read_asap_rejects_absurd_ifno_nonfinite_interval_and_corrupt_tsys() {
        let dir = tempfile::tempdir().unwrap();

        let absurd = dir.path().join("absurd_ifno.asap");
        let mut table = base_asap_table("linear");
        table
            .add_row(asap_row(
                58000.0,
                2.0,
                1_000_000_000,
                0,
                "F",
                &[1.0, 2.0],
                &[0, 0],
            ))
            .unwrap();
        table.save(TableOptions::new(&absurd)).unwrap();
        write_subtables(&absurd, 100.0e9, 1.0e6);
        assert!(read_asap(&absurd, false).is_err());

        let inf_interval = dir.path().join("inf_interval.asap");
        let mut table = base_asap_table("linear");
        table
            .add_row(asap_row(
                58000.0,
                f64::INFINITY,
                0,
                0,
                "F",
                &[1.0, 2.0],
                &[0, 0],
            ))
            .unwrap();
        table.save(TableOptions::new(&inf_interval)).unwrap();
        write_subtables(&inf_interval, 100.0e9, 1.0e6);
        assert!(read_asap(&inf_interval, false).is_err());

        let nan_refval = dir.path().join("nan_refval.asap");
        let mut table = base_asap_table("linear");
        table
            .add_row(asap_row(58000.0, 2.0, 0, 0, "F", &[1.0, 2.0], &[0, 0]))
            .unwrap();
        table.save(TableOptions::new(&nan_refval)).unwrap();
        write_subtables(&nan_refval, f64::NAN, 1.0e6);
        assert!(read_asap(&nan_refval, false).is_err());

        let dup = dir.path().join("dup_plane.asap");
        let mut table = base_asap_table("linear");
        table
            .add_row(asap_row(58000.0, 2.0, 0, 0, "F", &[1.0, 2.0], &[0, 0]))
            .unwrap();
        table
            .add_row(asap_row(58000.0, 2.0, 0, 0, "F", &[3.0, 4.0], &[0, 0]))
            .unwrap();
        table.save(TableOptions::new(&dup)).unwrap();
        write_subtables(&dup, 100.0e9, 1.0e6);
        assert!(read_asap(&dup, false).is_err());

        // Undefined TSYS cell succeeds, while wrong-type TSYS is rejected instead of swallowed.
        let mut missing_tsys = asap_row(58000.0, 2.0, 0, 0, "F", &[1.0, 2.0], &[0, 0]);
        missing_tsys = metadata::without(missing_tsys, &["TSYS"]);
        assert_eq!(
            optional_floats(&missing_tsys, "TSYS").unwrap(),
            Vec::<f32>::new()
        );

        let mut bad_tsys = asap_row(58000.0, 2.0, 0, 0, "F", &[1.0, 2.0], &[0, 0]);
        bad_tsys.upsert("TSYS", Value::Scalar(ScalarValue::Int32(42)));
        assert!(optional_floats(&bad_tsys, "TSYS").is_err());

        // All-negative TIME rows are filtered cleanly to an empty MS (matching CASA).
        let filtered = dir.path().join("filtered.asap");
        let mut table = base_asap_table("linear");
        table
            .add_row(asap_row(-1.0, 2.0, 0, 0, "F", &[1.0, 2.0], &[0, 0]))
            .unwrap();
        table.save(TableOptions::new(&filtered)).unwrap();
        write_subtables(&filtered, 100.0e9, 1.0e6);
        let empty = read_asap(&filtered, false).unwrap();
        assert_eq!(empty.measurement_set.row_count(), 0);
    }

    #[test]
    fn intent_state_maps_distinct_subscans() {
        assert_eq!(
            intent::state(0),
            ("OBSERVE_TARGET#ON_SOURCE,POSITION_SWITCH", 1)
        );
        assert_eq!(
            intent::state(26),
            ("CALIBRATE_ATMOSPHERE#OFF_SOURCE,FREQUENCY_SWITCH#LOWER", 1)
        );
        assert_eq!(
            intent::state(27),
            ("CALIBRATE_ATMOSPHERE#OFF_SOURCE,FREQUENCY_SWITCH#LOWER", 2)
        );
        assert_eq!(intent::state(999), ("UNKNOWN_INTENT", 1));
    }
}
