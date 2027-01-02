// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native decoder for NRO 45 m NOSTAR scan exports.

mod binary;
mod header;
mod scan;

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use casa_core::{PrimitiveType, RecordField, RecordValue};
use casa_tables::{ColumnSchema, Table, TableSchema};

use self::binary::{OBSERVATION_HEADER_BYTES, Record, invalid};
use self::header::Header;
use super::{
    Antenna, Direction, Field, ImportHeader, ImportedScanTable, RawIntegration, Source, TimeGroups,
    Window, antenna_diameter, metadata, writer::Writer,
};
use casa_ms::subtable_rows::i;
use casa_ms::{MsError, MsResult, OptionalMainColumn};

const DECODE_BATCH_BYTES: usize = 2 * 1024 * 1024;

/// Convert the observation and scans of a NOSTAR file to MeasurementSet v2.
///
/// Independent scan records can be decoded in parallel, with integration and
/// metadata order preserved. The result includes the NRO_ARRAY mapping.
///
/// # Errors
/// Returns a format error for incomplete records and invalid instrument
/// coordinates, axes, or array mappings.
pub fn read_nro(path: &Path, parallel: bool) -> MsResult<ImportedScanTable> {
    let file = File::open(path).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    if !metadata.is_file() {
        return Err(invalid("NOSTAR input file"));
    }
    let size = metadata.len();
    let mut input = BufReader::new(file);
    let mut bytes = [0; OBSERVATION_HEADER_BYTES];
    input.read_exact(&mut bytes).map_err(io_error)?;
    let header = Header::read(&bytes, size)?;
    let (setup, fields, sources) = setup(&mut input, &header)?;
    let column = if header.arrays[..header.n_arrays]
        .iter()
        .flatten()
        .any(|array| array.plane == 3)
    {
        OptionalMainColumn::Data
    } else {
        OptionalMainColumn::FloatData
    };
    let ms = metadata::create(&setup, column, &fields, &sources)?;
    let mut writer = Writer::new(ms, column);
    let mut groups = TimeGroups::default();
    let mut time = None;
    let total = header.n_arrays * header.n_scans;
    let batch_size = (DECODE_BATCH_BYTES / header.record_bytes).max(1);
    let mut buffer = alloc_zeroed(total.min(batch_size) * header.record_bytes)?;
    input
        .seek(SeekFrom::Start(OBSERVATION_HEADER_BYTES as u64))
        .map_err(io_error)?;
    for start in (0..total).step_by(batch_size) {
        let count = (total - start).min(batch_size);
        let batch = &mut buffer[..count * header.record_bytes];
        input.read_exact(batch).map_err(io_error)?;
        for sample in decode_batch(batch, &header, parallel)? {
            if time != Some(sample.row.time) {
                groups.flush(&mut writer, |_| Ok(header.n_channels))?;
                time = Some(sample.row.time);
            }
            groups.push(sample)?;
        }
    }
    groups.flush(&mut writer, |_| Ok(header.n_channels))?;
    Ok(ImportedScanTable {
        measurement_set: writer.finish()?,
        input_tables: vec![path.to_path_buf()],
        auxiliary_tables: vec![(String::from("NRO_ARRAY"), array_table(&header)?)],
    })
}

fn setup(
    input: &mut BufReader<File>,
    header: &Header,
) -> MsResult<(ImportHeader, Vec<Field>, Vec<Source>)> {
    let mut scratch = alloc_zeroed(header.record_bytes)?;
    let start = scan::start_time(read_record(input, &mut scratch, header, 0)?)?;
    let last = (header.n_scans - 1) * header.n_arrays;
    let end = scan::start_time(read_record(input, &mut scratch, header, last)?)? + header.interval;
    let mid = 0.5 * (start + end);
    let span = end - start;
    if !end.is_finite() || !mid.is_finite() || !span.is_finite() {
        return Err(invalid("observation time range"));
    }
    let diameter = antenna_diameter(&header.site);
    let antenna = (0..header.n_beam)
        .map(|beam| Antenna {
            name: format!("{}-BEAM{beam}", header.site),
            station: String::new(),
            position: [-3_871_023.5, 3_428_106.8, 3_724_039.5],
            diameter,
        })
        .collect();
    let mut windows = BTreeMap::new();
    let mut sources = Vec::new();
    for id in 0..header.n_windows as i32 {
        let (row, array) = header.arrays[..header.n_arrays]
            .iter()
            .enumerate()
            .find_map(|(row, array)| {
                array
                    .filter(|array| array.window == id)
                    .map(|array| (row, array))
            })
            .ok_or_else(|| invalid("missing spectral window"))?;
        let scan = read_record(input, &mut scratch, header, row)?;
        let rest_frequency = scan.f64(184);
        let reverse_flag = scan.f64(200);
        if !rest_frequency.is_finite() || !reverse_flag.is_finite() {
            return Err(invalid("spectral calibration"));
        }
        let frequency_offset = rest_frequency - array.rest;
        let mut frequencies = array
            .frequency
            .map(|value| (value + frequency_offset) * header.doppler_factor);
        let mut step = (frequencies[1] - frequencies[0]) / (array.channel[1] - array.channel[0]);
        if !frequencies[0].is_finite() || !frequencies[1].is_finite() || !step.is_finite() {
            return Err(invalid("spectral calibration"));
        }
        if reverse_flag > 0. {
            frequencies.swap(0, 1);
            step = -step;
        }
        windows.insert(
            id,
            Window {
                channels: header.n_channels,
                frame: header.frequency_frame,
                reference_channel: array.channel[0] - 1.,
                reference_frequency: frequencies[0],
                increment: step,
            },
        );
        sources.push(Source {
            id: 0,
            name: header.object.clone(),
            window: id,
            time: mid,
            interval: span,
            direction: header.direction,
            proper_motion: [0.; 2],
            rest_frequencies: vec![rest_frequency],
            transitions: Vec::new(),
            velocity: header.velocity,
        });
    }
    let field = Field {
        id: 0,
        name: header.object.clone(),
        source_id: 0,
        time: mid,
        direction: Direction {
            position: header.direction,
            rate: [0.; 2],
        },
    };
    let meta = ImportHeader {
        antenna,
        direction_frame: header.direction_frame,
        telescope: header.site.clone(),
        observer: header.observer.clone(),
        project: header.project.clone(),
        range: [start, end],
        data_unit: String::from("K"),
        windows,
    };
    Ok((meta, vec![field], sources))
}

fn alloc_zeroed(len: usize) -> MsResult<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|_| invalid("scan record buffer allocation"))?;
    bytes.resize(len, 0);
    Ok(bytes)
}

fn read_record<'a>(
    input: &mut BufReader<File>,
    bytes: &'a mut [u8],
    header: &Header,
    row: usize,
) -> MsResult<Record<'a>> {
    let offset = row
        .checked_mul(header.record_bytes)
        .and_then(|delta| delta.checked_add(OBSERVATION_HEADER_BYTES))
        .ok_or_else(|| invalid("scan record offset"))?;
    input
        .seek(SeekFrom::Start(offset as u64))
        .map_err(io_error)?;
    input.read_exact(bytes).map_err(io_error)?;
    Ok(Record::new(bytes, header.order))
}

fn decode_batch(bytes: &[u8], header: &Header, parallel: bool) -> MsResult<Vec<RawIntegration>> {
    let decode = |block: &[u8]| {
        let mut previous_stamp = None;
        let mut time = 0.;
        block
            .chunks_exact(header.record_bytes)
            .map(|bytes| {
                let record = Record::new(bytes, header.order);
                let stamp = record.text(8, 24)?;
                if previous_stamp != Some(stamp) {
                    time = scan::start_time(record)?;
                    previous_stamp = Some(stamp);
                }
                scan::decode(record, header, time)
            })
            .collect::<MsResult<Vec<_>>>()
    };
    let record_count = bytes.len() / header.record_bytes;
    if !parallel || record_count <= 1 {
        return decode(bytes);
    }
    let workers = std::thread::available_parallelism()
        .map_or(2, usize::from)
        .clamp(2, 8);
    let group = record_count.div_ceil(workers) * header.record_bytes;
    std::thread::scope(|scope| {
        let tasks = bytes
            .chunks(group)
            .map(|group| scope.spawn(move || decode(group)))
            .collect::<Vec<_>>();
        let mut result = Vec::with_capacity(record_count);
        for task in tasks {
            result.extend(task.join().map_err(|_| invalid("parallel reader"))??);
        }
        Ok(result)
    })
}

fn array_table(header: &Header) -> MsResult<Table> {
    let names = ["ARRAY", "BEAM", "POLARIZATION", "SPECTRAL_WINDOW"];
    let schema = TableSchema::new(
        names
            .into_iter()
            .map(|column| ColumnSchema::scalar(column, PrimitiveType::Int32))
            .collect(),
    )?;
    let mut table = Table::with_schema(schema);
    for (index, array) in header.arrays.iter().enumerate() {
        let ids = array.map_or([-1; 3], |array| [array.beam, array.code, array.window]);
        let values = [index as i32, ids[0], ids[1], ids[2]];
        let row = RecordValue::new(
            names
                .into_iter()
                .zip(values)
                .map(|(name, id)| RecordField::new(name, i(id)))
                .collect(),
        );
        table.add_row(row)?;
    }
    Ok(table)
}

fn io_error(error: io::Error) -> MsError {
    MsError::InvalidInput(format!("Could not read a NOSTAR record: {error}"))
}

#[cfg(test)]
mod tests {
    use super::binary::{ByteOrder, SCAN_HEADER_BYTES};
    use super::*;
    use casa_core::{ArrayValue, Complex32, Value};

    fn write_i16(buf: &mut [u8], offset: usize, value: i16, order: ByteOrder) {
        let bytes = match order {
            ByteOrder::Big => value.to_be_bytes(),
            ByteOrder::Little => value.to_le_bytes(),
        };
        buf[offset..offset + 2].copy_from_slice(&bytes);
    }

    fn write_i32(buf: &mut [u8], offset: usize, value: i32, order: ByteOrder) {
        let bytes = match order {
            ByteOrder::Big => value.to_be_bytes(),
            ByteOrder::Little => value.to_le_bytes(),
        };
        buf[offset..offset + 4].copy_from_slice(&bytes);
    }

    fn write_f32(buf: &mut [u8], offset: usize, value: f32, order: ByteOrder) {
        write_i32(buf, offset, value.to_bits() as i32, order);
    }

    fn write_f64(buf: &mut [u8], offset: usize, value: f64, order: ByteOrder) {
        let bytes = match order {
            ByteOrder::Big => value.to_be_bytes(),
            ByteOrder::Little => value.to_le_bytes(),
        };
        buf[offset..offset + 8].copy_from_slice(&bytes);
    }

    fn write_str(buf: &mut [u8], offset: usize, len: usize, text: &str) {
        buf[offset..offset + len].fill(0);
        let bytes = text.as_bytes();
        let copy = bytes.len().min(len);
        buf[offset..offset + copy].copy_from_slice(&bytes[..copy]);
    }

    fn pack_12bit(codes: &[u16]) -> Vec<u8> {
        let mut out = Vec::new();
        for pair in codes.chunks(2) {
            let a = pair[0] & 0xfff;
            let b = pair.get(1).copied().unwrap_or(0) & 0xfff;
            out.push((a >> 4) as u8);
            out.push((((a & 0xf) << 4) | (b >> 8)) as u8);
            if pair.len() == 2 {
                out.push((b & 0xff) as u8);
            }
        }
        out
    }

    fn build_nostar(
        order: ByteOrder,
        pols: &[&str],
        n_scans: usize,
        codes: &[u16],
    ) -> (Vec<u8>, usize) {
        let n_arrays = pols.len();
        let payload = pack_12bit(codes);
        let stride = SCAN_HEADER_BYTES + payload.len();
        let mut header = vec![0u8; OBSERVATION_HEADER_BYTES];
        write_str(&mut header, 32, 16, "TESTPROJ");
        write_str(&mut header, 72, 40, "OBSERVER");
        write_i32(&mut header, 144, n_arrays as i32, order);
        write_i32(&mut header, 148, n_scans as i32, order);
        write_str(&mut header, 272, 16, "ORION");
        write_str(&mut header, 288, 8, "J2000");
        write_f64(&mut header, 296, 1.45, order);
        write_f64(&mut header, 304, -0.09, order);
        write_i32(&mut header, 332, 0, order);
        write_f64(&mut header, 456, 0.0, order);
        write_str(&mut header, 464, 4, "LSR");
        write_str(&mut header, 468, 4, "RAD");
        write_i32(&mut header, 620, codes.len() as i32, order);
        write_f64(&mut header, 640, 2.0, order);
        write_i32(&mut header, 14_936, stride as i32, order);
        write_i32(&mut header, 14_944, 12, order);
        write_str(&mut header, 14_948, 8, "NRO");
        write_i32(&mut header, 14_972, 1, order);
        write_i32(&mut header, 14_976, n_arrays as i32, order);
        write_i32(&mut header, 14_980, 1, order);
        for (idx, pol) in pols.iter().enumerate() {
            write_f64(&mut header, 4576 + 8 * idx, 1.0, order);
            write_f64(&mut header, 6256 + 8 * idx, 115.0e9, order);
            write_f64(&mut header, 6536 + idx * 80, 115.0e9, order);
            write_f64(&mut header, 6544 + idx * 80, 115.002e9, order);
            write_f64(&mut header, 9336 + idx * 80, 1.0, order);
            write_f64(&mut header, 9344 + idx * 80, 3.0, order);
            let mapping = 1000 + ((idx as i16) + 1) * 100 + 1;
            write_i16(&mut header, 15_028 + 2 * idx, mapping, order);
            write_str(&mut header, 15_100 + 3 * idx, 3, pol);
        }
        let mut bytes = header;
        for scan in 0..n_scans {
            for (idx, pol) in pols.iter().enumerate() {
                let mut rec = vec![0u8; stride];
                write_i32(&mut rec, 4, (scan + 1) as i32, order);
                write_str(&mut rec, 8, 24, &format!("2020010100000{scan}.25"));
                write_str(&mut rec, 32, 8, if scan == 0 { "ON" } else { "OFF" });
                write_f64(&mut rec, 56, 1.45, order);
                write_f64(&mut rec, 64, -0.09, order);
                write_str(&mut rec, 120, 4, &format!("A{}", idx + 1));
                write_f32(&mut rec, 124, 10.0, order);
                write_f32(&mut rec, 128, 1013.0, order);
                write_f32(&mut rec, 132, 40.0, order);
                write_f32(&mut rec, 136, 2.5, order);
                write_f32(&mut rec, 140, 1.0, order);
                write_f32(&mut rec, 148, 150.0, order);
                write_f64(&mut rec, 184, 115.0e9, order);
                write_f64(&mut rec, 200, 0.0, order);
                write_str(&mut rec, 264, 8, &format!("01{pol}01"));
                write_f64(&mut rec, 408, 0.5, order);
                write_f64(&mut rec, 416, (idx + 1) as f64, order);
                rec[SCAN_HEADER_BYTES..].copy_from_slice(&payload);
                bytes.extend_from_slice(&rec);
            }
        }
        (bytes, stride)
    }

    #[test]
    fn read_nro_roundtrips_big_little_odd_channels_and_stage_write() {
        let dir = tempfile::tempdir().unwrap();
        let codes = [2u16, 4, 6];
        let (big, _) = build_nostar(ByteOrder::Big, &["XX", "YY"], 2, &codes);
        let (little, _) = build_nostar(ByteOrder::Little, &["XX", "YY"], 2, &codes);
        let big_path = dir.path().join("big.nostar");
        let little_path = dir.path().join("little.nostar");
        std::fs::write(&big_path, &big).unwrap();
        std::fs::write(&little_path, &little).unwrap();

        let mut serial = read_nro(&big_path, false).unwrap();
        let parallel = read_nro(&little_path, true).unwrap();
        assert_eq!(serial.measurement_set.row_count(), 2);
        assert_eq!(parallel.measurement_set.row_count(), 2);

        let expected = [2.0_f32, 3.0, 4.0, 3.0, 4.0, 5.0];
        let row0 = serial
            .measurement_set
            .main_table()
            .row_accessor()
            .row(0)
            .unwrap();
        let Some(Value::Array(ArrayValue::Float32(data))) = row0.get("FLOAT_DATA") else {
            panic!("expected FLOAT_DATA");
        };
        assert_eq!(data.shape(), &[2, 3]);
        assert_eq!(data[[0, 0]], expected[0]);
        assert_eq!(data[[0, 1]], expected[1]);
        assert_eq!(data[[0, 2]], expected[2]);
        assert_eq!(data[[1, 0]], expected[3]);
        assert_eq!(data[[1, 2]], expected[5]);

        let stage = dir.path().join("staged.ms");
        serial.write_stage(&stage).unwrap();
        assert!(stage.join("NRO_ARRAY/table.dat").is_file());
    }

    #[test]
    fn read_nro_full_pol_writes_complex_data_and_rejects_inactive_array_slot() {
        let dir = tempfile::tempdir().unwrap();
        let (mut bytes, stride) =
            build_nostar(ByteOrder::Big, &["XX", "YY", "XY", "YX"], 1, &[0, 0]);
        for idx in 0..4 {
            let offset = OBSERVATION_HEADER_BYTES + idx * stride;
            write_f64(&mut bytes, offset + 408, 0.0, ByteOrder::Big);
            write_f64(&mut bytes, offset + 416, (idx + 1) as f64, ByteOrder::Big);
        }
        let path = dir.path().join("full.nostar");
        std::fs::write(&path, &bytes).unwrap();
        let imported = read_nro(&path, false).unwrap();
        let row0 = imported
            .measurement_set
            .main_table()
            .row_accessor()
            .row(0)
            .unwrap();
        let Some(Value::Array(ArrayValue::Complex32(data))) = row0.get("DATA") else {
            panic!("expected DATA column");
        };
        assert_eq!(data[[0, 0]], Complex32::new(1.0, 0.0));
        assert_eq!(data[[1, 0]], Complex32::new(3.0, 4.0));
        assert_eq!(data[[2, 0]], Complex32::new(3.0, -4.0));
        assert_eq!(data[[3, 0]], Complex32::new(2.0, 0.0));

        // Craft a 1-array file whose inactive slot 5 has a valid mapping, and point scan 0 at A6.
        let (mut bad, _) = build_nostar(ByteOrder::Big, &["XX"], 1, &[0, 0]);
        write_i16(&mut bad, 15_028 + 2 * 5, 1101, ByteOrder::Big);
        write_str(&mut bad, OBSERVATION_HEADER_BYTES + 120, 4, "A6");
        let bad_path = dir.path().join("inactive_slot.nostar");
        std::fs::write(&bad_path, &bad).unwrap();
        assert!(read_nro(&bad_path, false).is_err());
    }

    #[test]
    fn read_nro_rejects_crafted_headers_nonfinite_values_and_bad_records() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read_nro(dir.path(), false).is_err());

        let (base, _) = build_nostar(ByteOrder::Big, &["XX"], 1, &[1, 2, 3]);
        let check_mutated = |name: &str, mutate: &dyn Fn(&mut Vec<u8>)| {
            let mut data = base.clone();
            mutate(&mut data);
            let path = dir.path().join(name);
            std::fs::write(&path, &data).unwrap();
            assert!(
                read_nro(&path, false).is_err(),
                "expected failure for {name}"
            );
        };

        check_mutated("nan_vel.nostar", &|b| {
            write_f64(b, 456, f64::NAN, ByteOrder::Big);
        });
        check_mutated("zero_doppler.nostar", &|b| {
            write_f64(b, 456, 299_792_458.0, ByteOrder::Big);
        });
        check_mutated("inf_opt_doppler.nostar", &|b| {
            write_str(b, 468, 4, "OPT");
            write_f64(b, 456, -299_792_458.0, ByteOrder::Big);
        });
        check_mutated("inf_channel.nostar", &|b| {
            write_f64(b, 9336, f64::INFINITY, ByteOrder::Big);
        });
        check_mutated("nan_array_scale.nostar", &|b| {
            write_f64(b, 4576, f64::NAN, ByteOrder::Big);
        });
        check_mutated("overflow_spectrum.nostar", &|b| {
            write_f64(b, OBSERVATION_HEADER_BYTES + 408, 1.0e38, ByteOrder::Big);
        });
        check_mutated("nan_pointing.nostar", &|b| {
            write_f64(b, OBSERVATION_HEADER_BYTES + 56, f64::NAN, ByteOrder::Big);
        });
        check_mutated("bad_timestamp.nostar", &|b| {
            write_str(b, OBSERVATION_HEADER_BYTES + 8, 24, "2020010100001e99");
        });
        check_mutated("signed_array_label.nostar", &|b| {
            write_str(b, OBSERVATION_HEADER_BYTES + 120, 4, "A+1");
        });
        check_mutated("non_utf8.nostar", &|b| {
            b[32] = 0xff;
        });

        let short = vec![0u8; SCAN_HEADER_BYTES];
        let rec = Record::new(&short, ByteOrder::Big);
        assert!(rec.spectrum(3, 1.0).is_err());
    }
}
