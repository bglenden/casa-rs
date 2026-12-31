// SPDX-License-Identifier: LGPL-3.0-or-later

use std::io::Write;
use std::path::PathBuf;

use casa_measures::{MeasuresRuntime, RuntimePolicy, install_packaged_snapshot};

fn release_snapshot_path() -> PathBuf {
    std::env::var_os("CASA_RS_PACKAGED_SNAPSHOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/casa-measures-runtime.tar.gz")
        })
}

#[test]
fn comet_samples_follow_the_bracketing_rows_in_both_time_orders() {
    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let path = directory
        .path()
        .join("ephemerides/JPL-Horizons/Mars_55437-56293dUTC.tab");
    let mars = casa_measures::CometTable::open(&path).unwrap();

    // CASA 6.7.6-14 cometdist and the same table's RadVel interpolated in
    // AU/day and converted with CASA quanta. Revisit the first pair after
    // sampling both an adjacent interval and the far end of the table.
    for (mjd, distance_au, velocity_m_s) in [
        (55_437.25, 2.137_365_517_278_017, 7_649.948_2),
        (55_437.75, 2.139_569_031_266_568_3, 7_610.419_4),
        (55_438.5, 2.142_842_687_248_101_5, 7_551.154_25),
        (55_837.125, 1.799_155_607_196_605_7, -11_810.816_112_5),
        (56_292.75, 2.224_377_403_662_131, 4_112.132_625),
        (55_437.5, 2.138_458_733_162_527, 7_630.183_8),
    ] {
        let velocity = mars.radial_velocity_m_s(mjd).unwrap().unwrap();
        let distance = mars.distance_au(mjd).unwrap().unwrap();
        assert!(
            (velocity - velocity_m_s).abs() < 1e-8,
            "{mjd}: {velocity} m/s"
        );
        assert!(
            (distance - distance_au).abs() < 1e-13,
            "{mjd}: {distance} AU"
        );
    }
    assert_eq!(mars.radial_velocity_m_s(56_293.).unwrap(), None);
}

#[test]
fn a_nan_epoch_cannot_produce_an_earth_orientation_sample() {
    use std::sync::Arc;

    use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasureError, MeasuresProvider};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let runtime =
        Arc::new(MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap());
    let frame = MeasFrame::new().with_measures(runtime.clone());
    let epoch = MEpoch::from_mjd(f64::NAN, EpochRef::UTC);
    assert!(matches!(
        epoch.convert_to(EpochRef::UT1, &frame),
        Err(MeasureError::ModelError {
            model: "IERS EOP",
            ..
        })
    ));
    assert!(runtime.eop().unwrap().interpolate(f64::NAN).is_none());
    assert!(runtime.eop_values(f64::NAN).is_err());
    assert!(frame.polar_motion_for_mjd(f64::NAN).is_err());
    // A valid but unavailable date still has the ordinary missing-data result.
    assert!(runtime.eop_values(30_000.0).unwrap().is_none());
    assert!(runtime.eop_values(60_000.0).unwrap().is_some());
}

#[test]
fn packaged_igrf_extrapolates_the_last_rate_at_each_observation_time() {
    use casa_core::measures::{
        EpochRef, MEpoch, MPosition, MeasFrame,
        direction::{DirectionRef, MDirection},
        earth_magnetic::calculate_igrf,
    };
    use std::sync::Arc;

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let runtime =
        Arc::new(MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap());
    let vla = MPosition::from_observatory_name("VLA", runtime.as_ref())
        .unwrap()
        .unwrap();
    let zenith = MDirection::from_angles(0., std::f64::consts::FRAC_PI_2, DirectionRef::AZEL);
    // CASA 6.7.6-14 meas.igrflos at VLA, zero shell height. Both dates
    // are beyond the packaged 2015 row and its first five years.
    for (utc, expected) in [
        (60_700., 22_652.097_612_713),
        (60_700.5, 22_652.012_785_747),
    ] {
        let frame = MeasFrame::new()
            .with_measures(runtime.clone())
            .with_position(vla.clone())
            .with_epoch(MEpoch::from_mjd(utc, EpochRef::UTC));
        let actual = calculate_igrf(0., &zenith, &frame).unwrap().los_field_nt;
        assert!((actual - expected).abs() < 1e-6, "{utc} UTC: {actual} nT");
    }
}

#[test]
fn packaged_runtime_reports_the_2017_leap_second() {
    let directory = tempfile::tempdir().unwrap();
    let archive = release_snapshot_path();
    let provenance = install_packaged_snapshot(&archive, directory.path()).unwrap();
    let runtime = MeasuresRuntime::open(
        directory.path().to_path_buf(),
        RuntimePolicy {
            require_provenance: true,
            ..RuntimePolicy::default()
        },
    )
    .unwrap();
    assert_eq!(
        runtime.provenance().unwrap().measures_version,
        provenance.measures_version
    );
    // The 2016-12-31 leap second raised TAI minus UTC from 36 s to 37 s.
    assert_eq!(runtime.tai_minus_utc_seconds(57_753.0).unwrap(), 36.0);
    assert_eq!(runtime.tai_minus_utc_seconds(57_754.0).unwrap(), 37.0);
}

#[test]
fn scalar_utc_refuses_only_the_inserted_second_at_a_positive_leap() {
    use std::sync::Arc;

    use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasureError};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let runtime = MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap();
    let frame = MeasFrame::new().with_measures(Arc::new(runtime));

    // First and most recent positive leaps in the snapshot. Probe both
    // neighbours on the same scalar MJD grid used by the runtime provider.
    for (day, old_offset) in [(41_499.0_f64, 10.0), (57_754.0, 36.0)] {
        let start = day + old_offset / 86_400.0;
        let end = day + (old_offset + 1.0) / 86_400.0;
        let utc = |tai| MEpoch::from_mjd(tai, EpochRef::TAI).convert_to(EpochRef::UTC, &frame);
        for tai in [start, start.next_up(), (start + end) / 2.0, end.next_down()] {
            assert!(matches!(
                utc(tai),
                Err(MeasureError::ModelError { model: "TAI_UTC", reason })
                    if reason.contains("positive leap second")
            ));
        }
        for (tai, expected) in [
            (start.next_down(), day.next_down()),
            (end, day),
            (end.next_up(), day.next_up()),
        ] {
            let result = utc(tai).unwrap();
            assert_eq!(result.value().as_mjd(), expected);
            assert_eq!(
                result
                    .convert_to(EpochRef::TAI, &frame)
                    .unwrap()
                    .value()
                    .as_mjd(),
                tai
            );
        }
    }
}

#[test]
fn a_missing_day_in_both_prediction_tables_is_rejected() {
    use casa_measures::MeasuresDataError;
    use casa_tables::{Table, TableOptions};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    // The two columns of dates still agree, but day offsets no longer index rows.
    for name in ["IERSpredict", "IERSpredict2000"] {
        let path = directory.path().join("geodetic").join(name);
        let original = path.with_extension("original");
        std::fs::rename(&path, &original).unwrap();
        let mut table = Table::open(TableOptions::new(original)).unwrap();
        table.remove_rows(&[table.row_count() - 2]).unwrap();
        table.save(TableOptions::new(path)).unwrap();
    }
    let runtime = MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap();
    assert!(matches!(
        runtime.eop(),
        Err(MeasuresDataError::TableRead(reason)) if reason.contains("daily row count")
    ));
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct MeasuresEnvGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
    previous: Option<std::ffi::OsString>,
}

impl MeasuresEnvGuard {
    fn set(path: &std::path::Path) -> Self {
        let lock = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = std::env::var_os("CASA_RS_MEASURESPATH");
        unsafe {
            std::env::set_var("CASA_RS_MEASURESPATH", path);
        }
        Self {
            _lock: lock,
            previous,
        }
    }
}

impl Drop for MeasuresEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.take() {
                Some(value) => std::env::set_var("CASA_RS_MEASURESPATH", value),
                None => std::env::remove_var("CASA_RS_MEASURESPATH"),
            }
        }
    }
}

fn rewrite_table(path: &std::path::Path, mutate: impl FnOnce(&mut casa_tables::Table)) {
    use casa_tables::{Table, TableOptions};

    let original = path.with_extension("original");
    std::fs::rename(path, &original).unwrap();
    let mut table = Table::open(TableOptions::new(&original)).unwrap();
    mutate(&mut table);
    table.save(TableOptions::new(path)).unwrap();
    std::fs::remove_dir_all(original).unwrap();
}

fn remove_rows_through_mjd(table: &mut casa_tables::Table, max_mjd: f64) {
    use casa_core::ScalarValue;

    let mjd_col = table.column_accessor("MJD").unwrap();
    let drop_rows: Vec<usize> = mjd_col
        .scalar_cells_owned()
        .unwrap()
        .into_iter()
        .enumerate()
        .filter_map(|(row, value)| match value {
            Some(ScalarValue::Float64(mjd)) if mjd <= max_mjd => Some(row),
            _ => None,
        })
        .collect();
    drop(mjd_col);
    table.remove_rows(&drop_rows).unwrap();
}

#[test]
fn de200_rejects_six_damaged_grid_and_layout_controls_then_recovers() {
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::{EpochRef, MEpoch, MeasFrame};
    use casa_core::{ScalarValue, Value};
    use casa_measures::PlanetaryTable;
    use casa_tables::{Table, TableOptions};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let _env = MeasuresEnvGuard::set(directory.path());

    let de200 = directory.path().join("ephemerides/DE200");
    let healthy = directory.path().join("ephemerides/DE200.healthy");
    std::fs::rename(&de200, &healthy).unwrap();

    type Case = (&'static str, &'static str, fn(&mut Table));
    let cases: [Case; 6] = [
        ("missing_row", "inconsistent JPL date grid", |table| {
            table.remove_rows(&[659]).unwrap();
        }),
        ("mjd0", "inconsistent JPL date grid", |table| {
            table
                .keywords_mut()
                .upsert("MJD0", Value::Scalar(ScalarValue::Float64(36_848.0)));
        }),
        ("terminal_mjd", "inconsistent JPL date grid", |table| {
            let last = table.row_count() - 1;
            table
                .cell_accessor_mut(last, "MJD")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Float64(73_488.0)))
                .unwrap();
        }),
        ("dmjd", "inconsistent JPL date grid", |table| {
            table
                .keywords_mut()
                .upsert("dMJD", Value::Scalar(ScalarValue::Float64(31.0)));
        }),
        ("rows", "invalid JPL coefficient layout", |table| {
            let mut keywords = table.column_keywords("x").unwrap().clone();
            keywords.upsert("Rows", Value::Scalar(ScalarValue::Int32(2)));
            table.set_column_keywords("x", keywords);
        }),
        ("columns", "invalid JPL coefficient layout", |table| {
            let mut keywords = table.column_keywords("x").unwrap().clone();
            keywords.upsert("Columns", Value::Scalar(ScalarValue::Int32(12)));
            table.set_column_keywords("x", keywords);
        }),
    ];

    for (label, expected_err, mutate) in cases {
        let mut table = Table::open(TableOptions::new(&healthy)).unwrap();
        mutate(&mut table);
        table.save(TableOptions::new(&de200)).unwrap();
        drop(table);

        let err = PlanetaryTable::open_discovered().unwrap_err();
        assert!(
            err.to_string().contains(expected_err),
            "{label}: expected {expected_err:?}, got {err}"
        );
        std::fs::remove_dir_all(&de200).unwrap();
    }

    // Recovery after pointing back to the healthy DE200 table (#3065).
    std::fs::rename(&healthy, &de200).unwrap();
    let planets = PlanetaryTable::open_discovered().unwrap();
    let frame = MeasFrame::new().with_epoch(MEpoch::from_mjd(58_001.0, EpochRef::TDB));
    let mars = MDirection::from_angles(0.0, std::f64::consts::FRAC_PI_2, DirectionRef::MARS);
    let (direction, _distance_m) = planets.geocentric_direction(&mars, &frame).unwrap();
    let (lon, lat) = direction.as_angles();
    assert!((lon - 2.653_545_997_917_850_4).abs() < 1e-12, "lon={lon}");
    assert!((lat - 0.222_313_238_023_807_73).abs() < 1e-12, "lat={lat}");
}

#[test]
fn iers_handoff_uses_predicted_bracket_on_last_measured_day() {
    use std::sync::Arc;

    use casa_core::measures::{EpochRef, MEpoch, MeasFrame};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let runtime =
        Arc::new(MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap());
    let eop = runtime.eop().unwrap();
    let summary = eop.summary();
    assert_eq!(summary.last_measured_mjd, 61_040.0);

    let handoff = eop.predicted_handoff().expect("overlapping predicted row");
    assert_eq!(handoff.mjd, 61_040.0);
    assert!(handoff.is_predicted);
    assert!((handoff.dut1_seconds - 0.076_827_8).abs() < 1e-6);

    let entries = eop.entries();
    let idx_61039 = entries
        .iter()
        .position(|entry| entry.mjd == 61_039.0)
        .unwrap();
    let m_61039 = entries[idx_61039];
    let m_61040 = entries[idx_61039 + 1];
    let p_61041 = entries[idx_61039 + 2];
    assert!(!m_61039.is_predicted && !m_61040.is_predicted && p_61041.is_predicted);
    assert!((m_61040.dut1_seconds - 0.074_166_3).abs() < 1e-6);
    assert!((p_61041.dut1_seconds - 0.077_543_4).abs() < 1e-6);
    assert!((handoff.dut1_seconds - m_61040.dut1_seconds).abs() > 2.6e-3);

    // Preceding UTC day keeps measured interpolation and provenance.
    for frac in [0.0, 0.25, 0.5, 0.75] {
        let value = eop.interpolate(61_039.0 + frac).unwrap();
        let expected = m_61039.dut1_seconds + frac * (m_61040.dut1_seconds - m_61039.dut1_seconds);
        assert!(!value.is_predicted, "61039+{frac}");
        assert!((value.dut1_seconds - expected).abs() < 1e-12);
    }
    let before_midnight = eop.interpolate(61_040.0_f64.next_down()).unwrap();
    assert!(!before_midnight.is_predicted);
    assert!((before_midnight.dut1_seconds - m_61040.dut1_seconds).abs() < 1e-10);

    // Last measured UTC day uses the predicted bracket with predicted provenance.
    for frac in [0.0, 0.25, 0.5, 0.75] {
        let value = eop.interpolate(61_040.0 + frac).unwrap();
        let expected = handoff.dut1_seconds + frac * (p_61041.dut1_seconds - handoff.dut1_seconds);
        assert!(value.is_predicted, "61040+{frac}");
        assert!((value.dut1_seconds - expected).abs() < 1e-12);
    }

    // Public UTC -> UT1 conversion matches CASA 6.7.6.14 (#3070).
    let frame = MeasFrame::new().with_measures(runtime.clone());
    for (utc_mjd, expected_dut1) in [(61_040.0, 0.076_827_686_3), (61_040.5, 0.077_185_384_0)] {
        let ut1 = MEpoch::from_mjd(utc_mjd, EpochRef::UTC)
            .convert_to(EpochRef::UT1, &frame)
            .unwrap()
            .value()
            .as_mjd();
        let dut1 = (ut1 - utc_mjd) * 86_400.0;
        assert!(
            (dut1 - expected_dut1).abs() < 1e-6,
            "MJD {utc_mjd}: dut1={dut1}, expected={expected_dut1}"
        );
    }

    // Last predicted row and out-of-range missing data.
    let (first_mjd, last_mjd) = eop.mjd_range();
    let prev_last = entries[entries.len() - 2];
    let last_entry = entries[entries.len() - 1];
    let before_last = eop.interpolate(last_mjd - 0.5).unwrap();
    assert!(before_last.is_predicted);
    assert!(
        (before_last.dut1_seconds - 0.5 * (prev_last.dut1_seconds + last_entry.dut1_seconds)).abs()
            < 1e-12
    );
    let at_last = eop.interpolate(last_mjd).unwrap();
    assert!(at_last.is_predicted);
    assert_eq!(at_last.dut1_seconds, last_entry.dut1_seconds);
    assert!(eop.interpolate(last_mjd + 0.5).is_none());
    assert!(eop.interpolate(last_mjd + 1.0).is_none());
    assert!(eop.interpolate(first_mjd - 1.0).is_none());
    assert!(eop.interpolate(first_mjd.next_down()).is_none());
}

#[test]
fn iers_missing_overlap_row_returns_none_and_gap_is_rejected() {
    use casa_measures::MeasuresDataError;

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    for name in ["IERSpredict", "IERSpredict2000"] {
        rewrite_table(&directory.path().join("geodetic").join(name), |table| {
            remove_rows_through_mjd(table, 61_040.0);
        });
    }
    let runtime = MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap();
    let eop = runtime.eop().unwrap();
    assert!(eop.predicted_handoff().is_none());
    assert!(!eop.interpolate(61_039.5).unwrap().is_predicted);
    assert!(eop.interpolate(61_040.0).is_none());
    assert!(eop.interpolate(61_040.5).is_none());
    assert!(eop.interpolate(61_041.5).unwrap().is_predicted);

    for name in ["IERSpredict", "IERSpredict2000"] {
        rewrite_table(&directory.path().join("geodetic").join(name), |table| {
            remove_rows_through_mjd(table, 61_041.0);
        });
    }
    let runtime = MeasuresRuntime::open(directory.path(), RuntimePolicy::default()).unwrap();
    assert!(matches!(
        runtime.eop(),
        Err(MeasuresDataError::TableRead(reason)) if reason.contains("gap")
    ));
}

#[test]
fn iers_bounded_state_identity_changes_with_predicted_handoff() {
    use casa_core::{ScalarValue, Value};

    let directory = tempfile::tempdir().unwrap();
    install_packaged_snapshot(&release_snapshot_path(), directory.path()).unwrap();
    let before = MeasuresRuntime::open(directory.path(), RuntimePolicy::default())
        .unwrap()
        .prepare_bounded_state()
        .unwrap();

    rewrite_table(&directory.path().join("geodetic/IERSpredict"), |table| {
        let mjd_col = table.column_accessor("MJD").unwrap();
        let row = mjd_col
            .scalar_cells_owned()
            .unwrap()
            .into_iter()
            .position(|value| value == Some(ScalarValue::Float64(61_040.0)))
            .unwrap();
        drop(mjd_col);
        let original = match table
            .column_accessor("dUT1")
            .unwrap()
            .scalar_cell(row)
            .unwrap()
        {
            ScalarValue::Float64(value) => *value,
            other => panic!("unexpected dUT1 scalar: {other:?}"),
        };
        table
            .cell_accessor_mut(row, "dUT1")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Float64(original + 0.001)))
            .unwrap();
    });

    let after = MeasuresRuntime::open(directory.path(), RuntimePolicy::default())
        .unwrap()
        .prepare_bounded_state()
        .unwrap();
    assert_ne!(before.identity_sha256(), after.identity_sha256());
}

#[test]
fn mismatched_snapshot_bytes_leave_the_destination_unmodified() {
    let directory = tempfile::tempdir().unwrap();
    let archive = directory.path().join("invalid.tar.gz");
    std::fs::write(&archive, b"not the release snapshot").unwrap();
    let destination = directory.path().join("measures");
    let error = install_packaged_snapshot(&archive, &destination).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not match the release snapshot size and SHA-256")
    );
    assert!(!destination.exists());
}

#[test]
fn same_size_snapshot_with_an_altered_byte_is_refused_before_extraction() {
    let directory = tempfile::tempdir().unwrap();
    let archive = directory.path().join("altered.tar.gz");
    let original = release_snapshot_path();
    std::fs::copy(&original, &archive).unwrap();
    // The gzip signature starts with 0x1f. Overwrite exactly one byte without truncating.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&archive)
        .unwrap()
        .write_all(&[0])
        .unwrap();
    assert_eq!(
        archive.metadata().unwrap().len(),
        original.metadata().unwrap().len()
    );
    let destination = directory.path().join("measures");
    let error = install_packaged_snapshot(&archive, &destination).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not match the release snapshot size and SHA-256")
    );
    assert!(!destination.exists());
}

#[cfg(feature = "update")]
mod update {
    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    use casa_measures::update::{PROVENANCE_FILENAME, refresh_measures_path_with_sites};
    use casa_measures::{MeasuresRuntime, REQUIRED_RELATIVE_PATHS, RuntimePolicy};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tar::{Builder, EntryType, Header};

    enum RouteResponse {
        Redirect(String),
        Ok {
            content_type: &'static str,
            body: Vec<u8>,
        },
    }

    fn spawn_test_server(
        routes: HashMap<String, RouteResponse>,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = Arc::new(routes);
        let handle = thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let routes = Arc::clone(&routes);
                thread::spawn(move || handle_http_connection(stream, &routes));
            }
        });
        (format!("http://{addr}"), handle)
    }

    fn handle_http_connection(
        mut stream: std::net::TcpStream,
        routes: &HashMap<String, RouteResponse>,
    ) {
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut request_line = String::new();
        if reader.read_line(&mut request_line).is_err() {
            return;
        }
        let path = request_line
            .split_whitespace()
            .nth(1)
            .unwrap_or("/")
            .to_string();
        let mut line = String::new();
        while reader.read_line(&mut line).is_ok() {
            if line == "\r\n" || line == "\n" || line.is_empty() {
                break;
            }
            line.clear();
        }
        match routes.get(&path) {
            Some(RouteResponse::Redirect(location)) => {
                let response = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes());
            }
            Some(RouteResponse::Ok { content_type, body }) => {
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(header.as_bytes());
                let _ = stream.write_all(body);
            }
            None => {
                let _ = stream.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        }
    }

    fn build_tar_gz(files: &[(&str, &[u8])], compression: Compression) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), compression);
        let mut builder = Builder::new(encoder);
        for (path, content) in files {
            let mut header = Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, path, *content).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    fn valid_base_files() -> Vec<(&'static str, &'static [u8])> {
        let mut base_files: Vec<(&str, &[u8])> = REQUIRED_RELATIVE_PATHS
            .iter()
            .map(|path| {
                if *path == "geodetic/Observatories/table.dat" {
                    (*path, b"base-observatories".as_slice())
                } else {
                    (*path, b"base-table".as_slice())
                }
            })
            .collect();
        base_files.push(("ephemerides/JPL-Horizons/dummy.tab", b"horizons"));
        base_files.push(("alma/simmos/alma.cycle1.1.cfg", b"simmos-cfg"));
        base_files
    }

    fn mock_mirror_routes(
        casarundata_tar: Vec<u8>,
        measures_tar: Vec<u8>,
    ) -> HashMap<String, RouteResponse> {
        let mut routes = HashMap::new();
        routes.insert(
            "/go-data/".to_string(),
            RouteResponse::Redirect("/download/data/".to_string()),
        );
        // Include a decoy prefix occurrence before the real archive links.
        routes.insert(
            "/download/data/".to_string(),
            RouteResponse::Ok {
                content_type: "text/html",
                body: b"<h1>casarundata- archive listing</h1>\
                        <a href=\"casarundata-2026.02.19-1.tar.gz\">old</a>\
                        <a href=\"casarundata-2026.10.27-1.tar.gz\">new</a>"
                    .to_vec(),
            },
        );
        routes.insert(
            "/download/data/casarundata-2026.10.27-1.tar.gz".to_string(),
            RouteResponse::Ok {
                content_type: "application/gzip",
                body: casarundata_tar,
            },
        );
        routes.insert(
            "/go-iers/".to_string(),
            RouteResponse::Redirect("/iers/".to_string()),
        );
        routes.insert(
            "/iers/".to_string(),
            RouteResponse::Ok {
                content_type: "text/html",
                body: b"<a href=\"WSRT_Measures_20261204-151505.ztar\">latest</a>".to_vec(),
            },
        );
        routes.insert(
            "/iers/WSRT_Measures_20261204-151505.ztar".to_string(),
            RouteResponse::Ok {
                content_type: "application/gzip",
                body: measures_tar,
            },
        );
        routes
    }

    #[test]
    fn refresh_follows_redirects_streams_archives_and_preserves_observatories() {
        let casarundata_tar = build_tar_gz(&valid_base_files(), Compression::default());
        let measures_tar = build_tar_gz(
            &[
                ("geodetic/IERSeop97/table.dat", b"updated-eop"),
                ("geodetic/Observatories/table.dat", b"overlay-observatories"),
            ],
            Compression::default(),
        );
        let (base_url, _server) =
            spawn_test_server(mock_mirror_routes(casarundata_tar, measures_tar));
        let temp = tempfile::tempdir().unwrap();
        let dest = temp.path().join("measures-data");
        let data_site = format!("{base_url}/go-data/");
        let measures_site = format!("{base_url}/go-iers/");

        // A caller may have created the empty destination in advance.
        std::fs::create_dir_all(&dest).unwrap();

        // First measures site returns 404; second succeeds via redirect.
        let result = refresh_measures_path_with_sites(
            &dest,
            &data_site,
            &[&format!("{base_url}/broken-iers/"), &measures_site],
        )
        .unwrap();

        assert_eq!(result.path, dest);
        assert_eq!(result.previous_path, None);
        assert_eq!(
            result.casarundata_version,
            "casarundata-2026.10.27-1.tar.gz"
        );
        assert_eq!(
            result.measures_version,
            "WSRT_Measures_20261204-151505.ztar"
        );
        assert_eq!(result.measures_site, format!("{base_url}/iers/"));

        assert_eq!(
            std::fs::read(dest.join("geodetic/IERSeop97/table.dat")).unwrap(),
            b"updated-eop"
        );
        assert_eq!(
            std::fs::read(dest.join("geodetic/Observatories/table.dat")).unwrap(),
            b"base-observatories"
        );
        assert_eq!(
            std::fs::read(dest.join("alma/simmos/alma.cycle1.1.cfg")).unwrap(),
            b"simmos-cfg"
        );

        let public_prov = std::fs::read_to_string(dest.join(PROVENANCE_FILENAME)).unwrap();
        let installed_prov =
            std::fs::read_to_string(dest.join(".casa-rs-measures-provenance.json")).unwrap();
        assert_eq!(public_prov, installed_prov);

        let runtime = MeasuresRuntime::open(
            dest.clone(),
            RuntimePolicy {
                require_provenance: true,
                ..RuntimePolicy::default()
            },
        )
        .unwrap();
        let prov = runtime.provenance().unwrap();
        assert_eq!(prov.measures_version, "WSRT_Measures_20261204-151505.ztar");
        assert!(prov.included_paths.iter().any(|path| path == "alma"));
        let ts = prov.generated_at_utc.as_bytes();
        assert!(
            ts.len() >= 20
                && ts[4] == b'-'
                && ts[7] == b'-'
                && ts[10] == b'T'
                && ts[13] == b':'
                && ts[16] == b':'
                && prov.generated_at_utc.ends_with('Z'),
            "expected RFC 3339 UTC timestamp, got {}",
            prov.generated_at_utc
        );

        let mut entries: Vec<_> = std::fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            vec![".measures-data.casa-rs-measures.lock", "measures-data"]
        );

        std::fs::write(dest.join("alma/simmos/custom.cfg"), b"custom-array").unwrap();
        let refreshed =
            refresh_measures_path_with_sites(&dest, &data_site, &[&measures_site]).unwrap();
        let previous = refreshed.previous_path.unwrap();
        assert_eq!(
            std::fs::read(previous.join("alma/simmos/custom.cfg")).unwrap(),
            b"custom-array"
        );
        assert_eq!(
            std::fs::read(dest.join("alma/simmos/alma.cycle1.1.cfg")).unwrap(),
            b"simmos-cfg"
        );
    }

    #[test]
    fn refresh_streams_archives_larger_than_10_mib() {
        // Use stored (uncompressed) gzip so the HTTP response body exceeds ureq's 10 MiB
        // default read_to_vec limit while staying fast in tests.
        let large_payload = vec![0x5Au8; 11 * 1024 * 1024];
        let mut files = valid_base_files();
        files.push(("ephemerides/DE405/large.bin", large_payload.as_slice()));
        let casarundata_tar = build_tar_gz(&files, Compression::none());
        assert!(casarundata_tar.len() > 10 * 1024 * 1024);

        let measures_tar = build_tar_gz(
            &[("geodetic/IERSeop97/table.dat", b"updated-eop")],
            Compression::default(),
        );
        let (base_url, _server) =
            spawn_test_server(mock_mirror_routes(casarundata_tar, measures_tar));
        let temp = tempfile::tempdir().unwrap();
        let dest = temp.path().join("measures-large");

        refresh_measures_path_with_sites(
            &dest,
            &format!("{base_url}/go-data/"),
            &[&format!("{base_url}/go-iers/")],
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(dest.join("ephemerides/DE405/large.bin"))
                .unwrap()
                .len(),
            large_payload.len() as u64
        );
    }

    #[test]
    fn failed_incomplete_and_symlink_refreshes_preserve_destination() {
        // 1. Missing tarball download fails and preserves existing destination.
        let mut missing_routes = HashMap::new();
        missing_routes.insert(
            "/data/".to_string(),
            RouteResponse::Ok {
                content_type: "text/html",
                body: b"<a href=\"casarundata-2026.10.27-1.tar.gz\">new</a>".to_vec(),
            },
        );
        missing_routes.insert(
            "/iers/".to_string(),
            RouteResponse::Ok {
                content_type: "text/html",
                body: b"<a href=\"WSRT_Measures_20261204-151505.ztar\">latest</a>".to_vec(),
            },
        );
        let (base_url, _server1) = spawn_test_server(missing_routes);
        let temp = tempfile::tempdir().unwrap();
        let dest = temp.path().join("measures-data");
        std::fs::create_dir_all(&dest).unwrap();

        let error = refresh_measures_path_with_sites(
            &dest,
            &format!("{base_url}/data/"),
            &[&format!("{base_url}/iers/")],
        )
        .unwrap_err();
        assert!(error.to_string().contains("downloading"));
        assert!(std::fs::read_dir(&dest).unwrap().next().is_none());

        // 2. Incomplete archive fails validation without modifying dest or leaving staging.
        let incomplete_tar = build_tar_gz(
            &[("geodetic/Observatories/table.dat", b"only-one")],
            Compression::default(),
        );
        let empty_measures = build_tar_gz(
            &[("geodetic/IERSeop97/table.dat", b"eop")],
            Compression::default(),
        );
        let (base2, _server2) =
            spawn_test_server(mock_mirror_routes(incomplete_tar, empty_measures));
        let incomplete_err = refresh_measures_path_with_sites(
            &dest,
            &format!("{base2}/go-data/"),
            &[&format!("{base2}/go-iers/")],
        )
        .unwrap_err();
        assert!(incomplete_err.to_string().contains("missing required"));
        assert!(std::fs::read_dir(&dest).unwrap().next().is_none());

        // 3. Archive containing a symlink entry is rejected.
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = Builder::new(encoder);
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::Symlink);
        header.set_size(0);
        header.set_mode(0o777);
        builder
            .append_link(&mut header, "geodetic/escape", "/etc/passwd")
            .unwrap();
        let symlink_tar = builder.into_inner().unwrap().finish().unwrap();
        let (base3, _server3) = spawn_test_server(mock_mirror_routes(
            symlink_tar,
            build_tar_gz(
                &[("geodetic/IERSeop97/table.dat", b"eop")],
                Compression::default(),
            ),
        ));
        let symlink_err = refresh_measures_path_with_sites(
            &dest,
            &format!("{base3}/go-data/"),
            &[&format!("{base3}/go-iers/")],
        )
        .unwrap_err();
        assert!(symlink_err.to_string().contains("non-regular tar entry"));
        assert!(std::fs::read_dir(&dest).unwrap().next().is_none());

        // 4. Existing file destination is rejected before network I/O.
        let file_dest = temp.path().join("regular-file");
        std::fs::write(&file_dest, b"not-a-dir").unwrap();
        let file_err = refresh_measures_path_with_sites(
            &file_dest,
            "http://127.0.0.1:1/unreachable/",
            &["http://127.0.0.1:1/unreachable/"],
        )
        .unwrap_err();
        assert!(file_err.to_string().contains("not a directory"));

        let mut entries: Vec<_> = std::fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        entries.sort();
        assert_eq!(entries, vec!["measures-data", "regular-file"]);
    }

    #[test]
    fn refresh_refuses_unmanaged_casa_data_before_contacting_mirrors() {
        let temp = tempfile::tempdir().unwrap();
        let dest = temp.path().join("casa-data");
        let custom_config = dest.join("alma/simmos/custom.cfg");
        std::fs::create_dir_all(custom_config.parent().unwrap()).unwrap();
        std::fs::write(&custom_config, b"custom-array").unwrap();
        std::fs::write(
            dest.join("readme.txt"),
            b"# casarundata populated by casaconfig.pull_data",
        )
        .unwrap();
        // Packaged snapshots also have provenance. It does not confer ownership.
        std::fs::write(dest.join(".casa-rs-measures-provenance.json"), b"{}").unwrap();

        let error = refresh_measures_path_with_sites(
            &dest,
            "http://127.0.0.1:1/unreachable/",
            &["http://127.0.0.1:1/unreachable/"],
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("not managed by the casa-rs updater")
        );
        assert_eq!(std::fs::read(custom_config).unwrap(), b"custom-array");
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
    }
}
