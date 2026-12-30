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
