// SPDX-License-Identifier: LGPL-3.0-or-later
//! The VLA baseline-correction archive and antenna move history.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use casa_core::{ArrayValue, ScalarValue, Value, quanta::time::MvTime};
use casa_ms::{MeasurementSet, observation_io::ObservationError, schema::SubtableId};

use crate::calibration_service::GencalServiceOptions;

use super::{GencalError, GencalRequest, get_string};

const ARCHIVE: &str = "www.vla.nrao.edu/cgi-bin/evlais_blines.cgi?Year=";
const FIRST_EVLA_YEAR: i32 = 2010;
const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

struct Antenna {
    number: i32,
    name: String,
    station: String,
    offset: [f64; 3],
    moved_after_observation: bool,
}

struct Correction<'a> {
    moved: Option<MvTime>,
    posted: MvTime,
    number: i32,
    station: &'a str,
    offset: [f64; 3],
}

pub(super) fn resolve(
    ms: &MeasurementSet,
    request: &GencalRequest,
    time_limit: i64,
    service: GencalServiceOptions<'_>,
) -> Result<Option<GencalRequest>, GencalError> {
    let observation = ms
        .subtable(SubtableId::Observation)
        .ok_or_else(|| invalid("missing OBSERVATION subtable"))?;
    match observation.row_count() {
        0 => return Ok(None),
        1 => {}
        _ => return Err(GencalError::AutomaticPositionInput(
            "The truth value of an array with more than one element is ambiguous. Use a.any() or a.all()".to_string(),
        )),
    }
    let telescope = get_string(observation, 0, "TELESCOPE_NAME")?;
    if telescope != "VLA" && telescope != "EVLA" {
        return Ok(None);
    }
    let start = observation_start(ms)?;
    if start.year() < FIRST_EVLA_YEAR {
        return Ok(None);
    }
    let mut antennas = load_antennas(ms)?;
    let archive_pages = match service
        .vla_antpos_dir
        .filter(|path| !path.as_os_str().is_empty())
    {
        Some(dir) => load_local_archive(dir, start.year())?,
        None => match fetch_live_archive(service.ssl_cert_file)? {
            Some(pages) => pages,
            None => return Ok(None),
        },
    };
    // CASA's archive comparison is based on its whole-second YMD string.
    let observed = MvTime::from_mjd_seconds(start.as_mjd_seconds().round());
    for (correction_year, text) in archive_pages {
        accumulate(&mut antennas, observed, time_limit, correction_year, &text)?;
    }
    let mut selected = Vec::new();
    let mut offsets = Vec::new();
    for antenna in antennas {
        if antenna.offset != [0.0; 3] {
            selected.push(antenna.name);
            offsets.extend(antenna.offset);
        }
    }
    if selected.is_empty() && affected_tropo_epoch(start) {
        // CASA generates a zero-offset product to carry the correction keyword.
        selected.push("0".into());
        offsets.extend([0.0; 3]);
    }
    if selected.is_empty() {
        return Ok(None);
    }
    let mut resolved = request.clone();
    resolved.antenna = selected.join(",");
    resolved.parameter = offsets;
    Ok(Some(resolved))
}

fn current_utc_year() -> Result<i32, GencalError> {
    let unix_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(invalid)?
        .as_secs_f64();
    Ok(MvTime::from_mjd_seconds(unix_seconds + 40_587.0 * 86_400.0).year())
}

fn fetch_live_archive(
    ssl_cert_file: Option<&Path>,
) -> Result<Option<Vec<(i32, String)>>, GencalError> {
    let agent = crate::calibration_service::agent(Duration::from_secs(30), ssl_cert_file)
        .map_err(invalid)?;
    let query = |scheme, year| agent.get(format!("{scheme}://{ARCHIVE}{year}")).call();
    let (scheme, first_text) =
        match query("http", FIRST_EVLA_YEAR) {
            Ok(mut response) => {
                let text = response.body_mut().read_to_string().map_err(|source| {
                    GencalError::VlaArchive {
                        url: format!("http://{ARCHIVE}{FIRST_EVLA_YEAR}"),
                        source: Box::new(source),
                    }
                })?;
                ("http", text)
            }
            // Some institutional proxies permit CONNECT only for HTTPS. The
            // archive serves the same data through the encrypted endpoint.
            Err(ureq::Error::Io(_)) => match query("https", FIRST_EVLA_YEAR) {
                Ok(mut response) => {
                    let text = response.body_mut().read_to_string().map_err(|source| {
                        GencalError::VlaArchive {
                            url: format!("https://{ARCHIVE}{FIRST_EVLA_YEAR}"),
                            source: Box::new(source),
                        }
                    })?;
                    ("https", text)
                }
                Err(_) => return Ok(None),
            },
            Err(_) => return Ok(None),
        };
    let year = current_utc_year()?;
    let remaining_years: Vec<i32> = ((FIRST_EVLA_YEAR + 1)..=year).collect();
    let mut pages = Vec::with_capacity(remaining_years.len() + 1);
    pages.push((FIRST_EVLA_YEAR, first_text));
    let fetched = fetch_archive_years(&remaining_years, |correction_year| {
        let failure = |source| GencalError::VlaArchive {
            url: format!("{scheme}://{ARCHIVE}{correction_year}"),
            source: Box::new(source),
        };
        let mut response = query(scheme, correction_year).map_err(failure)?;
        response.body_mut().read_to_string().map_err(failure)
    })?;
    pages.extend(fetched);
    Ok(Some(pages))
}

fn load_local_archive(
    dir: &Path,
    observation_year: i32,
) -> Result<Vec<(i32, String)>, GencalError> {
    let entries = fs::read_dir(dir).map_err(|source| GencalError::VlaArchiveFile {
        path: dir.to_path_buf(),
        source,
    })?;
    let mut files: BTreeMap<i32, PathBuf> = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(|source| GencalError::VlaArchiveFile {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(year) = parse_local_archive_year(&path) else {
            continue;
        };
        if files.insert(year, path).is_some() {
            return Err(invalid(format!(
                "duplicate local baseline correction file for year {year} in {}",
                dir.display()
            )));
        }
    }
    let Some((&first_year, _)) = files.first_key_value() else {
        return Err(invalid(format!(
            "no yearly baseline correction files (e.g. {FIRST_EVLA_YEAR}.htm) found in {}",
            dir.display()
        )));
    };
    let (&last_year, _) = files.last_key_value().expect("non-empty local archive");
    if first_year != FIRST_EVLA_YEAR {
        return Err(invalid(format!(
            "local baseline correction archive in {} starts at {first_year}, missing {FIRST_EVLA_YEAR}",
            dir.display()
        )));
    }
    for expected in FIRST_EVLA_YEAR..=last_year {
        if !files.contains_key(&expected) {
            return Err(invalid(format!(
                "missing year {expected} in local baseline correction archive {}",
                dir.display()
            )));
        }
    }
    if last_year < observation_year {
        return Err(invalid(format!(
            "local baseline correction archive in {} covers {FIRST_EVLA_YEAR}..={last_year}, before observation year {observation_year}",
            dir.display()
        )));
    }
    if observation_year == last_year
        && let Ok(now_year) = current_utc_year()
        && last_year < now_year
    {
        tracing::warn!(
            archive_dir = %dir.display(),
            last_year,
            current_year = now_year,
            "local VLA baseline correction snapshot ends in the observation year; corrections posted in later years are unavailable"
        );
    }
    let mut pages = Vec::with_capacity(files.len());
    for (year, path) in files {
        let text = fs::read_to_string(&path).map_err(|source| GencalError::VlaArchiveFile {
            path: path.clone(),
            source,
        })?;
        pages.push((year, text));
    }
    Ok(pages)
}

fn parse_local_archive_year(path: &Path) -> Option<i32> {
    let ext = path.extension()?.to_str()?;
    if !matches!(ext.to_ascii_lowercase().as_str(), "htm" | "html" | "txt") {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    if stem.len() != 4 || !stem.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let year: i32 = stem.parse().ok()?;
    (year >= FIRST_EVLA_YEAR).then_some(year)
}

pub(super) fn observation_start(ms: &MeasurementSet) -> Result<MvTime, GencalError> {
    let observation = ms
        .subtable(SubtableId::Observation)
        .ok_or_else(|| invalid("missing OBSERVATION subtable"))?;
    let value = observation
        .cell_accessor(0, "TIME_RANGE")
        .and_then(|cell| cell.array())
        .map_err(invalid)?;
    let ArrayValue::Float64(times) = value else {
        return Err(invalid("OBSERVATION.TIME_RANGE must contain UTC times"));
    };
    let start = times
        .iter()
        .next()
        .copied()
        .filter(|time| time.is_finite())
        .ok_or_else(|| invalid("missing observation start time"))?;
    Ok(MvTime::from_mjd_seconds(start))
}

pub(super) fn affected_tropo_epoch(time: MvTime) -> bool {
    let mjd = time.as_mjd_days();
    mjd > 57_609.0 && mjd < 57_707.0
}

pub(super) fn validate_tropo_epoch(ms: &MeasurementSet) -> Result<(), ObservationError> {
    if ms.path().is_none()
        && crate::antpos_vla::only_vla_observations(ms)
            .map_err(|source| ObservationError::Storage(Box::new(source)))?
    {
        // The snapshot's integration span cannot supply the stated session
        // extent that determines whether CASA writes VLATrDelCorr.
        return Err(ObservationError::Unsupported {
            what: "VLA antenna position offsets from MSv4 without a stated OBSERVATION.TIME_RANGE",
        });
    }
    Ok(())
}

pub(super) fn tropo_keyword(ms: &MeasurementSet) -> Result<Option<Value>, GencalError> {
    let applies = crate::antpos_vla::only_vla_observations(ms).map_err(invalid)?
        && affected_tropo_epoch(observation_start(ms)?);
    Ok(applies.then_some(Value::Scalar(ScalarValue::Float64(1.0))))
}

fn load_antennas(ms: &MeasurementSet) -> Result<Vec<Antenna>, GencalError> {
    let antennas = ms.antenna().map_err(invalid)?;
    (0..antennas.row_count())
        .map(|row| {
            let name = antennas.name(row).map_err(invalid)?;
            let number = name
                .get(2..)
                .and_then(|suffix| suffix.parse().ok())
                .ok_or_else(|| invalid(format!("invalid EVLA antenna name {name:?}")))?;
            let station = antennas.station(row).map_err(invalid)?;
            Ok(Antenna {
                number,
                name,
                station,
                offset: [0.0; 3],
                moved_after_observation: false,
            })
        })
        .collect()
}

fn accumulate(
    antennas: &mut [Antenna],
    observed: MvTime,
    time_limit: i64,
    year: i32,
    text: &str,
) -> Result<(), GencalError> {
    let observed = observed.as_mjd_days();
    for line in text.lines().filter(|line| {
        !line.starts_with(['<', ';']) && MONTHS.iter().any(|month| line.contains(month))
    }) {
        let correction = parse_correction(year, line)?;
        let Some(antenna) = antennas
            .iter_mut()
            .find(|antenna| antenna.number == correction.number)
        else {
            continue;
        };
        if antenna.moved_after_observation {
            continue;
        }
        if let Some(moved) = correction.moved {
            if moved.as_mjd_days() > observed {
                antenna.moved_after_observation = true;
                continue;
            }
            antenna.offset = [0.0; 3];
        }
        let posted = correction.posted.as_mjd_days();
        if posted > observed
            && correction.station == antenna.station
            && (time_limit <= 0 || posted.floor() - observed.floor() < time_limit as f64)
        {
            for (total, delta) in antenna.offset.iter_mut().zip(correction.offset) {
                *total += delta;
            }
        }
    }
    Ok(())
}

fn parse_correction(year: i32, line: &str) -> Result<Correction<'_>, GencalError> {
    let fields = line.split_ascii_whitespace().collect::<Vec<_>>();
    let parsed = || {
        let (moved, fields) = if fields.len() == 9 {
            (Some(parse_date(year, fields[0], "00:00")?), &fields[1..])
        } else {
            (None, fields.as_slice())
        };
        let [_, posted, clock, number, station, x, y, z] = fields else {
            return None;
        };
        Some(Correction {
            moved,
            posted: parse_date(year, posted, clock)?,
            number: number.parse().ok()?,
            station,
            offset: [x.parse().ok()?, y.parse().ok()?, z.parse().ok()?],
        })
    };
    parsed().ok_or_else(|| invalid(format!("invalid VLA baseline correction row: {line}")))
}

fn parse_date(year: i32, date: &str, clock: &str) -> Option<MvTime> {
    let month = MONTHS.iter().position(|month| date.starts_with(month))? as u32 + 1;
    let day = date.get(3..)?.parse().ok()?;
    let (hour, minute) = clock.split_once(':')?;
    // Historic archive rows can label posting times past midnight (25:51).
    // CASA adds that elapsed time to the posted calendar day.
    let day = MvTime::from_ymd_hms_utc(year, month, day, 0, 0, 0.0)?;
    let hours: f64 = hour.parse::<i32>().ok()?.into();
    let minutes: f64 = minute.parse::<i32>().ok()?.into();
    Some(MvTime::from_mjd_days(
        day.as_mjd_days() + (hours * 60.0 + minutes) / 1440.0,
    ))
}

fn fetch_archive_years(
    years: &[i32],
    fetch: impl Fn(i32) -> Result<String, GencalError> + Sync,
) -> Result<Vec<(i32, String)>, GencalError> {
    if years.is_empty() {
        return Ok(Vec::new());
    }
    let next = AtomicUsize::new(0);
    let workers = years.len().min(18);
    let chunks: Vec<Vec<(usize, Result<String, GencalError>)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut local = Vec::new();
                    loop {
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= years.len() {
                            break;
                        }
                        local.push((idx, fetch(years[idx])));
                    }
                    local
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("archive fetch thread panicked"))
            .collect()
    });
    let mut ordered: Vec<Option<Result<String, GencalError>>> =
        (0..years.len()).map(|_| None).collect();
    for chunk in chunks {
        for (idx, result) in chunk {
            ordered[idx] = Some(result);
        }
    }
    let mut out = Vec::with_capacity(years.len());
    for (&year, entry) in years.iter().zip(ordered) {
        out.push((year, entry.expect("every year fetched")?));
    }
    Ok(out)
}

fn invalid(detail: impl std::fmt::Display) -> GencalError {
    GencalError::InvalidRequest(format!("VLA baseline corrections: {detail}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applies_matching_posted_changes_before_next_move_and_time_limit() {
        let observed = parse_date(2010, "JUL17", "12:00").unwrap();
        let mut antennas = [Antenna {
            number: 1,
            name: "ea01".into(),
            station: "W09".into(),
            offset: [0.0; 3],
            moved_after_observation: false,
        }];
        let lines = "
            JUL16 JUL16 JUL16 11:00 1 W09 1 1 1
            JUL17 JUL18 21:44 1 W09 0 .003 0
            JUL17 JUL18 21:44 1 W08 1 1 1
            JUL17 JUL19 21:44 1 W09 1 1 1
            JUL20 JUL20 JUL20 21:44 1 W09 1 1 1
            JUL17 JUL21 21:44 1 W09 1 1 1";
        accumulate(&mut antennas, observed, 2, 2010, lines).unwrap();
        assert_eq!(antennas[0].offset, [0.0, 0.003, 0.0]);
        assert!(antennas[0].moved_after_observation);
    }

    #[test]
    fn parses_the_live_archives_posting_times_past_midnight() {
        let extended = parse_date(2016, "SEP26", "25:51").unwrap();
        assert_eq!(extended, parse_date(2016, "SEP27", "01:51").unwrap());
    }

    #[test]
    fn fetch_archive_years_runs_in_parallel_and_preserves_order() {
        assert!(
            fetch_archive_years(&[], |_| panic!("unused"))
                .unwrap()
                .is_empty()
        );
        let years: Vec<i32> = (2011..=2014).collect();
        let barrier = std::sync::Barrier::new(years.len());
        let fetched = fetch_archive_years(&years, |year| {
            barrier.wait();
            Ok(format!("year={year}"))
        })
        .unwrap();
        assert_eq!(
            fetched,
            years
                .into_iter()
                .map(|year| (year, format!("year={year}")))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn fetch_archive_years_returns_first_error_in_ascending_year_order() {
        let years: Vec<i32> = (2011..=2016).collect();
        let err = fetch_archive_years(&years, |year| {
            if year == 2013 || year == 2015 {
                Err(invalid(format!("boom {year}")))
            } else {
                Ok(String::new())
            }
        })
        .unwrap_err();
        assert!(err.to_string().contains("boom 2013"), "got {err}");
    }

    #[test]
    fn load_local_archive_reads_contiguous_year_files_and_ignores_non_year_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join("2009.htm"), "ignored pre-evla").unwrap();
        fs::write(dir.path().join("2010.htm"), "y2010").unwrap();
        fs::write(dir.path().join("2011.HTML"), "y2011").unwrap();
        fs::write(dir.path().join("2012.txt"), "y2012").unwrap();
        fs::write(dir.path().join("SHA256SUMS"), "checksums").unwrap();
        fs::create_dir(dir.path().join("2013.htm")).unwrap();

        let pages = load_local_archive(dir.path(), 2011).expect("load local archive");
        assert_eq!(
            pages,
            vec![
                (2010, "y2010".to_string()),
                (2011, "y2011".to_string()),
                (2012, "y2012".to_string()),
            ]
        );
    }

    #[test]
    fn load_local_archive_rejects_missing_gapped_duplicate_and_stale_dirs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("does-not-exist");
        assert!(matches!(
            load_local_archive(&missing, 2010),
            Err(GencalError::VlaArchiveFile { .. })
        ));

        let empty = dir.path().join("empty");
        fs::create_dir(&empty).unwrap();
        let err = load_local_archive(&empty, 2010).unwrap_err();
        assert!(
            err.to_string()
                .contains("no yearly baseline correction files"),
            "{err}"
        );

        let late_start = dir.path().join("late");
        fs::create_dir(&late_start).unwrap();
        fs::write(late_start.join("2011.htm"), "").unwrap();
        let err = load_local_archive(&late_start, 2011).unwrap_err();
        assert!(err.to_string().contains("missing 2010"), "{err}");

        let gapped = dir.path().join("gapped");
        fs::create_dir(&gapped).unwrap();
        fs::write(gapped.join("2010.htm"), "").unwrap();
        fs::write(gapped.join("2012.htm"), "").unwrap();
        let err = load_local_archive(&gapped, 2012).unwrap_err();
        assert!(err.to_string().contains("missing year 2011"), "{err}");

        let duplicate = dir.path().join("duplicate");
        fs::create_dir(&duplicate).unwrap();
        fs::write(duplicate.join("2010.htm"), "").unwrap();
        fs::write(duplicate.join("2010.html"), "").unwrap();
        let err = load_local_archive(&duplicate, 2010).unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");

        let stale = dir.path().join("stale");
        fs::create_dir(&stale).unwrap();
        fs::write(stale.join("2010.htm"), "").unwrap();
        fs::write(stale.join("2011.htm"), "").unwrap();
        let err = load_local_archive(&stale, 2012).unwrap_err();
        assert!(
            err.to_string().contains("before observation year 2012"),
            "{err}"
        );
    }
}
