// SPDX-License-Identifier: LGPL-3.0-or-later
//! The calibrator and the observing schedule: `refdate`, `hourangle` and
//! `totaltime` read as CASA reads them, and the passes over the map laid out
//! in time, the calibrator observed before the first and after each.

use std::path::PathBuf;

use casa_components::{
    ComponentList, ComponentShape, Flux, SkyComponent, SpectralKind, SpectralModel,
};
use casa_core::measures::direction::MDirection;
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};

use super::pointings::Pointings;
use super::{Run, SimobserveError, python, remove};
use crate::simutil::direction::{direction_measure, is_direction};
use crate::simutil::skymodel::SkyModelError;
use crate::simutil::{SimutilError, qa};

/// The frequency `componentlist.addcomponent` gives a component when none
/// is given, LSRK.
const ADDCOMPONENT_FREQUENCY_HZ: f64 = 1.42e9;

/// Upper bound on scheduled target pointings so extreme `totaltime` / tiny
/// exposure inputs fail cleanly instead of looping or exhausting memory.
const MAX_SCHEDULED_TARGETS: usize = 10_000_000;

/// The phase calibrator observed between passes over the map.
pub(super) struct Calibrator {
    /// `caldirection`.
    pub(super) direction: String,
    /// `<stem>.cal.cclist`: the calibrator as a point of `calflux`.
    pub(super) list: PathBuf,
}

/// The calibrator, when `calflux` is positive, `caldirection` is set and
/// the array is an interferometer; its component list is written.
pub(super) fn calibrator(run: &mut Run<'_>) -> Result<Option<Calibrator>, SimobserveError> {
    let parameters = run.parameters;
    if !qa::is_quantity(&parameters.calflux) {
        return Err(SimutilError::Quantity(parameters.calflux.clone()).into());
    }
    let flux_jy = qa::value_in(&qa::read(&parameters.calflux)?, "Jy")?;
    if !flux_jy.is_finite() {
        return Err(SimobserveError::raised(format!(
            "calflux {} must be finite",
            parameters.calflux
        )));
    }
    let mut direction = parameters.caldirection.clone();
    if direction.chars().count() < 4 {
        direction.clear();
    }
    if !(flux_jy > 0. && !direction.is_empty() && run.uvmode) {
        return Ok(None);
    }
    if !is_direction(&direction) {
        return Err(SimutilError::Direction(direction).into());
    }
    let (refer, [longitude, latitude]) = direction_measure(&direction)?;
    let path = run.file(".cal.cclist");
    remove(&path)?;
    let mut list = ComponentList::new();
    list.push(
        SkyComponent::new(
            Flux::stokes_jy(flux_jy, 0., 0., 0.),
            ComponentShape::point(MDirection::from_angles(longitude, latitude, refer)),
            SpectralModel::new(
                MFrequency::new(ADDCOMPONENT_FREQUENCY_HZ, FrequencyRef::LSRK),
                SpectralKind::Constant,
            ),
        )
        .with_label("phase calibrator"),
    );
    list.write_table(&path).map_err(SkyModelError::from)?;
    run.wrote(&path);
    Ok(Some(Calibrator {
        direction,
        list: path,
    }))
}

/// One pointing of a pass: the map's field `field` from `start_s` to
/// `stop_s`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Target {
    pub(super) field: usize,
    pub(super) start_s: f64,
    pub(super) stop_s: f64,
}

/// A step of the schedule, as the task calls the session.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Step {
    /// `observemany` of the map's pointings.
    Targets(Vec<Target>),
    /// `observe` of the calibrator.
    Calibrator {
        /// The scan's start, s.
        start_s: f64,
        /// Its stop, s.
        stop_s: f64,
    },
}

/// The observation in time: the reference epoch and the steps.
#[derive(Debug, Clone)]
pub(super) struct Schedule {
    /// `refdate` at 00:00 UTC.
    pub(super) reference: MEpoch,
    /// The steps, in time order, in seconds from the transit of the first
    /// field at the reference date.
    pub(super) steps: Vec<Step>,
}

/// The schedule CASA's observing loop makes of `pointings` from
/// `refdate`, `hourangle` and `totaltime`, with a calibrator when
/// `calibrator`; but a pass the time ends inside is observed as far as the
/// time goes, with or without one (see the module documentation of
/// [`super`]).
pub(super) fn schedule(
    run: &Run<'_>,
    pointings: &Pointings,
    calibrator: bool,
) -> Result<Schedule, SimobserveError> {
    let parameters = run.parameters;
    let reference = reference_date(&parameters.refdate, &parameters.hourangle)?;
    let offset_s = hour_angle(&parameters.hourangle)?;
    tracing::info!(
        "You desire an hour angle of {} hours",
        python(offset_s / 3600.)
    );
    let calibrator_s = qa::value_in(&qa::read(&pointings.integration)?, "s")?;
    if !calibrator_s.is_finite() || calibrator_s < 0.0 {
        return Err(SimobserveError::raised(format!(
            "integration time {} must be finite and non-negative",
            pointings.integration
        )));
    }
    let times = &pointings.times_s;
    let fields = pointings.pointings.len();
    if fields == 0 || times.len() < fields {
        return Err(SimobserveError::raised(
            "pointing list has fewer exposure times than pointings",
        ));
    }
    if times[..fields]
        .iter()
        .any(|&time| !time.is_finite() || time < 0.0)
    {
        return Err(SimobserveError::raised(
            "pointing exposure times must be finite and non-negative",
        ));
    }
    let total_s = total_time(
        &parameters.totaltime,
        times,
        calibrator.then_some(calibrator_s),
    )?;
    let all_scans_s = times.iter().fold(0., |sum, time| sum + time);
    if total_s < all_scans_s {
        tracing::warn!(
            "Not all pointings in the mosaic will be observed - check mosaic setup and exposure \
             time parameters!"
        );
    }
    let pass_s = times[..fields].iter().fold(0., |sum, time| sum + time)
        + if calibrator { calibrator_s } else { 0. };
    if !pass_s.is_finite() || (total_s > 0. && pass_s <= 0.) {
        return Err(SimobserveError::raised(format!(
            "a pass over the {fields} pointings takes {}s, so totaltime {} never ends",
            python(pass_s),
            parameters.totaltime
        )));
    }
    if calibrator_s <= 0.0 && (total_s > 0.0 || calibrator) {
        return Err(SimobserveError::raised(format!(
            "integration time {} must be positive",
            pointings.integration
        )));
    }
    let steps = steps(
        &times[..fields],
        total_s,
        offset_s,
        calibrator.then_some(calibrator_s),
    )?;
    Ok(Schedule { reference, steps })
}

/// CASA's observing loop: from `offset_s` before the middle of `total_s`,
/// each pointing for its time in turn, pass after pass, until the time is
/// used; with a calibrator, its scan of `calibrator_s` before the first
/// pass and after each. The pointings of a pass the time ends inside are
/// observed, calibrator or not (CASA drops them with a calibrator).
fn steps(
    times_s: &[f64],
    total_s: f64,
    offset_s: f64,
    calibrator_s: Option<f64>,
) -> Result<Vec<Step>, SimobserveError> {
    let mut start_s = -total_s / 2.0 + offset_s;
    if !start_s.is_finite() {
        return Err(SimobserveError::raised(
            "observation start time is not finite",
        ));
    }
    let first_s = start_s;
    let mut steps = Vec::new();
    if let Some(calibrator_s) = calibrator_s {
        let stop_s = start_s + calibrator_s;
        if !stop_s.is_finite() {
            return Err(SimobserveError::raised(
                "observation schedule time overflowed",
            ));
        }
        steps.push(Step::Calibrator { start_s, stop_s });
        start_s = stop_s;
    }
    let mut targets = Vec::new();
    let mut field = 0;
    let mut pass_start_s = start_s;
    let mut scheduled_targets = 0usize;
    while start_s - first_s < total_s {
        if scheduled_targets >= MAX_SCHEDULED_TARGETS {
            return Err(SimobserveError::raised(format!(
                "observation schedule exceeds {MAX_SCHEDULED_TARGETS} pointings"
            )));
        }
        let stop_s = start_s + times_s[field];
        if !stop_s.is_finite() {
            return Err(SimobserveError::raised(
                "observation schedule time overflowed",
            ));
        }
        targets.push(Target {
            field,
            start_s,
            stop_s,
        });
        scheduled_targets += 1;
        field += 1;
        start_s = stop_s;
        if field == times_s.len() {
            if let Some(calibrator_s) = calibrator_s {
                let stop_s = start_s + calibrator_s;
                if !stop_s.is_finite() {
                    return Err(SimobserveError::raised(
                        "observation schedule time overflowed",
                    ));
                }
                steps.push(Step::Targets(std::mem::take(&mut targets)));
                steps.push(Step::Calibrator { start_s, stop_s });
                start_s = stop_s;
            }
            if start_s <= pass_start_s {
                return Err(SimobserveError::raised(
                    "observation schedule cannot advance time at this offset and duration",
                ));
            }
            pass_start_s = start_s;
            field = 0;
        }
    }
    if !targets.is_empty() {
        steps.push(Step::Targets(targets));
    }
    Ok(steps)
}

/// `refdate` at 00:00 UTC: its date, `(\d*/\d+/\d+)`, with any time after
/// it (`[/:\d]*`) discarded in favour of `hourangle`.
fn reference_date(refdate: &str, hourangle: &str) -> Result<MEpoch, SimobserveError> {
    let (date, time) = split_date(refdate)
        .ok_or_else(|| SimobserveError::raised(format!("Invalid reference date {refdate}")))?;
    if time.chars().count() > 1 {
        tracing::info!(
            "Discarding time part of refdate, '{time}', in favor of hourangle parameter = \
             {hourangle}"
        );
    }
    let days = qa::value_in(&qa::read(&format!("{date}/00:00:00"))?, "d")?;
    Ok(MEpoch::from_mjd(days, EpochRef::UTC))
}

/// The groups Python's `re.match('(\d*/\d+/\d+)([/:\d]*)', refdate)`
/// captures. Each digit run is greedy, and none can give a digit back.
fn split_date(text: &str) -> Option<(String, String)> {
    let chars: Vec<char> = text.chars().collect();
    let digits = |from: usize| {
        chars[from..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .count()
    };
    let mut end = digits(0);
    for least in [1, 1] {
        if chars.get(end) != Some(&'/') {
            return None;
        }
        let run = digits(end + 1);
        if run < least {
            return None;
        }
        end += 1 + run;
    }
    let time = chars[end..]
        .iter()
        .take_while(|c| c.is_ascii_digit() || **c == '/' || **c == ':')
        .count();
    Some((
        chars[..end].iter().collect(),
        chars[end..end + time].iter().collect(),
    ))
}

/// `hourangle` in seconds: 0 for `transit`, else as hours when a number,
/// or as the time it is; CASA's message for anything else.
fn hour_angle(hourangle: &str) -> Result<f64, SimobserveError> {
    if hourangle == "transit" {
        return Ok(0.);
    }
    let mut offset_s = None;
    let as_hours = format!("{hourangle}h");
    if qa::is_quantity(&as_hours) {
        let hours = qa::read(&as_hours)?;
        if qa::conforms(&hours, "s") {
            offset_s = Some(qa::value_in(&hours, "s")?);
        }
    }
    // casacore converts an angle to a time at 360° a day, and keeps any
    // other unit's dimensions (a number becomes `s.s-1`, not a time).
    if qa::is_quantity(hourangle) {
        let seconds = qa::convert(&qa::read(hourangle)?, "s")?;
        if qa::conforms(&seconds, "s") {
            offset_s = Some(seconds.value());
        }
    }
    offset_s.filter(|value| value.is_finite()).ok_or_else(|| {
        SimobserveError::raised(format!(
            "Cannot interpret your hourangle parameter {hourangle} as a time quantity e.g. \
                 '5h', 30min'"
        ))
    })
}

/// `totaltime` in seconds: a time, or with no unit a number of passes over
/// the map (the calibrator's scan, `calibrator_s`, included in each).
fn total_time(
    totaltime: &str,
    times_s: &[f64],
    calibrator_s: Option<f64>,
) -> Result<f64, SimobserveError> {
    let not_a_time = || {
        SimobserveError::raised(format!(
            "totaltime {totaltime} does not appear to represent a time interval (use \
             's','min','h'; not 'sec','m','hr')"
        ))
    };
    if !qa::is_quantity(totaltime) {
        return Err(not_a_time());
    }
    let total = qa::read(totaltime)?;
    if !total.value().is_finite() {
        return Err(not_a_time());
    }
    if total.value() < 0. {
        return Err(SimobserveError::raised(
            "Negative totaltime is not allowed.",
        ));
    }
    if total.unit().name().is_empty() {
        let pass_s = times_s.iter().fold(0., |sum, time| sum + time) + calibrator_s.unwrap_or(0.);
        let passes: f64 = totaltime.trim().parse().unwrap_or(total.value());
        let total_s = passes * pass_s;
        if !total_s.is_finite() || total_s < 0.0 {
            return Err(not_a_time());
        }
        tracing::info!("Total observing time = {}s.", python(total_s));
        return Ok(total_s);
    }
    if !qa::conforms(&total, "s") {
        return Err(not_a_time());
    }
    let total_s = qa::value_in(&total, "s")?;
    if !total_s.is_finite() || total_s < 0.0 {
        return Err(not_a_time());
    }
    Ok(total_s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_dates_split_as_python_splits_them() {
        let split = |text: &str| split_date(text);
        let owned = |date: &str, time: &str| Some((date.to_string(), time.to_string()));
        assert_eq!(split("2014/01/01"), owned("2014/01/01", ""));
        assert_eq!(
            split("2014/01/01/12:00:00"),
            owned("2014/01/01", "/12:00:00")
        );
        assert_eq!(split("/1/2x"), owned("/1/2", ""));
        assert_eq!(split("2014-01-01"), None);
        assert_eq!(split("2014/01/"), None);
        let epoch = reference_date("2014/01/01/12:00:00", "transit").expect("a date");
        assert_eq!(epoch.value().as_mjd(), 56_658.0);
    }

    #[test]
    fn hour_angles_read_as_casa_reads_them() {
        let seconds = |text: &str| hour_angle(text).expect("an hour angle");
        assert_eq!(seconds("transit"), 0.);
        assert_eq!(seconds("1.5"), 5400.);
        assert_eq!(seconds("-2h"), -7200.);
        assert_eq!(seconds("30min"), 1800.);
        assert_eq!(seconds("30deg"), 7200.);
        assert!(hour_angle("soon").is_err());
        assert!(hour_angle("1e308h").is_err());
    }

    fn fields(step: &Step) -> Vec<usize> {
        match step {
            Step::Targets(targets) => targets.iter().map(|target| target.field).collect(),
            Step::Calibrator { .. } => Vec::new(),
        }
    }

    #[test]
    fn passes_repeat_until_the_time_is_used() {
        // 3 pointings of 10 s for 50 s, centred on the transit: one
        // observemany of 1.67 passes, as CASA calls it.
        let steps = steps(&[10., 10., 10.], 50., 0., None).expect("steps");
        assert_eq!(steps.len(), 1);
        assert_eq!(fields(&steps[0]), [0, 1, 2, 0, 1]);
        let Step::Targets(targets) = &steps[0] else {
            panic!("pointings")
        };
        assert_eq!(targets[0].start_s, -25.);
        assert_eq!(targets[4].stop_s, 25.);
    }

    #[test]
    fn a_calibrator_brackets_each_pass_and_the_last_pass_is_kept() {
        // Two whole passes (totaltime "2"): calibrator, pass, calibrator,
        // pass, calibrator, as CASA observes them.
        let whole = steps(&[10., 10.], 2. * 30., 0., Some(10.)).expect("steps");
        let kinds: Vec<_> = whole.iter().map(fields).collect();
        assert_eq!(kinds, [vec![], vec![0, 1], vec![], vec![0, 1], vec![]]);
        // Time ending inside the second pass: CASA drops its pointing,
        // casa-rs observes it.
        let partial = steps(&[10., 10.], 45., 0., Some(10.)).expect("steps");
        let kinds: Vec<_> = partial.iter().map(fields).collect();
        assert_eq!(kinds, [vec![], vec![0, 1], vec![], vec![0]]);
        // Less time than a pass: CASA observes the calibrator alone.
        let short = steps(&[10., 10., 10.], 15., 0., Some(10.)).expect("steps");
        let kinds: Vec<_> = short.iter().map(fields).collect();
        assert_eq!(kinds, [vec![], vec![0]]);
    }

    #[test]
    fn steps_refuses_stagnant_or_unbounded_schedules() {
        // At |offset_s| = 1e20, adding 10 s does not advance f64 time.
        let error = steps(&[10., 10.], 60., 1e20, None).expect_err("stagnant schedule");
        assert!(error.to_string().contains("cannot advance time"), "{error}");
        // Huge total_s with finite progress hits the pointing cap instead of OOMing.
        let error = steps(&[1.0], 1e12, 0., None).expect_err("unbounded schedule");
        assert!(error.to_string().contains("exceeds"), "{error}");
    }

    #[test]
    fn total_times_are_times_or_passes() {
        let times = [10., 10., 10.];
        let total = |text: &str, calibrator| total_time(text, &times, calibrator).expect("a time");
        assert_eq!(total("7200s", None), 7200.);
        assert_eq!(total("2h", Some(10.)), 7200.);
        assert_eq!(total("2", None), 60.);
        assert_eq!(total("2", Some(10.)), 80.);
        assert!(total_time("-1s", &times, None).is_err());
        assert!(total_time("3m", &times, None).is_err());
        assert!(total_time("", &times, None).is_err());
        assert!(total_time("1e400s", &times, None).is_err());
        assert!(total_time("1e308", &times, None).is_err());
    }

    #[test]
    fn calibrator_validates_flux_and_direction_before_removing_existing_table() {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("p");
        std::fs::create_dir(&project).unwrap();
        let dummy = dir.path().join("dummy");
        std::fs::write(&dummy, "").unwrap();
        let existing = project.join("p.alma.out01.cal.cclist");
        std::fs::create_dir(&existing).unwrap();
        std::fs::write(existing.join("sentinel"), "keep").unwrap();
        let resources =
            crate::SessionResources::from_controls(&crate::ExecutionControls::default()).unwrap();
        let make_req = |calflux: &str, caldirection: &str| super::super::SimobserveRequest {
            workspace: None,
            parameters: super::super::SimobserveParameters {
                project: project.display().to_string(),
                skymodel: dummy.display().to_string(),
                antennalist: "alma.out01.cfg".into(),
                calflux: calflux.into(),
                caldirection: caldirection.into(),
                ..super::super::SimobserveParameters::default()
            },
            data_roots: Vec::new(),
            options: crate::SimulatorOptions {
                measures: casa_test_support::deterministic_measures_provider(),
                resources,
                now: casa_core::measures::MEpoch::from_mjd(
                    60_000.0,
                    casa_core::measures::EpochRef::UTC,
                ),
            },
        };
        let req = make_req("1e400Jy", "J2000 19h00m00 -23d00m00");
        let mut run = Run::start(&req, false, None).unwrap();
        assert!(calibrator(&mut run).is_err());

        let req = make_req("1Jy", "invalid direction string");
        let mut run = Run::start(&req, false, None).unwrap();
        assert!(calibrator(&mut run).is_err());
        assert_eq!(
            std::fs::read_to_string(existing.join("sentinel")).unwrap(),
            "keep"
        );
    }
}
