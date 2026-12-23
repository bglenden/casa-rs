// SPDX-License-Identifier: LGPL-3.0-or-later
//! The public CASA ASDM task on the shared native MeasurementSet front end.

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};

use super::task_contract::ImportAsdmTaskResult;
use crate::{TaskFailure, TaskInvocation, TaskSuccess};
use casa_contracts::CasaValue;
use casa_ms::{
    MeasurementSet,
    asdm_import::{ImportOptions, OutputFormat, import_asdm_with_flag_backup},
    observation_io::creation::default_memory_bytes,
};
use casa_observation::ObservationError;

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let options = options(task)?;
    let report = import_asdm_with_flag_backup(&options, |ms_path, flag_shapes| {
        let ms = MeasurementSet::open(ms_path)
            .map_err(|error| ObservationError::Storage(Box::new(error)))?;
        casa_flagging::save_initial_flag_version(&ms, flag_shapes)
            .map_err(|error| ObservationError::Storage(Box::new(error)))
    })
    .map_err(failure)?;
    let result = ImportAsdmTaskResult {
        vis: options.output,
        rows: report.rows,
        peak_payload_bytes: report.peak_payload_bytes,
        losses: report.losses.iter().map(ToString::to_string).collect(),
    };
    let mut success = TaskSuccess::new(CasaValue::None, &result)?.with_text(format!(
        "importasdm wrote {} acquisition rows to {}\n",
        result.rows,
        result.vis.display()
    ));
    for loss in &result.losses {
        success = success.with_output_line(format!("importasdm MSv4: {loss}"));
    }
    Ok(success)
}

fn options(task: &TaskInvocation<'_>) -> Result<ImportOptions, TaskFailure> {
    let input = task.input_path("asdm")?;
    if !input.is_dir() {
        return Err(TaskFailure::validation("asdm must name an archive directory").at("asdm"));
    }
    let format = match task.required_text("outformat")?.as_str() {
        "msv2" => OutputFormat::Msv2,
        "msv4" => OutputFormat::Msv4,
        _ => return Err(TaskFailure::validation("expected msv2 or msv4").at("outformat")),
    };
    let output = output_path(task, &input, &format)?;
    let process_flags = task.flag("process_flags")?;
    let apply_flags = task.flag("applyflags")? && process_flags;
    let process_syspower = task.flag("process_syspower")?;
    let asis = task.text("asis")?.unwrap_or_default();
    let bdfflags = task.flag("bdfflags")?;
    let flag_backup = task.flag("flagbackup")?;
    if matches!(format, OutputFormat::Msv4) {
        for (refused, parameter, reason) in [
            (
                flag_backup,
                "flagbackup",
                "MSv4 ASDM import requires flagbackup=False",
            ),
            (
                !asis.trim().is_empty(),
                "asis",
                "MSv4 ASDM import requires asis=''",
            ),
            (
                process_syspower,
                "process_syspower",
                "MSv4 ASDM import requires process_syspower=False",
            ),
            (
                process_flags && !apply_flags,
                "applyflags",
                "MSv4 has no online flag command table. Apply the commands or set process_flags=False.",
            ),
        ] {
            if refused {
                return Err(TaskFailure::validation(reason).at(parameter));
            }
        }
    }
    if flag_backup {
        check_no_existing_flagversions(&output)?;
    }
    let flag_time_buffer_s = task.number("tbuff")?;
    if !flag_time_buffer_s.is_finite() || flag_time_buffer_s < 0.0 {
        return Err(
            TaskFailure::validation("expected a finite nonnegative time buffer").at("tbuff"),
        );
    }
    Ok(ImportOptions {
        input,
        output,
        format,
        scans: task.text("scans")?.unwrap_or_default(),
        process_flags,
        apply_flags,
        process_pointing: task.flag("process_pointing")?,
        process_caldevice: task.flag("process_caldevice")?,
        process_syspower,
        asis,
        bdfflags,
        flag_backup,
        flag_time_buffer_s,
        memory_bytes: default_memory_bytes().map_err(failure)?,
    })
}

fn check_no_existing_flagversions(output: &Path) -> Result<(), TaskFailure> {
    let mut fv = output.as_os_str().to_os_string();
    fv.push(".flagversions");
    let flagversions = PathBuf::from(fv);
    match flagversions.symlink_metadata() {
        Ok(_) => Err(TaskFailure::validation(format!(
            "Found '{}' but can't overwrite it.",
            flagversions.display()
        ))
        .at("flagbackup")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(TaskFailure::validation(format!(
            "cannot inspect flag backup {}: {error}",
            flagversions.display()
        ))
        .at("flagbackup")),
    }
}

fn output_path(
    task: &TaskInvocation<'_>,
    input: &Path,
    format: &OutputFormat,
) -> Result<PathBuf, TaskFailure> {
    let mut paths = task.paths("vis")?;
    if paths.len() > 1 {
        return Err(TaskFailure::validation("importasdm writes one vis").at("vis"));
    }
    let output = paths.pop().unwrap_or_else(|| {
        let mut path = input.as_os_str().to_os_string();
        path.push(match format {
            OutputFormat::Msv2 => ".ms",
            OutputFormat::Msv4 => ".ps.zarr",
        });
        path.into()
    });
    match output.symlink_metadata() {
        Ok(_) => Err(TaskFailure::validation(format!(
            "output already exists: {}",
            output.display()
        ))
        .at("vis")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(output),
        Err(error) => Err(TaskFailure::validation(format!(
            "cannot inspect output {}: {error}",
            output.display()
        ))
        .at("vis")),
    }
}

fn failure(error: ObservationError) -> TaskFailure {
    let message = error.to_string();
    match error {
        ObservationError::Unsupported { .. }
        | ObservationError::InvalidRequest { .. }
        | ObservationError::OverBudget { .. } => TaskFailure::validation(message),
        _ => TaskFailure::execution(message),
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::fs;

    use tempfile::tempdir;

    use super::*;
    use crate::{ParameterRuntime, TaskCommandLine};

    fn parse_options(line: &[&str], workspace: &Path) -> Result<ImportOptions, TaskFailure> {
        let bundle = casa_contracts::builtin_surface_bundle("importasdm").unwrap();
        let args: Vec<OsString> = line.iter().map(OsString::from).collect();
        let parsed = TaskCommandLine::parse(&bundle, &args).map_err(TaskFailure::validation)?;
        let session = ParameterRuntime::default()
            .open_session(parsed.open_session_request(bundle))
            .map_err(|error| TaskFailure::validation(error.to_string()))?;
        options(&TaskInvocation::new(&session, workspace))
    }

    #[test]
    fn accepts_asis_bdfflags_and_flagbackup_for_msv2() {
        let dir = tempdir().unwrap();
        let asdm = dir.path().join("eb.asdm");
        fs::create_dir(&asdm).unwrap();
        let vis = dir.path().join("eb.ms");

        let resolved = parse_options(
            &[
                "--asdm",
                asdm.to_str().unwrap(),
                "--vis",
                vis.to_str().unwrap(),
                "--asis",
                "Antenna CalAtmosphere CalWVR",
                "--bdfflags",
                "--flagbackup",
            ],
            dir.path(),
        )
        .expect("msv2 importasdm options should be accepted");

        assert_eq!(resolved.asis, "Antenna CalAtmosphere CalWVR");
        assert!(resolved.bdfflags);
        assert!(resolved.flag_backup);
        assert_eq!(resolved.format, OutputFormat::Msv2);
    }

    #[test]
    fn refuses_preexisting_flagversions_when_flagbackup_enabled() {
        let dir = tempdir().unwrap();
        let asdm = dir.path().join("eb.asdm");
        fs::create_dir(&asdm).unwrap();
        let vis = dir.path().join("eb.ms");
        fs::create_dir(dir.path().join("eb.ms.flagversions")).unwrap();

        let err = parse_options(
            &[
                "--asdm",
                asdm.to_str().unwrap(),
                "--vis",
                vis.to_str().unwrap(),
                "--flagbackup",
            ],
            dir.path(),
        )
        .expect_err("existing .flagversions must be refused");
        assert!(err.message.contains("can't overwrite"), "{}", err.message);

        // With --no-flagbackup, pre-existing .flagversions is ignored.
        let resolved = parse_options(
            &[
                "--asdm",
                asdm.to_str().unwrap(),
                "--vis",
                vis.to_str().unwrap(),
                "--no-flagbackup",
            ],
            dir.path(),
        )
        .expect("flagbackup=false should ignore existing .flagversions");
        assert!(!resolved.flag_backup);
    }

    #[test]
    fn refuses_asis_and_flagbackup_for_msv4() {
        let dir = tempdir().unwrap();
        let asdm = dir.path().join("eb.asdm");
        fs::create_dir(&asdm).unwrap();
        let vis = dir.path().join("eb.ps.zarr");

        let err_backup = parse_options(
            &[
                "--asdm",
                asdm.to_str().unwrap(),
                "--vis",
                vis.to_str().unwrap(),
                "--outformat",
                "msv4",
                "--flagbackup",
            ],
            dir.path(),
        )
        .expect_err("msv4 must refuse flagbackup=true");
        assert!(
            err_backup.message.contains("flagbackup=False"),
            "{}",
            err_backup.message
        );

        let err_asis = parse_options(
            &[
                "--asdm",
                asdm.to_str().unwrap(),
                "--vis",
                vis.to_str().unwrap(),
                "--outformat",
                "msv4",
                "--no-flagbackup",
                "--asis",
                "Antenna",
            ],
            dir.path(),
        )
        .expect_err("msv4 must refuse non-empty asis");
        assert!(err_asis.message.contains("asis=''"), "{}", err_asis.message);
    }
}
