// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs;
use std::path::Path;

#[cfg(feature = "msv4")]
use std::{fs::OpenOptions, path::PathBuf};

use super::*;

pub(super) fn options(archive: &Path, output: &Path, format: OutputFormat) -> ImportOptions {
    ImportOptions {
        input: archive.to_path_buf(),
        output: output.to_path_buf(),
        format,
        scans: "1".into(),
        process_flags: true,
        apply_flags: true,
        process_pointing: true,
        process_caldevice: true,
        process_syspower: false,
        asis: String::new(),
        bdfflags: false,
        flag_backup: false,
        flag_time_buffer_s: 0.,
        memory_bytes: 1 << 30,
    }
}

#[test]
fn refuses_existing_destination_without_opening_or_changing_it() {
    let scratch = tempfile::tempdir().unwrap();
    let input = scratch.path().join("archive.asdm");
    fs::create_dir(&input).unwrap();
    let output = scratch.path().join("existing.ms");
    fs::create_dir(&output).unwrap();
    let marker = output.join("existing");
    fs::write(&marker, b"previous data").unwrap();

    let error = import_asdm(&options(&input, &output, OutputFormat::Msv2)).unwrap_err();
    assert!(
        matches!(error, ObservationError::InvalidRequest { reason } if reason.contains("already exists"))
    );
    assert_eq!(fs::read(marker).unwrap(), b"previous data");
    assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 2);
}

#[test]
fn refuses_msv4_asis_and_flagbackup_before_reading_archive() {
    let scratch = tempfile::tempdir().unwrap();
    let input = scratch.path().join("archive.asdm");
    fs::create_dir(&input).unwrap();
    let output = scratch.path().join("out.ps.zarr");

    let mut opt = options(&input, &output, OutputFormat::Msv4);
    opt.asis = "Antenna".into();
    let err = import_asdm(&opt).unwrap_err();
    assert!(
        matches!(err, ObservationError::Unsupported { what, .. } if what.contains("asis")),
        "unexpected error: {err}"
    );

    let mut opt = options(&input, &output, OutputFormat::Msv4);
    opt.flag_backup = true;
    let err = import_asdm(&opt).unwrap_err();
    assert!(
        matches!(err, ObservationError::Unsupported { what, .. } if what.contains("flagbackup")),
        "unexpected error: {err}"
    );
}

#[test]
fn refuses_missing_or_incomplete_declared_supplements_before_publication() {
    let scratch = tempfile::tempdir().unwrap();
    let input = scratch.path().join("archive.asdm");
    fs::create_dir(&input).unwrap();
    let output = scratch.path().join("observation");
    let formats = [
        OutputFormat::Msv2,
        #[cfg(feature = "msv4")]
        OutputFormat::Msv4,
    ];

    for table in ["Flag", "CalDevice"] {
        fs::write(
            input.join("ASDM.xml"),
            format!(
                "<ASDM schemaVersion=\"3\"><Table><Name>{table}</Name><NumberRows>2</NumberRows></Table></ASDM>"
            ),
        )
        .unwrap();
        let xml = input.join(format!("{table}.xml"));
        for rows in 0..=1 {
            if rows == 1 {
                fs::write(
                    &xml,
                    format!("<{table}Table><row><test>1</test></row></{table}Table>"),
                )
                .unwrap();
            }
            for &format in &formats {
                let error = import_asdm(&options(&input, &output, format)).unwrap_err();
                assert!(
                    matches!(error, ObservationError::InvalidStore { reason } if reason.contains(
                        &format!("{table}.xml contains {rows} rows, ASDM.xml declares 2")
                    ))
                );
                assert_eq!(fs::read_dir(scratch.path()).unwrap().count(), 1);
            }
        }
        fs::remove_file(xml).unwrap();
    }
}

#[cfg(feature = "msv4")]
#[test]
#[ignore = "requires the public EVLA ASDM fixture and pinned measures data"]
fn changed_binary_attachment_rolls_back_both_staged_writers() {
    let archive = PathBuf::from(std::env::var_os("CASARS_IMPORTASDM_FIXTURES").unwrap())
        .join("X_osro_013.55979.93803716435");
    let scratch = tempfile::tempdir().unwrap();
    for (format, label) in [
        (OutputFormat::Msv2, "evla.ms"),
        (OutputFormat::Msv4, "evla.ps.zarr"),
    ] {
        let output = scratch.path().join(label);
        let options = options(&archive, &output, format);
        let mut metadata = metadata::read_metadata(&archive, &[(1, 1)], &options).unwrap();
        let selected = scratch.path().join("selected-binary");
        fs::copy(&metadata.main[0].bdf, &selected).unwrap();
        metadata.main[0].bdf = selected.clone();
        let memory = metadata.retained_bytes();
        assert!(matches!(
            archive::Plan::new(&metadata, memory + 512, false),
            Err(ObservationError::OverBudget { .. }),
        ));
        let plan = archive::Plan::new(&metadata, options.memory_bytes, false).unwrap();
        let flags = flags::OnlineFlags::new(&metadata, 0.).unwrap();

        // Replay sees a changed file after the writer has prepared its
        // private output. The failed import must leave only the input copy.
        let file = OpenOptions::new().write(true).open(&selected).unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        drop(file);
        let result = match format {
            OutputFormat::Msv2 => {
                msv2::write(&options, &mut metadata, &plan, &flags, options.apply_flags).map(|_| ())
            }
            OutputFormat::Msv4 => msv4::write(&options, metadata, &plan, &flags).map(|_| ()),
        };
        let error = result.unwrap_err();
        assert!(
            error.to_string().contains("changed after preflight"),
            "{error}"
        );
        let remaining = fs::read_dir(scratch.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(remaining, ["selected-binary"]);
    }
}
