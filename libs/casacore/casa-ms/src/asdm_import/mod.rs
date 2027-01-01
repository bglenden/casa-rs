// SPDX-License-Identifier: LGPL-3.0-or-later
//! Eager import of selected fixed-field correlator and radiometer observations from raw ASDM.

use std::path::{Path, PathBuf};

use casa_observation::ObservationError;

use crate::observation_io::creation::Loss;
use crate::write_session::MeasurementSetArrayShapePlan;

mod archive;
mod asis;
mod bdf;
mod flags;
mod metadata;
mod msv2;
#[cfg(feature = "msv4")]
mod msv4;
#[cfg(test)]
mod pipeline_tests;
pub mod summary;

pub use summary::{
    SdmAntennaInfo, SdmFieldInfo, SdmListing, SdmScanEntry, SdmSpectralWindowInfo, asdm_summary,
    list_sdm,
};

type Result<T> = std::result::Result<T, ObservationError>;

/// Persistent product written by [`import_asdm`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OutputFormat {
    /// CASA-compatible MeasurementSet table and subtables.
    #[default]
    Msv2,
    /// XRADIO visibility processing set in Zarr.
    Msv4,
}

/// Input, profile and memory budget for [`import_asdm`].
#[derive(Debug, Clone)]
pub struct ImportOptions {
    /// Raw ASDM directory, including its binary attachments.
    pub input: PathBuf,
    /// New output path. An existing table or store is refused.
    pub output: PathBuf,
    /// Which format to write independently of the input dialect.
    pub format: OutputFormat,
    /// Positive scan numbers or closed ranges separated by commas.
    /// Empty selects all scans the admitted profile can represent.
    pub scans: String,
    /// Read online Flag.xml commands.
    pub process_flags: bool,
    /// Apply admitted online commands to the imported visibility flags.
    pub apply_flags: bool,
    /// Read pointing metadata in the selected observation time range.
    pub process_pointing: bool,
    /// Read calibration-device metadata in the selected time range.
    pub process_caldevice: bool,
    /// Read system-power metadata in the selected time range.
    pub process_syspower: bool,
    /// Space-separated ASDM table names (supporting `*` wildcards) to copy
    /// verbatim as `ASDM_<UPPER>` subtables (MSv2 only).
    pub asis: String,
    /// Transfer binary BDF `flags.bin` attachments into MAIN `FLAG` and `FLAG_ROW`.
    pub bdfflags: bool,
    /// Request a snapshot of flags before applying online commands (MSv2 only).
    pub flag_backup: bool,
    /// Padding in seconds on either end of an online flag interval.
    pub flag_time_buffer_s: f64,
    /// Cap on selected archive indexes, visibility buffers and writer working memory.
    pub memory_bytes: usize,
}

/// The successfully published product and its scientific projection.
#[derive(Debug)]
pub struct ImportReport {
    /// Number of observed baseline acquisitions written.
    pub rows: usize,
    /// Scientific metadata omitted or folded by the chosen output format.
    pub losses: Vec<Loss>,
    /// Largest decoder payload allocation admitted for one integration and its cell.
    pub peak_payload_bytes: usize,
    /// Tiled `FLAG` shape plans used when writing MSv2 MAIN (for initial flag backup).
    #[doc(hidden)]
    pub flag_shapes: Vec<MeasurementSetArrayShapePlan>,
}

/// Import a raw ALMA or VLA correlator/radiometer archive through the staged writers.
///
/// The admitted profile uses fixed J2000 fields, the uncorrected visibility
/// products, and at most one bin per integration. The same raw archive reader
/// and scientific acquisition records feed both output formats. The resulting
/// visibilities have no runtime dependency on the input archive.
///
/// # Errors
///
/// Unsupported profile or option combinations, inconsistent archive
/// metadata, malformed binary attachments, an exceeded memory budget, or
/// a destination already present. A failed import leaves the destination
/// unchanged.
pub fn import_asdm(options: &ImportOptions) -> Result<ImportReport> {
    import_asdm_with_flag_backup(options, |_, _| Ok(()))
}

/// Import an ASDM archive, invoking `save_flag_backup` on the published MSv2
/// after `bdfflags` are written and before `options.apply_flags` online flags
/// are applied.
///
/// # Errors
///
/// As [`import_asdm`], plus any error reported by `save_flag_backup` (which
/// cleans up the published MS before returning).
#[doc(hidden)]
pub fn import_asdm_with_flag_backup<F>(
    options: &ImportOptions,
    save_flag_backup: F,
) -> Result<ImportReport>
where
    F: FnOnce(&Path, Vec<MeasurementSetArrayShapePlan>) -> Result<()>,
{
    validate(options)?;
    let scan_ranges = scan_selection(&options.scans)?;
    let mut metadata =
        metadata::read_metadata(&options.input, &scan_ranges, options).map_err(metadata_error)?;
    let plan = archive::Plan::new(&metadata, options.memory_bytes, options.bdfflags)?;
    let flags = flags::OnlineFlags::new(&metadata, options.flag_time_buffer_s)?;
    let report = |losses, flag_shapes| ImportReport {
        rows: plan.rows(),
        losses,
        peak_payload_bytes: plan.peak_payload_bytes(),
        flag_shapes,
    };
    match options.format {
        OutputFormat::Msv2 => {
            let defer_online = options.flag_backup && options.apply_flags && !flags.is_empty();
            let flag_shapes = msv2::write(
                options,
                &mut metadata,
                &plan,
                &flags,
                options.apply_flags && !defer_online,
            )?;
            if options.flag_backup {
                let post = (|| {
                    save_flag_backup(&options.output, flag_shapes.clone())?;
                    if defer_online {
                        msv2::apply_online_flags_in_place(
                            &options.output,
                            &metadata,
                            &plan,
                            &flags,
                        )?;
                    }
                    Ok(())
                })();
                if let Err(err) = post {
                    let _ = std::fs::remove_dir_all(&options.output);
                    let _ = std::fs::remove_dir_all(crate::flagversions_dir(&options.output));
                    return Err(err);
                }
            }
            Ok(report(Vec::new(), flag_shapes))
        }
        #[cfg(feature = "msv4")]
        OutputFormat::Msv4 => {
            msv4::write(options, metadata, &plan, &flags).map(|losses| report(losses, Vec::new()))
        }
        #[cfg(not(feature = "msv4"))]
        OutputFormat::Msv4 => Err(unsupported("writing MSv4 requires the msv4 feature")),
    }
}

fn validate(options: &ImportOptions) -> Result<()> {
    if !options.flag_time_buffer_s.is_finite() || options.flag_time_buffer_s < 0.0 {
        return Err(invalid("tbuff must be finite and nonnegative"));
    }
    if options.apply_flags && !options.process_flags {
        return Err(invalid("applyflags requires process_flags"));
    }
    if options.format == OutputFormat::Msv4 {
        if !cfg!(feature = "msv4") {
            return Err(unsupported("writing MSv4 requires the msv4 feature"));
        }
        if options.flag_backup {
            return Err(unsupported(
                "writing ASDM initial flag backup as MSv4; use flagbackup=False",
            ));
        }
        if !options.asis.trim().is_empty() {
            return Err(unsupported(
                "writing verbatim ASDM asis subtables as MSv4; use asis=''",
            ));
        }
        if options.process_flags && !options.apply_flags {
            return Err(unsupported("writing unapplied ASDM flag commands as MSv4"));
        }
        if options.process_syspower {
            return Err(unsupported(
                "writing ASDM system power as MSv4; use process_syspower=False",
            ));
        }
    }
    if !options.input.is_dir() {
        return Err(invalid("asdm must name a raw ASDM directory"));
    }
    match options.output.symlink_metadata() {
        Ok(_) => {
            return Err(invalid(format!(
                "output {} already exists",
                options.output.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(storage(error)),
    }
    if options.flag_backup && options.format == OutputFormat::Msv2 {
        let flagversions = crate::flagversions_dir(&options.output);
        match flagversions.symlink_metadata() {
            Ok(_) => {
                return Err(invalid(format!(
                    "flag backup {} already exists",
                    flagversions.display()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(storage(error)),
        }
    }
    Ok(())
}

fn scan_selection(selection: &str) -> Result<Vec<(u32, u32)>> {
    if selection.trim().is_empty() {
        return Ok(Vec::new());
    }
    for term in selection.split(',') {
        let (low, high) = term
            .trim()
            .split_once('~')
            .unwrap_or((term.trim(), term.trim()));
        let (low, high) = (low.trim().parse::<u32>(), high.trim().parse::<u32>());
        if !matches!((low, high), (Ok(first), Ok(last)) if first > 0 && first <= last && last <= i32::MAX as u32)
        {
            return Err(invalid(format!("invalid ASDM scan term {term:?}")));
        }
    }
    crate::selection::syntax::parse_numeric_id_ranges(selection, "ASDM scan")
        .map(|ranges| {
            ranges
                .into_iter()
                .map(|(lo, hi)| (lo as u32, hi as u32))
                .collect()
        })
        .map_err(storage)
}

fn metadata_error(error: metadata::MetadataError) -> ObservationError {
    match error {
        metadata::MetadataError::Budget { required, budget } => {
            archive::over_budget("ASDM archive metadata", required, budget)
        }
        metadata::MetadataError::Unsupported(reason) => {
            invalid(format!("unsupported ASDM metadata profile: {reason}"))
        }
        other => ObservationError::InvalidStore {
            reason: other.to_string(),
        },
    }
}

fn invalid(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidRequest {
        reason: reason.into(),
    }
}

fn unsupported(what: &'static str) -> ObservationError {
    ObservationError::Unsupported { what }
}

fn storage(error: impl std::error::Error + Send + Sync + 'static) -> ObservationError {
    ObservationError::Storage(Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_ranges_stay_compact_and_exclude_invalid_scan_numbers() {
        assert_eq!(
            scan_selection("1~2000000000,3").unwrap(),
            vec![(1, 2_000_000_000)]
        );
        assert!(scan_selection("0").is_err());
        assert!(scan_selection("4~2").is_err());
        assert!(scan_selection("0:1").is_err());
    }

    #[test]
    fn validate_refuses_preexisting_flagversions_when_flag_backup_enabled() {
        let scratch = tempfile::tempdir().unwrap();
        let input = scratch.path().join("archive.asdm");
        std::fs::create_dir(&input).unwrap();
        let output = scratch.path().join("out.ms");
        let flagversions = crate::flagversions_dir(&output);
        std::fs::create_dir(&flagversions).unwrap();
        let marker = flagversions.join("keep");
        std::fs::write(&marker, b"user-backup").unwrap();

        let mut opt = pipeline_tests::options(&input, &output, OutputFormat::Msv2);
        opt.flag_backup = true;
        let err = import_asdm(&opt).unwrap_err();
        assert!(
            matches!(err, ObservationError::InvalidRequest { ref reason } if reason.contains("flag backup")),
            "unexpected error: {err}"
        );
        assert_eq!(std::fs::read(&marker).unwrap(), b"user-backup");

        opt.flag_backup = false;
        assert!(validate(&opt).is_ok());
    }
}
