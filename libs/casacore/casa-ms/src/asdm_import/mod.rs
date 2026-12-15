// SPDX-License-Identifier: LGPL-3.0-or-later
//! Eager import of selected fixed-field correlator observations from raw ASDM.

use std::path::PathBuf;

use casa_observation::ObservationError;

use crate::observation_io::creation::Loss;

mod archive;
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
    /// Request a snapshot of flags before applying online commands.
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
}

/// Import a raw ALMA or VLA correlator archive through the staged writers.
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
    validate(options)?;
    let scan_ranges = scan_selection(&options.scans)?;
    let metadata =
        metadata::read_metadata(&options.input, &scan_ranges, options).map_err(metadata_error)?;
    let plan = archive::Plan::new(&metadata, options.memory_bytes)?;
    let flags = flags::OnlineFlags::new(&metadata, options.flag_time_buffer_s)?;
    let report = |losses| ImportReport {
        rows: plan.rows(),
        losses,
        peak_payload_bytes: plan.peak_payload_bytes(),
    };
    match options.format {
        OutputFormat::Msv2 => {
            msv2::write(options, metadata, &plan, &flags)?;
            Ok(report(Vec::new()))
        }
        #[cfg(feature = "msv4")]
        OutputFormat::Msv4 => msv4::write(options, metadata, &plan, &flags).map(report),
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
    if options.flag_backup {
        return Err(unsupported(
            "ASDM initial flag backup; use flagbackup=False",
        ));
    }
    if options.format == OutputFormat::Msv4 {
        if !cfg!(feature = "msv4") {
            return Err(unsupported("writing MSv4 requires the msv4 feature"));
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
        Ok(_) => Err(invalid(format!(
            "output {} already exists",
            options.output.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(storage(error)),
    }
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
}
