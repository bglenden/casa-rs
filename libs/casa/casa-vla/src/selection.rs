// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's per-record project, epoch and receiver-band tests.

use casa_core::quanta::{Quantity, Unit};

use crate::disk::LogicalRecord;
use crate::record::CdaId;
use crate::{BandName, ImportVlaOptions, VlaError};

#[derive(Debug)]
pub(crate) struct ArchiveSelection {
    project: Option<String>,
    start_mjd: f64,
    stop_mjd: f64,
    band: Option<(f64, f64)>,
}

impl ArchiveSelection {
    pub(crate) fn new(options: &ImportVlaOptions) -> Result<Self, VlaError> {
        options.require_archivefiles()?;
        if !options.frequencytol_hz.is_finite() || options.frequencytol_hz < 0.0 {
            return Err(VlaError::InvalidArgument {
                argument: "frequencytol",
                message: format!(
                    "frequency tolerance must be finite and non-negative, got {}",
                    options.frequencytol_hz
                ),
            });
        }
        let project = options
            .project
            .as_deref()
            .map(str::trim)
            .filter(|name| !matches!(*name, "" | "all"));
        if project.is_some_and(|name| name.len() > 6) {
            return Err(VlaError::InvalidArgument {
                argument: "project",
                message: "The project name must have no more than 6 characters".into(),
            });
        }
        // A malformed date disables that endpoint in CASA. Its empty
        // arguments instead install the filler defaults.
        let start_mjd =
            archive_date(options.starttime.as_deref(), "1970/1/31/00:00:00").unwrap_or(0.0);
        let stop_mjd = archive_date(options.stoptime.as_deref(), "2199/1/31/23:59:59")
            .unwrap_or(f64::MAX / 2.0);
        if start_mjd > stop_mjd {
            return Err(VlaError::InvalidArgument {
                argument: "stoptime",
                message: "The start time must precede the stop time".into(),
            });
        }
        Ok(Self {
            project: project.map(str::to_ascii_uppercase),
            start_mjd,
            stop_mjd,
            band: options
                .bandname
                .map(|band| band_range(band, options.evlabands)),
        })
    }

    pub(crate) fn matches_project(&self, project: &str) -> bool {
        self.project
            .as_ref()
            .is_none_or(|name| project.trim().eq_ignore_ascii_case(name))
    }

    pub(crate) fn matches_time_and_band(&self, record: &LogicalRecord) -> Result<bool, VlaError> {
        let error = |field, source| VlaError::import(format!("decode {field}: {source}"));
        let rca = record.rca();
        let sda = record.sda().map_err(|source| error("SDA", source))?;
        let day = rca.obs_day().map_err(|source| error("obs day", source))?;
        let seconds = sda
            .observation_time_seconds()
            .map_err(|source| error("observation time", source))?;
        let time = f64::from(day) + seconds / 86_400.0;
        // Match VLATimeFilter::passThru: require strict in-range ordering so
        // NaN timestamps are rejected rather than accepted.
        if !(time > self.start_mjd && time < self.stop_mjd) {
            return Ok(false);
        }
        let Some((low, high)) = self.band else {
            return Ok(true);
        };
        for index in [CdaId::Cda0, CdaId::Cda1, CdaId::Cda2, CdaId::Cda3] {
            if rca
                .cda_offset_bytes(index.index())
                .map_err(|source| error("CDA offset", source))?
                == 0
                || !record
                    .cda(index)
                    .map_err(|source| error("CDA", source))?
                    .is_valid()
            {
                continue;
            }
            let edge = sda
                .edge_frequency_hz(index)
                .map_err(|source| error("band edge", source))?;
            let width = sda
                .channel_width_hz(index)
                .map_err(|source| error("channel width", source))?;
            let channels = sda
                .n_channels(index)
                .map_err(|source| error("channel count", source))?;
            if high > edge && low < edge + f64::from(channels) * width {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn archive_date(value: Option<&str>, default: &str) -> Option<f64> {
    let value = value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(default);
    let quantity = Quantity::read(value).ok()?;
    let mjd = if quantity.unit().name().is_empty() {
        Some(quantity.value())
    } else {
        quantity
            .get_value_in(&Unit::new("d").ok()?)
            .ok()
            .or_else(|| {
                let radians = quantity.get_value_in(&Unit::new("rad").ok()?).ok()?;
                Some(radians / std::f64::consts::TAU)
            })
    };
    mjd.filter(|value| value.is_finite())
}

fn band_range(band: BandName, evla: bool) -> (f64, f64) {
    use BandName::*;
    // Centre and full width in MHz, as selected by CASA's vlafiller.
    let (centre, width) = match (band, evla) {
        (Four, _) => (75.0, 48.0),
        (P, _) => (321.5, 47.0),
        (L, false) => (1450.0, 600.0),
        (L, true) => (1500.0, 1000.0),
        (S, _) => (3000.0, 2000.0),
        (C, false) => (4650.0, 900.0),
        (C, true) => (6000.0, 4000.0),
        (X, false) => (8200.0, 2800.0),
        (X, true) => (10_000.0, 4000.0),
        (U, false) => (14_900.0, 2800.0),
        (U, true) => (15_000.0, 6000.0),
        (K, false) => (23_300.0, 5000.0),
        (K, true) => (22_260.0, 8000.0),
        (Ka, _) => (33_250.0, 13_500.0),
        (Q, false) => (44_500.0, 13_000.0),
        (Q, true) => (45_000.0, 10_000.0),
    };
    ((centre - width * 0.5) * 1e6, (centre + width * 0.5) * 1e6)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::path::PathBuf;

    use super::{ArchiveSelection, band_range};
    use crate::{
        BandName, ImportVlaOptions, LogicalRecord, PHYSICAL_RECORD_SIZE, VlaDiskReader, VlaError,
    };

    fn base_options() -> ImportVlaOptions {
        ImportVlaOptions {
            archivefiles: vec![PathBuf::from("obs.xp1")],
            ..ImportVlaOptions::default()
        }
    }

    fn encode_modcomp_f64(value: f64) -> [u8; 8] {
        if value == 0.0 {
            return [0_u8; 8];
        }
        let negative = value.is_sign_negative();
        let bits = value.abs().to_bits();
        let ieee_exp = ((bits >> 52) & 0x7ff) as i32;
        let frac = (1_u64 << 52) | (bits & 0x000f_ffff_ffff_ffff);
        let modcomp_exp = (ieee_exp - 766) as u64;
        let modcomp_mantissa = frac << 1;
        let positive = (modcomp_exp << 54) | modcomp_mantissa;
        let encoded = if negative {
            positive.wrapping_neg()
        } else {
            positive
        };
        encoded.to_be_bytes()
    }

    fn synthetic_record(obs_day: u32, obs_radians: f64, edge_ghz: f64) -> LogicalRecord {
        let sda_offset_words = 40_u32;
        let cda0_offset_words = 220_u32;
        let logical_len = 512_usize;
        let mut bytes = vec![0_u8; logical_len];
        bytes[0..4].copy_from_slice(&((logical_len / 2) as i32).to_be_bytes());
        bytes[2 * 3..2 * 3 + 2].copy_from_slice(&27_u16.to_be_bytes());
        bytes[2 * 4..2 * 4 + 4].copy_from_slice(&obs_day.to_be_bytes());
        bytes[2 * 12..2 * 12 + 4].copy_from_slice(&sda_offset_words.to_be_bytes());
        bytes[2 * 17..2 * 17 + 2].copy_from_slice(&1_u16.to_be_bytes());
        bytes[2 * 18..2 * 18 + 4].copy_from_slice(&cda0_offset_words.to_be_bytes());
        bytes[2 * 21..2 * 21 + 2].copy_from_slice(&14_u16.to_be_bytes());

        let sda = (sda_offset_words * 2) as usize;
        bytes[sda + 2 * 40..sda + 2 * 40 + 8].copy_from_slice(&encode_modcomp_f64(edge_ghz));
        bytes[sda + 2 * 56..sda + 2 * 56 + 8]
            .copy_from_slice(&encode_modcomp_f64(edge_ghz + 0.025));
        bytes[sda + 2 * 72..sda + 2 * 72 + 8].copy_from_slice(&encode_modcomp_f64(obs_radians));
        bytes[sda + 2 * 157..sda + 2 * 157 + 4].copy_from_slice(b"    ");

        let mut block = [0_u8; PHYSICAL_RECORD_SIZE];
        block[0..2].copy_from_slice(&1_u16.to_be_bytes());
        block[2..4].copy_from_slice(&1_u16.to_be_bytes());
        block[4..4 + bytes.len()].copy_from_slice(&bytes);
        VlaDiskReader::new("sel.xp1", Cursor::new(block.to_vec()))
            .next_record()
            .unwrap()
            .unwrap()
    }

    #[test]
    fn validates_project_frequencytol_and_whitespace_or_nonfinite_dates() {
        let mut options = base_options();
        options.project = Some("  ag189 ".into());
        let selection = ArchiveSelection::new(&options).unwrap();
        assert!(selection.matches_project("AG189  "));
        assert!(!selection.matches_project("AT166"));

        options.project = Some("all".into());
        assert!(
            ArchiveSelection::new(&options)
                .unwrap()
                .matches_project("ANY")
        );

        options.project = Some("TOOLONG".into());
        assert!(matches!(
            ArchiveSelection::new(&options).unwrap_err(),
            VlaError::InvalidArgument {
                argument: "project",
                ..
            }
        ));

        for bad_tol in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut opts = base_options();
            opts.frequencytol_hz = bad_tol;
            assert!(matches!(
                ArchiveSelection::new(&opts).unwrap_err(),
                VlaError::InvalidArgument {
                    argument: "frequencytol",
                    ..
                }
            ));
        }

        let mut zero_tol = base_options();
        zero_tol.frequencytol_hz = 0.0;
        assert!(ArchiveSelection::new(&zero_tol).is_ok());

        let mut blank_dates = base_options();
        blank_dates.starttime = Some("   ".into());
        blank_dates.stoptime = Some("   ".into());
        let sel = ArchiveSelection::new(&blank_dates).unwrap();
        assert!(sel.start_mjd > 40_000.0 && sel.stop_mjd > sel.start_mjd);

        let mut inf_dates = base_options();
        inf_dates.starttime = Some("1e309 d".into());
        inf_dates.stoptime = Some("1e309 d".into());
        let sel = ArchiveSelection::new(&inf_dates).unwrap();
        assert!(sel.start_mjd.is_finite() && sel.stop_mjd.is_finite());
        assert_eq!(sel.start_mjd, 0.0);
        assert_eq!(sel.stop_mjd, f64::MAX / 2.0);
    }

    #[test]
    fn enforces_exclusive_time_bounds_and_band_overlap() {
        let mut options = base_options();
        options.starttime = Some("50000.25".into());
        options.stoptime = Some("50000.75".into());
        options.bandname = Some(BandName::L);
        let selection = ArchiveSelection::new(&options).unwrap();

        let exact_start = synthetic_record(50_000, std::f64::consts::FRAC_PI_2, 1.4);
        assert!(!selection.matches_time_and_band(&exact_start).unwrap());

        let inside_l = synthetic_record(50_000, std::f64::consts::PI, 1.4);
        assert!(selection.matches_time_and_band(&inside_l).unwrap());

        let outside_l = synthetic_record(50_000, std::f64::consts::PI, 4.8);
        assert!(!selection.matches_time_and_band(&outside_l).unwrap());

        // Classic L-band is [1.15, 1.75] GHz; EVLA L-band widens to [1.0, 2.0] GHz.
        assert_eq!(band_range(BandName::L, false), (1.15e9, 1.75e9));
        assert_eq!(band_range(BandName::L, true), (1.0e9, 2.0e9));
        let edge_evla = synthetic_record(50_000, std::f64::consts::PI, 1.85);
        assert!(!selection.matches_time_and_band(&edge_evla).unwrap());

        options.evlabands = true;
        let evla_selection = ArchiveSelection::new(&options).unwrap();
        assert!(evla_selection.matches_time_and_band(&edge_evla).unwrap());
    }

    #[test]
    fn rejects_nan_record_timestamps() {
        let mut selection = ArchiveSelection::new(&base_options()).unwrap();
        selection.start_mjd = f64::NAN;
        let record = synthetic_record(50_000, std::f64::consts::PI, 1.4);
        assert!(!selection.matches_time_and_band(&record).unwrap());
    }
}
