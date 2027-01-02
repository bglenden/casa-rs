// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task-style options for CASA `importvla` compatibility.

use std::path::{Path, PathBuf};
use std::str::FromStr;

use casa_core::quanta::Quantity;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::VlaError;

/// VLA observing band selection from CASA `importvla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum BandName {
    /// 4 meter band.
    Four,
    /// P band.
    P,
    /// L band.
    L,
    /// S band.
    S,
    /// C band.
    C,
    /// X band.
    X,
    /// U band.
    U,
    /// K band.
    K,
    /// Ka band.
    Ka,
    /// Q band.
    Q,
}

impl BandName {
    /// CASA task token used by `importvla`.
    pub fn as_task_token(self) -> &'static str {
        match self {
            Self::Four => "4",
            Self::P => "P",
            Self::L => "L",
            Self::S => "S",
            Self::C => "C",
            Self::X => "X",
            Self::U => "U",
            Self::K => "K",
            Self::Ka => "Ka",
            Self::Q => "Q",
        }
    }
}

impl FromStr for BandName {
    type Err = VlaError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim();
        match normalized.to_ascii_lowercase().as_str() {
            "4" => Ok(Self::Four),
            "p" => Ok(Self::P),
            "l" => Ok(Self::L),
            "s" => Ok(Self::S),
            "c" => Ok(Self::C),
            "x" => Ok(Self::X),
            "u" => Ok(Self::U),
            "k" => Ok(Self::K),
            "ka" => Ok(Self::Ka),
            "q" => Ok(Self::Q),
            _ => Err(VlaError::InvalidArgument {
                argument: "bandname",
                message: format!("unsupported VLA band `{value}`"),
            }),
        }
    }
}

/// Antenna naming mode used by CASA `importvla`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default, JsonSchema)]
pub enum AntennaNameScheme {
    /// CASA `new`: names like `VA04`.
    #[default]
    New,
    /// CASA `old`: names like `04`.
    Old,
}

impl FromStr for AntennaNameScheme {
    type Err = VlaError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "new" => Ok(Self::New),
            "old" => Ok(Self::Old),
            _ => Err(VlaError::InvalidArgument {
                argument: "antnamescheme",
                message: format!("expected `new` or `old`, got `{value}`"),
            }),
        }
    }
}

/// MeasurementSet format produced by a VLA archive import.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ImportVlaFormat {
    /// Preserve the CASA MSv2 layout and flag metadata.
    #[default]
    Msv2,
    /// Write an XRADIO processing set and report unrepresentable features.
    Msv4,
}

impl FromStr for ImportVlaFormat {
    type Err = VlaError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "msv2" => Ok(Self::Msv2),
            "msv4" => Ok(Self::Msv4),
            _ => Err(VlaError::InvalidArgument {
                argument: "outformat",
                message: format!("expected `msv2` or `msv4`, got `{value}`"),
            }),
        }
    }
}

/// CASA task-style options for importing disk-based VLA archives.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ImportVlaOptions {
    /// Input VLA archive files on disk.
    pub archivefiles: Vec<PathBuf>,
    /// Planned output MeasurementSet path.
    pub vis: Option<PathBuf>,
    /// Output format, independent of the path suffix.
    #[serde(default)]
    pub outformat: ImportVlaFormat,
    /// Optional band selection. `None` means all bands.
    pub bandname: Option<BandName>,
    /// Spectral-window matching tolerance in Hz.
    pub frequencytol_hz: f64,
    /// Optional project filter.
    pub project: Option<String>,
    /// Optional exclusive start time string.
    pub starttime: Option<String>,
    /// Optional exclusive stop time string.
    pub stoptime: Option<String>,
    /// Apply nominal sensitivity scaling.
    pub applytsys: bool,
    /// Keep auto-correlations.
    pub autocorr: bool,
    /// Antenna naming scheme.
    pub antnamescheme: AntennaNameScheme,
    /// Keep blank source names.
    pub keepblanks: bool,
    /// Use EVLA band centers/bandwidths when band-based frequency selection is used.
    pub evlabands: bool,
}

impl Default for ImportVlaOptions {
    fn default() -> Self {
        Self {
            archivefiles: Vec::new(),
            vis: None,
            outformat: ImportVlaFormat::default(),
            bandname: None,
            frequencytol_hz: 150_000.0,
            project: None,
            starttime: None,
            stoptime: None,
            applytsys: true,
            autocorr: false,
            antnamescheme: AntennaNameScheme::New,
            keepblanks: false,
            evlabands: false,
        }
    }
}

impl ImportVlaOptions {
    /// Parse the CASA-style frequency tolerance quantity into Hz.
    pub fn parse_frequencytol(quantity: &str) -> Result<f64, VlaError> {
        let parsed = Quantity::from_str(quantity).map_err(|error| VlaError::InvalidArgument {
            argument: "frequencytol",
            message: error.to_string(),
        })?;
        let hz = casa_core::quanta::Unit::new("Hz").map_err(|error| VlaError::InvalidArgument {
            argument: "frequencytol",
            message: error.to_string(),
        })?;
        let value = parsed
            .get_value_in(&hz)
            .map_err(|error| VlaError::InvalidArgument {
                argument: "frequencytol",
                message: error.to_string(),
            })?;
        if !value.is_finite() || value < 0.0 {
            return Err(VlaError::InvalidArgument {
                argument: "frequencytol",
                message: format!(
                    "frequency tolerance must be finite and non-negative, got `{quantity}`"
                ),
            });
        }
        Ok(if value == 0.0 { 0.0 } else { value })
    }

    /// Return the configured archive files, rejecting empty input.
    pub fn require_archivefiles(&self) -> Result<&[PathBuf], VlaError> {
        if self.archivefiles.is_empty() {
            return Err(VlaError::NoArchiveFiles);
        }
        Ok(&self.archivefiles)
    }

    /// Return the configured MeasurementSet path, deriving a default when unset.
    pub fn effective_vis_for_import(&self) -> Result<PathBuf, VlaError> {
        match &self.vis {
            Some(path) => Ok(path.clone()),
            None => {
                let cwd = std::env::current_dir().map_err(|error| VlaError::InvalidArgument {
                    argument: "vis",
                    message: format!("resolve current working directory for default vis: {error}"),
                })?;
                self.default_vis_path_in(&cwd)
            }
        }
    }

    /// Derive the output MeasurementSet name from the first archive in
    /// the supplied workspace.
    ///
    /// # Errors
    /// Returns an error when the first archive has no usable filename.
    pub fn default_vis_path_in(&self, workspace: &Path) -> Result<PathBuf, VlaError> {
        let first_archive = self
            .require_archivefiles()?
            .first()
            .ok_or(VlaError::NoArchiveFiles)?;
        let stem = first_archive
            .file_stem()
            .filter(|value| !value.is_empty())
            .or_else(|| first_archive.file_name())
            .ok_or_else(|| VlaError::InvalidArgument {
                argument: "vis",
                message: format!(
                    "could not derive a default MeasurementSet name from {}",
                    first_archive.display()
                ),
            })?;
        let mut file_name = stem.to_os_string();
        file_name.push(match self.outformat {
            ImportVlaFormat::Msv2 => ".ms",
            ImportVlaFormat::Msv4 => ".ps.zarr",
        });
        Ok(workspace.join(file_name))
    }
}

#[cfg(test)]
mod tests {
    use super::{AntennaNameScheme, BandName, ImportVlaOptions};
    use crate::VlaError;
    use std::path::{Path, PathBuf};
    use std::str::FromStr;

    #[test]
    fn band_name_tokens_and_parsing_cover_all_supported_bands() {
        let cases = [
            ("4", BandName::Four, "4"),
            ("P", BandName::P, "P"),
            ("l", BandName::L, "L"),
            (" S ", BandName::S, "S"),
            ("c", BandName::C, "C"),
            ("X", BandName::X, "X"),
            ("u", BandName::U, "U"),
            ("K", BandName::K, "K"),
            ("ka", BandName::Ka, "Ka"),
            ("Q", BandName::Q, "Q"),
        ];

        for (input, expected, token) in cases {
            assert_eq!(BandName::from_str(input).unwrap(), expected);
            assert_eq!(expected.as_task_token(), token);
        }
    }

    #[test]
    fn band_name_rejects_unknown_values() {
        let error = BandName::from_str("not-a-band").unwrap_err();
        assert!(matches!(
            error,
            VlaError::InvalidArgument {
                argument: "bandname",
                ..
            }
        ));
        assert!(error.to_string().contains("unsupported VLA band"));
    }

    #[test]
    fn antenna_name_scheme_parses_and_rejects_unknown_values() {
        assert_eq!(
            AntennaNameScheme::from_str("new").unwrap(),
            AntennaNameScheme::New
        );
        assert_eq!(
            AntennaNameScheme::from_str(" OLD ").unwrap(),
            AntennaNameScheme::Old
        );

        let error = AntennaNameScheme::from_str("legacy").unwrap_err();
        assert!(matches!(
            error,
            VlaError::InvalidArgument {
                argument: "antnamescheme",
                ..
            }
        ));
        assert!(error.to_string().contains("expected `new` or `old`"));
    }

    #[test]
    fn import_vla_defaults_match_task_defaults() {
        let options = ImportVlaOptions::default();

        assert!(options.archivefiles.is_empty());
        assert!(options.vis.is_none());
        assert!(options.bandname.is_none());
        assert_eq!(options.frequencytol_hz, 150_000.0);
        assert!(options.project.is_none());
        assert!(options.starttime.is_none());
        assert!(options.stoptime.is_none());
        assert!(options.applytsys);
        assert!(!options.autocorr);
        assert_eq!(options.antnamescheme, AntennaNameScheme::New);
        assert!(!options.keepblanks);
        assert!(!options.evlabands);
    }

    #[test]
    fn parse_frequencytol_converts_units_and_reports_invalid_values() {
        assert_eq!(
            ImportVlaOptions::parse_frequencytol("0.15 MHz").unwrap(),
            150_000.0
        );
        assert_eq!(
            ImportVlaOptions::parse_frequencytol("200 Hz").unwrap(),
            200.0
        );
        assert_eq!(
            ImportVlaOptions::parse_frequencytol("0 Hz")
                .unwrap()
                .to_bits(),
            0.0_f64.to_bits()
        );

        for invalid in ["bogus", "5 m", "-100 Hz", "1e309 Hz", "1e308 MHz"] {
            let error = ImportVlaOptions::parse_frequencytol(invalid).unwrap_err();
            assert!(
                matches!(
                    error,
                    VlaError::InvalidArgument {
                        argument: "frequencytol",
                        ..
                    }
                ),
                "input={invalid:?}: {error}"
            );
        }
    }

    #[test]
    fn import_vla_format_trims_ignores_ascii_case_and_reports_bad_values() {
        use super::ImportVlaFormat;

        assert_eq!(
            ImportVlaFormat::from_str(" msv2 ").unwrap(),
            ImportVlaFormat::Msv2
        );
        assert_eq!(
            ImportVlaFormat::from_str("MSV4").unwrap(),
            ImportVlaFormat::Msv4
        );
        let error = ImportVlaFormat::from_str("uvfits").unwrap_err();
        assert!(matches!(
            error,
            VlaError::InvalidArgument {
                argument: "outformat",
                ..
            }
        ));
        assert!(error.to_string().contains("uvfits"));
    }

    #[test]
    fn require_archivefiles_rejects_empty_lists_and_returns_configured_paths() {
        let options = ImportVlaOptions::default();
        assert!(matches!(
            options.require_archivefiles().unwrap_err(),
            VlaError::NoArchiveFiles
        ));

        let populated = ImportVlaOptions {
            archivefiles: vec![PathBuf::from("one.xp1"), PathBuf::from("two.xp5")],
            ..ImportVlaOptions::default()
        };
        assert_eq!(
            populated.require_archivefiles().unwrap(),
            &[PathBuf::from("one.xp1"), PathBuf::from("two.xp5")]
        );
    }

    #[test]
    fn effective_vis_for_import_uses_explicit_path_when_present() {
        let options = ImportVlaOptions {
            archivefiles: vec![PathBuf::from("one.xp1")],
            vis: Some(PathBuf::from("/tmp/explicit.ms")),
            ..ImportVlaOptions::default()
        };

        assert_eq!(
            options.effective_vis_for_import().unwrap(),
            PathBuf::from("/tmp/explicit.ms")
        );
    }

    #[test]
    fn default_vis_path_in_uses_first_archive_stem_in_cwd() {
        use super::ImportVlaFormat;

        let options = ImportVlaOptions {
            archivefiles: vec![
                PathBuf::from("/data/AG189_1_46182.76468_46183.09488.exp"),
                PathBuf::from("/data/other.xp1"),
            ],
            ..ImportVlaOptions::default()
        };

        assert_eq!(
            options.default_vis_path_in(Path::new("/work")).unwrap(),
            PathBuf::from("/work/AG189_1_46182.76468_46183.09488.ms")
        );

        let msv4 = ImportVlaOptions {
            outformat: ImportVlaFormat::Msv4,
            ..options
        };
        assert_eq!(
            msv4.default_vis_path_in(Path::new("/work")).unwrap(),
            PathBuf::from("/work/AG189_1_46182.76468_46183.09488.ps.zarr")
        );

        let unusable = ImportVlaOptions {
            archivefiles: vec![PathBuf::from("/")],
            ..ImportVlaOptions::default()
        };
        assert!(matches!(
            unusable
                .default_vis_path_in(Path::new("/work"))
                .unwrap_err(),
            VlaError::InvalidArgument {
                argument: "vis",
                ..
            }
        ));
    }
}
