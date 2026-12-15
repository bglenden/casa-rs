// SPDX-License-Identifier: LGPL-3.0-or-later

//! Request/summary types and input classification for CASA `makemask`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use casa_images::{AnyPagedImage, ImageError};

/// Operating mode of CASA's `makemask` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MakemaskMode {
    /// List internal Boolean masks on `inpimage`.
    List,
    /// Copy and/or merge masks/regions into an output mask image or internal Boolean mask.
    Copy,
    /// Expand a continuum or spectral mask across channels onto a target spectral grid.
    Expand,
    /// Delete an internal Boolean mask from `parent:mask`.
    Delete,
    /// Set `parent:mask` as the default internal Boolean mask.
    SetDefaultMask,
}

impl MakemaskMode {
    /// Parse a CASA `makemask` mode string.
    pub fn parse(mode: &str) -> Result<Self, ImageError> {
        match mode.trim().to_ascii_lowercase().as_str() {
            "list" => Ok(Self::List),
            "copy" => Ok(Self::Copy),
            "expand" => Ok(Self::Expand),
            "delete" => Ok(Self::Delete),
            "setdefaultmask" => Ok(Self::SetDefaultMask),
            _ => Err(ImageError::InvalidMetadata(format!(
                "unsupported makemask mode {mode:?}"
            ))),
        }
    }
}

/// Frequency/channel selection for `makemask(mode='expand')`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum MakemaskFreqs {
    /// Unspecified / empty (`[]` or `""`).
    #[default]
    Empty,
    /// Explicit zero-based channel indices.
    Channels(Vec<usize>),
    /// Frequency or velocity range string (`"min~max"`).
    Range(String),
}

/// Request parameters for [`crate::masks::makemask`].
#[derive(Debug, Clone)]
pub struct MakemaskRequest {
    /// Operating mode (`"list"`, `"copy"`, `"expand"`, `"delete"`, `"setdefaultmask"`).
    pub mode: String,
    /// Template/input image path(s) (first entry is used).
    pub inpimage: Vec<PathBuf>,
    /// Input mask(s): 1/0 image masks, `parent:bmask`, CRTF files, or inline CRTF regions.
    pub inpmask: Vec<String>,
    /// Output image path or `parent:bmask`.
    pub output: String,
    /// Whether existing output images or internal masks may be overwritten.
    pub overwrite: bool,
    /// Input channels or frequency/velocity range for `mode="expand"`.
    pub inpfreqs: MakemaskFreqs,
    /// Output channels or frequency/velocity range for `mode="expand"`.
    pub outfreqs: MakemaskFreqs,
}

impl Default for MakemaskRequest {
    fn default() -> Self {
        Self {
            mode: "list".to_owned(),
            inpimage: Vec::new(),
            inpmask: Vec::new(),
            output: String::new(),
            overwrite: false,
            inpfreqs: MakemaskFreqs::Empty,
            outfreqs: MakemaskFreqs::Empty,
        }
    }
}

/// Outcome returned by [`crate::masks::makemask`].
#[derive(Debug, Clone)]
pub struct MakemaskSummary {
    /// Mode executed.
    pub mode: MakemaskMode,
    /// Output image/mask target, when applicable.
    pub output: Option<String>,
    /// Internal masks present on the target image (for `list`/`delete`/`setdefaultmask`).
    pub masks: Vec<String>,
    /// Active default internal mask, if any.
    pub default_mask: Option<String>,
    /// Informational CASA log lines emitted during execution.
    pub logs: Vec<String>,
}

/// Classified entries of `inpmask` in `mode="copy"`.
#[derive(Debug, Default)]
pub(super) struct ClassifiedMasks {
    pub image_masks: Vec<PathBuf>,
    pub bool_masks: Vec<(PathBuf, String)>,
    pub region_files: Vec<PathBuf>,
    pub region_texts: Vec<String>,
}

/// Split `parentimage:maskname` matching CASA's `extractmaskname`: searches only the
/// basename portion for the last `:`, preserving any `:` in parent directories.
pub fn split_mask_target(spec: &str) -> (&str, &str) {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return ("", "");
    }
    let path = Path::new(trimmed);
    let search_from = match path.file_name().and_then(|n| n.to_str()) {
        Some(base) => trimmed.len() - base.len(),
        None => 0,
    };
    if let Some(rel) = trimmed[search_from..].rfind(':') {
        let split_at = search_from + rel;
        (&trimmed[..split_at], &trimmed[split_at + 1..])
    } else {
        (trimmed, "")
    }
}

pub(super) fn classify_inpmasks(inpmask: &[String]) -> Result<ClassifiedMasks, ImageError> {
    if inpmask.is_empty() || (inpmask.len() == 1 && inpmask[0].trim().is_empty()) {
        return Err(ImageError::InvalidMetadata(
            "Input error. The inpmask parameter is not specified.".into(),
        ));
    }
    let mut out = ClassifiedMasks::default();
    for raw in inpmask {
        let masklet = raw.trim();
        if masklet.is_empty() {
            continue;
        }
        let path = Path::new(masklet);
        if path.exists() {
            if path.is_dir() {
                if path.join("table.f1").exists() && !path.join("table.dat").exists() {
                    return Err(ImageError::InvalidMetadata(format!(
                        "{masklet} is not in a recognized format for inpmask"
                    )));
                }
                out.image_masks.push(path.to_path_buf());
            } else if path.is_file() {
                check_crtf_file(path)?;
                out.region_files.push(path.to_path_buf());
            } else {
                return Err(ImageError::InvalidMetadata(format!(
                    "{masklet} is not in a recognized format for inpmask"
                )));
            }
            continue;
        }
        if masklet.contains('[') && masklet.contains(']') {
            out.region_texts.push(masklet.to_owned());
            continue;
        }
        let (parent, bmask) = split_mask_target(masklet);
        if !bmask.is_empty() {
            let parent_path = Path::new(parent);
            if !parent_path.is_dir() {
                return Err(ImageError::Io(format!("Cannot find the image={parent}")));
            }
            out.bool_masks
                .push((parent_path.to_path_buf(), bmask.to_owned()));
        } else {
            return Err(ImageError::InvalidMetadata(format!(
                "{masklet} is not an existing file/image or a region format"
            )));
        }
    }
    Ok(out)
}

fn check_crtf_file(path: &Path) -> Result<(), ImageError> {
    let file = File::open(path).map_err(|e| ImageError::Io(format!("{}: {e}", path.display())))?;
    let mut reader = BufReader::new(file);
    let mut first_line = String::new();
    reader
        .read_line(&mut first_line)
        .map_err(|e| ImageError::Io(format!("{}: {e}", path.display())))?;
    if !first_line.contains("#CRTF") {
        return Err(ImageError::InvalidMetadata(
            "Input text file does not seem to be in a correct format (must contain #CRTF in the first line)".into(),
        ));
    }
    Ok(())
}

pub(super) fn read_internal_mask_names(
    path: &Path,
) -> Result<(Vec<String>, Option<String>), ImageError> {
    let img = AnyPagedImage::open(path)?;
    let (names, default) = match &img {
        AnyPagedImage::Float32(i) => (i.mask_names(), i.default_mask_name()),
        AnyPagedImage::Float64(i) => (i.mask_names(), i.default_mask_name()),
        AnyPagedImage::Complex32(i) => (i.mask_names(), i.default_mask_name()),
        AnyPagedImage::Complex64(i) => (i.mask_names(), i.default_mask_name()),
    };
    Ok((names, default))
}
