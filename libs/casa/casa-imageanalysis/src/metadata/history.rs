// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA `imhistory` task execution (`mode="list"` and `mode="append"`).

use std::path::PathBuf;

use casa_images::ImageError;

use crate::tool::{AttachedImage, metadata as tool_meta};

/// Operating mode for [`imhistory`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImhistoryMode {
    /// List image history messages (optionally emitting formatted `HISTORY` log lines).
    List,
    /// Append message(s) to an image's history table.
    Append,
}

impl ImhistoryMode {
    /// Parse a CASA `imhistory` mode string (any prefix matching `'l'` or `'a'`, case-insensitive).
    pub fn parse(mode: &str) -> Result<Self, ImageError> {
        let trimmed = mode.trim();
        let first = trimmed.chars().next().map(|c| c.to_ascii_lowercase());
        match first {
            Some('l') => Ok(Self::List),
            Some('a') => Ok(Self::Append),
            _ => Err(ImageError::InvalidMetadata(format!(
                "Unsopported mode {mode}"
            ))),
        }
    }
}

/// Request parameters for [`imhistory`].
#[derive(Debug, Clone)]
pub struct ImhistoryRequest {
    /// Path to a CASA paged image or FITS file.
    pub imagename: PathBuf,
    /// Operation mode string (`"list"` or `"append"`).
    pub mode: String,
    /// When `mode="list"`, include formatted `HISTORY` log lines.
    pub verbose: bool,
    /// Origin string recorded in `LOCATION` when `mode="append"`.
    pub origin: String,
    /// Message text(s) to append when `mode="append"`.
    pub messages: Vec<String>,
}

impl Default for ImhistoryRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            mode: "list".to_owned(),
            verbose: true,
            origin: "imhistory".to_owned(),
            messages: Vec::new(),
        }
    }
}

/// Result returned by [`imhistory`].
#[derive(Debug, Clone)]
pub enum ImhistoryOutcome {
    /// Returned by `mode="list"`: raw history messages and optional `verbose` log lines.
    Listed {
        /// History message strings in chronological order.
        messages: Vec<String>,
        /// Formatted `HISTORY` log lines (populated when `verbose == true`).
        logs: Vec<String>,
    },
    /// Returned by `mode="append"`: whether appending succeeded (`true`).
    Appended {
        /// Whether appending succeeded.
        ok: bool,
        /// Informational log lines produced while appending.
        logs: Vec<String>,
    },
}

/// Execute CASA's `imhistory` task on a CASA paged image or FITS file.
///
/// # Errors
///
/// Returns an error for unsupported modes, missing/unreadable images, or
/// attempts to append history to a read-only image (e.g. FITS).
pub fn imhistory(request: &ImhistoryRequest) -> Result<ImhistoryOutcome, ImageError> {
    let mode = ImhistoryMode::parse(&request.mode)?;
    let attached =
        AttachedImage::open(&request.imagename).map_err(|err| ImageError::Io(err.to_string()))?;
    match mode {
        ImhistoryMode::List => {
            let messages = tool_meta::image_history(&attached)
                .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?;
            let logs = if request.verbose {
                let rows = {
                    let handle = attached.lock();
                    handle
                        .history_entries()
                        .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?
                };
                if rows.is_empty() {
                    messages
                        .iter()
                        .map(|m| format!("HISTORY INFO: {m}"))
                        .collect()
                } else {
                    rows.into_iter()
                        .map(|row| {
                            format!(
                                "HISTORY {} {} {}",
                                row.entry.priority, row.entry.location, row.entry.message
                            )
                        })
                        .collect()
                }
            } else {
                Vec::new()
            };
            Ok(ImhistoryOutcome::Listed { messages, logs })
        }
        ImhistoryMode::Append => {
            let messages = if request.messages.is_empty() {
                vec![String::new()]
            } else {
                request.messages.clone()
            };
            let logs = tool_meta::set_history_casa(&attached, &request.origin, messages)
                .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?
                .into_iter()
                .map(|line| line.message)
                .collect();
            Ok(ImhistoryOutcome::Appended { ok: true, logs })
        }
    }
}
