// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `listvis` task wrapper over [`write_visibility_listing`](super::write_visibility_listing).

use std::io::{BufRead, BufWriter, Write};
use std::path::Path;

use casa_ms::{MeasurementSet, MsError, MsResult, MsSelection};
use tempfile::NamedTempFile;

use super::{ToolListerOptions, write_visibility_listing};

const VALID_AVERAGES: [&str; 5] = ["", "none", "chan", "time", "both"];

/// Task-level options matching CASA 6.7.6.14 `listvis`.
#[derive(Debug, Clone)]
pub struct ListVisOptions {
    /// Listing options (`"ap"` only in CASA).
    pub options: String,
    /// Column to list (`data`, `float_data`, `corrected`, `model`, `residual`).
    pub data_column: String,
    /// Field selection.
    pub field: String,
    /// Spectral window / channel selection.
    pub spw: String,
    /// Additional data selection enabled flag (CASA forwards selectors identically).
    pub select_data: bool,
    /// Antenna / baseline selection.
    pub antenna: String,
    /// Time range selection.
    pub timerange: String,
    /// Correlation filter.
    pub correlation: String,
    /// Scan selection.
    pub scan: String,
    /// Feed selection.
    pub feed: String,
    /// Array ID selection.
    pub array: String,
    /// Observation ID selection.
    pub observation: String,
    /// UV-distance selection.
    pub uvrange: String,
    /// Averaging mode (`""`, `"none"`, `"chan"`, `"time"`, `"both"`).
    pub average: String,
    /// Show flagged rows flag.
    pub show_flags: bool,
    /// Rows per page (`0` suppresses repeat headers).
    pub page_rows: i32,
}

impl Default for ListVisOptions {
    fn default() -> Self {
        Self {
            options: "ap".to_owned(),
            data_column: "data".to_owned(),
            field: String::new(),
            spw: "*".to_owned(),
            select_data: false,
            antenna: String::new(),
            timerange: String::new(),
            correlation: String::new(),
            scan: String::new(),
            feed: String::new(),
            array: String::new(),
            observation: String::new(),
            uvrange: String::new(),
            average: String::new(),
            show_flags: false,
            page_rows: 50,
        }
    }
}

/// Write a `listvis` listing either to `listfile` (without overwriting) or to
/// `stream` when `listfile` is `None` or empty.
///
/// # Errors
/// Returns an error if `vis` cannot be opened, options are invalid,
/// `listfile` already exists, or the listing fails.
pub fn list_vis<'a>(
    vis: &Path,
    options: &ListVisOptions,
    listfile: Option<&Path>,
    stream: Option<(&'a mut dyn Write, Option<&'a mut dyn BufRead>)>,
) -> MsResult<()> {
    let avg = options.average.trim().to_ascii_lowercase();
    if !VALID_AVERAGES.contains(&avg.as_str()) {
        return Err(MsError::InvalidInput(format!(
            "Error in MSLister::list: unrecognized average mode {}",
            options.average
        )));
    }
    let ms = MeasurementSet::open(vis)?;
    let non_empty = |text: &str| (!text.is_empty()).then(|| text.to_owned());
    let lister = ToolListerOptions {
        data_column: options.data_column.clone(),
        selection: MsSelection {
            field: non_empty(&options.field),
            spw: non_empty(&options.spw),
            antenna: non_empty(&options.antenna),
            timerange: non_empty(&options.timerange),
            scan: non_empty(&options.scan),
            feed: non_empty(&options.feed),
            array: non_empty(&options.array),
            observation: non_empty(&options.observation),
            uvrange: non_empty(&options.uvrange),
            ..Default::default()
        },
        correlation: options.correlation.clone(),
        page_rows: options.page_rows,
    };

    let target = listfile.filter(|path| !path.as_os_str().is_empty());
    let Some(path) = target else {
        if let Some((output, input)) = stream {
            return write_visibility_listing(&ms, &lister, output, input);
        }
        let mut sink = std::io::sink();
        return write_visibility_listing(&ms, &lister, &mut sink, None);
    };

    if path.exists() {
        return Err(MsError::InvalidInput(format!(
            "Error in MSLister::list: File {} already exists",
            path.display()
        )));
    }
    let directory = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temp = NamedTempFile::new_in(directory)
        .map_err(|error| MsError::InvalidInput(format!("Error in MSLister::list: {error}")))?;
    {
        let mut writer = BufWriter::new(temp.as_file_mut());
        write_visibility_listing(&ms, &lister, &mut writer, None)?;
        writer
            .flush()
            .map_err(|error| MsError::InvalidInput(format!("Error in MSLister::list: {error}")))?;
    }
    temp.persist_noclobber(path).map_err(|error| {
        MsError::InvalidInput(format!(
            "Error in MSLister::list: File {} already exists ({error})",
            path.display()
        ))
    })?;
    Ok(())
}
