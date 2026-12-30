// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private handoff across the scalar-interval MSv4 stage of an MSv2 export.

use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;

use casa_observation::{ObservationError, TimeBaselineGrid, VisibilityBatch};
use tempfile::{NamedTempFile, TempPath};

use crate::observation_io::update::{request_error, storage};

pub(super) const BUFFER: usize = 8192;

/// Actual integration spans of one time-averaged dataset, in acquired cell
/// order. Only mixed intervals require scratch storage. No file is added to
/// the processing set and only the current dataset needs an open descriptor.
pub struct AveragedIntervals {
    pub(super) path: TempPath,
    shape: (usize, usize),
    edges: [f64; 2],
}

impl AveragedIntervals {
    /// Record (time offset, baseline index, interval in seconds) in the
    /// producer's sorted grid order, with at least one acquisition per
    /// time. Baseline indices increase within each time. `origin_unix_s`
    /// is the UTC epoch of the offsets in Unix seconds, zero for absolute
    /// Unix timestamps. `directory` holds the temporary file.
    ///
    /// # Errors
    /// Empty or invalid timing, or a scratch I/O error.
    pub fn record(
        directory: &Path,
        baselines: usize,
        origin_unix_s: f64,
        rows: impl Iterator<Item = (f64, usize, f64)>,
    ) -> Result<Self, ObservationError> {
        if !directory.as_os_str().is_empty() {
            std::fs::create_dir_all(directory).map_err(storage)?;
        }
        let file = NamedTempFile::new_in(directory).map_err(storage)?;
        let mut out = BufWriter::with_capacity(BUFFER, file.as_file());
        let mut edges = [f64::INFINITY, f64::NEG_INFINITY];
        let mut first = None;
        let mut last = None;
        let mut slots = 0;
        for (offset, baseline, interval) in rows {
            // Match the stage writer. Subtracting a rounded first pair to
            // infer the origin can move subsequent acquisitions by one ULP.
            let time = origin_unix_s + offset;
            if !time.is_finite() || !interval.is_finite() || interval < 0. || baseline >= baselines
            {
                return Err(request_error("invalid averaged cell timing"));
            }
            first.get_or_insert(time);
            match last.replace((time, baseline)) {
                Some(prev) if (time, baseline) <= prev => {
                    return Err(request_error(
                        "averaged cells must be in strict time and baseline order",
                    ));
                }
                Some((prev, _)) if prev == time => {}
                _ => slots += 1,
            }
            edges[0] = edges[0].min(time - interval / 2.);
            edges[1] = edges[1].max(time + interval / 2.);
            out.write_all(&time.to_le_bytes()).map_err(storage)?;
            if baselines > 1 {
                out.write_all(&baseline.to_le_bytes()).map_err(storage)?;
            }
            out.write_all(&interval.to_le_bytes()).map_err(storage)?;
        }
        out.flush().map_err(storage)?;
        drop(out);
        // Stage reopening can rebase the time origin. Keep edge offsets
        // from the first and last centres rather than absolute epochs.
        let empty = || request_error("empty averaged dataset");
        edges[0] -= first.ok_or_else(empty)?;
        edges[1] -= last.ok_or_else(empty)?.0;
        Ok(Self {
            path: file.into_temp_path(),
            shape: (slots, baselines),
            edges,
        })
    }

    pub(super) fn edges(&self, grid: &TimeBaselineGrid) -> Result<[f64; 2], ObservationError> {
        if self.shape != (grid.times_s.len(), grid.baselines.len()) {
            return Err(request_error(
                "averaged intervals do not match the staged grid",
            ));
        }
        Ok(self.edges)
    }

    pub(super) fn reader(&self) -> Result<IntervalReader, ObservationError> {
        Ok(IntervalReader {
            file: BufReader::with_capacity(BUFFER, File::open(&self.path).map_err(storage)?),
        })
    }
}

pub(super) struct IntervalReader {
    file: BufReader<File>,
}

impl IntervalReader {
    pub(super) fn interval(
        &mut self,
        batch: &VisibilityBatch<'_>,
        sample: usize,
    ) -> Result<f64, ObservationError> {
        let baselines = batch.samples_per_time();
        let staged = batch.time.offsets_s()[sample / baselines];
        let mut bytes = [0; 8];
        self.file.read_exact(&mut bytes).map_err(storage)?;
        let time = f64::from_le_bytes(bytes);
        if time != staged {
            return Err(request_error(
                "averaged time does not match the staged acquisition",
            ));
        }
        if baselines > 1 {
            let mut index = [0; size_of::<usize>()];
            self.file.read_exact(&mut index).map_err(storage)?;
            if usize::from_le_bytes(index) != sample % baselines {
                return Err(request_error(
                    "averaged baseline does not match the staged acquisition",
                ));
            }
        }
        self.file.read_exact(&mut bytes).map_err(storage)?;
        Ok(f64::from_le_bytes(bytes))
    }

    pub(super) fn finish(mut self) -> Result<(), ObservationError> {
        if self.file.read(&mut [0]).map_err(storage)? != 0 {
            return Err(request_error("unused averaged cell intervals"));
        }
        Ok(())
    }
}
