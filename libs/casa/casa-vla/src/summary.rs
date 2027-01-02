// SPDX-License-Identifier: LGPL-3.0-or-later
//! Archive scan summaries built from disk logical records.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{ImportVlaOptions, VlaDiskReader, VlaError};

/// Summary for a single archive file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ArchiveFileSummary {
    /// Source file.
    pub path: PathBuf,
    /// Number of logical records in the file.
    pub logical_records: u64,
    /// Total bytes across all logical records.
    pub logical_bytes: u64,
    /// Range of archive revision values observed.
    pub revision_range: Option<(u16, u16)>,
    /// Range of archive observation-day values observed.
    pub obs_day_range: Option<(u32, u32)>,
    /// Maximum number of antennas encountered in a record.
    pub max_antennas: u16,
    /// Histogram of how many CDAs were present per record.
    pub used_cda_histogram: BTreeMap<usize, u64>,
}

/// Multi-file archive scan summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ArchiveSummary {
    /// Requested output MeasurementSet path, when supplied.
    pub vis: Option<PathBuf>,
    /// Per-file breakdown.
    pub files: Vec<ArchiveFileSummary>,
    /// Aggregate logical-record count.
    pub logical_records: u64,
    /// Aggregate logical bytes.
    pub logical_bytes: u64,
}

/// Scan a set of disk archive files.
pub fn scan_disk_archive_files(paths: &[PathBuf]) -> Result<ArchiveSummary, VlaError> {
    if paths.is_empty() {
        return Err(VlaError::NoArchiveFiles);
    }
    let mut summaries = Vec::with_capacity(paths.len());
    let mut logical_records = 0_u64;
    let mut logical_bytes = 0_u64;
    for path in paths {
        let file_summary = scan_one(path)?;
        logical_records = logical_records.saturating_add(file_summary.logical_records);
        logical_bytes = logical_bytes.saturating_add(file_summary.logical_bytes);
        summaries.push(file_summary);
    }
    Ok(ArchiveSummary {
        vis: None,
        files: summaries,
        logical_records,
        logical_bytes,
    })
}

/// Scan the disk archive files referenced by task-style options.
pub fn scan_disk_archive_files_from_options(
    options: &ImportVlaOptions,
) -> Result<ArchiveSummary, VlaError> {
    let mut summary = scan_disk_archive_files(options.require_archivefiles()?)?;
    summary.vis = options.vis.clone();
    Ok(summary)
}

fn scan_one(path: &Path) -> Result<ArchiveFileSummary, VlaError> {
    let mut reader = VlaDiskReader::open(path)?;
    let mut logical_records = 0_u64;
    let mut logical_bytes = 0_u64;
    let mut revision_min = None::<u16>;
    let mut revision_max = None::<u16>;
    let mut day_min = None::<u32>;
    let mut day_max = None::<u32>;
    let mut max_antennas = 0_u16;
    let mut used_cda_histogram = BTreeMap::<usize, u64>::new();

    while let Some(record) = reader.next_record()? {
        logical_records = logical_records.saturating_add(1);
        logical_bytes = logical_bytes.saturating_add(record.bytes().len() as u64);
        let rca = record.rca();
        let revision = rca
            .revision()
            .map_err(|message| VlaError::invalid_archive(path, message))?;
        let obs_day = rca
            .obs_day()
            .map_err(|message| VlaError::invalid_archive(path, message))?;
        let n_antennas = rca
            .n_antennas()
            .map_err(|message| VlaError::invalid_archive(path, message))?;
        let used_cdas = rca
            .used_cda_count()
            .map_err(|message| VlaError::invalid_archive(path, message))?;

        revision_min = Some(revision_min.map_or(revision, |min| min.min(revision)));
        revision_max = Some(revision_max.map_or(revision, |max| max.max(revision)));
        day_min = Some(day_min.map_or(obs_day, |min| min.min(obs_day)));
        day_max = Some(day_max.map_or(obs_day, |max| max.max(obs_day)));
        max_antennas = max_antennas.max(n_antennas);
        *used_cda_histogram.entry(used_cdas).or_insert(0) += 1;
    }

    Ok(ArchiveFileSummary {
        path: path.to_path_buf(),
        logical_records,
        logical_bytes,
        revision_range: revision_min.zip(revision_max),
        obs_day_range: day_min.zip(day_max),
        max_antennas,
        used_cda_histogram,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    fn physical_block(
        current: u16,
        total: u16,
        payload: &[u8],
    ) -> [u8; crate::PHYSICAL_RECORD_SIZE] {
        let mut block = [0_u8; crate::PHYSICAL_RECORD_SIZE];
        block[0..2].copy_from_slice(&current.to_be_bytes());
        block[2..4].copy_from_slice(&total.to_be_bytes());
        block[4..4 + payload.len()].copy_from_slice(payload);
        block
    }

    fn logical_record_bytes(
        length_bytes: usize,
        revision: u16,
        obs_day: u32,
        n_antennas: u16,
        used_cdas: usize,
    ) -> Vec<u8> {
        let mut bytes = vec![0_u8; length_bytes];
        bytes[0..4].copy_from_slice(&((length_bytes / 2) as i32).to_be_bytes());
        bytes[2 * 3..2 * 3 + 2].copy_from_slice(&revision.to_be_bytes());
        bytes[2 * 4..2 * 4 + 4].copy_from_slice(&obs_day.to_be_bytes());
        bytes[2 * 17..2 * 17 + 2].copy_from_slice(&n_antennas.to_be_bytes());
        for which in 0..used_cdas {
            let offset = 2 * (which * 4 + 18);
            bytes[offset..offset + 4].copy_from_slice(&(100_u32 + which as u32).to_be_bytes());
        }
        bytes
    }

    fn synthetic_archive_file(records: &[Vec<u8>]) -> NamedTempFile {
        let mut bytes = Vec::new();
        for logical in records {
            bytes.extend_from_slice(&physical_block(1, 1, logical));
        }
        let file = NamedTempFile::new().expect("temp archive");
        std::fs::write(file.path(), bytes).expect("write temp archive");
        file
    }

    #[test]
    fn scan_disk_archive_files_rejects_empty_inputs() {
        assert!(matches!(
            scan_disk_archive_files(&[]).unwrap_err(),
            VlaError::NoArchiveFiles
        ));
    }

    #[test]
    fn scan_disk_archive_files_summarizes_multi_record_and_multi_file_archives() {
        let file1 = synthetic_archive_file(&[
            logical_record_bytes(64, 26, 49_999, 25, 1),
            logical_record_bytes(80, 28, 50_002, 27, 2),
        ]);
        let file2 = synthetic_archive_file(&[logical_record_bytes(64, 25, 49_990, 18, 0)]);
        let paths = vec![file1.path().to_path_buf(), file2.path().to_path_buf()];
        let summary = scan_disk_archive_files(&paths).expect("scan archive");

        assert_eq!(summary.files.len(), 2);
        assert_eq!(summary.logical_records, 3);
        assert_eq!(summary.logical_bytes, 64 + 80 + 64);
        assert_eq!(summary.files[0].logical_records, 2);
        assert_eq!(summary.files[0].logical_bytes, 144);
        assert_eq!(summary.files[0].revision_range, Some((26, 28)));
        assert_eq!(summary.files[0].obs_day_range, Some((49_999, 50_002)));
        assert_eq!(summary.files[0].max_antennas, 27);
        assert_eq!(
            summary.files[0].used_cda_histogram,
            BTreeMap::from([(1, 1), (2, 1)])
        );
        assert_eq!(summary.files[1].revision_range, Some((25, 25)));
        assert_eq!(summary.files[1].obs_day_range, Some((49_990, 49_990)));
        assert_eq!(summary.files[1].max_antennas, 18);
        assert_eq!(
            summary.files[1].used_cda_histogram,
            BTreeMap::from([(0, 1)])
        );
    }

    #[test]
    fn scan_disk_archive_files_handles_empty_archive_and_rejects_directories() {
        let empty = NamedTempFile::new().expect("empty archive");
        let summary =
            scan_disk_archive_files(&[empty.path().to_path_buf()]).expect("scan empty archive");
        assert_eq!(summary.logical_records, 0);
        assert_eq!(summary.logical_bytes, 0);
        assert_eq!(summary.files[0].revision_range, None);
        assert_eq!(summary.files[0].obs_day_range, None);
        assert_eq!(summary.files[0].max_antennas, 0);
        assert!(summary.files[0].used_cda_histogram.is_empty());

        let dir = tempfile::tempdir().expect("temp dir");
        let error = scan_disk_archive_files(&[dir.path().to_path_buf()]).unwrap_err();
        assert!(error.to_string().contains("not a regular file"));
    }

    #[test]
    fn scan_disk_archive_files_from_options_propagates_vis() {
        let file = synthetic_archive_file(&[logical_record_bytes(64, 26, 49_999, 27, 0)]);
        let options = ImportVlaOptions {
            archivefiles: vec![file.path().to_path_buf()],
            vis: Some(PathBuf::from("planned.ms")),
            ..ImportVlaOptions::default()
        };
        let summary = scan_disk_archive_files_from_options(&options).expect("scan from options");
        assert_eq!(summary.vis, Some(PathBuf::from("planned.ms")));
        assert_eq!(summary.files.len(), 1);
    }
}
