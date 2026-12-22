// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded cross-call cache for streaming prior calibration evaluations.
//!
//! Invalidated conservatively on any change to MS metadata/data files,
//! caltable files, selection, `parang`, or prior solve boundary.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::UNIX_EPOCH;

use casa_core::{ArrayValue, Complex32};
use casa_ms::{MeasurementSet, MsSelection};
use casa_tables::{SelectedArray2DCellsMut, TileReadSession};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use crate::apply::ApplyCalibrationTableSpec;
use crate::execute::{
    ChunkContext, EvaluatedApplyRow, PreappliedRows, PriorWeightFactors, RowGeometryCache,
    RowScratch,
};
use crate::session::resolve_casa_calibration_selection;
use crate::solve::control::SolveControl;

use super::inputs::PriorCalibrationMode;
use super::{GainSolveError, correlation_types_for_ddid};

/// Maximum retained size of a single cached prior evaluation (256 MiB).
const MAX_ENTRY_BYTES: usize = 256 * 1024 * 1024;
/// Maximum total retained bytes across all cached prior evaluations (512 MiB).
const MAX_TOTAL_BYTES: usize = 512 * 1024 * 1024;
/// Maximum number of cached prior evaluations kept concurrently.
const MAX_ENTRIES: usize = 4;
/// Row batch size used when populating a cacheable prior evaluation.
const POPULATE_BATCH_ROWS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileStamp {
    rel_path: String,
    len: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    #[cfg(unix)]
    ctime_secs: i64,
    #[cfg(unix)]
    ctime_nanos: i64,
    #[cfg(unix)]
    ino: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DirFingerprint {
    canonical_path: PathBuf,
    files: Vec<FileStamp>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct PriorCacheKey {
    ms: DirFingerprint,
    caltables: Vec<(DirFingerprint, String)>,
    selection_json: String,
    parang: bool,
    mode_key: String,
}

struct CacheEntry {
    key: PriorCacheKey,
    bytes: usize,
    share_input_flags: bool,
    rows: HashMap<usize, EvaluatedApplyRow>,
}

#[derive(Default)]
struct PriorCache {
    entries: VecDeque<CacheEntry>,
    total_bytes: usize,
}

impl PriorCache {
    fn get(&mut self, key: &PriorCacheKey) -> Option<(bool, HashMap<usize, EvaluatedApplyRow>)> {
        let pos = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(pos)?;
        let result = (entry.share_input_flags, entry.rows.clone());
        self.entries.push_back(entry);
        Some(result)
    }

    fn insert(
        &mut self,
        key: PriorCacheKey,
        share_input_flags: bool,
        rows: HashMap<usize, EvaluatedApplyRow>,
        bytes: usize,
    ) {
        if bytes > MAX_ENTRY_BYTES {
            return;
        }
        if let Some(pos) = self.entries.iter().position(|entry| entry.key == key)
            && let Some(old) = self.entries.remove(pos)
        {
            self.total_bytes = self.total_bytes.saturating_sub(old.bytes);
        }
        while self.entries.len() >= MAX_ENTRIES
            || self.total_bytes.saturating_add(bytes) > MAX_TOTAL_BYTES
        {
            let Some(evicted) = self.entries.pop_front() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(evicted.bytes);
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.entries.push_back(CacheEntry {
            key,
            bytes,
            share_input_flags,
            rows,
        });
    }
}

fn global_cache() -> &'static Mutex<PriorCache> {
    static CACHE: OnceLock<Mutex<PriorCache>> = OnceLock::new();
    CACHE.get_or_init(Mutex::default)
}

fn mode_key(mode: &PriorCalibrationMode) -> String {
    match mode {
        PriorCalibrationMode::Data => "Data".to_string(),
        PriorCalibrationMode::Baseline { share_input_flags } => {
            format!("Baseline:{share_input_flags}")
        }
        PriorCalibrationMode::Accor { share_input_flags } => format!("Accor:{share_input_flags}"),
        PriorCalibrationMode::Gain {
            scalar,
            rotate_model,
            share_input_flags,
        } => format!("Gain:{scalar}:{rotate_model}:{share_input_flags}"),
        PriorCalibrationMode::GainSpline => "GainSpline".to_string(),
        PriorCalibrationMode::Bandpass {
            share_input_flags,
            rotate_model,
        } => format!("Bandpass:{share_input_flags}:{rotate_model}"),
        PriorCalibrationMode::Delay {
            share_input_flags,
            rotate_model,
        } => format!("Delay:{share_input_flags}:{rotate_model}"),
        PriorCalibrationMode::Leakage {
            share_input_flags,
            parang_terms,
        } => format!("Leakage:{share_input_flags}:{parang_terms}"),
        PriorCalibrationMode::CrossHand {
            share_input_flags,
            parang_terms,
        } => format!("CrossHand:{share_input_flags}:{parang_terms}"),
        PriorCalibrationMode::PositionAngle {
            share_input_flags,
            parang_terms,
        } => format!("PositionAngle:{share_input_flags}:{parang_terms}"),
    }
}

fn push_file_stamp(files: &mut Vec<FileStamp>, rel_path: String, meta: &fs::Metadata) {
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .unwrap_or_default();
    files.push(FileStamp {
        rel_path,
        len: meta.len(),
        mtime_secs: mtime.as_secs(),
        mtime_nanos: mtime.subsec_nanos(),
        #[cfg(unix)]
        ctime_secs: std::os::unix::fs::MetadataExt::ctime(meta),
        #[cfg(unix)]
        ctime_nanos: std::os::unix::fs::MetadataExt::ctime_nsec(meta),
        #[cfg(unix)]
        ino: std::os::unix::fs::MetadataExt::ino(meta),
    });
}

fn fingerprint_dir(path: &Path) -> Option<DirFingerprint> {
    let canonical_path = fs::canonicalize(path).ok()?;
    let mut files = Vec::new();
    for entry in fs::read_dir(&canonical_path).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "table.lock" || name.ends_with(".flagversions") {
            continue;
        }
        let file_type = entry.file_type().ok()?;
        if file_type.is_file() {
            let meta = entry.metadata().ok()?;
            push_file_stamp(&mut files, name, &meta);
        } else if file_type.is_dir() {
            for sub in fs::read_dir(entry.path()).ok()? {
                let sub = sub.ok()?;
                let sub_name = sub.file_name().to_string_lossy().into_owned();
                if sub_name == "table.lock" {
                    continue;
                }
                if sub.file_type().ok()?.is_file() {
                    let meta = sub.metadata().ok()?;
                    push_file_stamp(&mut files, format!("{name}/{sub_name}"), &meta);
                }
            }
        }
    }
    files.sort_unstable_by(|a, b| a.rel_path.cmp(&b.rel_path));
    Some(DirFingerprint {
        canonical_path,
        files,
    })
}

pub(super) fn build_key(
    ms: &MeasurementSet,
    selection: &MsSelection,
    prior_calibration_tables: &[ApplyCalibrationTableSpec],
    parang: bool,
    mode: &PriorCalibrationMode,
) -> Option<PriorCacheKey> {
    if cfg!(feature = "solve-test-hooks") {
        return None;
    }
    if prior_calibration_tables.is_empty() {
        return None;
    }
    if matches!(mode, PriorCalibrationMode::Data) {
        return None;
    }
    let ms_path = ms.path()?;
    let ms_fp = fingerprint_dir(ms_path)?;
    let mut caltables = Vec::with_capacity(prior_calibration_tables.len());
    for spec in prior_calibration_tables {
        let fp = fingerprint_dir(&spec.path)?;
        let spec_json = serde_json::to_string(spec).ok()?;
        caltables.push((fp, spec_json));
    }
    let selection_json = serde_json::to_string(selection).ok()?;
    Some(PriorCacheKey {
        ms: ms_fp,
        caltables,
        selection_json,
        parang,
        mode_key: mode_key(mode),
    })
}

pub(super) fn try_get(key: &PriorCacheKey) -> Option<PreappliedRows> {
    let (share_input_flags, data) = global_cache()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .get(key)?;
    tracing::debug!(rows = data.len(), "solve_priors cache hit");
    Some(PreappliedRows {
        data,
        data_prior: None,
        model: None,
        polarized: false,
        share_input_flags,
    })
}

type CachedRowItem = (usize, EvaluatedApplyRow, usize);
type CachedBatchParts = Result<Vec<Option<Vec<CachedRowItem>>>, GainSolveError>;

#[allow(clippy::too_many_arguments)]
fn evaluate_prior_chunk(
    chunk: &[casa_ms::ResolvedMsSelectionRow],
    shape: [usize; 2],
    cell_len: usize,
    data_buf: &[Complex32],
    flag_buf: &[bool],
    corr_by_ddid: &HashMap<i32, Vec<i32>>,
    data_prior: &crate::execute::SolvePriorApply,
    table_count: usize,
) -> CachedBatchParts {
    let num_threads = rayon::current_num_threads().max(1);
    let par_chunk = (chunk.len() / (num_threads * 2).max(1)).clamp(16, 128);
    chunk
        .par_chunks(par_chunk)
        .enumerate()
        .map_init(
            || {
                (
                    RowGeometryCache::default(),
                    RowScratch::default(),
                    ChunkContext::new(table_count),
                )
            },
            |(geometry, scratch, ctx), (cidx, rows)| {
                let base = cidx * par_chunk;
                let mut out = Vec::with_capacity(rows.len());
                for (offset, row) in rows.iter().enumerate() {
                    let start = (base + offset) * cell_len;
                    let end = start + cell_len;
                    let correlations = &corr_by_ddid[&row.data_desc_id];
                    let corrected = data_prior
                        .correct_packed(
                            row.row_index,
                            correlations,
                            shape,
                            &data_buf[start..end],
                            &flag_buf[start..end],
                            geometry,
                            scratch,
                            ctx,
                        )
                        .map_err(|source| GainSolveError::PriorCalibrationApply {
                            source: Box::new(source),
                        })?;
                    let Some(corrected) = corrected else {
                        return Ok(None);
                    };
                    let weight_factors = match corrected.weight_factors {
                        PriorWeightFactors::None => None,
                        PriorWeightFactors::Uniform(factors) => {
                            let dim = IxDyn(&shape).f();
                            let mut expanded = Vec::with_capacity(cell_len);
                            for _ in 0..shape[1] {
                                expanded.extend_from_slice(&factors[..shape[0]]);
                            }
                            Some(
                                ArrayD::from_shape_vec(dim, expanded)
                                    .expect("expanded prior weights shape"),
                            )
                        }
                        PriorWeightFactors::Spectrum(arr) => Some(arr),
                    };
                    let wf_bytes = weight_factors
                        .as_ref()
                        .map_or(0, |a| a.len().saturating_mul(std::mem::size_of::<f32>()));
                    let row_bytes = cell_len
                        .saturating_mul(std::mem::size_of::<Complex32>() + 1)
                        .saturating_add(wf_bytes)
                        .saturating_add(128);
                    out.push((
                        row.row_index,
                        EvaluatedApplyRow {
                            corrected_data: ArrayValue::Complex32(corrected.data),
                            flags: ArrayValue::Bool(corrected.flags),
                            model_gains: None,
                            weight_factors,
                            plot_weights: None,
                        },
                        row_bytes,
                    ));
                }
                Ok(Some(out))
            },
        )
        .collect()
}

/// Evaluate a cacheable streaming `data_prior` once in parallel batches and
/// store the evaluated rows if within `MAX_ENTRY_BYTES`. Falls back cleanly to
/// the original streaming `PreappliedRows` on any unsupported layout, missing
/// row, or size cap overflow.
pub(super) fn populate_or_passthrough(
    key: PriorCacheKey,
    ms: &MeasurementSet,
    selection: &MsSelection,
    preapplied: PreappliedRows,
    control: SolveControl<'_>,
) -> Result<PreappliedRows, GainSolveError> {
    if !preapplied.data.is_empty() || preapplied.model.is_some() || preapplied.polarized {
        return Ok(preapplied);
    }
    let Some(data_prior) = preapplied.data_prior.as_ref() else {
        return Ok(preapplied);
    };
    let Ok(resolved) = resolve_casa_calibration_selection(ms, selection) else {
        return Ok(preapplied);
    };
    if resolved.selected_rows.is_empty() {
        return Ok(preapplied);
    }
    let mut corr_by_ddid: HashMap<i32, Vec<i32>> = HashMap::new();
    for row in &resolved.selected_rows {
        if let std::collections::hash_map::Entry::Vacant(entry) =
            corr_by_ddid.entry(row.data_desc_id)
        {
            let Ok(corr) = correlation_types_for_ddid(ms, row.data_desc_id) else {
                return Ok(preapplied);
            };
            entry.insert(corr);
        }
    }
    let Ok(data_col) = ms.main_table().column_accessor("DATA") else {
        return Ok(preapplied);
    };
    let Ok(flag_col) = ms.main_table().column_accessor("FLAG") else {
        return Ok(preapplied);
    };
    let mut data_session = TileReadSession::new();
    let mut flag_session = TileReadSession::new();
    let mut data_buf = Vec::<Complex32>::new();
    let mut flag_buf = Vec::<bool>::new();
    let mut row_indices = Vec::with_capacity(POPULATE_BATCH_ROWS);
    let mut cached_rows: HashMap<usize, EvaluatedApplyRow> =
        HashMap::with_capacity(resolved.selected_rows.len());
    let mut total_bytes = 0usize;
    let table_count = data_prior.table_count();

    for chunk in resolved.selected_rows.chunks(POPULATE_BATCH_ROWS) {
        control.check()?;
        row_indices.clear();
        row_indices.extend(chunk.iter().map(|r| r.row_index));
        let Ok(shapes) = data_col.array_shapes_uncached(&row_indices) else {
            return Ok(preapplied);
        };
        let Some(Some(first_shape)) = shapes.first() else {
            return Ok(preapplied);
        };
        if first_shape.len() != 2
            || first_shape.contains(&0)
            || shapes.iter().any(|s| s.as_ref() != Some(first_shape))
        {
            return Ok(preapplied);
        }
        let shape = [first_shape[0], first_shape[1]];
        let cell_len = match shape[0].checked_mul(shape[1]) {
            Some(len) => len,
            None => return Ok(preapplied),
        };
        let expected_len = match cell_len.checked_mul(chunk.len()) {
            Some(len) => len,
            None => return Ok(preapplied),
        };
        let Ok(Some(d_shape)) = data_col
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &row_indices,
                0,
                shape[1],
                SelectedArray2DCellsMut::RowChannelComplex32(&mut data_buf),
                &mut data_session,
            )
        else {
            return Ok(preapplied);
        };
        let Ok(Some(f_shape)) = flag_col
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &row_indices,
                0,
                shape[1],
                SelectedArray2DCellsMut::RowChannelBool(&mut flag_buf),
                &mut flag_session,
            )
        else {
            return Ok(preapplied);
        };
        if d_shape.axis0_count != shape[0]
            || d_shape.channel_count != shape[1]
            || f_shape.axis0_count != shape[0]
            || f_shape.channel_count != shape[1]
            || data_buf.len() != expected_len
            || flag_buf.len() != expected_len
        {
            return Ok(preapplied);
        }
        let min_batch_bytes = expected_len.saturating_mul(std::mem::size_of::<Complex32>() + 1);
        if total_bytes.saturating_add(min_batch_bytes) > MAX_ENTRY_BYTES {
            return Ok(preapplied);
        }

        let batch_parts = evaluate_prior_chunk(
            chunk,
            shape,
            cell_len,
            &data_buf,
            &flag_buf,
            &corr_by_ddid,
            data_prior,
            table_count,
        )?;
        for part in batch_parts {
            let Some(rows_out) = part else {
                return Ok(preapplied);
            };
            for (row_index, eval, row_bytes) in rows_out {
                total_bytes = total_bytes.saturating_add(row_bytes);
                if total_bytes > MAX_ENTRY_BYTES {
                    return Ok(preapplied);
                }
                cached_rows.insert(row_index, eval);
            }
        }
    }

    let share_input_flags = preapplied.share_input_flags;
    let returned = cached_rows.clone();
    tracing::debug!(
        rows = cached_rows.len(),
        bytes = total_bytes,
        "solve_priors cache populated"
    );
    global_cache()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .insert(key, share_input_flags, cached_rows, total_bytes);
    Ok(PreappliedRows {
        data: returned,
        data_prior: None,
        model: None,
        polarized: false,
        share_input_flags,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_ignores_lock_and_detects_file_mutation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_file = dir.path().join("table.dat");
        let lock_file = dir.path().join("table.lock");
        let sub_dir = dir.path().join("SPECTRAL_WINDOW");
        fs::create_dir_all(&sub_dir).expect("mkdir");
        let sub_file = sub_dir.join("table.dat");
        fs::write(&data_file, b"abc").expect("write");
        fs::write(&sub_file, b"spw").expect("write");
        let fp1 = fingerprint_dir(dir.path()).expect("fp1");
        fs::write(&lock_file, b"lock").expect("write lock");
        let fp2 = fingerprint_dir(dir.path()).expect("fp2");
        assert_eq!(fp1, fp2, "table.lock must not invalidate cache");
        fs::write(&sub_file, b"spw-updated").expect("update subtable");
        let fp3 = fingerprint_dir(dir.path()).expect("fp3");
        assert_ne!(fp1, fp3, "subtable mutation must invalidate cache");
    }

    #[test]
    fn cache_evicts_lru_and_rejects_oversized_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join("table.dat"), b"x").expect("write");
        let fp = fingerprint_dir(dir.path()).expect("fp");
        let make_key = |id: usize| PriorCacheKey {
            ms: fp.clone(),
            caltables: Vec::new(),
            selection_json: format!("{{\"id\":{id}}}"),
            parang: false,
            mode_key: "Gain:false:false:false".to_string(),
        };
        let mut cache = PriorCache::default();
        for id in 0..MAX_ENTRIES {
            cache.insert(make_key(id), false, HashMap::new(), 1024);
        }
        assert!(cache.get(&make_key(0)).is_some());
        cache.insert(make_key(MAX_ENTRIES), false, HashMap::new(), 1024);
        assert!(
            cache.get(&make_key(0)).is_some(),
            "LRU key 0 was just touched"
        );
        assert!(cache.get(&make_key(1)).is_none(), "key 1 should be evicted");
        cache.insert(make_key(99), false, HashMap::new(), MAX_ENTRY_BYTES + 1);
        assert!(cache.get(&make_key(99)).is_none());
    }
}
