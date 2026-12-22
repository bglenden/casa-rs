// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded cross-call cache for streaming prior calibration evaluations.
//!
//! Invalidated conservatively on any change to MS metadata/data files,
//! caltable files, selection, `parang`, or prior solve boundary.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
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
/// Row batch size upper bound used when populating a cacheable prior evaluation.
const POPULATE_BATCH_ROWS: usize = 4096;
/// Maximum transient `DATA` + `FLAG` read slab allocated per populate batch (32 MiB).
const MAX_POPULATE_BATCH_BYTES: usize = 32 * 1024 * 1024;
/// Conservative fixed overhead per cached row (`EvaluatedApplyRow`, `ArrayD`
/// headers, and `HashMap` bucket storage).
const ROW_OVERHEAD_BYTES: usize = 240;
/// Maximum directory recursion depth when fingerprinting MS/caltable trees.
const MAX_FINGERPRINT_DEPTH: usize = 32;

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
    symlink_target: Option<PathBuf>,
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
    write_epoch: u64,
}

struct CacheEntry {
    key: PriorCacheKey,
    bytes: usize,
    share_input_flags: bool,
    rows: Arc<HashMap<usize, EvaluatedApplyRow>>,
}

#[derive(Default)]
struct PriorCache {
    entries: VecDeque<CacheEntry>,
    total_bytes: usize,
}

impl PriorCache {
    fn get(
        &mut self,
        key: &PriorCacheKey,
    ) -> Option<(bool, Arc<HashMap<usize, EvaluatedApplyRow>>)> {
        let pos = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(pos)?;
        let result = (entry.share_input_flags, Arc::clone(&entry.rows));
        self.entries.push_back(entry);
        Some(result)
    }

    fn insert(
        &mut self,
        key: PriorCacheKey,
        share_input_flags: bool,
        rows: Arc<HashMap<usize, EvaluatedApplyRow>>,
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

#[derive(Clone, PartialEq, Eq, Hash)]
struct DirId(#[cfg(unix)] (u64, u64), #[cfg(not(unix))] PathBuf);

#[cfg(unix)]
fn dir_id(_path: &Path, meta: &fs::Metadata) -> Option<DirId> {
    use std::os::unix::fs::MetadataExt;
    Some(DirId((meta.dev(), meta.ino())))
}

#[cfg(not(unix))]
fn dir_id(path: &Path, _meta: &fs::Metadata) -> Option<DirId> {
    fs::canonicalize(path).ok().map(DirId)
}

fn push_file_stamp(
    files: &mut Vec<FileStamp>,
    rel_path: String,
    meta: &fs::Metadata,
    symlink_target: Option<PathBuf>,
) {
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
        symlink_target,
    });
}

fn walk_fingerprint_dir(
    dir: &Path,
    rel_prefix: &str,
    depth: usize,
    visited_ancestors: &mut HashSet<DirId>,
    files: &mut Vec<FileStamp>,
) -> Option<()> {
    if depth > MAX_FINGERPRINT_DEPTH {
        return None;
    }
    for entry in fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "table.lock" || name.ends_with(".flagversions") {
            continue;
        }
        let rel = if rel_prefix.is_empty() {
            name
        } else {
            format!("{rel_prefix}/{name}")
        };
        let entry_path = entry.path();
        let file_type = entry.file_type().ok()?;
        if file_type.is_symlink() {
            let link_meta = fs::symlink_metadata(&entry_path).ok()?;
            let target = fs::read_link(&entry_path).ok()?;
            push_file_stamp(files, rel.clone(), &link_meta, Some(target));
            if let Ok(target_meta) = fs::metadata(&entry_path) {
                if target_meta.is_file() {
                    push_file_stamp(files, format!("{rel}\0target"), &target_meta, None);
                } else if target_meta.is_dir() {
                    let id = dir_id(&entry_path, &target_meta)?;
                    if visited_ancestors.insert(id.clone()) {
                        let walked = walk_fingerprint_dir(
                            &entry_path,
                            &rel,
                            depth + 1,
                            visited_ancestors,
                            files,
                        );
                        visited_ancestors.remove(&id);
                        walked?;
                    }
                }
            }
        } else if file_type.is_file() {
            let meta = entry.metadata().ok()?;
            push_file_stamp(files, rel, &meta, None);
        } else if file_type.is_dir() {
            let meta = entry.metadata().ok()?;
            let id = dir_id(&entry_path, &meta)?;
            if visited_ancestors.insert(id.clone()) {
                let walked =
                    walk_fingerprint_dir(&entry_path, &rel, depth + 1, visited_ancestors, files);
                visited_ancestors.remove(&id);
                walked?;
            }
        }
    }
    Some(())
}

fn fingerprint_dir(path: &Path) -> Option<DirFingerprint> {
    let canonical_path = fs::canonicalize(path).ok()?;
    let root_meta = fs::metadata(&canonical_path).ok()?;
    let root_id = dir_id(&canonical_path, &root_meta)?;
    let mut visited = HashSet::new();
    visited.insert(root_id);
    let mut files = Vec::new();
    walk_fingerprint_dir(&canonical_path, "", 0, &mut visited, &mut files)?;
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
    build_key_unchecked(ms, selection, prior_calibration_tables, parang, mode)
}

fn build_key_unchecked(
    ms: &MeasurementSet,
    selection: &MsSelection,
    prior_calibration_tables: &[ApplyCalibrationTableSpec],
    parang: bool,
    mode: &PriorCalibrationMode,
) -> Option<PriorCacheKey> {
    if prior_calibration_tables.is_empty() {
        return None;
    }
    if matches!(mode, PriorCalibrationMode::Data) {
        return None;
    }
    let write_epoch = casa_tables::write_epoch();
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
        write_epoch,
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

fn estimate_min_row_bytes(cell_len: usize) -> usize {
    cell_len
        .saturating_mul(std::mem::size_of::<Complex32>() + 1)
        .saturating_add(ROW_OVERHEAD_BYTES)
}

fn estimate_min_rows_bytes(cell_len: usize, rows: usize) -> usize {
    estimate_min_row_bytes(cell_len).saturating_mul(rows)
}

fn populate_batch_rows_for_cell(cell_len: usize) -> usize {
    let slab_row_bytes = cell_len
        .saturating_mul(std::mem::size_of::<Complex32>() + 1)
        .max(1);
    (MAX_POPULATE_BATCH_BYTES / slab_row_bytes).clamp(1, POPULATE_BATCH_ROWS)
}

fn estimate_selection_budget(
    ms: &MeasurementSet,
    selected_rows: &[casa_ms::ResolvedMsSelectionRow],
    corr_by_ddid: &HashMap<i32, Vec<i32>>,
) -> Option<(usize, usize)> {
    let spw = ms.spectral_window().ok()?;
    let mut chan_by_spw: HashMap<i32, usize> = HashMap::new();
    let mut total_min_bytes = 0usize;
    let mut max_cell_len = 0usize;
    for row in selected_rows {
        let n_corr = corr_by_ddid.get(&row.data_desc_id)?.len();
        let n_chan = match chan_by_spw.get(&row.spectral_window_id).copied() {
            Some(n) => n,
            None => {
                let spw_row = usize::try_from(row.spectral_window_id).ok()?;
                let n = usize::try_from(spw.num_chan(spw_row).ok()?).ok()?;
                chan_by_spw.insert(row.spectral_window_id, n);
                n
            }
        };
        let cell_len = n_corr.checked_mul(n_chan)?;
        max_cell_len = max_cell_len.max(cell_len);
        total_min_bytes = total_min_bytes.saturating_add(estimate_min_row_bytes(cell_len));
    }
    Some((total_min_bytes, max_cell_len))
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
                    let row_bytes = estimate_min_row_bytes(cell_len).saturating_add(wf_bytes);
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
    if resolved
        .selected_rows
        .len()
        .saturating_mul(ROW_OVERHEAD_BYTES)
        > MAX_ENTRY_BYTES
    {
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
    let initial_batch_rows =
        match estimate_selection_budget(ms, &resolved.selected_rows, &corr_by_ddid) {
            Some((est_bytes, _)) if est_bytes > MAX_ENTRY_BYTES => return Ok(preapplied),
            Some((_, max_cell_len)) => populate_batch_rows_for_cell(max_cell_len),
            None => POPULATE_BATCH_ROWS,
        };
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
    let mut row_indices = Vec::with_capacity(initial_batch_rows);
    let mut cached_rows: HashMap<usize, EvaluatedApplyRow> =
        HashMap::with_capacity(resolved.selected_rows.len());
    let mut total_bytes = 0usize;
    let table_count = data_prior.table_count();

    for outer_chunk in resolved.selected_rows.chunks(initial_batch_rows) {
        control.check()?;
        row_indices.clear();
        row_indices.extend(outer_chunk.iter().map(|r| r.row_index));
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
        let outer_min_bytes = estimate_min_rows_bytes(cell_len, outer_chunk.len());
        if total_bytes.saturating_add(outer_min_bytes) > MAX_ENTRY_BYTES {
            return Ok(preapplied);
        }
        let sub_batch_rows = populate_batch_rows_for_cell(cell_len);
        for chunk in outer_chunk.chunks(sub_batch_rows) {
            control.check()?;
            let min_batch_bytes = estimate_min_rows_bytes(cell_len, chunk.len());
            if total_bytes.saturating_add(min_batch_bytes) > MAX_ENTRY_BYTES {
                return Ok(preapplied);
            }
            let expected_len = match cell_len.checked_mul(chunk.len()) {
                Some(len) => len,
                None => return Ok(preapplied),
            };
            row_indices.clear();
            row_indices.extend(chunk.iter().map(|r| r.row_index));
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
    }

    let share_input_flags = preapplied.share_input_flags;
    let cached_rows = Arc::new(cached_rows);
    tracing::debug!(
        rows = cached_rows.len(),
        bytes = total_bytes,
        "solve_priors cache populated"
    );
    if casa_tables::write_epoch() == key.write_epoch {
        global_cache()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(
                key,
                share_input_flags,
                Arc::clone(&cached_rows),
                total_bytes,
            );
    }
    Ok(PreappliedRows {
        data: cached_rows,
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
        let make_key = |id: usize, epoch: u64| PriorCacheKey {
            ms: fp.clone(),
            caltables: Vec::new(),
            selection_json: format!("{{\"id\":{id}}}"),
            parang: false,
            mode_key: "Gain:false:false:false".to_string(),
            write_epoch: epoch,
        };
        let mut cache = PriorCache::default();
        for id in 0..MAX_ENTRIES {
            cache.insert(make_key(id, 0), false, Arc::new(HashMap::new()), 1024);
        }
        assert!(cache.get(&make_key(0, 0)).is_some());
        cache.insert(
            make_key(MAX_ENTRIES, 0),
            false,
            Arc::new(HashMap::new()),
            1024,
        );
        assert!(
            cache.get(&make_key(0, 0)).is_some(),
            "LRU key 0 was just touched"
        );
        assert!(
            cache.get(&make_key(1, 0)).is_none(),
            "key 1 should be evicted"
        );
        cache.insert(
            make_key(99, 0),
            false,
            Arc::new(HashMap::new()),
            MAX_ENTRY_BYTES + 1,
        );
        assert!(cache.get(&make_key(99, 0)).is_none());
    }

    #[test]
    fn fingerprint_detects_depth4_and_symlink_mutations_and_handles_cycles() {
        let dir = tempfile::tempdir().expect("tempdir");
        let deep = dir.path().join("dataset").join("DATA").join("c").join("0");
        fs::create_dir_all(&deep).expect("mkdir depth 4");
        let chunk = deep.join("0");
        fs::write(&chunk, b"v1").expect("write depth-4 chunk");

        let fp1 = fingerprint_dir(dir.path()).expect("fp1");
        fs::write(&chunk, b"v2-longer").expect("mutate depth-4 chunk");
        let fp2 = fingerprint_dir(dir.path()).expect("fp2");
        assert_ne!(
            fp1, fp2,
            "nested depth-4 file edit (MSv4 Zarr layout) must invalidate cache"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let ext = tempfile::tempdir().expect("external target dir");
            let ext_file = ext.path().join("chunk.bin");
            fs::write(&ext_file, b"ext-v1").expect("write external");
            let link_path = dir.path().join("linked_sub");
            symlink(ext.path(), &link_path).expect("symlink dir");
            // Symlink cycle pointing back to the root must terminate cleanly.
            let cycle_path = deep.join("loop_back");
            symlink(dir.path(), &cycle_path).expect("symlink cycle");

            let fp_linked_1 = fingerprint_dir(dir.path()).expect("fp with symlink and cycle");
            fs::write(&ext_file, b"ext-v2-changed").expect("mutate symlink target file");
            let fp_linked_2 = fingerprint_dir(dir.path()).expect("fp after target edit");
            assert_ne!(
                fp_linked_1, fp_linked_2,
                "mutation through symlinked directory must invalidate cache"
            );

            let ext2 = tempfile::tempdir().expect("external target dir 2");
            fs::write(ext2.path().join("chunk.bin"), b"ext-v2-changed").expect("write ext2");
            fs::remove_file(&link_path).expect("unlink");
            symlink(ext2.path(), &link_path).expect("repoint symlink");
            let fp_linked_3 = fingerprint_dir(dir.path()).expect("fp after symlink repoint");
            assert_ne!(
                fp_linked_2, fp_linked_3,
                "repointing symlink target must invalidate cache"
            );
        }
    }

    #[test]
    fn write_epoch_bump_invalidates_cache_with_unchanged_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join("table.dat"), b"stable").expect("write");
        let fp = fingerprint_dir(dir.path()).expect("fp");
        let epoch_before = casa_tables::write_epoch();
        let key_before = PriorCacheKey {
            ms: fp.clone(),
            caltables: Vec::new(),
            selection_json: "{}".to_string(),
            parang: false,
            mode_key: "Gain:false:false:false".to_string(),
            write_epoch: epoch_before,
        };
        let mut cache = PriorCache::default();
        let rows = Arc::new(HashMap::new());
        cache.insert(key_before.clone(), false, Arc::clone(&rows), 1024);
        assert!(cache.get(&key_before).is_some());

        casa_tables::bump_write_epoch();
        let epoch_after = casa_tables::write_epoch();
        assert!(epoch_after > epoch_before);
        let key_after = PriorCacheKey {
            ms: fp,
            write_epoch: epoch_after,
            ..key_before
        };
        assert!(
            cache.get(&key_after).is_none(),
            "bump_write_epoch must invalidate cache even when files and mtime are unchanged"
        );

        // Verify an actual casa-tables disk save advances write_epoch automatically.
        let tbl_path = dir.path().join("epoch_check.table");
        let schema = casa_tables::TableSchema::new(vec![casa_tables::ColumnSchema::scalar(
            "ID",
            casa_core::PrimitiveType::Int32,
        )])
        .expect("schema");
        let table = casa_tables::Table::with_schema(schema);
        let before_save = casa_tables::write_epoch();
        table
            .save(casa_tables::TableOptions::new(&tbl_path))
            .expect("save table");
        assert!(
            casa_tables::write_epoch() > before_save,
            "Table::save must advance casa_tables::write_epoch"
        );
    }

    #[test]
    fn cache_hit_shares_arc_without_cloning() {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::write(dir.path().join("table.dat"), b"x").expect("write");
        let fp = fingerprint_dir(dir.path()).expect("fp");
        let key = PriorCacheKey {
            ms: fp,
            caltables: Vec::new(),
            selection_json: "{}".to_string(),
            parang: false,
            mode_key: "Bandpass:false:false".to_string(),
            write_epoch: casa_tables::write_epoch(),
        };
        let mut map = HashMap::new();
        map.insert(
            0,
            EvaluatedApplyRow {
                corrected_data: ArrayValue::Complex32(
                    ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![Complex32::new(1.0, 0.0); 4])
                        .unwrap(),
                ),
                flags: ArrayValue::Bool(
                    ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![false; 4]).unwrap(),
                ),
                model_gains: None,
                weight_factors: None,
                plot_weights: None,
            },
        );
        let stored = Arc::new(map);
        let mut cache = PriorCache::default();
        cache.insert(key.clone(), true, Arc::clone(&stored), 1024);
        let (share1, hit1) = cache.get(&key).expect("first hit");
        let (share2, hit2) = cache.get(&key).expect("second hit");
        assert!(share1 && share2);
        assert!(Arc::ptr_eq(&stored, &hit1));
        assert!(Arc::ptr_eq(&hit1, &hit2));
    }

    #[test]
    fn pre_admission_estimates_use_240_byte_overhead_and_bound_batch_slabs() {
        assert_eq!(estimate_min_row_bytes(0), 240);
        assert_eq!(estimate_min_row_bytes(10), 10 * 9 + 240);
        // Huge channel count (4 corr x 16384 chan = 65536 samples -> 589,824 B/row):
        // 4096 rows exceeds MAX_ENTRY_BYTES (~2.25 GiB) and per-batch rows are capped
        // so transient slab allocation stays <= 32 MiB.
        let wide_cell = 4 * 16_384;
        assert!(estimate_min_rows_bytes(wide_cell, POPULATE_BATCH_ROWS) > MAX_ENTRY_BYTES);
        let wide_batch = populate_batch_rows_for_cell(wide_cell);
        assert!(wide_batch < POPULATE_BATCH_ROWS);
        assert!(
            wide_batch * wide_cell * (std::mem::size_of::<Complex32>() + 1)
                <= MAX_POPULATE_BATCH_BYTES
        );
        // Normal narrow channel count (4 corr x 64 chan) keeps full 4096-row batches.
        assert_eq!(populate_batch_rows_for_cell(4 * 64), POPULATE_BATCH_ROWS);
        // Oversized row count with small cells is still bounded by 240 B/row overhead.
        let many_rows = MAX_ENTRY_BYTES / ROW_OVERHEAD_BYTES + 1;
        assert!(estimate_min_rows_bytes(1, many_rows) > MAX_ENTRY_BYTES);
    }
}
