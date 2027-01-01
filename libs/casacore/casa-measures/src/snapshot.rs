// SPDX-License-Identifier: LGPL-3.0-or-later
//! Create and verify the independently distributed CASA measures snapshot.

use std::ffi::OsString;
use std::fs;
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{
    INSTALLED_PROVENANCE_FILE, MeasuresDataError, PACKAGED_SNAPSHOT_PATHS, REQUIRED_NONEMPTY_DIRS,
    REQUIRED_RELATIVE_PATHS, SnapshotProvenance, configured_measures_path, default_measures_path,
    measures_tree_complete,
};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tar::{Archive, Builder};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

const SNAPSHOT_MANIFEST_JSON: &str = include_str!("../data/casa-measures-runtime.provenance.json");
static SNAPSHOT_MANIFEST: OnceLock<Result<SnapshotManifest, String>> = OnceLock::new();
static STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Serialize, Deserialize)]
struct SnapshotManifest {
    #[serde(flatten)]
    provenance: SnapshotProvenance,
    archive_size_bytes: u64,
    archive_sha256: String,
}

fn packaged_manifest() -> Result<&'static SnapshotManifest, MeasuresDataError> {
    match SNAPSHOT_MANIFEST.get_or_init(|| {
        serde_json::from_str(SNAPSHOT_MANIFEST_JSON).map_err(|error| error.to_string())
    }) {
        Ok(manifest) => Ok(manifest),
        Err(error) => Err(MeasuresDataError::Provenance(error.clone())),
    }
}

/// Return the release snapshot's provenance without reading its archive.
pub fn packaged_snapshot_provenance() -> Result<&'static SnapshotProvenance, MeasuresDataError> {
    Ok(&packaged_manifest()?.provenance)
}

/// Verify and install the release snapshot archive at a caller-selected destination.
///
/// Supply the gzip-compressed archive from the corresponding source release.
/// The library checks its size and SHA-256 against the packaged provenance
/// before writing any files, stages and validates the extracted CASA table
/// tree, and then installs it at `root`. Existing files at `root` may be
/// replaced. This operation performs no network I/O and does not change
/// runtime discovery settings.
///
/// # Errors
///
/// Returns an error for unreadable or mismatched archive bytes, an invalid
/// packaged manifest, a symlink or non-directory destination, or any failure
/// to extract and validate the tables or write their provenance in `root`.
pub fn install_packaged_snapshot(
    archive_path: &Path,
    root: &Path,
) -> Result<SnapshotProvenance, MeasuresDataError> {
    let manifest = packaged_manifest()?;
    let mut archive_bytes = Vec::new();
    fs::File::open(archive_path)
        .and_then(|file| {
            file.take(manifest.archive_size_bytes.saturating_add(1))
                .read_to_end(&mut archive_bytes)
        })
        .map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading {}: {error}", archive_path.display()))
        })?;
    if archive_bytes.len() as u64 != manifest.archive_size_bytes
        || archive_sha256(&archive_bytes) != manifest.archive_sha256
    {
        return Err(MeasuresDataError::Bootstrap(format!(
            "{} does not match the release snapshot size and SHA-256",
            archive_path.display()
        )));
    }

    let (parent, normalized_root) = normalize_install_target(root)?;
    let target_state = inspect_install_target(&normalized_root)?;
    fs::create_dir_all(&parent).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("creating {}: {error}", parent.display()))
    })?;

    let mut staging = TempDirGuard::create_unique(&parent, ".casa-rs-snapshot-stage")?;
    extract_gzip_tar_reader(
        archive_bytes.as_slice(),
        staging.path(),
        &archive_path.display().to_string(),
    )?;
    if !measures_tree_complete(staging.path()) {
        return Err(MeasuresDataError::Bootstrap(format!(
            "packaged snapshot extracted into {} but required tables are still missing",
            root.display()
        )));
    }
    let provenance = manifest.provenance.clone();
    let provenance_bytes = serde_json::to_vec_pretty(&provenance)
        .map_err(|error| MeasuresDataError::Provenance(error.to_string()))?;

    match target_state {
        InstallTargetState::Missing => {
            write_installed_provenance(staging.path(), &provenance_bytes)?;
            fs::rename(staging.path(), &normalized_root).map_err(|error| {
                MeasuresDataError::Bootstrap(format!(
                    "installing packaged snapshot at {}: {error}",
                    root.display()
                ))
            })?;
            staging.disarm();
        }
        InstallTargetState::EmptyDir => {
            write_installed_provenance(staging.path(), &provenance_bytes)?;
            if fs::rename(staging.path(), &normalized_root).is_ok() {
                staging.disarm();
            } else {
                let _ = fs::remove_file(staging.path().join(INSTALLED_PROVENANCE_FILE));
                overlay_tree(staging.path(), &normalized_root)?;
                write_installed_provenance_atomic(&normalized_root, &provenance_bytes)?;
            }
        }
        InstallTargetState::NonEmptyDir => {
            overlay_tree(staging.path(), &normalized_root)?;
            write_installed_provenance_atomic(&normalized_root, &provenance_bytes)?;
        }
    }

    Ok(provenance)
}

fn write_installed_provenance(root: &Path, bytes: &[u8]) -> Result<(), MeasuresDataError> {
    fs::write(root.join(INSTALLED_PROVENANCE_FILE), bytes).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("writing installed provenance: {error}"))
    })
}

fn write_installed_provenance_atomic(root: &Path, bytes: &[u8]) -> Result<(), MeasuresDataError> {
    let tmp = unique_sibling_path(root, ".casa-rs-provenance-tmp");
    if let Err(error) = fs::write(&tmp, bytes) {
        let _ = fs::remove_file(&tmp);
        return Err(MeasuresDataError::Bootstrap(format!(
            "writing installed provenance: {error}"
        )));
    }
    if let Err(error) = fs::rename(&tmp, root.join(INSTALLED_PROVENANCE_FILE)) {
        let _ = fs::remove_file(&tmp);
        return Err(MeasuresDataError::Bootstrap(format!(
            "installing provenance: {error}"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InstallTargetState {
    Missing,
    EmptyDir,
    NonEmptyDir,
}

fn normalize_install_target(root: &Path) -> Result<(PathBuf, PathBuf), MeasuresDataError> {
    if root.as_os_str().is_empty() {
        return Err(MeasuresDataError::Bootstrap(
            "snapshot destination path cannot be empty".to_string(),
        ));
    }
    let Some(name) = root.file_name() else {
        let canonical = root.canonicalize().map_err(|error| {
            MeasuresDataError::Bootstrap(format!("resolving {}: {error}", root.display()))
        })?;
        let name = canonical.file_name().ok_or_else(|| {
            MeasuresDataError::Bootstrap(format!(
                "destination {} has no parent directory",
                root.display()
            ))
        })?;
        let parent = canonical.parent().ok_or_else(|| {
            MeasuresDataError::Bootstrap(format!(
                "destination {} has no parent directory",
                root.display()
            ))
        })?;
        return Ok((parent.to_path_buf(), parent.join(name)));
    };
    let parent = match root.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        Some(_) => PathBuf::from("."),
        None => {
            return Err(MeasuresDataError::Bootstrap(format!(
                "destination {} has no parent directory",
                root.display()
            )));
        }
    };
    let normalized = if root.parent().is_some_and(|p| !p.as_os_str().is_empty()) {
        parent.join(name)
    } else {
        PathBuf::from(name)
    };
    Ok((parent, normalized))
}

fn inspect_install_target(root: &Path) -> Result<InstallTargetState, MeasuresDataError> {
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.file_type().is_symlink() => Err(MeasuresDataError::Bootstrap(format!(
            "destination {} is a symlink; pass its target directory or remove the symlink first",
            root.display()
        ))),
        Ok(meta) if !meta.is_dir() => Err(MeasuresDataError::Bootstrap(format!(
            "destination {} already exists and is not a directory",
            root.display()
        ))),
        Ok(_) => {
            let first = fs::read_dir(root)
                .and_then(|mut entries| entries.next().transpose())
                .map_err(|error| {
                    MeasuresDataError::Bootstrap(format!("reading {}: {error}", root.display()))
                })?;
            Ok(if first.is_none() {
                InstallTargetState::EmptyDir
            } else {
                InstallTargetState::NonEmptyDir
            })
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(InstallTargetState::Missing),
        Err(error) => Err(MeasuresDataError::Bootstrap(format!(
            "inspecting {}: {error}",
            root.display()
        ))),
    }
}

pub(crate) fn extract_gzip_tar_reader<R: Read>(
    reader: R,
    dest_root: &Path,
    label: &str,
) -> Result<(), MeasuresDataError> {
    let decoder = GzDecoder::new(reader);
    let mut archive = Archive::new(decoder);
    let entries = archive.entries().map_err(|error| {
        MeasuresDataError::Bootstrap(format!("reading archive entries from {label}: {error}"))
    })?;
    for entry in entries {
        let mut entry = entry.map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading archive entry from {label}: {error}"))
        })?;
        let entry_type = entry.header().entry_type();
        if !(entry_type.is_file() || entry_type.is_dir()) {
            return Err(MeasuresDataError::Bootstrap(format!(
                "refusing non-regular tar entry {entry_type:?} from {label}"
            )));
        }
        let path = entry.path().map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading entry path from {label}: {error}"))
        })?;
        let invalid_component = path
            .components()
            .any(|component| !matches!(component, Component::Normal(_) | Component::CurDir));
        let missing_file_name = entry_type.is_file()
            && !path
                .components()
                .any(|component| matches!(component, Component::Normal(_)));
        if invalid_component || missing_file_name {
            return Err(MeasuresDataError::Bootstrap(format!(
                "refusing unsafe archive path {} from {label}",
                path.display()
            )));
        }
        entry.unpack_in(dest_root).map_err(|error| {
            MeasuresDataError::Bootstrap(format!(
                "extracting {label} into {}: {error}",
                dest_root.display()
            ))
        })?;
    }
    // Drain the remaining gzip stream so flate2 reads and verifies the CRC32
    // and ISIZE trailer instead of silently accepting truncated streams.
    let mut decoder = archive.into_inner();
    io::copy(&mut decoder, &mut io::sink()).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("verifying gzip stream from {label}: {error}"))
    })?;
    Ok(())
}

fn overlay_tree(src: &Path, dest: &Path) -> Result<(), MeasuresDataError> {
    let meta = fs::symlink_metadata(src).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("inspecting {}: {error}", src.display()))
    })?;
    if meta.is_dir() {
        match fs::symlink_metadata(dest) {
            Ok(dest_meta) if dest_meta.file_type().is_symlink() || !dest_meta.is_dir() => {
                return Err(MeasuresDataError::Bootstrap(format!(
                    "refusing to extract directory over non-directory {}",
                    dest.display()
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
                fs::create_dir(dest).map_err(|error| {
                    MeasuresDataError::Bootstrap(format!("creating {}: {error}", dest.display()))
                })?;
            }
            Err(error) => {
                return Err(MeasuresDataError::Bootstrap(format!(
                    "inspecting {}: {error}",
                    dest.display()
                )));
            }
        }
        for entry in fs::read_dir(src).map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading {}: {error}", src.display()))
        })? {
            let entry = entry.map_err(|error| {
                MeasuresDataError::Bootstrap(format!("reading {}: {error}", src.display()))
            })?;
            overlay_tree(&entry.path(), &dest.join(entry.file_name()))?;
        }
    } else if meta.is_file() {
        match fs::symlink_metadata(dest) {
            Ok(dest_meta) if dest_meta.file_type().is_symlink() || dest_meta.is_dir() => {
                return Err(MeasuresDataError::Bootstrap(format!(
                    "refusing to replace symlink or directory at {}",
                    dest.display()
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(MeasuresDataError::Bootstrap(format!(
                    "inspecting {}: {error}",
                    dest.display()
                )));
            }
        }
        fs::copy(src, dest).map_err(|error| {
            MeasuresDataError::Bootstrap(format!(
                "copying {} -> {}: {error}",
                src.display(),
                dest.display()
            ))
        })?;
    } else {
        return Err(MeasuresDataError::Bootstrap(format!(
            "refusing non-regular staged entry {}",
            src.display()
        )));
    }
    Ok(())
}

struct TempDirGuard {
    path: PathBuf,
    armed: bool,
}

impl TempDirGuard {
    fn create_unique(parent: &Path, prefix: &str) -> Result<Self, MeasuresDataError> {
        for _ in 0..64 {
            let candidate = unique_sibling_path(parent, prefix);
            match fs::create_dir(&candidate) {
                Ok(()) => {
                    return Ok(Self {
                        path: candidate,
                        armed: true,
                    });
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(MeasuresDataError::Bootstrap(format!(
                        "creating {}: {error}",
                        candidate.display()
                    )));
                }
            }
        }
        Err(MeasuresDataError::Bootstrap(format!(
            "failed to create unique staging directory under {}",
            parent.display()
        )))
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if self.armed && self.path.exists() {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn unique_sibling_path(parent: &Path, prefix: &str) -> PathBuf {
    let mut name = OsString::from(prefix);
    let seq = STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
    name.push(format!(
        "-{}-{}-{seq}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    parent.join(name)
}

fn archive_sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Candidate runtime roots suitable for packaging.
pub fn runtime_root_candidates() -> Vec<PathBuf> {
    let mut candidates = Vec::new();

    if let Some(path) = configured_measures_path() {
        candidates.push(path);
    }
    if let Ok(path) = default_measures_path() {
        candidates.push(path);
    }

    candidates
}

/// Validate that `root` contains the required CASA-table runtime subset.
pub fn validate_runtime_root(root: &Path) -> Result<(), String> {
    for relative in REQUIRED_RELATIVE_PATHS {
        let path = root.join(relative);
        if !path.is_file() {
            return Err(format!("missing required file {}", path.display()));
        }
    }

    for relative in REQUIRED_NONEMPTY_DIRS {
        let path = root.join(relative);
        let nonempty = path
            .read_dir()
            .map(|mut entries| matches!(entries.next(), Some(Ok(_))))
            .unwrap_or(false);
        if !path.is_dir() || !nonempty {
            return Err(format!(
                "required directory {} is missing or empty",
                path.display()
            ));
        }
    }

    Ok(())
}

/// Package the configured fallback snapshot archive and provenance JSON.
pub fn create_packaged_snapshot(
    runtime_root: &Path,
    archive_path: &Path,
    provenance_path: &Path,
) -> Result<(), String> {
    validate_runtime_root(runtime_root)?;

    let provenance = crate::SnapshotProvenance {
        generated_at_utc: OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .map_err(|error| error.to_string())?,
        casarundata_version: required_manifest_value(&runtime_root.join("readme.txt"), "version")?,
        measures_version: required_manifest_value(
            &runtime_root.join("geodetic/readme.txt"),
            "version",
        )?,
        measures_site: required_manifest_value(&runtime_root.join("geodetic/readme.txt"), "site")?,
        included_paths: PACKAGED_SNAPSHOT_PATHS
            .iter()
            .map(|path| (*path).to_string())
            .collect(),
    };

    ensure_parent_dir(archive_path)?;
    ensure_parent_dir(provenance_path)?;

    let archive_parent = non_empty_parent(archive_path);
    let archive_tmp = unique_sibling_path(&archive_parent, ".casa-rs-snapshot-archive");
    let write_result = (|| -> Result<(u64, String), String> {
        let archive_file = fs::File::create(&archive_tmp).map_err(|error| error.to_string())?;
        let encoder = GzEncoder::new(HashingWriter::new(archive_file), Compression::default());
        let mut builder = Builder::new(encoder);
        for relative in PACKAGED_SNAPSHOT_PATHS {
            let path = runtime_root.join(relative);
            append_snapshot_path(&mut builder, runtime_root, &path)?;
        }
        let hashing = builder
            .into_inner()
            .and_then(GzEncoder::finish)
            .map_err(|error| error.to_string())?;
        Ok(hashing.finish())
    })();
    let (archive_size_bytes, archive_hash) = match write_result {
        Ok(result) => result,
        Err(error) => {
            let _ = fs::remove_file(&archive_tmp);
            return Err(error);
        }
    };

    let manifest = SnapshotManifest {
        provenance,
        archive_size_bytes,
        archive_sha256: archive_hash,
    };
    let provenance_json =
        serde_json::to_string_pretty(&manifest).map_err(|error| error.to_string())?;
    let prov_parent = non_empty_parent(provenance_path);
    let prov_tmp = unique_sibling_path(&prov_parent, ".casa-rs-snapshot-prov");
    if let Err(error) = fs::write(&prov_tmp, provenance_json) {
        let _ = fs::remove_file(&archive_tmp);
        let _ = fs::remove_file(&prov_tmp);
        return Err(error.to_string());
    }
    if let Err(error) = fs::rename(&archive_tmp, archive_path) {
        let _ = fs::remove_file(&archive_tmp);
        let _ = fs::remove_file(&prov_tmp);
        return Err(error.to_string());
    }
    if let Err(error) = fs::rename(&prov_tmp, provenance_path) {
        let _ = fs::remove_file(&prov_tmp);
        return Err(error.to_string());
    }
    Ok(())
}

fn ensure_parent_dir(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn non_empty_parent(path: &Path) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

struct HashingWriter<W> {
    inner: W,
    hasher: Sha256,
    bytes: u64,
}

impl<W> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes: 0,
        }
    }

    fn finish(self) -> (u64, String) {
        (self.bytes, format!("{:x}", self.hasher.finalize()))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn append_snapshot_path<W: Write>(
    builder: &mut Builder<GzEncoder<W>>,
    runtime_root: &Path,
    path: &Path,
) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path).map_err(|error| error.to_string())?;
    if metadata.file_type().is_symlink() {
        return Err(format!("refusing symlink {}", path.display()));
    }
    if metadata.is_dir() {
        let mut entries = Vec::new();
        for entry in fs::read_dir(path).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            entries.push(entry);
        }
        entries.sort_by_key(fs::DirEntry::file_name);
        for entry in entries {
            append_snapshot_path(builder, runtime_root, &entry.path())?;
        }
        return Ok(());
    }
    if !metadata.is_file() {
        return Err(format!("refusing non-regular file {}", path.display()));
    }

    let relative = path
        .strip_prefix(runtime_root)
        .map_err(|error| error.to_string())?;
    if relative
        .file_name()
        .is_some_and(|name| matches!(name.to_str(), Some("table.lock" | "data_update.lock")))
    {
        return Ok(());
    }

    builder
        .append_path_with_name(path, relative)
        .map_err(|error| error.to_string())
}

fn read_manifest_value(path: &Path, key: &str) -> Option<String> {
    let content = fs::read_to_string(path).ok()?;
    content.lines().find_map(|line| {
        let (found_key, value) = line.split_once(':')?;
        (found_key.trim() == key).then(|| value.trim().to_string())
    })
}

fn required_manifest_value(path: &Path, key: &str) -> Result<String, String> {
    read_manifest_value(path, key)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("missing required provenance {key:?} in {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::ENV_LOCK;
    use flate2::read::GzDecoder;
    use std::fs;
    use std::path::Path;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tar::{Archive, EntryType, Header};

    fn write_file(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, contents).unwrap();
    }

    fn temp_root(name: &str) -> std::path::PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("{name}-{}-{stamp}-{seq}", std::process::id()))
    }

    fn write_runtime_root(
        root: &Path,
        include_all_required_files: bool,
        include_horizon_file: bool,
    ) {
        write_file(&root.join("readme.txt"), "version: 1.2.3\n");
        write_file(
            &root.join("geodetic/readme.txt"),
            "version: 4.5.6\nsite: TEST_SITE\n",
        );

        for relative in REQUIRED_RELATIVE_PATHS {
            if include_all_required_files || *relative != "ephemerides/Sources/table.dat" {
                write_file(&root.join(relative), "table");
            }
        }

        if include_horizon_file {
            write_file(
                &root.join("ephemerides/JPL-Horizons/nested/keep.txt"),
                "kept",
            );
            write_file(&root.join("geodetic/table.lock"), "skip");
            write_file(&root.join("ephemerides/DE405/data_update.lock"), "skip");
        }
    }

    #[test]
    fn runtime_root_candidates_include_configured_and_home_paths() {
        let _guard = ENV_LOCK.lock().unwrap();

        let tmp = temp_root("casa-measures-tools-root-candidates");
        fs::create_dir_all(&tmp).unwrap();
        let measures = tmp.join("measures");
        let home = tmp.join("home");

        let old_measures = std::env::var_os("CASA_RS_MEASURESPATH");
        let old_home = std::env::var_os("HOME");

        unsafe {
            std::env::set_var("CASA_RS_MEASURESPATH", &measures);
            std::env::set_var("HOME", &home);
        }

        let candidates = runtime_root_candidates();
        assert_eq!(candidates, vec![measures.clone(), home.join(".casa/data")]);

        unsafe {
            match old_measures {
                Some(value) => std::env::set_var("CASA_RS_MEASURESPATH", value),
                None => std::env::remove_var("CASA_RS_MEASURESPATH"),
            }
            match old_home {
                Some(value) => std::env::set_var("HOME", value),
                None => std::env::remove_var("HOME"),
            }
        }
    }

    #[test]
    fn validate_runtime_root_reports_missing_required_files() {
        let root = temp_root("casa-measures-tools-missing-file");
        fs::create_dir_all(&root).unwrap();
        write_runtime_root(&root, false, false);

        let error = validate_runtime_root(&root).unwrap_err();
        assert!(
            error.contains("missing required file"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn validate_runtime_root_reports_empty_required_directories() {
        let root = temp_root("casa-measures-tools-empty-dir");
        fs::create_dir_all(&root).unwrap();
        write_runtime_root(&root, true, false);

        let error = validate_runtime_root(&root).unwrap_err();
        assert!(
            error.contains("missing or empty"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn create_packaged_snapshot_writes_archive_and_provenance() {
        let root = temp_root("casa-measures-tools-snapshot");
        fs::create_dir_all(&root).unwrap();
        write_runtime_root(&root, true, true);

        let archive_path = root.join("snapshot.tar.gz");
        let provenance_path = root.join("snapshot.provenance.json");
        create_packaged_snapshot(&root, &archive_path, &provenance_path).unwrap();

        let archive_file = fs::File::open(&archive_path).unwrap();
        let mut archive = Archive::new(GzDecoder::new(archive_file));
        let mut names = Vec::new();
        for entry in archive.entries().unwrap() {
            let entry = entry.unwrap();
            names.push(entry.path().unwrap().to_string_lossy().to_string());
        }

        assert!(names.contains(&"readme.txt".to_string()));
        assert!(names.contains(&"geodetic/readme.txt".to_string()));
        assert!(names.contains(&"ephemerides/JPL-Horizons/nested/keep.txt".to_string()));
        assert!(!names.iter().any(|name| name.ends_with("table.lock")));
        assert!(!names.iter().any(|name| name.ends_with("data_update.lock")));

        let provenance: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&provenance_path).unwrap()).unwrap();
        assert_eq!(provenance["casarundata_version"], "1.2.3");
        assert_eq!(provenance["measures_version"], "4.5.6");
        assert_eq!(provenance["measures_site"], "TEST_SITE");
        let archive_bytes = fs::read(&archive_path).unwrap();
        assert_eq!(provenance["archive_size_bytes"], archive_bytes.len());
        assert_eq!(provenance["archive_sha256"], archive_sha256(&archive_bytes));
        assert_eq!(
            provenance["included_paths"].as_array().unwrap().len(),
            PACKAGED_SNAPSHOT_PATHS.len()
        );
    }

    #[test]
    fn ensure_parent_dir_accepts_bare_filename() {
        ensure_parent_dir(Path::new("snapshot.tar.gz")).unwrap();
        assert_eq!(
            non_empty_parent(Path::new("snapshot.tar.gz")),
            Path::new(".")
        );
    }

    #[test]
    fn create_packaged_snapshot_validates_readme_before_writing_archive() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        write_runtime_root(root, true, true);
        fs::write(root.join("readme.txt"), "no version here\n").unwrap();

        let archive_path = root.join("should-not-exist.tar.gz");
        let provenance_path = root.join("should-not-exist.json");
        assert!(create_packaged_snapshot(root, &archive_path, &provenance_path).is_err());
        assert!(!archive_path.exists());
        assert!(!provenance_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn create_packaged_snapshot_rejects_symlinks_and_install_rejects_symlink_dest() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        write_runtime_root(root, true, true);
        symlink("/etc/hosts", root.join("geodetic/escape")).unwrap();

        let archive_path = root.join("sym.tar.gz");
        let provenance_path = root.join("sym.json");
        let err = create_packaged_snapshot(root, &archive_path, &provenance_path).unwrap_err();
        assert!(err.contains("refusing symlink"), "{err}");
        assert!(!archive_path.exists());

        let target = root.join("real-dest");
        fs::create_dir_all(&target).unwrap();
        let link = root.join("link-dest");
        symlink(&target, &link).unwrap();
        let link_with_slash = PathBuf::from(format!("{}/", link.display()));
        let (_, normalized) = normalize_install_target(&link_with_slash).unwrap();
        let inspect_err = inspect_install_target(&normalized).unwrap_err();
        assert!(inspect_err.to_string().contains("symlink"), "{inspect_err}");
    }

    #[test]
    fn extract_validated_gzip_tar_rejects_symlink_traversal_and_truncated_gzip() {
        let dest = tempfile::tempdir().unwrap();

        // 1. Symlink entry rejected.
        let mut builder = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::Symlink);
        header.set_size(0);
        header.set_mode(0o777);
        builder
            .append_link(&mut header, "geodetic/escape", "/etc/passwd")
            .unwrap();
        let sym_tar = builder.into_inner().unwrap().finish().unwrap();
        assert!(extract_gzip_tar_reader(sym_tar.as_slice(), dest.path(), "sym").is_err());

        // 2. Truncated gzip stream (missing CRC32/ISIZE trailer) rejected.
        let mut builder = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        let payload = b"hello";
        let mut header = Header::new_gnu();
        header.set_size(payload.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, "readme.txt", payload.as_slice())
            .unwrap();
        let valid = builder.into_inner().unwrap().finish().unwrap();
        let truncated = &valid[..valid.len() - 4];
        assert!(extract_gzip_tar_reader(truncated, dest.path(), "trunc").is_err());
    }
}
