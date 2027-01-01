// SPDX-License-Identifier: LGPL-3.0-or-later
//! Download and install CASA-compatible measures runtime bundles.
//!
//! This module is gated behind the `"update"` cargo feature and mirrors the
//! current CASA/casaconfig model:
//!
//! - fetch a `casarundata` tarball from the NRAO data site
//! - fetch the latest `WSRT_Measures_*.ztar` from an ASTRON/NRAO measures site
//! - overlay the measures update on top of the base tree
//! - preserve the base `geodetic/Observatories` table, matching CASA's default
//!   `measures_update` behavior

use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use casa_tables::publication::exchange_directories;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use ureq::ResponseExt;

use super::snapshot::extract_gzip_tar_reader;
use super::{
    INSTALLED_PROVENANCE_FILE, MeasuresDataError, SnapshotProvenance, configured_measures_path,
    default_measures_path,
};

/// Default `casarundata` site used by CASA.
pub const DEFAULT_CASARUNDATA_SITE: &str = "https://go.nrao.edu/casarundata/";

/// Default measures sites tried in order when looking for `WSRT_Measures_*`.
pub const DEFAULT_MEASURES_SITES: &[&str] =
    &["https://www.astron.nl/iers/", "https://go.nrao.edu/iers/"];

/// Provenance filename written into refreshed runtime trees.
pub const PROVENANCE_FILENAME: &str = "casa-rs-measures-provenance.json";

const UPDATER_MARKER: &str = ".casa-rs-measures-updater";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const INDEX_BODY_TIMEOUT: Duration = Duration::from_secs(60);
const ARCHIVE_BODY_TIMEOUT: Duration = Duration::from_secs(1800);

/// Result of a measures refresh operation.
#[derive(Debug, Clone)]
pub struct RefreshResult {
    /// Installed runtime root.
    pub path: PathBuf,
    /// Retained copy of the previous runtime, if a managed tree was replaced.
    pub previous_path: Option<PathBuf>,
    /// `casarundata` archive used for the refresh.
    pub casarundata_version: String,
    /// Measures overlay archive used for the refresh.
    pub measures_version: String,
    /// Measures site that supplied the overlay archive.
    pub measures_site: String,
}

/// Resolve the default destination directory for updating measures data.
///
/// Uses `CASA_RS_MEASURESPATH` when set and non-empty, otherwise `~/.casa/data`.
///
/// # Errors
///
/// Returns [`MeasuresDataError::RuntimePath`] if `CASA_RS_MEASURESPATH` is unset
/// or empty and `HOME` is unavailable.
pub fn default_update_path() -> Result<PathBuf, MeasuresDataError> {
    if let Some(path) = configured_measures_path() {
        return Ok(path);
    }
    default_measures_path()
}

/// Download the latest CASA-compatible runtime bundles and install them at `dest_root`.
///
/// # Errors
///
/// Returns [`MeasuresDataError::Bootstrap`] if any download, extraction,
/// completeness check, or filesystem swap fails.
pub fn refresh_measures_path(dest_root: &Path) -> Result<RefreshResult, MeasuresDataError> {
    refresh_measures_path_with_sites(dest_root, DEFAULT_CASARUNDATA_SITE, DEFAULT_MEASURES_SITES)
}

/// Download runtime bundles from explicit mirror URLs and install them at `dest_root`.
///
/// Validates `dest_root` before making network requests, follows HTTP redirects
/// on the directory indexes so archive filenames are resolved against the final
/// mirror base URL, streams the compressed tarballs directly to disk, preserves
/// the base `geodetic/Observatories` table, and installs the staged tree.
/// A nonempty destination must have been created by this updater. Refreshes
/// retain the previous tree so files added or changed locally can be recovered.
///
/// # Errors
///
/// Returns [`MeasuresDataError::Bootstrap`] if `dest_root` is invalid, no
/// matching archives are found, a download or extraction fails, required
/// measures tables are missing, or installing into `dest_root` fails.
pub fn refresh_measures_path_with_sites(
    dest_root: &Path,
    casarundata_site: &str,
    measures_sites: &[&str],
) -> Result<RefreshResult, MeasuresDataError> {
    let (parent, normalized_dest) = validate_destination(dest_root)?;
    let index_agent = build_http_agent(INDEX_BODY_TIMEOUT);
    let archive_agent = build_http_agent(ARCHIVE_BODY_TIMEOUT);

    let (resolved_data_site, casarundata_version) =
        latest_archive_name(&index_agent, casarundata_site, "casarundata-", ".tar.gz")?;
    let casarundata_url = join_url(&resolved_data_site, &casarundata_version);

    let (measures_site, measures_version) =
        find_latest_measures_archive(&index_agent, measures_sites)?;
    let measures_url = join_url(&measures_site, &measures_version);

    fs::create_dir_all(&parent).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("creating {}: {error}", parent.display()))
    })?;

    let mut staging_guard = TempDirGuard::create_unique(&parent, ".casa-rs-measures-tree")?;
    let mut observatories_guard = TempDirGuard::uncreated(unique_sibling_path(
        &parent,
        ".casa-rs-observatories-backup",
    ));

    download_and_extract_gzip_tar(&archive_agent, &casarundata_url, staging_guard.path())?;
    let staged_root = casarundata_root(staging_guard.path(), &casarundata_version);
    preserve_observatories(
        &archive_agent,
        &staged_root,
        observatories_guard.path(),
        &measures_url,
    )?;
    observatories_guard.remove_now()?;

    if !super::measures_tree_complete(&staged_root) {
        return Err(MeasuresDataError::Bootstrap(format!(
            "downloaded runtime tree at {} is missing required measures tables",
            staged_root.display()
        )));
    }

    write_provenance(
        &staged_root,
        &casarundata_version,
        &measures_version,
        &measures_site,
    )?;

    let marker = staged_root.join(UPDATER_MARKER);
    fs::write(&marker, b"Managed by the casa-rs measures updater\n").map_err(|error| {
        MeasuresDataError::Bootstrap(format!("writing {}: {error}", marker.display()))
    })?;
    let previous_path = install_staged_tree(&staged_root, &parent, &normalized_dest)?;
    if previous_path.is_some() {
        staging_guard.disarm();
    }

    Ok(RefreshResult {
        path: dest_root.to_path_buf(),
        previous_path,
        casarundata_version,
        measures_version,
        measures_site,
    })
}

fn validate_destination(dest_root: &Path) -> Result<(PathBuf, PathBuf), MeasuresDataError> {
    let Some(file_name) = dest_root.file_name() else {
        return Err(MeasuresDataError::Bootstrap(format!(
            "destination {} must name a directory path",
            dest_root.display()
        )));
    };
    if dest_root.as_os_str().is_empty() {
        return Err(MeasuresDataError::Bootstrap(format!(
            "destination {} must name a directory path",
            dest_root.display()
        )));
    }
    let parent = match dest_root.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        Some(_) => PathBuf::from("."),
        None => {
            return Err(MeasuresDataError::Bootstrap(format!(
                "destination {} has no parent directory",
                dest_root.display()
            )));
        }
    };
    // Strip trailing separators so POSIX lstat inspects the path itself rather
    // than following a symlink destination.
    let normalized = if dest_root
        .parent()
        .is_some_and(|p| !p.as_os_str().is_empty())
    {
        parent.join(file_name)
    } else {
        PathBuf::from(file_name)
    };
    destination_is_managed(&normalized)?;
    Ok((parent, normalized))
}

fn destination_is_managed(dest_root: &Path) -> Result<bool, MeasuresDataError> {
    match fs::symlink_metadata(dest_root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(MeasuresDataError::Bootstrap(format!(
                "destination {} is a symlink; pass its target directory or remove the symlink first",
                dest_root.display()
            )));
        }
        Ok(meta) if !meta.is_dir() => {
            return Err(MeasuresDataError::Bootstrap(format!(
                "destination {} already exists and is not a directory",
                dest_root.display()
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(MeasuresDataError::Bootstrap(format!(
                "inspecting {}: {error}",
                dest_root.display()
            )));
        }
    }
    let first_entry = fs::read_dir(dest_root)
        .and_then(|mut entries| entries.next().transpose())
        .map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading {}: {error}", dest_root.display()))
        })?;
    if first_entry.is_none() {
        return Ok(false);
    }
    let marker = fs::symlink_metadata(dest_root.join(UPDATER_MARKER));
    if marker.is_ok_and(|metadata| metadata.is_file()) {
        return Ok(true);
    }
    Err(MeasuresDataError::Bootstrap(format!(
        "destination {} contains data not managed by the casa-rs updater; use a new or empty directory",
        dest_root.display()
    )))
}

fn casarundata_root(staging_root: &Path, archive_name: &str) -> PathBuf {
    // NRAO archives use their versioned filename as the top-level directory.
    // Mirrors can also supply a flat tree.
    let wrapper = archive_name.strip_suffix(".tar.gz").unwrap_or(archive_name);
    let wrapped_root = staging_root.join(wrapper);
    if fs::symlink_metadata(&wrapped_root).is_ok_and(|meta| meta.is_dir()) {
        wrapped_root
    } else {
        staging_root.to_path_buf()
    }
}

fn build_http_agent(body_timeout: Duration) -> ureq::Agent {
    let config = ureq::Agent::config_builder()
        .timeout_resolve(Some(CONNECT_TIMEOUT))
        .timeout_connect(Some(CONNECT_TIMEOUT))
        .timeout_send_request(Some(CONNECT_TIMEOUT))
        .timeout_recv_response(Some(RESPONSE_TIMEOUT))
        .timeout_recv_body(Some(body_timeout))
        // Bootstrap issues only a few sequential downloads. Disabling idle
        // reuse avoids `io: Peer disconnected` against HTTP/1.0 or closing mirrors.
        .max_idle_connections(0)
        .max_idle_connections_per_host(0)
        .build();
    config.into()
}

fn find_latest_measures_archive(
    agent: &ureq::Agent,
    measures_sites: &[&str],
) -> Result<(String, String), MeasuresDataError> {
    let mut site_errors = Vec::with_capacity(measures_sites.len());
    for site in measures_sites {
        match latest_archive_name(agent, site, "WSRT_Measures_", ".ztar") {
            Ok(found) => return Ok(found),
            Err(error) => site_errors.push(format!("{site}: {error}")),
        }
    }
    Err(MeasuresDataError::Bootstrap(format!(
        "unable to find a WSRT_Measures archive in configured sites ({})",
        site_errors.join("; ")
    )))
}

fn preserve_observatories(
    agent: &ureq::Agent,
    staging_root: &Path,
    observatories_backup: &Path,
    measures_url: &str,
) -> Result<(), MeasuresDataError> {
    let observatories = staging_root.join("geodetic/Observatories");
    if fs::symlink_metadata(&observatories).is_ok_and(|meta| meta.is_dir()) {
        copy_tree(&observatories, observatories_backup)?;
    }

    download_and_extract_gzip_tar(agent, measures_url, staging_root)?;

    if fs::symlink_metadata(observatories_backup).is_ok_and(|meta| meta.is_dir()) {
        match fs::symlink_metadata(&observatories) {
            Ok(meta) if meta.is_dir() => {
                fs::remove_dir_all(&observatories).map_err(|error| {
                    MeasuresDataError::Bootstrap(format!(
                        "removing {} before restore: {error}",
                        observatories.display()
                    ))
                })?;
            }
            Ok(_) => {
                fs::remove_file(&observatories).map_err(|error| {
                    MeasuresDataError::Bootstrap(format!(
                        "removing {} before restore: {error}",
                        observatories.display()
                    ))
                })?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(MeasuresDataError::Bootstrap(format!(
                    "inspecting {} before restore: {error}",
                    observatories.display()
                )));
            }
        }
        copy_tree(observatories_backup, &observatories)?;
    }
    Ok(())
}

fn write_provenance(
    staging_root: &Path,
    casarundata_version: &str,
    measures_version: &str,
    measures_site: &str,
) -> Result<(), MeasuresDataError> {
    let generated_at_utc = OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|error| MeasuresDataError::Bootstrap(format!("formatting timestamp: {error}")))?;
    let mut included_paths = vec![
        "readme.txt".to_string(),
        "geodetic".to_string(),
        "ephemerides".to_string(),
    ];
    if staging_root.join("alma").is_dir() {
        included_paths.push("alma".to_string());
    }
    let provenance = SnapshotProvenance {
        generated_at_utc,
        casarundata_version: casarundata_version.to_string(),
        measures_version: measures_version.to_string(),
        measures_site: measures_site.to_string(),
        included_paths,
    };
    let provenance_json = serde_json::to_string_pretty(&provenance).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("serializing provenance: {error}"))
    })?;
    for filename in [PROVENANCE_FILENAME, INSTALLED_PROVENANCE_FILE] {
        let target = staging_root.join(filename);
        fs::write(&target, &provenance_json).map_err(|error| {
            MeasuresDataError::Bootstrap(format!("writing {}: {error}", target.display()))
        })?;
    }
    Ok(())
}

fn install_staged_tree(
    staged_root: &Path,
    parent: &Path,
    dest_root: &Path,
) -> Result<Option<PathBuf>, MeasuresDataError> {
    // Keep the lock file in place so all publishers lock the same inode, even
    // when the runtime directory itself changes.
    let mut lock_name = OsString::from(".");
    lock_name.push(dest_root.file_name().expect("validated destination name"));
    lock_name.push(".casa-rs-measures.lock");
    let lock_path = parent.join(lock_name);
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|error| {
            MeasuresDataError::Bootstrap(format!("opening {}: {error}", lock_path.display()))
        })?;
    lock.try_lock().map_err(|error| {
        MeasuresDataError::Bootstrap(format!("locking {}: {error}", lock_path.display()))
    })?;

    let managed = destination_is_managed(dest_root)?;
    let result = if managed {
        // The previous tree remains at the stage path, including local edits.
        exchange_directories(staged_root, dest_root)
    } else {
        // A directory rename can replace an empty directory. If another
        // writer has added files in the meantime, the rename fails safely.
        fs::rename(staged_root, dest_root)
    };
    result.map_err(|error| {
        MeasuresDataError::Bootstrap(format!(
            "installing runtime at {}: {error}",
            dest_root.display()
        ))
    })?;
    Ok(managed.then(|| staged_root.to_path_buf()))
}

fn latest_archive_name(
    agent: &ureq::Agent,
    site_url: &str,
    prefix: &str,
    suffix: &str,
) -> Result<(String, String), MeasuresDataError> {
    let (resolved_url, index) = download_index(agent, site_url)?;
    let name = select_latest_archive_name(&index, prefix, suffix).ok_or_else(|| {
        MeasuresDataError::Bootstrap(format!(
            "no archive matching {prefix}*{suffix} found at {resolved_url}"
        ))
    })?;
    Ok((resolved_url, name))
}

fn select_latest_archive_name(index: &str, prefix: &str, suffix: &str) -> Option<String> {
    let mut candidates = Vec::new();
    let mut search_start = 0usize;

    while let Some(found) = index[search_start..].find(prefix) {
        let start = search_start + found;
        let remainder = &index[start..];
        let Some(end_rel) = remainder.find(suffix) else {
            break;
        };
        let end = start + end_rel + suffix.len();
        let candidate = &index[start..end];
        if candidate.len() > prefix.len() + suffix.len()
            && !candidate.contains("..")
            && candidate
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
        {
            candidates.push(candidate.to_string());
            search_start = end;
        } else {
            search_start = start + prefix.len();
        }
    }

    candidates.sort();
    candidates.dedup();
    candidates.pop()
}

fn download_index(agent: &ureq::Agent, url: &str) -> Result<(String, String), MeasuresDataError> {
    let response = agent
        .get(url)
        .call()
        .map_err(|error| MeasuresDataError::Bootstrap(format!("downloading {url}: {error}")))?;
    let resolved_url = response.get_uri().to_string();
    let body = response
        .into_body()
        .read_to_string()
        .map_err(|error| MeasuresDataError::Bootstrap(format!("reading {url}: {error}")))?;
    Ok((resolved_url, body))
}

fn download_and_extract_gzip_tar(
    agent: &ureq::Agent,
    url: &str,
    dest_root: &Path,
) -> Result<(), MeasuresDataError> {
    let response = agent
        .get(url)
        .call()
        .map_err(|error| MeasuresDataError::Bootstrap(format!("downloading {url}: {error}")))?;
    let reader = response.into_body().into_reader();
    extract_gzip_tar_reader(reader, dest_root, url)
}

fn join_url(base: &str, name: &str) -> String {
    let base = base.split(['?', '#']).next().unwrap_or(base);
    let base = if base.ends_with('/') {
        base
    } else if let Some((prefix, last)) = base.rsplit_once('/')
        && (last.eq_ignore_ascii_case("index.html") || last.eq_ignore_ascii_case("index.htm"))
    {
        prefix
    } else {
        base
    };
    if base.ends_with('/') {
        format!("{base}{name}")
    } else {
        format!("{base}/{name}")
    }
}

fn unique_sibling_path(parent: &Path, prefix: &str) -> PathBuf {
    let mut name = OsString::from(prefix);
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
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

fn copy_tree(src: &Path, dest: &Path) -> Result<(), MeasuresDataError> {
    let meta = fs::symlink_metadata(src).map_err(|error| {
        MeasuresDataError::Bootstrap(format!("inspecting {}: {error}", src.display()))
    })?;
    if meta.file_type().is_symlink() {
        return Err(MeasuresDataError::Bootstrap(format!(
            "refusing to copy symlink {}",
            src.display()
        )));
    }
    if meta.is_dir() {
        fs::create_dir_all(dest).map_err(|error| {
            MeasuresDataError::Bootstrap(format!("creating {}: {error}", dest.display()))
        })?;
        for entry in fs::read_dir(src).map_err(|error| {
            MeasuresDataError::Bootstrap(format!("reading {}: {error}", src.display()))
        })? {
            let entry = entry.map_err(|error| {
                MeasuresDataError::Bootstrap(format!("reading {}: {error}", src.display()))
            })?;
            copy_tree(&entry.path(), &dest.join(entry.file_name()))?;
        }
    } else if meta.is_file() {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                MeasuresDataError::Bootstrap(format!("creating {}: {error}", parent.display()))
            })?;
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
            "refusing to copy non-regular file {}",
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

    fn uncreated(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn remove_now(&mut self) -> Result<(), MeasuresDataError> {
        if self.armed && self.path.exists() {
            fs::remove_dir_all(&self.path).map_err(|error| {
                MeasuresDataError::Bootstrap(format!("removing {}: {error}", self.path.display()))
            })?;
        }
        self.armed = false;
        Ok(())
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if self.armed && self.path.exists() {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use tar::{Builder, Header};

    #[cfg(unix)]
    #[test]
    fn validate_destination_rejects_symlink_even_with_trailing_slash() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("real-target");
        fs::create_dir_all(&target).unwrap();
        let link = temp.path().join("measures-link");
        symlink(&target, &link).unwrap();

        let with_slash = PathBuf::from(format!("{}/", link.display()));
        let err = validate_destination(&with_slash).unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
    }

    #[test]
    fn extract_gzip_tar_reader_rejects_truncated_gzip_trailer_and_curdir_file() {
        let dest = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        let content = b"hello";
        let mut header = Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, "readme.txt", content.as_slice())
            .unwrap();
        let valid = builder.into_inner().unwrap().finish().unwrap();
        let truncated = &valid[..valid.len() - 4];
        let err =
            extract_gzip_tar_reader(truncated, dest.path(), "http://test/a.tar.gz").unwrap_err();
        assert!(err.to_string().contains("verifying gzip stream"), "{err}");

        // Regular file entry named "." is rejected as unsafe.
        let mut builder = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
        let mut header = Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, ".", content.as_slice())
            .unwrap();
        let dot_tar = builder.into_inner().unwrap().finish().unwrap();
        let err = extract_gzip_tar_reader(dot_tar.as_slice(), dest.path(), "http://test/b.tar.gz")
            .unwrap_err();
        assert!(err.to_string().contains("unsafe archive path"), "{err}");
    }

    #[test]
    fn select_latest_archive_name_rejects_empty_version_and_parent_traversal() {
        assert_eq!(
            select_latest_archive_name(
                r#"<a href="casarundata-.tar.gz">empty</a><a href="casarundata-..tar.gz">dots</a>"#,
                "casarundata-",
                ".tar.gz"
            ),
            None
        );
        assert_eq!(
            select_latest_archive_name(
                r#"<a href="casarundata-2026.02.19-1.tar.gz">ok</a>"#,
                "casarundata-",
                ".tar.gz"
            ),
            Some("casarundata-2026.02.19-1.tar.gz".to_string())
        );
    }

    #[test]
    fn unique_sibling_path_is_monotonic_across_rapid_calls() {
        let a = unique_sibling_path(Path::new("/tmp"), ".test");
        let b = unique_sibling_path(Path::new("/tmp"), ".test");
        assert_ne!(a, b);
    }
}
