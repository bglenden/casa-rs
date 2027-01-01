// SPDX-License-Identifier: LGPL-3.0-or-later
//! A new local processing set: built in a staging directory of its own,
//! filled with one dataset per partition ([`Msv4Writer`]), and published
//! whole once every dataset is complete.
//!
//! The datasets write disjoint parts of the staging store and agree on
//! the metadata of each shared spectral window. A producer may write them
//! one after another or from a thread each. Publication renames the staging
//! directory to the destination and refuses to replace anything there.
//! A writer dropped or failing before publication removes its staging
//! directory. A crash leaves it under a name no later writer reuses.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use casa_observation::{Catalogue, ObservationError, PartitionId, TimeBaselineGrid};
use serde_json::json;
use zarrs::filesystem::FilesystemStore;
use zarrs::group::Group;
use zarrs::metadata::GroupMetadata;

use super::{Msv4StorageOptions, Msv4Writer, create_group, request_error};
use crate::observation_io::msv4::{
    GROUP_METADATA_OVERHEAD, decoded_group_metadata_bytes,
    metadata::{WindowMetadata, storage},
};

/// The datasets a processing set declares, their completion and their windows.
#[derive(Debug, Default)]
pub(super) struct Registry {
    datasets: Mutex<Vec<(String, bool)>>,
    windows: Mutex<HashMap<String, WindowMetadata<'static>>>,
}

impl Registry {
    /// Declare dataset `name`, which no other may have.
    fn declare(&self, name: &str) -> Result<(), ObservationError> {
        let mut datasets = self.datasets.lock().unwrap_or_else(PoisonError::into_inner);
        if datasets.iter().any(|(known, _)| known == name) {
            return Err(request_error(format!(
                "the processing set already has a dataset {name}"
            )));
        }
        datasets.push((name.to_string(), false));
        Ok(())
    }

    /// Admit the metadata a reserved dataset will write. On disagreement
    /// the dataset stays incomplete, so the set cannot be published.
    pub(super) fn admit_window(
        &self,
        name: &str,
        window: WindowMetadata<'_>,
    ) -> Result<(), ObservationError> {
        let mut windows = self.windows.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(known) = windows.get(name) {
            if let Some(reason) = known.conflict(&window, name) {
                return Err(request_error(reason));
            }
        } else {
            windows.insert(name.to_string(), window.into_owned());
        }
        Ok(())
    }

    /// Record that dataset `name` is complete.
    pub(super) fn finished(&self, name: &str) {
        let mut datasets = self.datasets.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, done)) = datasets.iter_mut().find(|(known, _)| known == name) {
            *done = true;
        }
    }

    /// The first declared dataset not complete, if any.
    fn incomplete(&self) -> Option<String> {
        self.datasets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|(_, done)| !done)
            .map(|(name, _)| name.clone())
    }
}

/// A processing set being created (module documentation).
pub struct Msv4ProcessingSetWriter {
    /// The staging directory, until published or removed.
    staging: Option<PathBuf>,
    destination: PathBuf,
    store: Arc<FilesystemStore>,
    registry: Arc<Registry>,
}

impl Msv4ProcessingSetWriter {
    /// Start a new processing set at `processing_set`, staged in a
    /// directory of this writer's own beside it.
    ///
    /// # Errors
    ///
    /// When `processing_set` exists or the staging store cannot be made.
    pub fn create(processing_set: &Path) -> Result<Self, ObservationError> {
        match std::fs::symlink_metadata(processing_set) {
            Ok(_) => {
                return Err(request_error(format!(
                    "{} exists",
                    processing_set.display()
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(storage(error)),
        }
        let staging = create_staging(processing_set)?;
        let writer = Self {
            staging: Some(staging.clone()),
            destination: processing_set.to_path_buf(),
            store: Arc::new(FilesystemStore::new(&staging).map_err(storage)?),
            registry: Arc::default(),
        };
        // From here a failure drops the writer, which removes its staging.
        create_group(&writer.store, "/", json!({"type": "processing_set"}))?;
        Ok(writer)
    }

    /// Declare the dataset that `catalogue`'s partition `partition`, its
    /// data groups `data_groups` and `grid` describe, stored as `options`
    /// say, and return its writer ([`Msv4Writer`]). The first group carries
    /// every role; each further one only its visibilities, sharing the
    /// first's flags, weights and UVW (MSv2's `corrected` and `model`).
    /// Every coordinate and sub-dataset is written now; the payload follows
    /// from the writer's batches.
    ///
    /// # Errors
    ///
    /// When the processing set already has a dataset of that name, the
    /// declaration is inconsistent (a group missing, declared twice,
    /// colliding with another group's visibility variable, or not
    /// sharing the first's flags, weights and UVW), a shared spectral
    /// window has conflicting metadata, or a frame, scale or unit is
    /// outside the profile. A conflict leaves the dataset incomplete and
    /// prevents [`Self::finish`] from publishing the set.
    pub fn dataset(
        &self,
        catalogue: &Catalogue,
        partition: PartitionId,
        data_groups: &[&str],
        grid: &TimeBaselineGrid,
        options: &Msv4StorageOptions,
    ) -> Result<Msv4Writer, ObservationError> {
        self.registry.declare(&options.dataset_name)?;
        Msv4Writer::create(
            &self.store,
            &self.registry,
            catalogue,
            partition,
            data_groups,
            grid,
            options,
        )
    }

    /// Bound the metadata workspace for inheriting a stored observing session
    /// in two private, staged datasets.
    ///
    /// # Errors
    /// Either dataset's Zarr v3 group metadata cannot be inspected.
    pub fn session_metadata_bytes(
        processing_set: &Path,
        source: &Path,
        continuation: &Path,
        new_observation: bool,
    ) -> Result<usize, ObservationError> {
        let antenna = source.join("antenna_xds");
        [processing_set, source, continuation]
            .into_iter()
            .chain(new_observation.then_some(antenna.as_path()))
            .try_fold(GROUP_METADATA_OVERHEAD, |total, dataset| {
                let bytes = std::fs::metadata(dataset.join("zarr.json"))
                    .map_err(storage)?
                    .len();
                Ok(total.saturating_add(decoded_group_metadata_bytes(bytes)))
            })
    }

    /// Carry the existing processor and antenna representation into a
    /// privately staged continuation. Retain exact observing metadata when
    /// it continues the same session. A new session uses its generated
    /// observing metadata and the supplied (release date, overall telescope).
    /// Its constituent antennas remain those of the source. The dataset
    /// keeps its own creation time, axes and payload in either case.
    /// The caller holds the workspace for the group documents and has
    /// checked that both datasets use the same antenna identities.
    ///
    /// # Errors
    /// A group cannot be opened or written, or the source has no valid
    /// observation information to preserve.
    #[cfg(unix)]
    pub fn inherit_staged_session(
        processing_set: &Path,
        source: &Path,
        continuation: &Path,
        new_observation: Option<(&str, &str)>,
    ) -> Result<(), ObservationError> {
        let open = |path: &Path| -> Result<Group<FilesystemStore>, ObservationError> {
            let store = Arc::new(FilesystemStore::new(path).map_err(storage)?);
            Group::open(store, "/").map_err(storage)
        };
        let root = open(processing_set)?;
        if root
            .attributes()
            .get("type")
            .and_then(serde_json::Value::as_str)
            != Some("processing_set")
        {
            return Err(request_error(
                "the stored root is no longer an MSv4 processing set",
            ));
        }
        if !matches!(root.metadata(), GroupMetadata::V3(group)
            if !group.additional_fields.contains_key("consolidated_metadata"))
        {
            return Err(ObservationError::Unsupported {
                what: "appending to a processing set with consolidated metadata",
            });
        }
        let mut source_group = open(source)?;
        let mut continuation_group = open(continuation)?;
        let original =
            casa_tables::publication::open_directory_identity(&source.join("antenna_xds"))
                .map_err(storage)?;
        let attributes = continuation_group.attributes_mut();
        if let Some((release_date, _)) = new_observation {
            let info = attributes
                .get_mut("observation_info")
                .and_then(serde_json::Value::as_object_mut)
                .ok_or_else(|| request_error("a new session needs generated observation info"))?;
            info.insert("release_date".into(), release_date.into());
        } else {
            let observation = source_group
                .attributes_mut()
                .remove("observation_info")
                .filter(|info| info.is_object() && info["release_date"].is_string())
                .ok_or_else(|| {
                    request_error("a continuation needs the stored observation and release date")
                })?;
            attributes.insert("observation_info".into(), observation);
        }
        attributes.remove("processor_info");
        if let Some(processor) = source_group.attributes_mut().remove("processor_info") {
            attributes.insert("processor_info".into(), processor);
        }
        continuation_group.store_metadata().map_err(storage)?;

        let generated = continuation.join("antenna_xds");
        std::fs::remove_dir_all(&generated).map_err(storage)?;
        crate::observation_io::copy_held_msv4(&original, &generated, true)?;
        if let Some((_, telescope)) = new_observation {
            update_overall_telescope(&generated, telescope)?;
        }
        Ok(())
    }

    /// Publish the processing set: every declared dataset must be complete
    /// ([`Msv4Writer::finish`]). The staging directory is renamed to the
    /// destination, which must still not exist: the rename refuses to
    /// replace it (Linux `renameat2(RENAME_NOREPLACE)`, macOS
    /// `renamex_np(RENAME_EXCL)`).
    ///
    /// # Errors
    ///
    /// When no dataset was declared or one is not complete, or the
    /// destination appeared meanwhile (another writer published first):
    /// the staging directory is then removed and nothing is replaced.
    pub fn finish(mut self) -> Result<PathBuf, ObservationError> {
        if let Some(name) = self.registry.incomplete() {
            return Err(request_error(format!("dataset {name} is not complete")));
        }
        if self
            .registry
            .datasets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            return Err(request_error("the processing set has no dataset"));
        }
        let staging = self.staging.take().expect("staging until finish");
        match rename_noreplace(&staging, &self.destination) {
            Ok(()) => Ok(std::mem::take(&mut self.destination)),
            Err(error) => {
                let _ = std::fs::remove_dir_all(&staging);
                if error.kind() == io::ErrorKind::AlreadyExists {
                    Err(request_error(format!(
                        "{} appeared while the processing set was written; not replaced",
                        self.destination.display()
                    )))
                } else {
                    Err(storage(error))
                }
            }
        }
    }
}

/// Update `overall_telescope_name` inside a copied `antenna_xds` group while
/// preserving any read-only permissions copied from the source.
#[cfg(unix)]
fn update_overall_telescope(generated: &Path, telescope: &str) -> Result<(), ObservationError> {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreMode<'a> {
        path: &'a Path,
        mode: u32,
    }
    impl Drop for RestoreMode<'_> {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(self.path, std::fs::Permissions::from_mode(self.mode));
        }
    }

    let zarr_json = generated.join("zarr.json");
    let dir_mode = std::fs::metadata(generated)
        .map_err(storage)?
        .permissions()
        .mode();
    let _dir_guard = (dir_mode & 0o200 == 0)
        .then(|| -> Result<RestoreMode<'_>, ObservationError> {
            std::fs::set_permissions(generated, std::fs::Permissions::from_mode(dir_mode | 0o200))
                .map_err(storage)?;
            Ok(RestoreMode {
                path: generated,
                mode: dir_mode,
            })
        })
        .transpose()?;
    let file_mode = std::fs::metadata(&zarr_json)
        .map_err(storage)?
        .permissions()
        .mode();
    let _file_guard = (file_mode & 0o200 == 0)
        .then(|| -> Result<RestoreMode<'_>, ObservationError> {
            std::fs::set_permissions(
                &zarr_json,
                std::fs::Permissions::from_mode(file_mode | 0o200),
            )
            .map_err(storage)?;
            Ok(RestoreMode {
                path: &zarr_json,
                mode: file_mode,
            })
        })
        .transpose()?;
    let store = Arc::new(FilesystemStore::new(generated).map_err(storage)?);
    let mut antennas = Group::open(store, "/").map_err(storage)?;
    antennas
        .attributes_mut()
        .insert("overall_telescope_name".into(), telescope.into());
    antennas.store_metadata().map_err(storage)
}

impl Drop for Msv4ProcessingSetWriter {
    fn drop(&mut self) {
        if let Some(staging) = self.staging.take() {
            let _ = std::fs::remove_dir_all(staging);
        }
    }
}

impl std::fmt::Debug for Msv4ProcessingSetWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Msv4ProcessingSetWriter")
            .field("staging", &self.staging)
            .field("destination", &self.destination)
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}

/// A new staging directory beside `destination`, created exclusively under
/// a name unique to this process and call: two live writers, or a retry
/// after a crash, never share one, and an existing directory is never
/// adopted.
fn create_staging(destination: &Path) -> Result<PathBuf, ObservationError> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = destination
        .file_name()
        .ok_or_else(|| request_error(format!("{} has no file name", destination.display())))?
        .to_string_lossy()
        .into_owned();
    let parent = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    loop {
        let candidate = parent.join(format!(
            ".{name}.staging-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(storage(error)),
        }
    }
}

/// Rename `from` to `to`, failing with `AlreadyExists` rather than replace
/// anything at `to`: `renameat2(RENAME_NOREPLACE)`, or the checked rename
/// where the filesystem does not offer it.
#[cfg(target_os = "linux")]
fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    let (c_from, c_to) = (c_path(from)?, c_path(to)?);
    // The Linux kernel provides renameat2 before glibc 2.28 exposes its wrapper.
    // SAFETY: both paths are NUL-terminated and remain valid for the call.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            c_from.as_ptr(),
            libc::AT_FDCWD,
            c_to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if matches!(
        error.raw_os_error(),
        Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)
    ) {
        checked_rename(from, to)
    } else {
        Err(error)
    }
}

/// [`rename_noreplace`] through `renamex_np(RENAME_EXCL)`.
#[cfg(target_os = "macos")]
fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    let (c_from, c_to) = (c_path(from)?, c_path(to)?);
    // SAFETY: as for renameat2: NUL-terminated paths, read only.
    let result = unsafe { libc::renamex_np(c_from.as_ptr(), c_to.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// [`rename_noreplace`] where no exclusive rename is available.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    checked_rename(from, to)
}

/// A check and a rename: a narrow race this trial accepts where the
/// platform or filesystem offers no exclusive rename.
#[cfg(not(target_os = "macos"))]
fn checked_rename(from: &Path, to: &Path) -> io::Result<()> {
    match std::fs::symlink_metadata(to) {
        Ok(_) => return Err(io::Error::from(io::ErrorKind::AlreadyExists)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    std::fs::rename(from, to)
}

/// `path` as a C string.
#[cfg(any(target_os = "macos", target_os = "linux"))]
fn c_path(path: &Path) -> io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    Ok(std::ffi::CString::new(path.as_os_str().as_bytes())?)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;

    fn write_group(path: &Path, attributes: serde_json::Value) {
        std::fs::create_dir_all(path).expect("dir");
        let store = Arc::new(FilesystemStore::new(path).expect("store"));
        create_group(&store, "/", attributes).expect("group");
    }

    #[test]
    fn create_and_checked_rename_reject_dangling_symlinks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dangling = dir.path().join("target.ps.zarr");
        symlink("nonexistent_target", &dangling).expect("symlink");

        assert!(matches!(
            Msv4ProcessingSetWriter::create(&dangling),
            Err(ObservationError::InvalidRequest { .. })
        ));
        assert!(dangling.symlink_metadata().is_ok());

        let staged = dir.path().join("staged");
        std::fs::create_dir(&staged).expect("staged");
        let err = checked_rename(&staged, &dangling).expect_err("must reject dangling symlink");
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert!(staged.exists());
    }

    #[test]
    fn inherit_staged_session_checks_antenna_xds_first_and_handles_readonly_source() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ps = dir.path().join("ps.zarr");
        let source = ps.join("ds0");
        let cont = dir.path().join("cont");
        write_group(&ps, json!({"type": "processing_set"}));
        write_group(
            &source,
            json!({
                "type": "visibility",
                "observation_info": {"release_date": "2026-01-01T00:00:00"},
                "processor_info": {"type": "CORRELATOR", "sub_type": "ALMA"},
            }),
        );
        write_group(
            &cont,
            json!({
                "type": "visibility",
                "observation_info": {"release_date": "old"},
                "processor_info": {"type": "", "sub_type": ""},
            }),
        );
        write_group(
            &cont.join("antenna_xds"),
            json!({"type": "antenna", "overall_telescope_name": "OLD"}),
        );

        // Missing source/antenna_xds must fail before mutating continuation/zarr.json.
        let before = std::fs::read_to_string(cont.join("zarr.json")).expect("before");
        assert!(
            Msv4ProcessingSetWriter::inherit_staged_session(&ps, &source, &cont, None).is_err()
        );
        let after = std::fs::read_to_string(cont.join("zarr.json")).expect("after");
        assert_eq!(before, after);

        // Read-only source/antenna_xds must succeed on new_observation and preserve mode.
        let src_ant = source.join("antenna_xds");
        write_group(
            &src_ant,
            json!({"type": "antenna", "overall_telescope_name": "VLA"}),
        );
        std::fs::set_permissions(
            src_ant.join("zarr.json"),
            std::fs::Permissions::from_mode(0o444),
        )
        .expect("ro file");
        std::fs::set_permissions(&src_ant, std::fs::Permissions::from_mode(0o555)).expect("ro dir");

        let res = Msv4ProcessingSetWriter::inherit_staged_session(
            &ps,
            &source,
            &cont,
            Some(("2027-01-01T00:00:00", "ALMA")),
        );
        // Restore write bit on source so tempfile cleanup always succeeds.
        let _ = std::fs::set_permissions(&src_ant, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::set_permissions(
            src_ant.join("zarr.json"),
            std::fs::Permissions::from_mode(0o644),
        );
        res.expect("inherit with read-only antenna_xds");

        let cont_ant = cont.join("antenna_xds");
        let ant_mode = std::fs::metadata(&cont_ant)
            .expect("meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(ant_mode, 0o555);
        let store = Arc::new(FilesystemStore::new(&cont_ant).expect("store"));
        let group = Group::open(store, "/").expect("open");
        assert_eq!(
            group.attributes().get("overall_telescope_name"),
            Some(&json!("ALMA"))
        );
        let _ = std::fs::set_permissions(&cont_ant, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::set_permissions(
            cont_ant.join("zarr.json"),
            std::fs::Permissions::from_mode(0o644),
        );
    }
}
