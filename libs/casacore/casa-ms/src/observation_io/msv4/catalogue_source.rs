// SPDX-License-Identifier: LGPL-3.0-or-later
//! Held read-only access to an MSv4 catalogue for metadata tools.

#[cfg(unix)]
use std::fs::{File, metadata};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_observation::{Catalogue, ObservationError};

#[cfg(unix)]
use super::{Msv4Observation, metadata::storage, opening::directory_generation};
#[cfg(unix)]
use crate::observation_io::creation::default_memory_bytes;

#[cfg(unix)]
struct CatalogueDirectory {
    physical: PathBuf,
    handle: File,
    generation: (u64, u64, i64, i64),
}

#[cfg(unix)]
impl CatalogueDirectory {
    fn capture(path: &Path) -> Result<Self, ObservationError> {
        let handle = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
        let generation = directory_generation(&handle.metadata().map_err(storage)?);
        let physical = path.canonicalize().map_err(storage)?;
        verify_generation(&physical, generation)?;
        Ok(Self {
            physical,
            handle,
            generation,
        })
    }

    fn open(
        &self,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Msv4Observation, ObservationError> {
        let observation = Msv4Observation::open_catalogue(&self.physical, &self.handle, grant);
        verify_generation(&self.physical, self.generation)?;
        observation
    }
}

/// The catalogue read at attachment time from one MSv4 processing set.
/// Queries verify the directory identity without opening visibility chunks.
pub struct Msv4CatalogueSource {
    path: PathBuf,
    #[cfg(unix)]
    generation: (u64, u64, i64, i64),
    #[cfg(unix)]
    _directory: File,
    catalogue: Arc<Catalogue>,
    telescopes: Result<Vec<String>, &'static str>,
}

impl Msv4CatalogueSource {
    /// Open and admit the catalogue at the caller's lexical path, including
    /// the declared overall telescope of each session when available.
    /// # Errors
    /// The directory changed, cannot be read as MSv4, or exceeds the grant.
    /// Builds without held directory support refuse this attachment.
    #[cfg(unix)]
    pub fn open(path: PathBuf) -> Result<Self, ObservationError> {
        let budget = default_memory_bytes()?;
        let directory = CatalogueDirectory::capture(&path)?;
        let generation = directory.generation;
        let mut grant = |required| {
            if required > budget {
                Err(ObservationError::OverBudget {
                    what: "the MSv4 catalogue attachment",
                    required,
                    budget,
                })
            } else {
                Ok(())
            }
        };
        let observation = directory.open(&mut grant);
        verify_generation(&path, generation)?;
        let observation = observation?;
        let retained = observation.held_bytes();
        grant(retained)?;
        let telescopes =
            observation.declared_telescopes(&mut |bytes| grant(retained.saturating_add(bytes)));
        verify_generation(&directory.physical, generation)?;
        verify_generation(&path, generation)?;
        let telescopes = match telescopes {
            Ok(names) => Ok(names),
            Err(ObservationError::Unsupported { what }) => Err(what),
            Err(error) => return Err(error),
        };
        Ok(Self {
            path,
            generation,
            _directory: directory.handle,
            catalogue: Arc::clone(observation.catalogue()),
            telescopes,
        })
    }

    /// MSv4 catalogue attachments require held directory support.
    /// # Errors
    /// This build cannot bind the MSv4 directory identity.
    #[cfg(not(unix))]
    pub fn open(_path: PathBuf) -> Result<Self, ObservationError> {
        Err(ObservationError::Unsupported {
            what: "an MSv4 catalogue attachment in this build",
        })
    }

    /// The caller's lexical path, including a supplied alias.
    #[must_use]
    pub fn name(&self) -> &Path {
        &self.path
    }

    /// The retained catalogue in store order.
    /// # Errors
    /// The attachment path no longer names the captured directory.
    pub fn catalogue(&self) -> Result<&Catalogue, ObservationError> {
        self.verify()?;
        Ok(&self.catalogue)
    }

    /// Each session's declared overall telescope, in catalogue order.
    /// # Errors
    /// A declaration is absent or inconsistent, or the directory changed.
    pub fn observatory_names(&self) -> Result<&[String], ObservationError> {
        self.verify()?;
        self.telescopes
            .as_deref()
            .map_err(|&what| ObservationError::Unsupported { what })
    }

    #[cfg(unix)]
    fn verify(&self) -> Result<(), ObservationError> {
        verify_generation(&self.path, self.generation)
    }

    #[cfg(not(unix))]
    fn verify(&self) -> Result<(), ObservationError> {
        Err(ObservationError::Unsupported {
            what: "an MSv4 catalogue attachment in this build",
        })
    }
}

#[cfg(unix)]
fn verify_generation(
    path: &Path,
    generation: (u64, u64, i64, i64),
) -> Result<(), ObservationError> {
    if !metadata(path).is_ok_and(|now| directory_generation(&now) == generation) {
        return Err(ObservationError::InvalidStore {
            reason: "the MSv4 catalogue directory changed after attachment".into(),
        });
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    const TRIAL: &[u8] = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");

    fn unpack(root: &Path) -> PathBuf {
        fs::create_dir(root).expect("trial directory");
        tar::Archive::new(flate2::read::GzDecoder::new(TRIAL))
            .unpack(root)
            .expect("unpack trial");
        root.join("ms_trial.ps.zarr")
    }

    #[test]
    fn captured_catalogue_path_does_not_follow_retargeted_attachment_alias() {
        let scratch = tempfile::tempdir().expect("scratch");
        let a = unpack(&scratch.path().join("a"));
        let b = unpack(&scratch.path().join("b"));
        let attributes = b.join("ms_trial_0/zarr.json");
        let mut dataset: serde_json::Value =
            serde_json::from_slice(&fs::read(&attributes).expect("dataset metadata"))
                .expect("dataset JSON");
        dataset["attributes"]["observation_info"]["project_UID"] = "other project".into();
        fs::write(&attributes, dataset.to_string()).expect("different project");
        let attributes = b.join("ms_trial_0/antenna_xds/zarr.json");
        let mut antennas: serde_json::Value =
            serde_json::from_slice(&fs::read(&attributes).expect("antenna metadata"))
                .expect("antenna JSON");
        antennas["attributes"]["overall_telescope_name"] = "ACA".into();
        fs::write(&attributes, antennas.to_string()).expect("different overall telescope");

        let alias = scratch.path().join("store-alias");
        symlink(&a, &alias).expect("alias to A");
        let captured = CatalogueDirectory::capture(&alias).expect("bind A");
        fs::remove_file(&alias).expect("drop original alias");
        symlink(&b, &alias).expect("alias to B");
        assert!(verify_generation(&alias, captured.generation).is_err());
        let through_b = Msv4CatalogueSource::open(alias.clone()).expect("read B");
        assert_eq!(
            through_b.catalogue().unwrap().observations[0].project,
            "other project"
        );
        assert_eq!(through_b.observatory_names().unwrap(), ["ACA"]);

        let through_capture = captured.open(&mut |_| Ok(())).expect("read held A");
        assert_eq!(
            through_capture.catalogue().observations[0].project,
            "casa-rs-ms-trial"
        );
        assert_eq!(
            through_capture
                .declared_telescopes(&mut |_| Ok(()))
                .unwrap(),
            ["VLA"]
        );
        fs::remove_file(&alias).expect("drop replacement alias");
        symlink(&a, &alias).expect("restore alias to A");
        verify_generation(&alias, captured.generation).expect("restored alias matches A");
    }
}
