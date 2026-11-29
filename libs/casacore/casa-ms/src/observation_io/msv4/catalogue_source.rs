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
use crate::observation_io::{OpenOptions, creation::default_memory_bytes};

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
        let directory =
            casa_tables::publication::open_directory_identity(&path).map_err(storage)?;
        let generation = directory_generation(&directory.metadata().map_err(storage)?);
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
        let observation = Msv4Observation::open_granted_matching(
            &path,
            &directory,
            &OpenOptions::default(),
            &mut grant,
        );
        verify_generation(&path, generation)?;
        let observation = observation?;
        let retained = observation.held_bytes();
        grant(retained)?;
        let telescopes =
            observation.declared_telescopes(&mut |bytes| grant(retained.saturating_add(bytes)));
        verify_generation(&path, generation)?;
        let telescopes = match telescopes {
            Ok(names) => Ok(names),
            Err(ObservationError::Unsupported { what }) => Err(what),
            Err(error) => return Err(error),
        };
        Ok(Self {
            path,
            generation,
            _directory: directory,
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
