// SPDX-License-Identifier: LGPL-3.0-or-later
//! Deployment of a compiled native imaging plan (either full or read-only).

use std::path::{Path, PathBuf};

use casa_imaging_runtime::pass::BackendChoice;

use super::{Deployment, PendingRuntime, PrepareError};
use crate::{ApplicationNative, ApplicationRuntime};

impl Deployment {
    pub(crate) fn main_coordinates(&self) -> &casa_coordinates::CoordinateSystem {
        self.publication.writer.main_coordinates()
    }

    /// Create every domain's output directory, settle the spill directory
    /// beside the main image, bring a native AW cache to the request's
    /// policy and grid on `backend`, the device the request resolved to on
    /// the compiled problem ([`crate::availability::resolve_backend`]).
    pub(crate) fn deploy(self, backend: BackendChoice) -> Result<ApplicationNative, PrepareError> {
        self.deploy_mode(backend, false)
    }

    /// Build the native runtime for read-only planning without creating
    /// output directories or touching on-disk caches.
    pub(crate) fn deploy_readonly(
        self,
        backend: BackendChoice,
    ) -> Result<ApplicationNative, PrepareError> {
        self.deploy_mode(backend, true)
    }

    fn deploy_mode(
        self,
        backend: BackendChoice,
        readonly: bool,
    ) -> Result<ApplicationNative, PrepareError> {
        if !readonly {
            for directory in &self.output_directories {
                std::fs::create_dir_all(directory).map_err(|source| {
                    PrepareError::OutputDirectory {
                        path: directory.clone(),
                        source,
                    }
                })?;
            }
        }
        let PendingRuntime {
            host,
            resource_policy,
            grid_precision,
            ft_padding,
            cancel,
            mut spill_directory,
            diagnostics,
        } = self.runtime;
        let spill_directory = if readonly {
            while !spill_directory.exists() {
                spill_directory = spill_directory
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
            }
            spill_directory.canonicalize().unwrap_or(spill_directory)
        } else {
            spill_directory
                .canonicalize()
                .map_err(|source| PrepareError::OutputDirectory {
                    path: spill_directory.clone(),
                    source,
                })?
        };
        let aw_catalog = if readonly {
            None
        } else {
            self.aw
                .map(|aw| aw.deploy((&host, &resource_policy)))
                .transpose()?
        };
        Ok(ApplicationNative {
            runtime: ApplicationRuntime {
                density: None,
                host,
                resource_policy,
                backend,
                grid_precision,
                ft_padding,
                cancel,
                spill_directory,
                diagnostics,
            },
            publication: self.publication,
            awp2: self.awp2,
            mosaic_voltage_pattern: self.mosaic_voltage_pattern,
            aw_catalog,
        })
    }
}
