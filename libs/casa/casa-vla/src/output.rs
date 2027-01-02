// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private staging and publication of a VLA import's on-disk products.

use std::path::{Path, PathBuf};

use casa_ms::flagversions_dir;
use casa_tables::publication::rename_without_replacing;

use crate::VlaError;

pub(crate) struct ImportOutput {
    _staging: tempfile::TempDir,
    path: PathBuf,
    final_path: PathBuf,
    initial_flags: bool,
}

impl ImportOutput {
    pub(crate) fn prepare(final_path: &Path, initial_flags: bool) -> Result<Self, VlaError> {
        let name = final_path
            .file_name()
            .ok_or_else(|| VlaError::InvalidArgument {
                argument: "vis",
                message: "output MeasurementSet needs a file name".into(),
            })?;
        let explicit_parent = final_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty());
        // Strip any trailing path separators so symlink_metadata and
        // flagversions_dir target the MS itself rather than a child entry.
        let normalized_final = match explicit_parent {
            Some(parent) => parent.join(name),
            None => PathBuf::from(name),
        };
        for product in [
            Some(normalized_final.clone()),
            initial_flags.then(|| flagversions_dir(&normalized_final)),
        ]
        .into_iter()
        .flatten()
        {
            if product.symlink_metadata().is_ok() {
                return Err(VlaError::InvalidArgument {
                    argument: "vis",
                    message: format!("output already exists: {}", product.display()),
                });
            }
        }
        let parent = explicit_parent.unwrap_or(Path::new("."));
        let staging = tempfile::Builder::new()
            .prefix(".importvla-")
            .tempdir_in(parent)
            .map_err(|source| {
                VlaError::import(format!("stage {}: {source}", normalized_final.display()))
            })?;
        let path = staging.path().join(name);
        Ok(Self {
            _staging: staging,
            path,
            final_path: normalized_final,
            initial_flags,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn publish(self) -> Result<(), VlaError> {
        let error =
            |source| VlaError::import(format!("publish {}: {source}", self.final_path.display()));
        let staged_flags = flagversions_dir(&self.path);
        let final_flags = flagversions_dir(&self.final_path);
        if self.initial_flags {
            rename_without_replacing(&staged_flags, &final_flags).map_err(error)?;
        }
        if let Err(source) = rename_without_replacing(&self.path, &self.final_path) {
            if self.initial_flags
                && let Err(rollback) = rename_without_replacing(&final_flags, &staged_flags)
            {
                return Err(VlaError::import(format!(
                    "{0}; roll back {1}: {rollback}",
                    error(source),
                    final_flags.display()
                )));
            }
            return Err(error(source));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn a_conflicting_ms_keeps_its_files_and_rolls_back_our_original_flags() {
        let root = tempfile::tempdir().unwrap();
        let dest = root.path().join("result.ms");
        let output = ImportOutput::prepare(&dest, true).unwrap();
        let stage = output.path().parent().unwrap().to_owned();
        fs::create_dir(output.path()).unwrap();
        fs::create_dir(flagversions_dir(output.path())).unwrap();
        fs::create_dir(&dest).unwrap();
        fs::write(dest.join("marker"), b"other writer").unwrap();

        assert!(output.publish().is_err());
        assert_eq!(fs::read(dest.join("marker")).unwrap(), b"other writer");
        assert!(!flagversions_dir(&dest).exists());
        assert!(!stage.exists());
    }

    #[test]
    fn trailing_slash_vis_publishes_sibling_flagversions_and_detects_existing_files() {
        let root = tempfile::tempdir().unwrap();
        let dest_with_slash =
            PathBuf::from(format!("{}/", root.path().join("result.ms").display()));
        let dest = root.path().join("result.ms");
        let output = ImportOutput::prepare(&dest_with_slash, true).unwrap();
        fs::create_dir(output.path()).unwrap();
        fs::create_dir(flagversions_dir(output.path())).unwrap();

        output.publish().unwrap();
        assert!(dest.is_dir());
        assert!(flagversions_dir(&dest).is_dir());

        let existing_file = root.path().join("existing.ms");
        fs::write(&existing_file, b"occupied").unwrap();
        let existing_with_slash = PathBuf::from(format!("{}/", existing_file.display()));
        let error = ImportOutput::prepare(&existing_with_slash, true)
            .err()
            .expect("existing regular file with trailing slash must be rejected");
        assert!(matches!(
            error,
            VlaError::InvalidArgument {
                argument: "vis",
                ..
            }
        ));
        assert!(error.to_string().contains("output already exists"));
    }

    #[test]
    fn prepare_rejects_paths_without_a_file_name() {
        for invalid in ["", "/", ".."] {
            let error = ImportOutput::prepare(Path::new(invalid), false)
                .err()
                .expect("path without filename must fail");
            assert!(matches!(
                error,
                VlaError::InvalidArgument {
                    argument: "vis",
                    ..
                }
            ));
        }
    }
}
