// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private image products and identity-checked publication.

use std::fs::{self, Metadata};
use std::io;
use std::path::{Path, PathBuf};

use casa_images::ImageError;
use casa_tables::publication::{
    exchange_directories, lock_table_tree_for_replacement, rename_without_replacing,
};

pub(super) struct Destination {
    path: PathBuf,
    stage_parent: PathBuf,
    existing: Option<Metadata>,
    // Hold the directory inode so removing the old name cannot recycle its identity.
    #[cfg(unix)]
    _held_directory: Option<fs::File>,
}

impl Destination {
    pub(super) fn inspect(path: &Path, overwrite: bool) -> Result<Self, ImageError> {
        let absolute = std::path::absolute(path).map_err(output_error)?;
        let parent = absolute.parent().ok_or(ImageError::NotPersistent)?;
        let name = absolute.file_name().ok_or(ImageError::NotPersistent)?;
        let (ancestor, stage_parent) = nearest_existing_directory(parent)?;
        let suffix = parent
            .strip_prefix(ancestor)
            .expect("an ancestor is a prefix");
        let path = stage_parent.join(suffix).join(name);
        let existing = match path.symlink_metadata() {
            Ok(metadata) if overwrite => Some(metadata),
            Ok(_) => {
                return Err(ImageError::Io(format!(
                    "Output file {} already exists; the task cannot proceed, please remove it or change the output file name.",
                    path.display()
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(output_error(error)),
        };
        #[cfg(unix)]
        let held_directory = if let Some(metadata) = existing.as_ref().filter(|info| info.is_dir())
        {
            let handle =
                casa_tables::publication::open_directory_identity(&path).map_err(output_error)?;
            if !same_entry(metadata, &handle.metadata().map_err(output_error)?) {
                return Err(changed(&path));
            }
            Some(handle)
        } else {
            None
        };
        Ok(Self {
            path,
            stage_parent,
            existing,
            #[cfg(unix)]
            _held_directory: held_directory,
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the path only when this invocation captured an existing output.
    pub(super) fn replacement_path(&self) -> Option<&Path> {
        self.existing.is_some().then_some(self.path())
    }

    pub(super) fn stage(&self, prefix: &str) -> Result<tempfile::TempDir, ImageError> {
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(&self.stage_parent)
            .map_err(output_error)
    }

    pub(super) fn publish(
        &self,
        stage: tempfile::TempDir,
        product: &Path,
    ) -> Result<(), ImageError> {
        self.publish_validated(stage, product, |_| Ok(()))
    }

    pub(super) fn publish_validated(
        &self,
        stage: tempfile::TempDir,
        product: &Path,
        validate: impl Fn(&Path) -> Result<(), ImageError>,
    ) -> Result<(), ImageError> {
        let Some(existing) = &self.existing else {
            // Existing callers can name an image below a new directory hierarchy.
            // Keep parent creation on the accepted side of the final guard.
            fs::create_dir_all(self.path.parent().ok_or(ImageError::NotPersistent)?)
                .map_err(output_error)?;
            return rename_without_replacing(product, &self.path).map_err(output_error);
        };
        self.verify(existing)?;
        let locks = if existing.is_dir() && self.path.join("table.dat").is_file() {
            lock_table_tree_for_replacement(&self.path)?
        } else {
            Vec::new()
        };
        self.verify(existing)?;
        if locks
            .iter()
            .any(|lock| !lock.matches_table_path(lock.path()))
        {
            return Err(changed(&self.path));
        }
        validate(&self.path)?;
        self.exchange_overwrite(stage, product, existing, validate)
    }

    fn exchange_overwrite(
        &self,
        stage: tempfile::TempDir,
        product: &Path,
        expected: &Metadata,
        validate: impl FnOnce(&Path) -> Result<(), ImageError>,
    ) -> Result<(), ImageError> {
        let product_identity = product.symlink_metadata().map_err(output_error)?;
        exchange_directories(product, &self.path).map_err(output_error)?;
        let error = if matches_entry(expected, product) {
            match validate(product) {
                Ok(()) => return Ok(()),
                Err(error) => error,
            }
        } else {
            changed(&self.path)
        };
        // Directory locks protect writes to the old table. An ordinary OS rename
        // can still change which entry is exchanged, after the preceding checks.
        if matches_entry(&product_identity, &self.path)
            && exchange_directories(product, &self.path).is_ok()
            && matches_entry(&product_identity, product)
        {
            return Err(error);
        }
        let recovery = stage.keep();
        Err(ImageError::Io(format!(
            "{}; displaced image retained in {}",
            error,
            recovery.display()
        )))
    }

    fn verify(&self, expected: &Metadata) -> Result<(), ImageError> {
        if matches_entry(expected, &self.path) {
            Ok(())
        } else {
            Err(changed(&self.path))
        }
    }
}

fn nearest_existing_directory(path: &Path) -> Result<(&Path, PathBuf), ImageError> {
    for ancestor in path.ancestors() {
        match ancestor.canonicalize() {
            Ok(canonical) => return Ok((ancestor, canonical)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(output_error(error)),
        }
    }
    Err(ImageError::NotPersistent)
}

fn matches_entry(expected: &Metadata, path: &Path) -> bool {
    path.symlink_metadata()
        .is_ok_and(|current| same_entry(expected, &current))
}

#[cfg(unix)]
fn same_entry(expected: &Metadata, current: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    expected.dev() == current.dev() && expected.ino() == current.ino()
}

#[cfg(not(unix))]
fn same_entry(expected: &Metadata, current: &Metadata) -> bool {
    expected.file_type() == current.file_type()
        && expected.created().ok() == current.created().ok()
        && expected.len() == current.len()
}

fn changed(path: &Path) -> ImageError {
    ImageError::Io(format!(
        "image output changed during calculation: {}",
        path.display()
    ))
}

fn output_error(error: io::Error) -> ImageError {
    ImageError::Io(error.to_string())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    #[test]
    fn a_last_moment_overwrite_competitor_is_restored() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("output");
        let previous = directory.path().join("previous");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("original"), b"old image").unwrap();
        let destination = Destination::inspect(&target, true).unwrap();
        let expected = destination.existing.as_ref().unwrap();
        let stage = destination.stage(".casa-rs-immath-").unwrap();
        let staged_path = stage.path().to_owned();
        let product = staged_path.join("image");
        fs::create_dir(&product).unwrap();
        fs::write(product.join("computed"), b"staged image").unwrap();
        destination.verify(expected).unwrap();

        // Replace the name after verification, immediately before the exchange.
        fs::rename(&target, &previous).unwrap();
        fs::create_dir(&target).unwrap();
        fs::write(target.join("competing"), b"competing image").unwrap();

        let error = destination
            .exchange_overwrite(stage, &product, expected, |_| Ok(()))
            .unwrap_err();
        assert!(error.to_string().contains("changed during calculation"));
        assert_eq!(
            fs::read(target.join("competing")).unwrap(),
            b"competing image"
        );
        assert_eq!(fs::read(previous.join("original")).unwrap(), b"old image");
        assert!(!staged_path.exists());
    }

    #[test]
    fn an_overwrite_that_fails_displaced_validation_is_restored() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("output");
        fs::create_dir(&target).unwrap();
        let destination = Destination::inspect(&target, true).unwrap();
        let stage = destination.stage(".test-").unwrap();
        let staged_path = stage.path().to_owned();
        let product = staged_path.join("image");
        fs::create_dir(&product).unwrap();

        let error = destination
            .publish_validated(stage, &product, |entry| {
                if fs::read_dir(entry).unwrap().next().is_some() {
                    return Err(ImageError::Io("expected empty directory".into()));
                }
                // Simulate a competing write just after the live-path check.
                fs::write(entry.join("competing"), b"unrelated data").unwrap();
                Ok(())
            })
            .unwrap_err();
        assert!(error.to_string().contains("expected empty directory"));
        assert_eq!(
            fs::read(target.join("competing")).unwrap(),
            b"unrelated data"
        );
        assert!(!staged_path.exists());
    }
}
