// SPDX-License-Identifier: LGPL-3.0-or-later
//! A private immath product and its final, identity-checked destination.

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
                    "Output file {} already exists; immath can not proceed, please remove it or change the output file name.",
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

    pub(super) fn stage(&self) -> Result<tempfile::TempDir, ImageError> {
        tempfile::Builder::new()
            .prefix(".casa-rs-immath-")
            .tempdir_in(&self.stage_parent)
            .map_err(output_error)
    }

    pub(super) fn publish(&self, product: &Path) -> Result<(), ImageError> {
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
        exchange_directories(product, &self.path).map_err(output_error)
    }

    fn verify(&self, expected: &Metadata) -> Result<(), ImageError> {
        if self
            .path
            .symlink_metadata()
            .is_ok_and(|current| same_entry(expected, &current))
        {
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
        "immath output changed during calculation: {}",
        path.display()
    ))
}

fn output_error(error: io::Error) -> ImageError {
    ImageError::Io(error.to_string())
}
