// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reserve fresh stages and copy the native files they need.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use casa_observation::ObservationError;

use super::error;

/// Copy native tables into a fresh private stage, skipping source lock files.
///
/// The stage's parent must exist. The caller keeps the source tree and its
/// links stable throughout the copy and owns any partial stage on I/O failure.
///
/// # Errors
/// The destination exists, overlaps the source or a linked directory, or a
/// directory cycle or I/O failure prevents the copy.
pub fn copy_tree(source: &Path, target: &Path) -> Result<(), ObservationError> {
    let target = create_output(target, &[source])?;
    copy_contents(source, &target)
}

pub(super) fn create_output(output: &Path, inputs: &[&Path]) -> Result<PathBuf, ObservationError> {
    let name = output
        .file_name()
        .ok_or_else(|| error("append destination has no directory name"))?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let output = fs::canonicalize(parent).map_err(error)?.join(name);
    match fs::symlink_metadata(&output) {
        Ok(_) => {
            return Err(error(format!(
                "append destination already exists: {}",
                output.display()
            )));
        }
        Err(cause) if cause.kind() == ErrorKind::NotFound => {}
        Err(cause) => return Err(error(cause)),
    }
    let output_ancestors = output
        .ancestors()
        .skip(1)
        .map(directory_id)
        .collect::<Result<Vec<_>, _>>()?;
    let mut ancestors = Vec::new();
    for input in inputs {
        let root = fs::canonicalize(input).map_err(error)?;
        check_directories(&root, &output, &output_ancestors, &mut ancestors)?;
    }
    // An entry created after the check must also be left untouched.
    fs::create_dir(&output).map_err(error)?;
    Ok(output)
}

fn directory_id(path: &Path) -> Result<(u64, u64), ObservationError> {
    let directory = fs::metadata(path).map_err(error)?;
    Ok((directory.dev(), directory.ino()))
}

fn check_directories(
    source: &Path,
    output: &Path,
    output_ancestors: &[(u64, u64)],
    ancestors: &mut Vec<(u64, u64)>,
) -> Result<(), ObservationError> {
    let id = directory_id(source)?;
    if output_ancestors.contains(&id) {
        return Err(error(format!(
            "append destination {} lies inside input directory {}",
            output.display(),
            source.display(),
        )));
    }
    if ancestors.contains(&id) {
        return Err(error(format!(
            "append input has a directory cycle at {}",
            source.display()
        )));
    }
    ancestors.push(id);
    for entry in fs::read_dir(source).map_err(error)? {
        let entry = entry.map_err(error)?;
        if entry.file_name() == "table.lock" {
            continue;
        }
        let kind = entry.file_type().map_err(error)?;
        let path = entry.path();
        if kind.is_dir() || (kind.is_symlink() && path.is_dir()) {
            check_directories(&path, output, output_ancestors, ancestors)?;
        }
    }
    ancestors.pop();
    Ok(())
}

pub(super) fn copy_contents(source: &Path, target: &Path) -> Result<(), ObservationError> {
    for entry in fs::read_dir(source).map_err(error)? {
        let entry = entry.map_err(error)?;
        if entry.file_name() == "table.lock" {
            continue;
        }
        let input = entry.path();
        let destination = target.join(entry.file_name());
        if input.is_dir() {
            fs::create_dir(&destination).map_err(error)?;
            copy_contents(&input, &destination)?;
        } else {
            fs::copy(input, destination).map_err(error)?;
        }
    }
    Ok(())
}
