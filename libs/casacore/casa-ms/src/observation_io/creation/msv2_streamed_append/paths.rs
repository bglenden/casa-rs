// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reserve fresh stages and copy the native files they need.

use std::collections::HashSet;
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
    let mut verified = HashSet::new();
    for input in inputs {
        let root = fs::canonicalize(input).map_err(error)?;
        check_directories(
            &root,
            &output,
            &output_ancestors,
            &mut ancestors,
            &mut verified,
        )?;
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
    verified: &mut HashSet<(u64, u64)>,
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
    if verified.contains(&id) {
        return Ok(());
    }
    ancestors.push(id);
    for entry in fs::read_dir(source).map_err(error)? {
        let entry = entry.map_err(error)?;
        if entry.file_name() == "table.lock" {
            continue;
        }
        let path = entry.path();
        let meta = fs::metadata(&path).map_err(error)?;
        if meta.is_dir() {
            check_directories(&path, output, output_ancestors, ancestors, verified)?;
        } else if !meta.is_file() {
            return Err(error(format!(
                "append input contains unsupported special file {}",
                path.display()
            )));
        }
    }
    ancestors.pop();
    verified.insert(id);
    Ok(())
}

pub(super) fn copy_contents(source: &Path, target: &Path) -> Result<(), ObservationError> {
    let mut ancestors = Vec::new();
    copy_contents_checked(source, target, &mut ancestors)
}

fn copy_contents_checked(
    source: &Path,
    target: &Path,
    ancestors: &mut Vec<(u64, u64)>,
) -> Result<(), ObservationError> {
    let id = directory_id(source)?;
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
        let input = entry.path();
        let meta = fs::metadata(&input).map_err(error)?;
        let destination = target.join(entry.file_name());
        if meta.is_dir() {
            fs::create_dir(&destination).map_err(error)?;
            copy_contents_checked(&input, &destination, ancestors)?;
        } else if meta.is_file() {
            fs::copy(&input, &destination).map_err(error)?;
        } else {
            return Err(error(format!(
                "append input contains unsupported special file {}",
                input.display()
            )));
        }
    }
    ancestors.pop();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::os::unix::net::UnixListener;

    use super::copy_tree;

    #[test]
    fn rejects_symlink_loop_dangling_symlink_and_special_files_before_creating_target() {
        let root = tempfile::tempdir().unwrap();

        let looping = root.path().join("looping");
        fs::create_dir(&looping).unwrap();
        symlink(looping.join("self"), looping.join("self")).unwrap();
        let loop_target = root.path().join("loop-stage");
        assert!(copy_tree(&looping, &loop_target).is_err());
        assert!(!loop_target.exists(), "must fail before creating stage");

        let dangling = root.path().join("dangling");
        fs::create_dir(&dangling).unwrap();
        symlink(root.path().join("missing"), dangling.join("broken")).unwrap();
        let dangling_target = root.path().join("dangling-stage");
        assert!(copy_tree(&dangling, &dangling_target).is_err());
        assert!(!dangling_target.exists(), "must fail before creating stage");

        let special = root.path().join("special");
        fs::create_dir(&special).unwrap();
        let _listener = UnixListener::bind(special.join("sock")).unwrap();
        let special_target = root.path().join("special-stage");
        let err = copy_tree(&special, &special_target).unwrap_err();
        assert!(err.to_string().contains("unsupported special file"));
        assert!(!special_target.exists(), "must fail before creating stage");
    }

    #[test]
    fn allows_acyclic_shared_symlink_dag_without_cycle_false_positive() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let shared = root.path().join("shared");
        fs::create_dir(&source).unwrap();
        fs::create_dir(&shared).unwrap();
        fs::write(shared.join("data"), b"ok").unwrap();
        symlink(&shared, source.join("a")).unwrap();
        symlink(&shared, source.join("b")).unwrap();

        let target = root.path().join("dag-stage");
        copy_tree(&source, &target).unwrap();
        assert_eq!(fs::read(target.join("a/data")).unwrap(), b"ok");
        assert_eq!(fs::read(target.join("b/data")).unwrap(), b"ok");
    }
}
