// SPDX-License-Identifier: LGPL-3.0-or-later
//! The casacore image concatenation manifest.

use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use casa_core::RecordValue;
use casa_tables::{add_directory, strip_directory};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::expr_file::tool_metadata;
use crate::{ImageError, ImagePixelType};

const FILE: &str = "imageconcat.json";

/// Whether the directory contains a virtual concatenation manifest.
pub fn is_image_concat(path: &Path) -> bool {
    path.join(FILE).is_file()
}

/// File metadata for an ordered set of source images.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct ConcatManifest {
    #[serde(default = "first_version")]
    version: u32,
    data_type: String,
    axis: usize,
    #[serde(default = "default_temp_close")]
    temp_close: bool,
    images: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    misc_info: Option<Value>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

impl ConcatManifest {
    /// Read a version-one descriptor from a published image directory.
    ///
    /// # Errors
    /// Returns an error for unreadable, malformed or unsupported metadata.
    pub fn open(directory: &Path) -> Result<Self, ImageError> {
        Self::open_descriptor(&directory.join(FILE))
    }

    /// Opens a saved concatenation descriptor and validates the referenced lattice's geometry.
    pub fn open_descriptor(path: &Path) -> Result<Self, ImageError> {
        let bytes = fs::read(path).map_err(|error| ImageError::Io(error.to_string()))?;
        let manifest: Self = serde_json::from_slice(&bytes)
            .map_err(|error| ImageError::InvalidMetadata(format!("{}: {error}", path.display())))?;
        if manifest.version != 1 {
            return Err(ImageError::InvalidMetadata(format!(
                "Unsupported imageconcat.json version {}",
                manifest.version,
            )));
        }
        if manifest.images.iter().any(String::is_empty)
            || manifest
                .misc_info
                .as_ref()
                .is_some_and(|misc| !misc.is_object())
        {
            return Err(ImageError::InvalidMetadata(
                "Invalid Images or MiscInfo field in imageconcat.json".into(),
            ));
        }
        manifest.pixel_type()?;
        manifest.misc_info()?;
        Ok(manifest)
    }

    /// Prepare a descriptor for operands already in validated output order.
    /// Relative paths use the final manifest directory as their owner.
    ///
    /// # Errors
    /// Returns an error for metadata that cannot be represented in JSON.
    pub fn new(
        owner: &Path,
        kind: ImagePixelType,
        axis: usize,
        temp_close: bool,
        images: impl IntoIterator<Item = PathBuf>,
        misc: &RecordValue,
    ) -> Result<Self, ImageError> {
        let data_type = match kind {
            ImagePixelType::Float32 => "float",
            ImagePixelType::Float64 => "double",
            ImagePixelType::Complex32 => "Complex",
            ImagePixelType::Complex64 => "DComplex",
        };
        Ok(Self {
            version: 1,
            data_type: data_type.into(),
            axis,
            temp_close,
            images: images
                .into_iter()
                .map(|image| strip_directory(&image, owner))
                .collect(),
            misc_info: Some(tool_metadata::encode(misc)?),
            extra: Map::new(),
        })
    }

    /// Return the pixel type required from each operand.
    ///
    /// # Errors
    /// Returns an error for unsupported casacore types.
    pub fn pixel_type(&self) -> Result<ImagePixelType, ImageError> {
        match self.data_type.to_ascii_lowercase().as_str() {
            "float" => Ok(ImagePixelType::Float32),
            "double" => Ok(ImagePixelType::Float64),
            "complex" => Ok(ImagePixelType::Complex32),
            "dcomplex" => Ok(ImagePixelType::Complex64),
            other => Err(ImageError::InvalidMetadata(format!(
                "Unsupported imageconcat.json DataType {other}",
            ))),
        }
    }

    /// Pixel axis along which the source images are joined.
    pub fn axis(&self) -> usize {
        self.axis
    }

    /// Whether the operands should be closed between operations.
    pub fn temp_close(&self) -> bool {
        self.temp_close
    }

    /// Input paths in manifest order, resolved as casacore resolves them.
    pub fn paths(&self, owner: &Path) -> Vec<PathBuf> {
        self.images
            .iter()
            .map(|image| {
                let named_ancestor = image.strip_suffix("/.").is_some_and(|suffix| {
                    !suffix.is_empty() && Path::new(suffix).is_relative() && owner.ends_with(suffix)
                });
                if image.starts_with("./") || named_ancestor {
                    add_directory(image, owner)
                } else {
                    // Casacore leaves unmarked names relative to the working directory.
                    PathBuf::from(image)
                }
            })
            .collect()
    }

    /// Explicit miscellaneous image metadata, if the file supplies it.
    ///
    /// # Errors
    /// Returns an error for a malformed record.
    pub fn misc_info(&self) -> Result<Option<RecordValue>, ImageError> {
        self.misc_info
            .as_ref()
            .map(tool_metadata::decode)
            .transpose()
    }

    /// Serialize a new descriptor in an unpublished staging directory.
    ///
    /// # Errors
    /// Returns an error if the staged file cannot be written.
    pub fn write(&self, directory: &Path) -> Result<(), ImageError> {
        let bytes = self.to_bytes()?;
        fs::write(directory.join(FILE), bytes).map_err(io)
    }

    fn to_bytes(&self) -> Result<Vec<u8>, ImageError> {
        serde_json::to_vec_pretty(self)
            .map_err(|error| ImageError::InvalidMetadata(error.to_string()))
    }
}

pub(crate) fn update_misc_info(directory: &Path, misc: &RecordValue) -> Result<(), ImageError> {
    let named = directory.join(FILE);
    let target = named.canonicalize().map_err(io)?;
    let parent = target.parent().ok_or_else(|| {
        ImageError::Io("The concatenation manifest has no parent directory".into())
    })?;
    let name = target
        .file_name()
        .ok_or_else(|| ImageError::Io("The concatenation manifest has no filename".into()))?;
    casa_tables::publication::check_write_access(&target).map_err(io)?;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use casa_tables::publication::{
            StagedDirectoryFile, open_directory_identity, open_regular_directory_entry,
        };
        let dir = open_directory_identity(parent).map_err(io)?;
        let mut input = open_regular_directory_entry(&dir, name).map_err(io)?;
        let expected = input.metadata().map_err(io)?;
        let mut contents = Vec::new();
        input.read_to_end(&mut contents).map_err(io)?;
        let bytes = replace_misc_info(&contents, misc)?;
        let mut stage = StagedDirectoryFile::new(&dir, parent).map_err(io)?;
        stage.file_mut().write_all(&bytes).map_err(io)?;
        stage
            .file_mut()
            .set_permissions(expected.permissions())
            .map_err(io)?;
        stage.file_mut().sync_all().map_err(io)?;
        if named.canonicalize().map_err(io)? != target {
            return Err(ImageError::Io(
                "The concatenation manifest link changed".into(),
            ));
        }
        stage.replace(name, &expected).map_err(io)?;
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = name;
        let contents = fs::read(&target).map_err(io)?;
        let bytes = replace_misc_info(&contents, misc)?;
        let mut stage = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
        stage.write_all(&bytes).map_err(io)?;
        stage.persist(&target).map_err(|error| io(error.error))?;
        Ok(())
    }
}

fn replace_misc_info(contents: &[u8], misc: &RecordValue) -> Result<Vec<u8>, ImageError> {
    let mut manifest: ConcatManifest = serde_json::from_slice(contents)
        .map_err(|error| ImageError::InvalidMetadata(error.to_string()))?;
    if manifest.version != 1 {
        return Err(ImageError::InvalidMetadata(format!(
            "Unsupported imageconcat.json version {}",
            manifest.version,
        )));
    }
    manifest.misc_info = Some(tool_metadata::encode(misc)?);
    manifest.to_bytes()
}

fn io(error: std::io::Error) -> ImageError {
    ImageError::Io(error.to_string())
}

fn default_temp_close() -> bool {
    true
}

fn first_version() -> u32 {
    1
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{RecordField, ScalarValue};

    #[test]
    fn manifest_round_trip_path_resolution_and_validation() {
        let dir = tempfile::tempdir().unwrap();
        let owner = dir.path().join("joined.im");
        fs::create_dir(&owner).unwrap();
        let inside = owner.join("part0.im");
        let sibling = dir.path().join("part1.im");
        let misc = RecordValue::new(vec![RecordField::new(
            "observer",
            casa_core::Value::Scalar(ScalarValue::String("alma".into())),
        )]);

        let manifest = ConcatManifest::new(
            &owner,
            ImagePixelType::Complex32,
            2,
            false,
            [inside.clone(), sibling.clone()],
            &misc,
        )
        .unwrap();
        manifest.write(&owner).unwrap();
        assert!(is_image_concat(&owner));

        let loaded = ConcatManifest::open(&owner).unwrap();
        assert_eq!(loaded.pixel_type().unwrap(), ImagePixelType::Complex32);
        assert_eq!(loaded.axis(), 2);
        assert!(!loaded.temp_close());
        assert_eq!(loaded.paths(&owner), vec![inside, sibling]);
        assert_eq!(loaded.misc_info().unwrap(), Some(misc));

        let updated_misc = RecordValue::new(vec![RecordField::new(
            "observer",
            casa_core::Value::Scalar(ScalarValue::String("vla".into())),
        )]);
        update_misc_info(&owner, &updated_misc).unwrap();
        let reopened = ConcatManifest::open(&owner).unwrap();
        assert_eq!(reopened.misc_info().unwrap(), Some(updated_misc));
    }

    #[test]
    fn manifest_rejects_bad_version_empty_paths_and_non_object_misc() {
        let dir = tempfile::tempdir().unwrap();
        let bad_version = dir.path().join("v2.json");
        fs::write(
            &bad_version,
            r#"{"Version":2,"DataType":"float","Axis":0,"Images":["a.im"]}"#,
        )
        .unwrap();
        assert!(ConcatManifest::open_descriptor(&bad_version).is_err());

        let empty_image = dir.path().join("empty.json");
        fs::write(
            &empty_image,
            r#"{"Version":1,"DataType":"float","Axis":0,"Images":[""]}"#,
        )
        .unwrap();
        assert!(ConcatManifest::open_descriptor(&empty_image).is_err());

        let bad_misc = dir.path().join("misc.json");
        fs::write(
            &bad_misc,
            r#"{"Version":1,"DataType":"float","Axis":0,"Images":["a.im"],"MiscInfo":42}"#,
        )
        .unwrap();
        assert!(ConcatManifest::open_descriptor(&bad_misc).is_err());

        let v2_dir = dir.path().join("v2_dir");
        fs::create_dir(&v2_dir).unwrap();
        fs::write(
            v2_dir.join(FILE),
            r#"{"Version":2,"DataType":"float","Axis":0,"Images":["a.im"]}"#,
        )
        .unwrap();
        assert!(update_misc_info(&v2_dir, &RecordValue::default()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn update_misc_info_rejects_root_symlink_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(Path::new("/"), dir.path().join(FILE)).unwrap();
        let err = update_misc_info(dir.path(), &RecordValue::default()).unwrap_err();
        assert!(matches!(err, ImageError::Io(_)));
    }
}
