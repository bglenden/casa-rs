// SPDX-License-Identifier: LGPL-3.0-or-later
//! Persistence format for casacore-compatible expression image files.
//!
//! An expression image (`.imgexpr`) is a **directory** containing a single
//! `imageexpr.json` manifest file.  This format is defined by C++ casacore
//! (class `ImageExpr<T>`, `ImageOpener`).
//!
//! ## On-disk layout
//!
//! ```text
//! my_expr.imgexpr/
//! └── imageexpr.json
//! ```
//!
//! ## JSON schema
//!
//! ```json
//! {
//!   "Version": 1,
//!   "DataType": "float",
//!   "ImageExpr": "'a.image' + 'b.image' * 2.0",
//!   "MiscInfo": {}
//! }
//! ```
//!
//! | Field       | Type   | Description                                         |
//! |-------------|--------|-----------------------------------------------------|
//! | `Version`   | int    | Format version, currently `1`                       |
//! | `DataType`  | string | Pixel type: `"float"`, `"double"`, `"complex"`, `"dcomplex"` |
//! | `ImageExpr` | string | LEL expression string                               |
//! | `MiscInfo`  | object | Miscellaneous metadata record (may be empty)        |
//!
//! ## Reopen semantics
//!
//! When an expression file is reopened, the expression string is parsed and
//! compiled once; all source images referenced in it must still exist at the
//! embedded paths. Repeated reads reuse that owned graph. Coordinates and
//! shape are derived from the source images, not stored in the JSON.
//!
//! ## Cross-language interop
//!
//! Files written by [`save`] are directly openable by C++ casacore via
//! `ImageOpener::openImageExpr()`, and files written by C++ are openable
//! by [`open`].

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use casa_coordinates::CoordinateSystem;
use casa_core::{ArrayD, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_lattices::{Lattice, LatticeError};
use serde_json::Value as Json;

use crate::error::ImageError;
use crate::expr_parser::{self, ExprValueConvert, HashMapResolver};
use crate::image::{ImageInterface, ImagePixelType, PagedImage, image_pixel_type};
use crate::image_expr::{ImageExprValue, ImageExpression};
use crate::image_info::ImageInfo;

pub(crate) mod tool_metadata;

/// Maximum nesting depth when opening recursive `.imgexpr` directories.
const MAX_NESTED_EXPR_DEPTH: usize = 64;

// ---------------------------------------------------------------------------
// Type string mapping
// ---------------------------------------------------------------------------

/// Returns the C++ casacore type string for a given `PrimitiveType`.
///
/// Matches `ValType::getTypeStr()` in C++.
fn data_type_str(pt: PrimitiveType) -> Result<&'static str, ImageError> {
    match pt {
        PrimitiveType::Float32 => Ok("float"),
        PrimitiveType::Float64 => Ok("double"),
        PrimitiveType::Complex32 => Ok("complex"),
        PrimitiveType::Complex64 => Ok("dcomplex"),
        other => Err(ImageError::InvalidMetadata(format!(
            "unsupported expression image pixel type: {other:?}"
        ))),
    }
}

/// Parses a C++ casacore type string into a `PrimitiveType`.
fn parse_data_type(s: &str) -> Result<PrimitiveType, ImageError> {
    match s.trim().to_lowercase().as_str() {
        "float" => Ok(PrimitiveType::Float32),
        "double" => Ok(PrimitiveType::Float64),
        "complex" => Ok(PrimitiveType::Complex32),
        "dcomplex" => Ok(PrimitiveType::Complex64),
        other => Err(ImageError::InvalidMetadata(format!(
            "unknown DataType in imageexpr.json: {other:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// SourceImage — unified source wrapper for native, converted, and nested expr
// ---------------------------------------------------------------------------

/// A source image that may be native, pixel-type-converted, or a nested
/// expression image.
///
/// Used internally by [`open`] to hold heterogeneous sources while the
/// canonical graph captures them.
enum SourceImage<T: ImageExprValue + PartialOrd + ExprValueConvert> {
    /// Source image with matching pixel type `T`.
    Native(PagedImage<T>),
    /// Source image stored as f32 on disk, pixels converted to `T` on read.
    ConvertedF32(PagedImage<f32>),
    /// Source image stored as f64 on disk, pixels converted to `T` on read.
    ConvertedF64(PagedImage<f64>),
    /// A nested expression image (another `.imgexpr` file).
    Expr(Box<ImageExpression<T>>),
    /// Nested `.imgexpr` with f32 pixels converted to `T` on read.
    ConvertedExprF32(Box<ImageExpression<f32>>),
    /// Nested `.imgexpr` with f64 pixels converted to `T` on read.
    ConvertedExprF64(Box<ImageExpression<f64>>),
}

macro_rules! delegate_source {
    ($self:expr, $inner:ident => $body:expr) => {
        match $self {
            Self::Native($inner) => $body,
            Self::ConvertedF32($inner) => $body,
            Self::ConvertedF64($inner) => $body,
            Self::Expr($inner) => $body,
            Self::ConvertedExprF32($inner) => $body,
            Self::ConvertedExprF64($inner) => $body,
        }
    };
}

impl<T: ImageExprValue + PartialOrd + ExprValueConvert> Lattice<T> for SourceImage<T> {
    fn shape(&self) -> &[usize] {
        delegate_source!(self, inner => inner.shape())
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        match self {
            Self::Native(img) => Lattice::get_at(img, position),
            Self::ConvertedF32(img) => Ok(T::from_f64(Lattice::get_at(img, position)?.to_f64())),
            Self::ConvertedF64(img) => Ok(T::from_f64(Lattice::get_at(img, position)?.to_f64())),
            Self::Expr(expr) => Lattice::get_at(&**expr, position),
            Self::ConvertedExprF32(expr) => {
                Ok(T::from_f64(Lattice::get_at(&**expr, position)?.to_f64()))
            }
            Self::ConvertedExprF64(expr) => {
                Ok(T::from_f64(Lattice::get_at(&**expr, position)?.to_f64()))
            }
        }
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        match self {
            Self::Native(img) => Lattice::get_slice(img, start, shape, stride),
            Self::ConvertedF32(img) => Ok(
                Lattice::get_slice(img, start, shape, stride)?.mapv(|v| T::from_f64(v.to_f64()))
            ),
            Self::ConvertedF64(img) => Ok(
                Lattice::get_slice(img, start, shape, stride)?.mapv(|v| T::from_f64(v.to_f64()))
            ),
            Self::Expr(expr) => Lattice::get_slice(&**expr, start, shape, stride),
            Self::ConvertedExprF32(expr) => Ok(Lattice::get_slice(&**expr, start, shape, stride)?
                .mapv(|v| T::from_f64(v.to_f64()))),
            Self::ConvertedExprF64(expr) => Ok(Lattice::get_slice(&**expr, start, shape, stride)?
                .mapv(|v| T::from_f64(v.to_f64()))),
        }
    }
}

impl<T: ImageExprValue + PartialOrd + ExprValueConvert> ImageInterface<T> for SourceImage<T> {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        match self {
            Self::Native(img) => img.as_any(),
            Self::Expr(expr) => expr.as_any(),
            Self::ConvertedF32(_)
            | Self::ConvertedF64(_)
            | Self::ConvertedExprF32(_)
            | Self::ConvertedExprF64(_) => None,
        }
    }

    fn coordinates(&self) -> &CoordinateSystem {
        delegate_source!(self, inner => inner.coordinates())
    }

    fn units(&self) -> &str {
        delegate_source!(self, inner => inner.units())
    }

    fn misc_info(&self) -> RecordValue {
        delegate_source!(self, inner => inner.misc_info())
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        delegate_source!(self, inner => inner.image_info())
    }

    fn name(&self) -> Option<&Path> {
        delegate_source!(self, inner => inner.name())
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        delegate_source!(self, inner => inner.default_mask())
    }

    fn default_mask_name(&self) -> Option<String> {
        delegate_source!(self, inner => inner.default_mask_name())
    }

    fn mask_names(&self) -> Vec<String> {
        delegate_source!(self, inner => inner.mask_names())
    }

    fn get_named_mask(&self, name: &str) -> Result<ArrayD<bool>, ImageError> {
        delegate_source!(self, inner => inner.get_named_mask(name))
    }

    fn get_named_mask_slice(
        &self,
        name: &str,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        delegate_source!(self, inner => inner.get_named_mask_slice(name, start, shape, stride))
    }

    fn history(&self) -> Result<Vec<String>, ImageError> {
        delegate_source!(self, inner => inner.history())
    }
}

/// Opens a single source dependency, handling type mismatches and nested
/// `.imgexpr` directories.
fn open_source<T>(
    img_path: &Path,
    active: &mut HashSet<PathBuf>,
    depth: usize,
) -> Result<SourceImage<T>, ImageError>
where
    T: ImageExprValue + PartialOrd + ExprValueConvert,
{
    // Nested .imgexpr directory — open recursively with cycle & depth guards.
    if is_image_expr(img_path) {
        let inner_info = read_info(img_path)?;
        return match inner_info.data_type {
            pt if pt == T::PRIMITIVE_TYPE => Ok(SourceImage::Expr(Box::new(open_inner::<T>(
                img_path, active, depth,
            )?))),
            PrimitiveType::Float32 => Ok(SourceImage::ConvertedExprF32(Box::new(
                open_inner::<f32>(img_path, active, depth)?,
            ))),
            PrimitiveType::Float64 => Ok(SourceImage::ConvertedExprF64(Box::new(
                open_inner::<f64>(img_path, active, depth)?,
            ))),
            other => Err(ImageError::InvalidMetadata(format!(
                "cannot convert nested .imgexpr {:?} to {:?}",
                other,
                T::PRIMITIVE_TYPE,
            ))),
        };
    }

    // Regular image — try matching type first.
    match PagedImage::<T>::open(img_path) {
        Ok(img) => return Ok(SourceImage::Native(img)),
        Err(ImageError::InvalidMetadata(ref msg)) if msg.contains("pixel type mismatch") => {}
        Err(e) => return Err(e),
    }

    // Type mismatch — try f32↔f64 conversion.
    let actual = image_pixel_type(img_path)?;
    match actual {
        ImagePixelType::Float32 => Ok(SourceImage::ConvertedF32(PagedImage::<f32>::open(
            img_path,
        )?)),
        ImagePixelType::Float64 => Ok(SourceImage::ConvertedF64(PagedImage::<f64>::open(
            img_path,
        )?)),
        _ => Err(ImageError::InvalidMetadata(format!(
            "cannot convert {:?} source image to {:?}",
            actual,
            T::PRIMITIVE_TYPE,
        ))),
    }
}

// ---------------------------------------------------------------------------
// MiscInfo JSON conversion (simple scalars only)
// ---------------------------------------------------------------------------

fn misc_info_to_json(record: &RecordValue) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for field in record.fields() {
        let val = match &field.value {
            Value::Scalar(s) => match s {
                ScalarValue::Bool(v) => serde_json::Value::Bool(*v),
                ScalarValue::Int32(v) => serde_json::json!(*v),
                ScalarValue::Int64(v) => serde_json::json!(*v),
                ScalarValue::Float32(v) if v.is_finite() => serde_json::json!(*v),
                ScalarValue::Float64(v) if v.is_finite() => serde_json::json!(*v),
                ScalarValue::String(v) => serde_json::Value::String(v.clone()),
                _ => continue, // skip unsupported or non-finite scalar types
            },
            Value::Record(sub) => misc_info_to_json(sub),
            _ => continue, // skip arrays, table refs
        };
        map.insert(field.name.clone(), val);
    }
    serde_json::Value::Object(map)
}

fn json_to_misc_info(val: &serde_json::Value) -> RecordValue {
    let mut record = RecordValue::default();
    if let Some(obj) = val.as_object() {
        for (key, v) in obj {
            let field_val = match v {
                serde_json::Value::Bool(b) => Value::Scalar(ScalarValue::Bool(*b)),
                serde_json::Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        if i >= i32::MIN as i64 && i <= i32::MAX as i64 {
                            Value::Scalar(ScalarValue::Int32(i as i32))
                        } else {
                            Value::Scalar(ScalarValue::Int64(i))
                        }
                    } else if let Some(f) = n.as_f64() {
                        Value::Scalar(ScalarValue::Float64(f))
                    } else {
                        continue;
                    }
                }
                serde_json::Value::String(s) => Value::Scalar(ScalarValue::String(s.clone())),
                serde_json::Value::Object(_) => Value::Record(json_to_misc_info(v)),
                _ => continue, // skip arrays, null
            };
            record.push(RecordField::new(key, field_val));
        }
    }
    record
}

// ---------------------------------------------------------------------------
// Save
// ---------------------------------------------------------------------------

/// Saves an expression image in casacore-compatible `.imgexpr` format.
///
/// Creates a directory at `path` containing `imageexpr.json`.
///
/// Corresponds to C++ `ImageExpr<T>::save()`.
pub fn save(
    path: impl AsRef<Path>,
    expr_string: &str,
    pixel_type: PrimitiveType,
    misc_info: &RecordValue,
) -> Result<(), ImageError> {
    let data_type = data_type_str(pixel_type)?;
    let dir = path.as_ref();
    fs::create_dir_all(dir).map_err(|e| {
        ImageError::InvalidMetadata(format!("cannot create .imgexpr directory {dir:?}: {e}"))
    })?;

    let json = serde_json::json!({
        "Version": 1,
        "DataType": data_type,
        "ImageExpr": expr_string,
        "MiscInfo": misc_info_to_json(misc_info),
    });

    let json_path = dir.join("imageexpr.json");
    let content = serde_json::to_string_pretty(&json).map_err(|e| {
        ImageError::InvalidMetadata(format!("cannot serialize imageexpr.json: {e}"))
    })?;
    fs::write(&json_path, content)
        .map_err(|e| ImageError::InvalidMetadata(format!("cannot write {json_path:?}: {e}")))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Type detection
// ---------------------------------------------------------------------------

/// Returns `true` if `path` is a casacore expression image directory.
///
/// Checks for the presence of `imageexpr.json` inside the directory.
/// Corresponds to the `IMAGEEXPR` detection in C++ `ImageOpener::imageType()`.
pub fn is_image_expr(path: impl AsRef<Path>) -> bool {
    path.as_ref().join("imageexpr.json").is_file()
}

// ---------------------------------------------------------------------------
// Open: read JSON metadata
// ---------------------------------------------------------------------------

/// Metadata read from an `imageexpr.json` file.
#[derive(Debug, Clone)]
pub struct ExprFileInfo {
    /// Format version (expected: 1).
    pub version: u32,
    /// Pixel data type string (e.g. `"float"`).
    pub data_type: PrimitiveType,
    /// The LEL expression string.
    pub expr_string: String,
    /// Miscellaneous metadata.
    pub misc_info: RecordValue,
}

/// Reads and parses the `imageexpr.json` from an expression image directory.
pub fn read_info(path: impl AsRef<Path>) -> Result<ExprFileInfo, ImageError> {
    let json = read_manifest(path.as_ref())?;
    let version = match json.get("Version") {
        None => 1,
        Some(v) => {
            let raw = v.as_u64().ok_or_else(|| {
                ImageError::InvalidMetadata(format!("invalid Version in imageexpr.json: {v}"))
            })?;
            let ver = u32::try_from(raw).map_err(|_| {
                ImageError::InvalidMetadata(format!("invalid Version in imageexpr.json: {raw}"))
            })?;
            if ver != 1 {
                return Err(ImageError::InvalidMetadata(format!(
                    "unsupported imageexpr.json Version: {ver}"
                )));
            }
            ver
        }
    };

    let data_type_s = json
        .get("DataType")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ImageError::InvalidMetadata("missing DataType in imageexpr.json".into()))?;
    let data_type = parse_data_type(data_type_s)?;

    let expr_string = manifest_expression(&json)?.to_owned();

    let misc_info = json
        .get("MiscInfo")
        .map(json_to_misc_info)
        .unwrap_or_default();

    Ok(ExprFileInfo {
        version,
        data_type,
        expr_string,
        misc_info,
    })
}

/// Saved expression metadata for the public image tool. LEL infers its type
/// from the resolved operands. The optional record preserves an absent field.
pub struct ToolExpressionManifest {
    /// Original LEL text stored in the manifest.
    pub expression: String,
    misc_info: Option<Json>,
}

impl ToolExpressionManifest {
    /// Decode the optional record that overrides inherited metadata.
    ///
    /// # Errors
    /// Returns an error when the metadata is not a usable record.
    pub fn misc_info(&self) -> Result<Option<RecordValue>, ImageError> {
        self.misc_info
            .as_ref()
            .map(tool_metadata::decode)
            .transpose()
    }
}

/// Read a saved expression for public image-tool attachment.
///
/// # Errors
/// Returns an error for invalid JSON or missing LEL text.
pub fn read_tool_manifest(path: &Path) -> Result<ToolExpressionManifest, ImageError> {
    tool_manifest(read_manifest(path)?)
}

/// Read saved-expression metadata from an already opened manifest.
///
/// # Errors
/// Returns an error for invalid JSON or missing LEL text.
pub fn read_tool_manifest_from_reader(
    reader: impl std::io::Read,
) -> Result<ToolExpressionManifest, ImageError> {
    let json = serde_json::from_reader(reader).map_err(|error| {
        ImageError::InvalidMetadata(format!("cannot parse imageexpr.json: {error}"))
    })?;
    tool_manifest(json)
}

fn tool_manifest(mut json: Json) -> Result<ToolExpressionManifest, ImageError> {
    let expression = manifest_expression(&json)?.to_owned();
    let misc_info = json
        .as_object_mut()
        .and_then(|record| record.remove("MiscInfo"));
    Ok(ToolExpressionManifest {
        expression,
        misc_info,
    })
}

/// Encode a complete saved-expression metadata update using casacore's
/// manifest fields and inferred pixel type.
///
/// # Errors
/// Returns an error if any field cannot round-trip through saved-expression
/// metadata, or if serialization fails.
pub fn encode_tool_manifest(
    expression: &str,
    pixel_type: PrimitiveType,
    misc: &RecordValue,
) -> Result<Vec<u8>, ImageError> {
    let data_type = data_type_str(pixel_type)?;
    let json = serde_json::json!({
        "Version": 1,
        "DataType": data_type,
        "ImageExpr": expression,
        "MiscInfo": tool_metadata::encode(misc)?,
    });
    let encoded = serde_json::to_vec_pretty(&json).map_err(|error| {
        ImageError::InvalidMetadata(format!("cannot encode imageexpr.json: {error}"))
    })?;
    serde_json::from_slice::<Json>(&encoded).map_err(|error| {
        ImageError::InvalidMetadata(format!(
            "Saved image expression MiscInfo cannot be reopened: {error}"
        ))
    })?;
    Ok(encoded)
}

fn read_manifest(path: &Path) -> Result<serde_json::Value, ImageError> {
    let json_path = path.join("imageexpr.json");
    let content = fs::read_to_string(&json_path)
        .map_err(|e| ImageError::InvalidMetadata(format!("cannot read {json_path:?}: {e}")))?;
    serde_json::from_str(&content)
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid JSON in {json_path:?}: {e}")))
}

fn manifest_expression(json: &serde_json::Value) -> Result<&str, ImageError> {
    json.get("ImageExpr")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ImageError::InvalidMetadata("missing ImageExpr in imageexpr.json".into()))
}

// ---------------------------------------------------------------------------
// Open
// ---------------------------------------------------------------------------

/// Opens an expression image from an `.imgexpr` directory.
///
/// Reads `imageexpr.json`, opens all source images referenced in the
/// expression string, and returns the canonical owned [`ImageExpression`].
///
/// Source images may be:
/// - `PagedImage<T>` with matching pixel type,
/// - a pixel-type-converting wrapper (e.g. f32 source in an f64 expression),
/// - a nested `.imgexpr` directory (recursively opened).
///
/// Image names in the expression are resolved relative to the parent
/// directory of the `.imgexpr` path, matching C++ casacore behavior.
///
/// # Errors
///
/// Returns an error if the JSON is malformed, the pixel type doesn't match
/// `T`, any referenced source image cannot be opened, a cyclic or overly deep
/// nested `.imgexpr` reference is detected, or the expression string fails to
/// parse.
pub fn open<T>(path: impl AsRef<Path>) -> Result<ImageExpression<T>, ImageError>
where
    T: ImageExprValue + PartialOrd + ExprValueConvert,
{
    let mut active = HashSet::new();
    open_inner(path.as_ref(), &mut active, 0)
}

fn open_inner<T>(
    path: &Path,
    active: &mut HashSet<PathBuf>,
    depth: usize,
) -> Result<ImageExpression<T>, ImageError>
where
    T: ImageExprValue + PartialOrd + ExprValueConvert,
{
    if depth > MAX_NESTED_EXPR_DEPTH {
        return Err(ImageError::InvalidMetadata(format!(
            "nested expression image recursion depth exceeds maximum of {MAX_NESTED_EXPR_DEPTH}"
        )));
    }
    let canonical = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !active.insert(canonical.clone()) {
        return Err(ImageError::InvalidMetadata(format!(
            "cyclic expression image reference: {}",
            path.display()
        )));
    }

    let result = (|| {
        let info = read_info(path)?;

        if info.data_type != T::PRIMITIVE_TYPE {
            return Err(ImageError::InvalidMetadata(format!(
                "expression file has DataType {:?} but opened as {:?}",
                info.data_type,
                T::PRIMITIVE_TYPE,
            )));
        }

        // Determine the base directory for resolving relative image paths.
        let base_dir = path.parent().unwrap_or(Path::new("."));

        // Extract image names using the canonical LEL lexer.
        let names = expr_parser::referenced_images(&info.expr_string)?;

        // Open each source image (native, converted, or nested .imgexpr).
        let mut sources = Vec::with_capacity(names.len());
        let mut source_names = Vec::with_capacity(names.len());
        for name in &names {
            let img_path = if Path::new(name).is_absolute() {
                PathBuf::from(name)
            } else {
                base_dir.join(name)
            };
            let src = open_source::<T>(&img_path, active, depth + 1).map_err(|e| {
                ImageError::InvalidMetadata(format!(
                    "cannot open source image {name:?} (resolved to {img_path:?}): {e}"
                ))
            })?;
            sources.push(src);
            source_names.push(name.clone());
        }

        if sources.is_empty() {
            return Err(ImageError::InvalidMetadata(
                "expression references no images; cannot determine shape".into(),
            ));
        }

        let mut compiled = {
            let mut images: HashMap<String, &dyn ImageInterface<T>> = HashMap::new();
            for (name, source) in source_names.iter().zip(sources.iter()) {
                images.insert(name.clone(), source);
            }
            let resolver = HashMapResolver(images);
            expr_parser::parse_image_expr(&info.expr_string, &resolver)?
        };
        compiled.set_persisted_metadata(path.to_path_buf(), info.misc_info);
        Ok(compiled)
    })();

    active.remove(&canonical);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_quoted_names() {
        let names = expr_parser::referenced_images("'a.image' + 'b.image' * 2.0").unwrap();
        assert_eq!(names, vec!["a.image", "b.image"]);
    }

    #[test]
    fn extract_double_quoted_names() {
        let names = expr_parser::referenced_images("\"my/path.img\" + 'other.img'").unwrap();
        assert_eq!(names, vec!["my/path.img", "other.img"]);
    }

    #[test]
    fn extract_bare_path_names() {
        let names = expr_parser::referenced_images("dir/img.image + sin(dir/img.image)").unwrap();
        // sin is a function, but dir/img.image is extracted once
        assert_eq!(names, vec!["dir/img.image"]);
    }

    #[test]
    fn does_not_treat_divide_operator_as_image_name() {
        let names = expr_parser::referenced_images(
            "sqrt(abs('/tmp/lhs.image' * 1.5 - '/tmp/rhs.image' / 2.0)) + max('/tmp/lhs.image', '/tmp/rhs.image')",
        )
        .unwrap();
        assert_eq!(names, vec!["/tmp/lhs.image", "/tmp/rhs.image"]);
    }

    #[test]
    fn no_false_positives_for_numbers() {
        let names = expr_parser::referenced_images("2.0 + 3.5e10 + 1.5d2 + 1.e3").unwrap();
        assert!(names.is_empty());
    }

    #[test]
    fn no_false_positives_for_functions() {
        let names = expr_parser::referenced_images("sin(1.0) + cos(2.0)").unwrap();
        assert!(names.is_empty());
    }

    #[test]
    fn type_str_round_trip() {
        for pt in [
            PrimitiveType::Float32,
            PrimitiveType::Float64,
            PrimitiveType::Complex32,
            PrimitiveType::Complex64,
        ] {
            assert_eq!(parse_data_type(data_type_str(pt).unwrap()).unwrap(), pt);
        }
        assert!(data_type_str(PrimitiveType::Int32).is_err());
    }

    #[test]
    fn persisted_manifest_keeps_the_casacore_image_expr_key() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("schema.imgexpr");
        save(
            &path,
            "'source.image' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();

        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path.join("imageexpr.json")).unwrap()).unwrap();
        assert_eq!(manifest["ImageExpr"], "'source.image' + 1.0");
        assert!(manifest.get("ImageExprBuilder").is_none());
    }

    #[test]
    fn misc_info_json_round_trip() {
        let mut record = RecordValue::default();
        record.push(RecordField::new(
            "telescope",
            Value::Scalar(ScalarValue::String("ALMA".to_string())),
        ));
        record.push(RecordField::new(
            "version",
            Value::Scalar(ScalarValue::Int32(42)),
        ));

        let json = misc_info_to_json(&record);
        let back = json_to_misc_info(&json);

        assert_eq!(back.fields().len(), 2);
        assert_eq!(
            back.get("telescope"),
            Some(&Value::Scalar(ScalarValue::String("ALMA".to_string())))
        );
        assert_eq!(
            back.get("version"),
            Some(&Value::Scalar(ScalarValue::Int32(42)))
        );
    }

    #[test]
    fn is_image_expr_false_for_nonexistent() {
        assert!(!is_image_expr("/nonexistent/path"));
    }

    #[test]
    fn save_and_read_info_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.imgexpr");

        let misc = RecordValue::default();
        save(&path, "'a' + 'b'", PrimitiveType::Float32, &misc).unwrap();

        assert!(is_image_expr(&path));

        let info = read_info(&path).unwrap();
        assert_eq!(info.version, 1);
        assert_eq!(info.data_type, PrimitiveType::Float32);
        assert_eq!(info.expr_string, "'a' + 'b'");
    }

    #[test]
    fn extract_bare_identifier_names() {
        // Bare identifiers (no dot or slash) should be extracted as image names
        let names = expr_parser::referenced_images("myimg + 1.0").unwrap();
        assert_eq!(names, vec!["myimg"]);
    }

    #[test]
    fn extract_bare_identifier_named_like_function() {
        let names = expr_parser::referenced_images("sin + 1.0").unwrap();
        assert_eq!(names, vec!["sin"]);
    }

    #[test]
    fn no_false_positives_for_unknown_function_calls() {
        let names = expr_parser::referenced_images("future_func('a.image') + 1.0").unwrap();
        assert_eq!(names, vec!["a.image"]);
    }

    #[test]
    fn open_nested_imgexpr() {
        use casa_coordinates::CoordinateSystem;

        let dir = tempfile::tempdir().unwrap();

        // Create a source image.
        let img_path = dir.path().join("src.image");
        let mut img =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &img_path).unwrap();
        img.set(3.0).unwrap();
        img.save().unwrap();

        // Create an inner expression: src.image + 1.0
        let inner_path = dir.path().join("inner.imgexpr");
        save(
            &inner_path,
            "'src.image' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();

        // Create an outer expression referencing the inner: inner.imgexpr * 2.0
        let outer_path = dir.path().join("outer.imgexpr");
        save(
            &outer_path,
            "'inner.imgexpr' * 2.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();

        // Open the outer expression — it should recursively open inner.imgexpr.
        let expr = open::<f32>(&outer_path).unwrap();
        // (3.0 + 1.0) * 2.0 = 8.0
        assert_eq!(expr.get_at(&[0, 0]).unwrap(), 8.0);
    }

    #[test]
    fn open_bare_ident_round_trip() {
        use casa_coordinates::CoordinateSystem;

        let dir = tempfile::tempdir().unwrap();

        // Create source image with a bare name (no dots/slashes).
        let img_path = dir.path().join("myimg");
        let mut img =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &img_path).unwrap();
        img.set(5.0).unwrap();
        img.save().unwrap();

        // Save expression using bare identifier.
        let expr_path = dir.path().join("bare.imgexpr");
        save(
            &expr_path,
            "myimg + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();

        // Reopen — extract_image_names must find "myimg".
        let expr = open::<f32>(&expr_path).unwrap();
        assert_eq!(expr.get_at(&[0, 0]).unwrap(), 6.0);
    }

    #[test]
    fn builder_parser_and_persisted_paths_share_one_evaluator_contract() {
        use std::collections::HashMap;

        use casa_coordinates::CoordinateSystem;
        use ndarray::{ArrayD, IxDyn};

        use crate::ImageExprBuilder;
        use crate::expr_parser::{HashMapResolver, parse_image_expr};
        use crate::image::ImageInterface;

        let dir = tempfile::tempdir().unwrap();
        let image_path = dir.path().join("src.image");
        let mut image =
            PagedImage::<f32>::create(vec![2, 3], CoordinateSystem::new(), &image_path).unwrap();
        image
            .put_slice(
                &ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![-4.0, 1.0, 2.0, 3.0, 9.0, 16.0])
                    .unwrap(),
                &[0, 0],
            )
            .unwrap();
        image.save().unwrap();

        let condition = ImageExprBuilder::from_image(&image).unwrap().gt_scalar(2.0);
        let if_true = ImageExprBuilder::from_image(&image)
            .unwrap()
            .abs()
            .sqrt()
            .add_scalar(3.0);
        let if_false = ImageExprBuilder::from_image(&image)
            .unwrap()
            .multiply_scalar(2.0);
        let built = ImageExprBuilder::iif(condition, if_true, if_false)
            .unwrap()
            .compile()
            .unwrap();

        let expression = "iif('src.image' > 2.0, sqrt(abs('src.image')) + 3.0, 'src.image' * 2.0)";
        let mut sources = HashMap::new();
        sources.insert("src.image".to_string(), &image as &dyn ImageInterface<f32>);
        let parsed = parse_image_expr(expression, &HashMapResolver(sources)).unwrap();
        let descriptor = dir.path().join("parity.imgexpr");
        parsed.save_expr(&descriptor).unwrap();
        let reopened = open::<f32>(&descriptor).unwrap();

        let expected = built.get().unwrap();
        assert_eq!(parsed.get().unwrap(), expected);
        assert_eq!(reopened.get().unwrap(), expected);
    }

    #[test]
    fn open_f64_expr_over_f32_source() {
        use casa_coordinates::CoordinateSystem;

        let dir = tempfile::tempdir().unwrap();

        // Create an f32 source image.
        let img_path = dir.path().join("f32src.image");
        let mut img =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &img_path).unwrap();
        img.set(7.0).unwrap();
        img.save().unwrap();

        // Save expression with DataType=double.
        let expr_path = dir.path().join("mixed.imgexpr");
        save(
            &expr_path,
            "'f32src.image' * 2.0",
            PrimitiveType::Float64,
            &RecordValue::default(),
        )
        .unwrap();

        // Open as f64 — the f32 source should be auto-converted.
        let expr = open::<f64>(&expr_path).unwrap();
        assert_eq!(expr.get_at(&[0, 0]).unwrap(), 14.0);
    }

    #[test]
    fn open_f64_expr_over_nested_f32_expr() {
        use casa_coordinates::CoordinateSystem;

        let dir = tempfile::tempdir().unwrap();

        let img_path = dir.path().join("src.image");
        let mut img =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &img_path).unwrap();
        img.set(7.0).unwrap();
        img.save().unwrap();

        let inner_path = dir.path().join("inner.imgexpr");
        save(
            &inner_path,
            "'src.image' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();

        let outer_path = dir.path().join("outer.imgexpr");
        save(
            &outer_path,
            "'inner.imgexpr' * 2.0",
            PrimitiveType::Float64,
            &RecordValue::default(),
        )
        .unwrap();

        let expr = open::<f64>(&outer_path).unwrap();
        assert_eq!(expr.get_at(&[0, 0]).unwrap(), 16.0);
    }

    #[test]
    fn open_rejects_self_and_mutual_cycles_and_deep_nesting_but_allows_diamonds() {
        let dir = tempfile::tempdir().unwrap();

        let src_path = dir.path().join("src.image");
        let mut src =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &src_path).unwrap();
        src.set(3.0).unwrap();
        src.save().unwrap();

        // Direct self-cycle.
        let self_path = dir.path().join("self.imgexpr");
        save(
            &self_path,
            "'self.imgexpr' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let err = open::<f32>(&self_path).unwrap_err();
        assert!(
            err.to_string().contains("cyclic"),
            "expected cyclic error, got: {err}"
        );

        // Mutual cycle a -> b -> a.
        let a_path = dir.path().join("a.imgexpr");
        let b_path = dir.path().join("b.imgexpr");
        save(
            &a_path,
            "'b.imgexpr' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        save(
            &b_path,
            "'a.imgexpr' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let err = open::<f32>(&a_path).unwrap_err();
        assert!(
            err.to_string().contains("cyclic"),
            "expected cyclic error, got: {err}"
        );

        // Valid diamond DAG: top -> left + right, both referencing shared -> src.
        let shared = dir.path().join("shared.imgexpr");
        let left = dir.path().join("left.imgexpr");
        let right = dir.path().join("right.imgexpr");
        let top = dir.path().join("top.imgexpr");
        save(
            &shared,
            "'src.image' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        save(
            &left,
            "'shared.imgexpr' * 2.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        save(
            &right,
            "'shared.imgexpr' * 3.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        save(
            &top,
            "'left.imgexpr' + 'right.imgexpr'",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let diamond = open::<f32>(&top).unwrap();
        assert_eq!(diamond.get_at(&[0, 0]).unwrap(), 20.0);

        // Depth limit exceeded.
        let mut prev = "src.image".to_string();
        for idx in 0..=(MAX_NESTED_EXPR_DEPTH + 1) {
            let name = format!("chain_{idx}.imgexpr");
            save(
                dir.path().join(&name),
                &format!("'{prev}' + 1.0"),
                PrimitiveType::Float32,
                &RecordValue::default(),
            )
            .unwrap();
            prev = name;
        }
        let err = open::<f32>(dir.path().join(&prev)).unwrap_err();
        assert!(
            err.to_string().contains("recursion depth"),
            "expected recursion depth error, got: {err}"
        );
    }

    #[test]
    fn open_preserves_source_pixel_masks_for_native_converted_and_nested_sources() {
        use ndarray::{ArrayD, IxDyn};

        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("masked.image");
        let mut img =
            PagedImage::<f32>::create(vec![4], CoordinateSystem::new(), &img_path).unwrap();
        img.put_slice(
            &ArrayD::from_shape_vec(IxDyn(&[4]), vec![2.0, 100.0, 4.0, 6.0]).unwrap(),
            &[0],
        )
        .unwrap();
        img.make_mask("quality", true, true).unwrap();
        let mask = ArrayD::from_shape_vec(IxDyn(&[4]), vec![true, false, true, true]).unwrap();
        img.put_mask("quality", &mask).unwrap();
        img.set_default_mask("quality").unwrap();
        img.save().unwrap();

        // Native f32 expression: replace() and source_mask() must see the mask.
        let native_path = dir.path().join("native.imgexpr");
        save(
            &native_path,
            "replace('masked.image', 0.0)",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let native = open::<f32>(&native_path).unwrap();
        assert_eq!(
            native.get().unwrap().as_slice().unwrap(),
            &[2.0, 0.0, 4.0, 6.0]
        );
        assert_eq!(native.default_mask().unwrap().unwrap(), mask);

        // Converted f64 expression over f32 source: mask must survive conversion.
        let converted_path = dir.path().join("converted.imgexpr");
        save(
            &converted_path,
            "replace('masked.image', -1.0)",
            PrimitiveType::Float64,
            &RecordValue::default(),
        )
        .unwrap();
        let converted = open::<f64>(&converted_path).unwrap();
        assert_eq!(
            converted.get().unwrap().as_slice().unwrap(),
            &[2.0, -1.0, 4.0, 6.0]
        );
        assert_eq!(converted.default_mask().unwrap().unwrap(), mask);

        // Nested expression over masked expression: mask must propagate.
        let nested_path = dir.path().join("nested.imgexpr");
        save(
            &nested_path,
            "'native.imgexpr' + 1.0",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let nested = open::<f32>(&nested_path).unwrap();
        assert_eq!(nested.default_mask().unwrap().unwrap(), mask);
    }

    #[test]
    fn open_handles_shape_changing_and_boolean_or_d_exponent_expressions() {
        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("src.image");
        let mut img =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &img_path).unwrap();
        img.set(2.0).unwrap();
        img.save().unwrap();

        // 0-D reduction (previously panicked in debug_assert_eq!(compiled.shape(), shape)).
        let sum_path = dir.path().join("sum.imgexpr");
        save(
            &sum_path,
            "sum('src.image')",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let sum_expr = open::<f32>(&sum_path).unwrap();
        assert!(sum_expr.shape().is_empty());
        assert_eq!(sum_expr.get_at(&[]).unwrap(), 32.0);

        // Rebin changes shape from [4, 4] to [2, 2].
        let rebin_path = dir.path().join("rebin.imgexpr");
        save(
            &rebin_path,
            "rebin('src.image', [2, 2])",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let rebin_expr = open::<f32>(&rebin_path).unwrap();
        assert_eq!(rebin_expr.shape(), &[2, 2]);

        // Boolean literal T + d-exponent literal 1.5d2 + trailing-dot 1.e1.
        let lit_path = dir.path().join("lit.imgexpr");
        save(
            &lit_path,
            "iif(T, 'src.image' + 1.5d2 + 1.e1, 0.0)",
            PrimitiveType::Float32,
            &RecordValue::default(),
        )
        .unwrap();
        let lit_expr = open::<f32>(&lit_path).unwrap();
        assert_eq!(lit_expr.get_at(&[0, 0]).unwrap(), 162.0);
    }

    #[test]
    fn manifest_validation_rejects_bad_version_or_type_and_skips_non_finite_misc() {
        let dir = tempfile::tempdir().unwrap();

        // Unsupported pixel type rejected by save and encode_tool_manifest.
        assert!(
            save(
                dir.path().join("badtype.imgexpr"),
                "'a'",
                PrimitiveType::Int32,
                &RecordValue::default()
            )
            .is_err()
        );
        assert!(
            encode_tool_manifest("'a'", PrimitiveType::Int32, &RecordValue::default()).is_err()
        );

        // Invalid / unsupported / overflowing Version values rejected by read_info.
        for bad_version in ["2", "0", "4294967297", "\"1\"", "-1"] {
            let expr_dir = dir
                .path()
                .join(format!("ver_{}", bad_version.replace('"', "s")));
            fs::create_dir_all(&expr_dir).unwrap();
            fs::write(
                expr_dir.join("imageexpr.json"),
                format!(r#"{{"Version": {bad_version}, "DataType": "float", "ImageExpr": "'a'"}}"#),
            )
            .unwrap();
            assert!(
                read_info(&expr_dir).is_err(),
                "expected error for Version={bad_version}"
            );
        }

        // Non-finite floats in MiscInfo are omitted rather than emitted as JSON null.
        let mut misc = RecordValue::default();
        misc.push(RecordField::new(
            "finite",
            Value::Scalar(ScalarValue::Float64(1.5)),
        ));
        misc.push(RecordField::new(
            "nan",
            Value::Scalar(ScalarValue::Float64(f64::NAN)),
        ));
        misc.push(RecordField::new(
            "inf",
            Value::Scalar(ScalarValue::Float32(f32::INFINITY)),
        ));
        let json = misc_info_to_json(&misc);
        let obj = json.as_object().unwrap();
        assert_eq!(obj.len(), 1);
        assert_eq!(obj.get("finite"), Some(&serde_json::json!(1.5)));
    }
}
