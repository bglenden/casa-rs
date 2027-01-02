// SPDX-License-Identifier: LGPL-3.0-or-later

//! Binary region-file and image-table region I/O (`tofile`, `fromfiletorecord`,
//! `namesintable`, `fromrecordtotable`, `fromtabletorecord`, `deletefromtable`).

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use casa_core::{RecordValue, Value};
use casa_images::saved_region::native_region_kind;
use casa_images::{AnyPagedImage, ImageError, PagedImage};
use casa_tables::{
    Table, TableOptions, TableWriteLock, read_table_record_file, write_table_record_file,
};

use super::records::validate_region_record;
use crate::analysis::imsubimage::{ImageRegionSection, SubimageRegion};

const MAX_RECORD_RECURSION_DEPTH: usize = 64;
static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Write a region record atomically to an AipsIO binary `TableRecord` file (`rg.tofile`).
///
/// # Errors
///
/// Returns an error if `filename` is empty or a directory, `region` is not a valid region record,
/// or writing/renaming the AipsIO file fails.
pub fn to_file(filename: &Path, region: &RecordValue) -> Result<(), ImageError> {
    if filename.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "tofile requires a non-empty filename".into(),
        ));
    }
    if filename.is_dir() {
        return Err(ImageError::Io(format!(
            "tofile target '{}' is a directory",
            filename.display()
        )));
    }
    validate_region_record(region)?;
    let tmp_path = sibling_temp_path(filename);
    if let Err(err) = write_table_record_file(&tmp_path, region) {
        let _ = fs::remove_file(&tmp_path);
        return Err(ImageError::Io(err.to_string()));
    }
    if let Err(err) = fs::rename(&tmp_path, filename) {
        let _ = fs::remove_file(&tmp_path);
        return Err(ImageError::Io(format!(
            "failed to finalize region file '{}': {err}",
            filename.display()
        )));
    }
    Ok(())
}

fn sibling_temp_path(target: &Path) -> PathBuf {
    let seq = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let base = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("region");
    let tmp_name = format!(".{base}.tmp.{pid}.{seq}");
    match target.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

/// Read a region record from an AipsIO binary `TableRecord` file (`rg.fromfiletorecord`).
///
/// If the file stores a single region (`isRegion` present at top level), validates and
/// returns it directly (matching CASA's behavior of ignoring `region_name` on single-region
/// files). If the top-level record is a container of named regions and `region_name` is
/// non-empty, extracts and validates that named sub-record.
///
/// # Errors
///
/// Returns an error if the file cannot be read, does not contain a valid region record,
/// or does not contain the requested named region.
pub fn from_file_to_record(
    filename: &Path,
    region_name: Option<&str>,
) -> Result<RecordValue, ImageError> {
    if filename.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "fromfiletorecord requires a non-empty filename".into(),
        ));
    }
    let mut record =
        read_table_record_file(filename).map_err(|err| ImageError::Io(err.to_string()))?;
    strip_spectral_ctype_nuls(&mut record, 0);
    if record.get("isRegion").is_some() {
        validate_region_record(&record)?;
        return Ok(record);
    }
    if let Some(name) = region_name.filter(|s| !s.is_empty()) {
        if let Some(Value::Record(sub)) = record.get(name) {
            validate_region_record(sub)?;
            return Ok(sub.clone());
        }
        return Err(ImageError::InvalidMetadata(format!(
            "region '{name}' not found in {}",
            filename.display()
        )));
    }
    if record.is_empty()
        || !record
            .fields()
            .iter()
            .all(|f| matches!(&f.value, Value::Record(sub) if validate_region_record(sub).is_ok()))
    {
        return Err(ImageError::InvalidMetadata(format!(
            "{} does not define a valid CASA region record",
            filename.display()
        )));
    }
    Ok(record)
}

fn strip_spectral_ctype_nuls(record: &mut RecordValue, depth: usize) {
    if depth >= MAX_RECORD_RECURSION_DEPTH {
        return;
    }
    for field in record.fields_mut() {
        if field.name.starts_with("spectral")
            && let Value::Record(spectral) = &mut field.value
            && let Some(Value::Record(wcs)) = spectral.get_mut("wcs")
            && let Some(Value::Scalar(casa_core::ScalarValue::String(ctype))) = wcs.get_mut("ctype")
        {
            ctype.truncate(ctype.trim_end_matches('\0').len());
        } else if let Value::Record(sub) = &mut field.value {
            strip_spectral_ctype_nuls(sub, depth + 1);
        }
    }
}

fn require_non_empty_table_path(tablename: &Path, op: &str) -> Result<(), ImageError> {
    if tablename.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(format!(
            "{op} requires a non-empty tablename"
        )));
    }
    Ok(())
}

fn validate_mask_name(name: &str) -> Result<(), ImageError> {
    if name.contains('\0') || name.contains('/') || name.contains('\\') {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid mask name {name:?}: path separators and NUL bytes are not allowed"
        )));
    }
    let mut comps = Path::new(name).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => Err(ImageError::InvalidMetadata(format!(
            "invalid mask name {name:?}: must be a single relative directory name"
        ))),
    }
}

fn region_and_mask_names_from_keywords(keywords: &RecordValue) -> Vec<String> {
    let mut names = Vec::new();
    for keyword in ["regions", "masks"] {
        if let Some(Value::Record(rec)) = keywords.get(keyword) {
            for field in rec.fields() {
                if !names.contains(&field.name) {
                    names.push(field.name.clone());
                }
            }
        }
    }
    names
}

/// Return all region and mask names stored in `tablename`'s keywords (`rg.namesintable`).
pub fn names_in_table(tablename: &Path) -> Result<Vec<String>, ImageError> {
    require_non_empty_table_path(tablename, "namesintable")?;
    let table = Table::open_metadata_only(TableOptions::new(tablename))?;
    Ok(region_and_mask_names_from_keywords(table.keywords()))
}

/// Save `region` under `region_name` inside `tablename` (`rg.fromrecordtotable`).
///
/// When `as_mask` is `true`, `tablename` must be a writable CASA image; `region` is
/// rasterized into a full-shape Boolean mask and stored as a paged mask named `region_name`.
pub fn from_record_to_table(
    tablename: &Path,
    region_name: &str,
    region: &RecordValue,
    as_mask: bool,
) -> Result<String, ImageError> {
    require_non_empty_table_path(tablename, "fromrecordtotable")?;
    validate_region_record(region)?;
    let _ = native_region_kind(region_name, region)?;
    if as_mask {
        if !region_name.is_empty() {
            validate_mask_name(region_name)?;
        }
        let mut image = AnyPagedImage::open(tablename)?;
        let name = match &mut image {
            AnyPagedImage::Float32(img) => save_region_as_mask(img, region_name, region)?,
            AnyPagedImage::Float64(img) => save_region_as_mask(img, region_name, region)?,
            AnyPagedImage::Complex32(img) => save_region_as_mask(img, region_name, region)?,
            AnyPagedImage::Complex64(img) => save_region_as_mask(img, region_name, region)?,
        };
        image.save()?;
        return Ok(name);
    }
    let options = TableOptions::new(tablename);
    let mut lock = TableWriteLock::acquire_to_reread(tablename, 1)?;
    let mut table = Table::open_metadata_only(options.clone())?;
    let resolved_name = if region_name.is_empty() {
        let existing = region_and_mask_names_from_keywords(table.keywords());
        (1u64..)
            .map(|idx| format!("region{idx}"))
            .find(|cand| !existing.contains(cand))
            .expect("unbounded default region name iterator")
    } else {
        region_name.to_owned()
    };
    let mut regions = match table.keywords().get("regions") {
        Some(Value::Record(rec)) => rec.clone(),
        _ => RecordValue::default(),
    };
    regions.upsert(&resolved_name, Value::Record(region.clone()));
    table
        .keywords_mut()
        .upsert("regions", Value::Record(regions));
    table.save_metadata_with_write_lock(options, &lock)?;
    lock.record_write();
    lock.release()?;
    Ok(resolved_name)
}

fn save_region_as_mask<T: casa_images::ImagePixel>(
    image: &mut PagedImage<T>,
    mask_name: &str,
    region: &RecordValue,
) -> Result<String, ImageError> {
    let name = if mask_name.is_empty() {
        let existing = image.mask_names();
        (1u64..)
            .map(|i| format!("mask{i}"))
            .find(|cand| !existing.contains(cand))
            .expect("unbounded default mask name iterator")
    } else {
        validate_mask_name(mask_name)?;
        mask_name.to_owned()
    };
    let section = ImageRegionSection::resolve(image, Some(SubimageRegion::Record(region)), true)?;
    let shape = image.shape();
    if section.start.len() != shape.len() || section.count.len() != shape.len() {
        return Err(ImageError::ShapeMismatch {
            expected: shape.to_vec(),
            got: section.count,
        });
    }
    let mut full_mask = ndarray::ArrayD::from_elem(ndarray::IxDyn(shape), false);
    let mut slice_info = Vec::with_capacity(shape.len());
    for ((&s, &n), &dim) in section.start.iter().zip(&section.count).zip(shape) {
        let end = s.checked_add(n).ok_or_else(|| {
            ImageError::InvalidMetadata("mask region slice bounds overflow".into())
        })?;
        if end > dim {
            return Err(ImageError::InvalidMetadata(format!(
                "mask region slice [{s}..{end}] exceeds axis length {dim}"
            )));
        }
        let start_i = isize::try_from(s).map_err(|_| {
            ImageError::InvalidMetadata("mask region slice start exceeds isize::MAX".into())
        })?;
        let end_i = isize::try_from(end).map_err(|_| {
            ImageError::InvalidMetadata("mask region slice end exceeds isize::MAX".into())
        })?;
        slice_info.push(ndarray::SliceInfoElem::Slice {
            start: start_i,
            end: Some(end_i),
            step: 1,
        });
    }
    match section.membership {
        Some(m) => {
            let mut view = full_mask.slice_mut(slice_info.as_slice());
            ndarray::Zip::from(&mut view).and(&m).for_each(|dst, &val| {
                *dst = val;
            });
        }
        None => full_mask.slice_mut(slice_info.as_slice()).fill(true),
    }
    image.put_mask(&name, &full_mask)?;
    Ok(name)
}

/// Read a named region record from `tablename`'s `regions` keyword (`rg.fromtabletorecord`).
///
/// Returns `Ok(None)` when no matching region exists (matching CASA returning `{}`).
pub fn from_table_to_record(
    tablename: &Path,
    region_name: &str,
) -> Result<Option<RecordValue>, ImageError> {
    require_non_empty_table_path(tablename, "fromtabletorecord")?;
    let table = Table::open_metadata_only(TableOptions::new(tablename))?;
    if let Some(Value::Record(regions)) = table.keywords().get("regions")
        && let Some(Value::Record(rec)) = regions.get(region_name)
    {
        let mut rec = rec.clone();
        strip_spectral_ctype_nuls(&mut rec, 0);
        return Ok(Some(rec));
    }
    if let Some(Value::Record(masks)) = table.keywords().get("masks")
        && masks.get(region_name).is_some()
    {
        return Err(ImageError::InvalidMetadata(
            "RecordRep::createDataField: unknown data type 12".into(),
        ));
    }
    Ok(None)
}

/// Delete a named region (or mask) from `tablename` (`rg.deletefromtable`).
pub fn delete_from_table(tablename: &Path, region_name: &str) -> Result<bool, ImageError> {
    require_non_empty_table_path(tablename, "deletefromtable")?;
    let options = TableOptions::new(tablename);
    let mut lock = TableWriteLock::acquire_to_reread(tablename, 1)?;
    let mut table = Table::open_metadata_only(options.clone())?;
    let mut removed = false;
    if let Some(Value::Record(mut regions)) = table.keywords().get("regions").cloned()
        && regions.remove(region_name).is_some()
    {
        removed = true;
        if regions.is_empty() {
            table.keywords_mut().remove("regions");
        } else {
            table
                .keywords_mut()
                .upsert("regions", Value::Record(regions));
        }
    }
    if removed {
        table.save_metadata_with_write_lock(options, &lock)?;
        lock.record_write();
    }
    lock.release()?;
    if !removed {
        // Also allow deleting named masks if present in an image table.
        if let Ok(mut img) = AnyPagedImage::open(tablename) {
            let has = match &img {
                AnyPagedImage::Float32(i) => i.mask_names().iter().any(|n| n == region_name),
                AnyPagedImage::Float64(i) => i.mask_names().iter().any(|n| n == region_name),
                AnyPagedImage::Complex32(i) => i.mask_names().iter().any(|n| n == region_name),
                AnyPagedImage::Complex64(i) => i.mask_names().iter().any(|n| n == region_name),
            };
            if has {
                match &mut img {
                    AnyPagedImage::Float32(i) => i.remove_mask(region_name)?,
                    AnyPagedImage::Float64(i) => i.remove_mask(region_name)?,
                    AnyPagedImage::Complex32(i) => i.remove_mask(region_name)?,
                    AnyPagedImage::Complex64(i) => i.remove_mask(region_name)?,
                }
                img.save()?;
                removed = true;
            }
        }
    }
    Ok(removed)
}
