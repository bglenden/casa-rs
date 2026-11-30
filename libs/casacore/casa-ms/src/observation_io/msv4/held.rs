// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounds on what opening an MSv4 processing set holds, taken from its
//! metadata before a value is read: every array's and group's metadata,
//! and each dataset's coordinates and descriptions, which the opening
//! reads whole. Its visibilities and their companions over time and
//! baseline are read in batches, and pointing, weather and the other
//! datasets only when asked for.

use std::sync::Arc;

use casa_observation::ObservationError;
use zarrs::array::ArrayMetadata;
use zarrs::group::Group;
use zarrs::storage::ReadableStorageTraits;

use super::metadata::{chunk_bytes, open_array, selected_data_groups, storage};
use super::read_store::{ReadStore, metadata_key};

/// Times their files' size the processing set's metadata (`zarr.json`)
/// holds once parsed: array descriptions and attributes.
const METADATA_FACTOR: usize = 16;

/// What the processing set holds of its metadata once opened.
pub(super) fn metadata_bytes(store: &ReadStore) -> Result<usize, ObservationError> {
    Ok(METADATA_FACTOR.saturating_mul(metadata_files(store, "", 3)?))
}

/// Admitted bytes for decoding one Zarr group's header.
#[cfg(unix)]
pub(super) fn group_metadata_bytes(
    store: &ReadStore,
    directory: &str,
) -> Result<usize, ObservationError> {
    Ok(METADATA_FACTOR.saturating_mul(metadata_files(store, directory, 0)?))
}

/// The bytes of the `zarr.json` files at most `depth` levels below
/// `directory`, its own included.
fn metadata_files(
    store: &ReadStore,
    directory: &str,
    depth: usize,
) -> Result<usize, ObservationError> {
    let mut bytes = store
        .size_key(&metadata_key(directory)?)
        .map_err(storage)?
        .map_or(0, |bytes| usize::try_from(bytes).unwrap_or(usize::MAX));
    if depth > 0 {
        store.visit_directories(directory, |name| {
            let child = format!("{directory}/{name}");
            bytes = bytes.saturating_add(metadata_files(store, &child, depth - 1)?);
            Ok(())
        })?;
    }
    Ok(bytes)
}

/// What reading the opening's arrays of dataset `dataset` (`/name`) of the
/// processing set at `root` decodes: every array of the dataset but those
/// over time and baseline, and every array of its antenna and
/// field-and-source datasets.
///
/// # Errors
///
/// A dataset directory or array metadata that cannot be read.
pub(super) fn dataset_bytes(
    store: &Arc<ReadStore>,
    dataset: &str,
    only_group: Option<&str>,
) -> Result<usize, ObservationError> {
    let selected = if only_group.is_some() {
        let group = Group::open(store.clone(), dataset).map_err(storage)?;
        selected_data_groups(group.attributes(), only_group)?
            .pop()
            .map(|record| record.field_and_source)
    } else {
        None
    };
    let mut bytes = 0_usize;
    store.visit_directories(dataset, |name| {
        let path = format!("{dataset}/{name}");
        let field_dataset = selected.as_ref().map_or_else(
            || name.starts_with("field_and_source"),
            |selected| selected == name,
        );
        if name.starts_with("antenna_xds") || field_dataset {
            store.visit_directories(&path, |nested| {
                let nested = format!("{path}/{nested}");
                if is_array(store, &nested)? {
                    bytes = bytes.saturating_add(decoded(store, &nested, false)?);
                }
                Ok(())
            })?;
        } else if is_array(store, &path)? {
            bytes = bytes.saturating_add(decoded(store, &path, true)?);
        }
        Ok(())
    })?;
    Ok(bytes)
}

/// Whether `directory` holds a Zarr array.
fn is_array(store: &ReadStore, path: &str) -> Result<bool, ObservationError> {
    Ok(store
        .get(&metadata_key(path)?)
        .map_err(storage)?
        .and_then(|text| serde_json::from_slice::<serde_json::Value>(&text).ok())
        .is_some_and(|metadata| {
            metadata.get("node_type").and_then(|kind| kind.as_str()) == Some("array")
        }))
}

/// The bytes reading the array at `path` whole decodes: its elements at
/// its data type's size three times (the codec's bytes, the values, and a
/// string's text beside its characters) with a string's two headers each;
/// nothing for an array whose elements have no fixed size, which no
/// opening reads whole, or, when `batched`, for one over time and baseline.
fn decoded(store: &Arc<ReadStore>, path: &str, batched: bool) -> Result<usize, ObservationError> {
    let array = open_array(store, path)?;
    if batched && let ArrayMetadata::V3(metadata) = array.metadata() {
        let named = |dimension: &str| {
            metadata
                .dimension_names
                .as_ref()
                .is_some_and(|names| names.iter().any(|name| name.as_deref() == Some(dimension)))
        };
        if named("time") && named("baseline_id") {
            return Ok(0);
        }
    }
    let Some(size) = array.data_type().fixed_size() else {
        return Ok(0);
    };
    let elements = array.shape().iter().fold(1_usize, |product, extent| {
        product.saturating_mul(usize::try_from(*extent).unwrap_or(usize::MAX))
    });
    Ok(elements
        .saturating_mul(3 * size + 2 * size_of::<String>())
        // A chunk may be larger than the logical array and decode beside
        // its output. Opening reads one chunk at a time.
        .saturating_add(chunk_bytes(&array)?.saturating_mul(2)))
}
