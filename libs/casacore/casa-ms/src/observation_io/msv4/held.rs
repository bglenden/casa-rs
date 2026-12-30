// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounds on what opening an MSv4 processing set holds, taken from its
//! metadata before a value is read: every array's and group's metadata,
//! and each dataset's coordinates and descriptions, which the opening
//! reads whole. Its visibilities and their companions over time and
//! baseline are read in batches, and pointing, weather and the other
//! datasets only when asked for.

use std::sync::Arc;

use casa_observation::ObservationError;
use serde::Deserialize;
use zarrs::array::{Array, ArrayMetadata};
use zarrs::group::Group;
use zarrs::storage::{ReadableStorageTraits, WritableStorageTraits, store::MemoryStore};

use super::metadata::{chunk_bytes, selected_data_groups, storage};
use super::read_store::{ReadStore, metadata_key};
use crate::observation_io::flag_versions::owned_flag_version_array;

/// Times their files' size the processing set's metadata (`zarr.json`)
/// holds once parsed: array descriptions and attributes.
const METADATA_FACTOR: usize = 16;

/// Metadata header bounds derived from `zarr.json` file sizes without reading
/// file contents: the root group document and the largest single document in
/// the first three directory levels.
#[derive(Clone, Copy, Debug)]
pub(super) struct MetadataSummary {
    pub(super) root: usize,
    pub(super) max_doc: usize,
}

/// Bounds for parsing the root header and any single group or array document.
pub(super) fn metadata_summary(store: &ReadStore) -> Result<MetadataSummary, ObservationError> {
    #[cfg(unix)]
    if let ReadStore::Held { root, .. } = store {
        return super::bound_root::header_tree_summary(root, 3)
            .map(|(root, max_doc)| MetadataSummary {
                root: METADATA_FACTOR.saturating_mul(root),
                max_doc: METADATA_FACTOR.saturating_mul(max_doc),
            })
            .map_err(storage);
    }
    let (root, max_doc) = metadata_file_summary(store, "", 3)?;
    Ok(MetadataSummary {
        root: METADATA_FACTOR.saturating_mul(root),
        max_doc: METADATA_FACTOR.saturating_mul(max_doc),
    })
}

/// Admitted bytes for decoding one Zarr group's header.
#[cfg(unix)]
pub(super) fn group_metadata_bytes(
    store: &ReadStore,
    directory: &str,
) -> Result<usize, ObservationError> {
    let (bytes, _) = metadata_file_summary(store, directory, 0)?;
    Ok(METADATA_FACTOR.saturating_mul(bytes))
}

/// The root size and largest single `zarr.json` file at most `depth` levels
/// below `directory`, its own included.
fn metadata_file_summary(
    store: &ReadStore,
    directory: &str,
    depth: usize,
) -> Result<(usize, usize), ObservationError> {
    let own = store
        .size_key(&metadata_key(directory)?)
        .map_err(storage)?
        .map_or(0, |bytes| usize::try_from(bytes).unwrap_or(usize::MAX));
    let mut max_doc = own;
    if depth > 0 {
        store.visit_directories(directory, |name| {
            let child = format!("{directory}/{name}");
            let (_, child_max) = metadata_file_summary(store, &child, depth - 1)?;
            max_doc = max_doc.max(child_max);
            Ok(())
        })?;
    }
    Ok((own, max_doc))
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
    omit_versions: bool,
) -> Result<usize, ObservationError> {
    let groups = if only_group.is_some() || omit_versions {
        let group = Group::open(store.clone(), dataset).map_err(storage)?;
        selected_data_groups(group.attributes(), only_group, omit_versions)?
    } else {
        Vec::new()
    };
    let mut bytes = 0_usize;
    store.visit_directories(dataset, |name| {
        if omit_versions
            && owned_flag_version_array(name)
            && !groups.iter().any(|group| group.flag == name)
        {
            return Ok(());
        }
        let path = format!("{dataset}/{name}");
        let field_dataset = if only_group.is_some() {
            groups.iter().any(|group| group.field_and_source == name)
        } else {
            name.starts_with("field_and_source")
        };
        if name.starts_with("antenna_xds") || field_dataset {
            store.visit_directories(&path, |nested| {
                let nested = format!("{path}/{nested}");
                bytes = bytes.saturating_add(decoded(store, &nested, false)?);
                Ok(())
            })?;
        } else {
            bytes = bytes.saturating_add(decoded(store, &path, true)?);
        }
        Ok(())
    })?;
    Ok(bytes)
}

/// The bytes reading the array at `path` whole decodes: its elements at
/// its data type's size three times (the codec's bytes, the values, and a
/// string's text beside its characters) with a string's two headers each;
/// nothing for an array whose elements have no fixed size, which no
/// opening reads whole, or, when `batched`, for one over time and baseline.
/// A directory holding no Zarr array decodes no bytes.
fn decoded(store: &ReadStore, path: &str, batched: bool) -> Result<usize, ObservationError> {
    #[derive(Deserialize)]
    struct NodeType<'a> {
        #[serde(borrow)]
        node_type: std::borrow::Cow<'a, str>,
    }

    let key = metadata_key(path)?;
    let Some(header) = store.get(&key).map_err(storage)? else {
        return Ok(0);
    };
    if !serde_json::from_slice::<NodeType<'_>>(&header)
        .is_ok_and(|metadata| metadata.node_type == "array")
    {
        return Ok(0);
    }
    // Use Zarr's normal metadata validation on the document already read.
    let document = Arc::new(MemoryStore::new());
    document.set(&key, header).map_err(storage)?;
    let array = Array::open(document, path).map_err(storage)?;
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
