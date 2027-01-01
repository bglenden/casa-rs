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
use zarrs::storage::{ReadableStorageTraits, store::MemoryStore};

use super::metadata::{
    SCHEMA_VERSION, chunk_bytes, open_group_v3, parse_v3_array_metadata, selected_data_groups,
    storage,
};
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
    let group = open_group_v3(store, dataset)?;
    let attrs = group.attributes();
    if attrs.get("type").and_then(serde_json::Value::as_str) != Some("visibility")
        || attrs
            .get("schema_version")
            .and_then(serde_json::Value::as_str)
            != Some(SCHEMA_VERSION)
    {
        return Ok(0);
    }
    let groups = selected_data_groups(attrs, only_group, omit_versions)?;
    let mut bytes = 0_usize;
    store.visit_directories(dataset, |name| {
        if omit_versions
            && owned_flag_version_array(name)
            && !groups.iter().any(|group| group.flag == name)
        {
            return Ok(());
        }
        let path = format!("{dataset}/{name}");
        let field_dataset = groups.iter().any(|group| group.field_and_source == name);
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
    // Validate element width before zarrs allocates the fill_value buffer.
    let metadata = parse_v3_array_metadata(&header, path)?;
    let array = Array::new_with_metadata(
        Arc::new(MemoryStore::new()),
        path,
        ArrayMetadata::V3(metadata),
    )
    .map_err(storage)?;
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
    let per_element = size
        .saturating_mul(3)
        .saturating_add(2 * size_of::<String>());
    Ok(elements
        .saturating_mul(per_element)
        // A chunk may be larger than the logical array and decode beside
        // its output. Opening reads one chunk at a time.
        .saturating_add(chunk_bytes(&array)?.saturating_mul(2)))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    const TRIAL: &[u8] = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");

    #[test]
    fn dataset_bytes_charges_custom_field_and_source_and_skips_non_visibility_groups() {
        let scratch = tempfile::tempdir().expect("scratch");
        tar::Archive::new(flate2::read::GzDecoder::new(TRIAL))
            .unpack(scratch.path())
            .expect("unpack");
        let ps = scratch.path().join("ms_trial.ps.zarr");
        let ds = ps.join("ms_trial_0");
        // Rename field_and_source_base_xds to a custom name without the prefix.
        fs::rename(
            ds.join("field_and_source_base_xds"),
            ds.join("custom_targets_xds"),
        )
        .expect("rename");
        let ds_meta = ds.join("zarr.json");
        let mut doc: serde_json::Value =
            serde_json::from_slice(&fs::read(&ds_meta).unwrap()).unwrap();
        doc["attributes"]["data_groups"]["base"]["field_and_source"] = "custom_targets_xds".into();
        fs::write(&ds_meta, serde_json::to_vec(&doc).unwrap()).unwrap();

        let store = Arc::new(ReadStore::open_path(&ps).unwrap());
        let custom_bytes = dataset_bytes(&store, "/ms_trial_0", None, false).unwrap();
        // Enlarge custom_targets_xds/FIELD_PHASE_CENTER_DIRECTION chunk and verify it is charged.
        let pcd_meta = ds.join("custom_targets_xds/FIELD_PHASE_CENTER_DIRECTION/zarr.json");
        let mut pcd: serde_json::Value =
            serde_json::from_slice(&fs::read(&pcd_meta).unwrap()).unwrap();
        pcd["chunk_grid"]["configuration"]["chunk_shape"] = serde_json::json!([1024, 2]);
        fs::write(&pcd_meta, serde_json::to_vec(&pcd).unwrap()).unwrap();
        let enlarged_bytes = dataset_bytes(&store, "/ms_trial_0", None, false).unwrap();
        assert!(
            enlarged_bytes > custom_bytes + 16_000,
            "custom field_and_source sub-dataset must be charged ({custom_bytes} -> {enlarged_bytes})"
        );

        // Non-visibility dataset returns 0 even under Summary only_group = Some("base").
        let notes = ps.join("notes");
        fs::create_dir(&notes).unwrap();
        fs::write(
            notes.join("zarr.json"),
            br#"{"zarr_format":3,"node_type":"group","attributes":{"type":"notes"}}"#,
        )
        .unwrap();
        assert_eq!(
            dataset_bytes(&store, "/notes", Some("base"), false).unwrap(),
            0
        );
    }

    #[test]
    fn decoded_rejects_oom_element_widths_and_saturates_huge_shapes() {
        let scratch = tempfile::tempdir().expect("scratch");
        for (dir, dtype, fill) in [
            (
                "bomb_utf32",
                serde_json::json!({"name": "fixed_length_utf32", "configuration": {"length_bytes": 4_000_000_000_000_u64}}),
                serde_json::json!(""),
            ),
            (
                "bomb_raw",
                serde_json::json!("r32000000000000"),
                serde_json::json!([]),
            ),
        ] {
            let arr = scratch.path().join(dir);
            fs::create_dir(&arr).unwrap();
            let meta = serde_json::json!({
                "zarr_format": 3,
                "node_type": "array",
                "shape": [1],
                "data_type": dtype,
                "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
                "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                "fill_value": fill,
                "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
                "attributes": {},
                "dimension_names": ["time"]
            });
            fs::write(arr.join("zarr.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
            let store = Arc::new(ReadStore::open_path(scratch.path()).unwrap());
            assert!(
                matches!(
                    decoded(&store, &format!("/{dir}"), false),
                    Err(ObservationError::InvalidStore { reason }) if reason.contains("element width")
                ),
                "{dir} must fail before fill_value allocation"
            );
            assert!(
                matches!(
                    super::super::metadata::open_array(&store, &format!("/{dir}")),
                    Err(ObservationError::InvalidStore { reason }) if reason.contains("element width")
                ),
                "open_array({dir}) must also reject oversized element width"
            );
        }

        // Valid element width with huge shape saturates without overflow.
        let arr = scratch.path().join("huge_shape");
        fs::create_dir(&arr).unwrap();
        let meta = serde_json::json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [10_000_000_000_000_u64, 10_000_000_000_000_u64],
            "data_type": {"name": "fixed_length_utf32", "configuration": {"length_bytes": 1024}},
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1024, 1024]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "",
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": {},
            "dimension_names": ["a", "b"]
        });
        fs::write(arr.join("zarr.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let store = ReadStore::open_path(scratch.path()).unwrap();
        assert_eq!(decoded(&store, "/huge_shape", false).unwrap(), usize::MAX);
    }
}
