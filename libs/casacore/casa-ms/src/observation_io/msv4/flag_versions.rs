// SPDX-License-Identifier: LGPL-3.0-or-later
//! XRADIO flag snapshots use their own FLAG array and share the active
//! group's correlated data, weights, UVW and field/source context.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use casa_observation::ObservationError;
use serde_json::{Map, Value};
use zarrs::array::{Array, ArraySubset};
use zarrs::storage::{ReadableStorageTraits, StoreKey, WritableStorageTraits};

use super::metadata::{chunk_bytes, invalid, storage};
use super::opening::processing_set_datasets;
use super::read_store::{ReadStore, metadata_key};
use super::store::ReplacingStore;
use super::update::{copy_array_chunks, erase_seed_chunks, is_safe_segment, seed_directory_bytes};
use crate::observation_io::flag_versions::{
    FLAG_VERSION_ARRAY_PREFIX as ARRAY_PREFIX, FLAG_VERSION_GROUP_PREFIX as GROUP_PREFIX,
    owned_flag_version_array as owned_variable,
};
use crate::observation_io::update::{Intent, request_error};
use crate::observation_io::{FlagMerge, FlagVersionEntry, default_memory_bytes};

const GROUP_ROLES: [&str; 5] = [
    "flag",
    "correlated_data",
    "weight",
    "uvw",
    "field_and_source",
];

/// Named flag versions within a local MSv4 processing set. An open handle
/// holds the same in-process write intent used by observation updates.
pub struct Msv4FlagVersions {
    store: Arc<ReplacingStore>,
    root_cache: Option<RootCache>,
    datasets: Vec<DatasetHeader>,
    available: usize,
    _intent: Option<Intent>,
}

struct RootCache {
    root: Value,
    inline: Value,
    invalidated: bool,
}

struct DatasetHeader {
    name: String,
    document: Value,
}

#[derive(Default)]
struct ArrayCacheEdit {
    added: Option<(String, Value)>,
    removed: Option<String>,
}

impl ArrayCacheEdit {
    fn apply(&self, nodes: &mut Map<String, Value>, prefix: &str) {
        if let Some(path) = &self.removed {
            nodes.remove(&format!("{prefix}{path}"));
        }
        if let Some((path, metadata)) = &self.added {
            nodes.insert(format!("{prefix}{path}"), metadata.clone());
        }
    }
}

type FlagArray = Array<ReplacingStore>;

impl Msv4FlagVersions {
    /// Open and validate the dataset headers without decoding observation
    /// axes or payload arrays.
    ///
    /// # Errors
    /// For invalid metadata, another active writer, or insufficient memory.
    pub fn open(path: &Path) -> Result<Self, ObservationError> {
        let intent = Intent::take(path)?;
        let directory = Arc::new(File::open(path).map_err(storage)?);
        let mut versions = Self::open_held(directory, default_memory_bytes()?)?;
        versions._intent = Some(intent);
        Ok(versions)
    }

    // Callers must already hold the write intent for this directory.
    pub(super) fn open_held(directory: Arc<File>, budget: usize) -> Result<Self, ObservationError> {
        let reader = Arc::new(ReadStore::open_held(Arc::clone(&directory))?);
        let store = Arc::new(ReplacingStore::new(directory).map_err(storage)?);
        let mut held = super::GROUP_METADATA_OVERHEAD;
        let mut root = read_document(&store, &metadata_key("")?, &mut held, budget)?;
        if root.pointer("/attributes/type").and_then(Value::as_str) != Some("processing_set") {
            return Err(invalid("the root group is not a processing_set"));
        }
        let root_cache = take_metadata_cache(&mut root).map(|inline| RootCache {
            root,
            inline,
            invalidated: false,
        });
        let names = processing_set_datasets(&reader)?;
        let mut datasets = Vec::with_capacity(names.len());
        for name in names {
            let key = metadata_key(&name)?;
            let document = read_document(&store, &key, &mut held, budget)?;
            let dataset = DatasetHeader { name, document };
            dataset.active()?;
            datasets.push(dataset);
        }
        Ok(Self {
            store,
            root_cache,
            datasets,
            available: budget.saturating_sub(held),
            _intent: None,
        })
    }

    pub(super) fn save_automatic<'a>(
        &mut self,
        targets: impl IntoIterator<Item = (&'a str, &'a str)>,
        prefix: &str,
        comment: &str,
    ) -> Result<String, ObservationError> {
        let mut used = std::collections::HashSet::new();
        let mut active = BTreeMap::new();
        for dataset in &self.datasets {
            active.insert(dataset.name.as_str(), dataset.independent_active_flag()?);
            used.extend(dataset.groups()?.keys().map(String::as_str));
        }
        for (dataset, variable) in targets {
            if active.get(dataset).copied() != Some(variable) {
                return Err(request_error(format!(
                    "flagbackup cannot restore the separate flag array {variable} in {dataset}; use flagbackup=False for this target"
                )));
            }
        }
        // A partial generation can have a name even when it is not listed.
        let name = (1..)
            .find_map(|index| {
                let name = format!("{prefix}_{index}");
                (!used.contains(format!("{GROUP_PREFIX}{name}").as_str())).then_some(name)
            })
            .expect("finite flag-version names");
        self.save(&name, comment)?;
        Ok(name)
    }

    /// Versions present with one matching generation across all datasets.
    ///
    /// # Errors
    /// If a flag-version record is invalid.
    pub fn list(&self) -> Result<Vec<FlagVersionEntry>, ObservationError> {
        let mut versions = BTreeMap::new();
        for (key, group) in self.datasets[0].groups()? {
            let Some(name) = key.strip_prefix(GROUP_PREFIX) else {
                continue;
            };
            let variable = flag_variable(group)?;
            if owned_variable(variable) && self.complete(key, variable)? {
                versions.insert(
                    (variable, name),
                    FlagVersionEntry {
                        name: name.to_owned(),
                        comment: group
                            .get("description")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                    },
                );
            }
        }
        Ok(versions.into_values().collect())
    }

    /// Save the active flags under `name`. Stage the independent arrays
    /// first, then publish their data-group records. A partially published
    /// generation is excluded from the public list.
    ///
    /// # Errors
    /// For an invalid name, an unrepresentable array, or a storage failure.
    pub fn save(&mut self, name: &str, comment: &str) -> Result<(), ObservationError> {
        let key = version_key(name)?;
        let previous = self
            .list()?
            .into_iter()
            .find(|version| version.name == name);
        let retirement = previous.as_ref().map(FlagVersionEntry::retirement_name);
        let generation = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(storage)?
            .as_nanos();
        let variable = format!("{ARRAY_PREFIX}{generation:032}");
        let mut cache_bytes = 0_usize;
        let mut workspace = 0_usize;
        for dataset in &self.datasets {
            if let Some(record) = dataset.groups()?.get(&key)
                && !owned_variable(flag_variable(record)?)
            {
                return Err(request_error(format!(
                    "flag version {name:?} uses an unowned array"
                )));
            }
            if let Some(backup) = &retirement
                && dataset.groups()?.contains_key(&version_key(backup)?)
            {
                return Err(request_error(format!(
                    "flag version {backup:?} already exists"
                )));
            }
            let active = self.flag_array(dataset, dataset.active()?)?;
            let header = self.flag_header_bytes(active.path().as_str())?;
            // New metadata can be held by the edit, the partition and the
            // processing-set cache together, even while the next array copies.
            cache_bytes = cache_bytes.saturating_add(header.saturating_mul(3));
            workspace = workspace.max(
                header
                    .saturating_mul(4)
                    .saturating_add(array_workspace(dataset, &active, &variable, 2)?),
            );
            let destination = dataset.array_path(&variable);
            if self
                .store
                .size_key(&metadata_key(&destination)?)
                .map_err(storage)?
                .is_some()
            {
                return Err(request_error(format!(
                    "flag destination {destination} already exists"
                )));
            }
        }
        admit(cache_bytes.saturating_add(workspace), self.available)?;
        for dataset in &self.datasets {
            let active = self.flag_array(dataset, dataset.active()?)?;
            if let Err(error) = stage_flags(&self.store, dataset, &active, &variable) {
                for staged in &self.datasets {
                    remove_unused(&self.store, staged, &variable)?;
                }
                return Err(error);
            }
        }
        self.invalidate_root_cache()?;
        if let (Some(previous), Some(backup)) = (previous, retirement) {
            self.alias_version(&key, &version_key(&backup)?, &previous.comment)?;
        }
        let mut edits = Vec::with_capacity(self.datasets.len());
        for dataset in &mut self.datasets {
            let mut group = dataset.active()?.as_object().cloned().ok_or_else(|| {
                invalid(format!("{} has invalid active flag metadata", dataset.name))
            })?;
            group.insert("flag".into(), Value::String(variable.clone()));
            group.insert("description".into(), Value::String(comment.to_owned()));
            let replaced = dataset
                .groups_mut()?
                .insert(key.clone(), Value::Object(group));
            let mut held = 0;
            let metadata = read_document(
                &self.store,
                &metadata_key(&dataset.array_path(&variable))?,
                &mut held,
                self.available,
            )?;
            let unused = match replaced.as_ref().map(flag_variable).transpose()? {
                Some(old) if !dataset.references(old)? => Some(old.to_owned()),
                _ => None,
            };
            let edit = ArrayCacheEdit {
                added: Some((variable.clone(), metadata)),
                removed: unused,
            };
            dataset.update_cache(&edit);
            dataset.publish(&self.store)?;
            if let Some(old) = &edit.removed {
                remove_unused(&self.store, dataset, old)?;
            }
            edits.push(edit);
        }
        self.finish_root_cache(&edits)
    }

    /// Restore a version into the active flag arrays, including the groups
    /// which already shared those arrays. The snapshot itself stays intact.
    ///
    /// # Errors
    /// For a missing or incomplete version, changed flag layout, insufficient
    /// memory, or an I/O error. As for other MSv4 updates, a failure during
    /// writes can leave earlier chunk replacements in place.
    pub fn restore(&self, name: &str, merge: FlagMerge) -> Result<(), ObservationError> {
        let key = self.require_version(name)?;
        for dataset in &self.datasets {
            let active_flag = dataset.independent_active_flag()?;
            let (active, saved) = self.restore_arrays(dataset, &key)?;
            self.admit_array(dataset, &active, active_flag, 4)?;
            self.admit_array(dataset, &saved, flag_variable(&dataset.groups()?[&key])?, 4)?;
        }
        for dataset in &self.datasets {
            let (active, saved) = self.restore_arrays(dataset, &key)?;
            match merge {
                FlagMerge::Replace => copy_array_chunks(&self.store, &saved, &active, true)?,
                FlagMerge::Or => merge_flags(&active, &saved, |a, b| a || b)?,
                FlagMerge::And => merge_flags(&active, &saved, |a, b| a && b)?,
            }
            self.store.sync().map_err(storage)?;
        }
        Ok(())
    }

    /// Move a version to another name. Its new name is published in all
    /// datasets before removing its old name.
    ///
    /// # Errors
    /// For an invalid or occupied name, a missing version, or failed I/O.
    pub fn rename(&mut self, old: &str, new: &str, comment: &str) -> Result<(), ObservationError> {
        let from = self.require_version(old)?;
        let to = version_key(new)?;
        if from == to {
            return Err(request_error(
                "the old and new flag version names must differ",
            ));
        }
        for dataset in &self.datasets {
            let groups = dataset.groups()?;
            let source = &groups[&from];
            self.flag_array(dataset, source)?;
            if let Some(existing) = groups.get(&to)
                && flag_variable(existing)? != flag_variable(source)?
            {
                return Err(request_error(format!(
                    "flag version {new:?} already exists"
                )));
            }
        }
        self.invalidate_root_cache()?;
        self.alias_version(&from, &to, comment)?;
        for dataset in &mut self.datasets {
            dataset.groups_mut()?.remove(&from);
            dataset.publish(&self.store)?;
        }
        self.finish_root_cache(&[])
    }

    fn alias_version(
        &mut self,
        from: &str,
        to: &str,
        comment: &str,
    ) -> Result<(), ObservationError> {
        for dataset in &mut self.datasets {
            let mut record = dataset.groups()?[from].clone();
            record["description"] = Value::String(comment.to_owned());
            dataset.groups_mut()?.insert(to.to_owned(), record);
            dataset.publish(&self.store)?;
        }
        Ok(())
    }

    /// Remove a version and erase only its arrays that no group still uses.
    ///
    /// # Errors
    /// For an invalid or missing version, or failed I/O.
    pub fn delete(&mut self, name: &str) -> Result<(), ObservationError> {
        let key = version_key(name)?;
        let mut found = false;
        for dataset in &self.datasets {
            if let Some(group) = dataset.groups()?.get(&key) {
                let variable = flag_variable(group)?;
                if !owned_variable(variable) {
                    return Err(request_error(format!(
                        "flag version {name:?} uses an unowned array"
                    )));
                }
                let array = self.flag_array(dataset, group)?;
                self.admit_array(dataset, &array, variable, 0)?;
                found = true;
            }
        }
        if !found {
            return Err(request_error(format!("no flag version {name:?}")));
        }
        self.invalidate_root_cache()?;
        let mut edits = Vec::with_capacity(self.datasets.len());
        for dataset in &mut self.datasets {
            let mut edit = ArrayCacheEdit::default();
            if let Some(removed) = dataset.groups_mut()?.remove(&key) {
                let variable = flag_variable(&removed)?;
                if !dataset.references(variable)? {
                    edit.removed = Some(variable.to_owned());
                }
                dataset.update_cache(&edit);
                dataset.publish(&self.store)?;
                remove_unused(&self.store, dataset, variable)?;
            }
            edits.push(edit);
        }
        self.finish_root_cache(&edits)
    }

    fn invalidate_root_cache(&mut self) -> Result<(), ObservationError> {
        // Consolidated metadata is a derived cache. Leaving it in place after a
        // structural edit hides new versions (or exposes erased arrays) in XRADIO.
        if let Some(cache) = &mut self.root_cache
            && !cache.invalidated
        {
            publish(&self.store, &metadata_key("")?, &cache.root)?;
            cache.invalidated = true;
        }
        Ok(())
    }

    fn finish_root_cache(&mut self, edits: &[ArrayCacheEdit]) -> Result<(), ObservationError> {
        let Some(cache) = &mut self.root_cache else {
            return Ok(());
        };
        // A stale or unfamiliar input cache can be discarded. Publish a cache
        // only if it covers the processing set's actual partitions.
        let Some(nodes) = cache
            .inline
            .get_mut("metadata")
            .and_then(Value::as_object_mut)
        else {
            return Ok(());
        };
        if !self
            .datasets
            .iter()
            .all(|dataset| nodes.get(&dataset.name).is_some_and(Value::is_object))
        {
            return Ok(());
        }
        for (index, dataset) in self.datasets.iter().enumerate() {
            nodes[&dataset.name]["attributes"] = dataset.document["attributes"].clone();
            let prefix = format!("{}/", dataset.name);
            if let Some(edit) = edits.get(index) {
                edit.apply(nodes, &prefix);
            }
            if !dataset.cache_covers_groups(nodes, &prefix)? {
                return Ok(());
            }
        }
        // Move the cache into the root for serialization without copying it.
        cache.root["consolidated_metadata"] = std::mem::take(&mut cache.inline);
        let result = publish(&self.store, &metadata_key("")?, &cache.root);
        cache.inline = take_metadata_cache(&mut cache.root).expect("inserted root cache");
        if result.is_ok() {
            cache.invalidated = false;
        }
        result
    }

    fn complete(&self, key: &str, variable: &str) -> Result<bool, ObservationError> {
        for dataset in &self.datasets {
            let Some(group) = dataset.groups()?.get(key) else {
                return Ok(false);
            };
            if flag_variable(group)? != variable {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn require_version(&self, name: &str) -> Result<String, ObservationError> {
        let key = version_key(name)?;
        if let Some(group) = self.datasets[0].groups()?.get(&key) {
            let variable = flag_variable(group)?;
            if owned_variable(variable) && self.complete(&key, variable)? {
                return Ok(key);
            }
        }
        Err(request_error(format!("no complete flag version {name:?}")))
    }

    fn flag_array(
        &self,
        dataset: &DatasetHeader,
        group: &Value,
    ) -> Result<FlagArray, ObservationError> {
        let path = dataset.array_path(flag_variable(group)?);
        admit(
            self.flag_header_bytes(&path)?.saturating_mul(4),
            self.available,
        )?;
        let array = Array::open(Arc::clone(&self.store), &path).map_err(storage)?;
        if array.data_type() != &zarrs::array::data_type::bool() || array.shape().len() != 4 {
            return Err(request_error(format!(
                "{path} must contain four-dimensional boolean flags"
            )));
        }
        Ok(array)
    }

    fn flag_header_bytes(&self, path: &str) -> Result<usize, ObservationError> {
        let key = metadata_key(path)?;
        let bytes = self
            .store
            .size_key(&key)
            .map_err(storage)?
            .ok_or_else(|| invalid(format!("missing flag array header {}", key.as_str())))?;
        Ok(super::decoded_group_metadata_bytes(bytes))
    }

    fn restore_arrays(
        &self,
        dataset: &DatasetHeader,
        key: &str,
    ) -> Result<(FlagArray, FlagArray), ObservationError> {
        let active = self.flag_array(dataset, dataset.active()?)?;
        let saved = self.flag_array(dataset, &dataset.groups()?[key])?;
        if saved.metadata() != active.metadata() {
            return Err(request_error(format!(
                "flag layout changed in {}",
                dataset.name
            )));
        }
        Ok((active, saved))
    }

    fn admit_array(
        &self,
        dataset: &DatasetHeader,
        array: &FlagArray,
        variable: &str,
        buffers: usize,
    ) -> Result<(), ObservationError> {
        let bytes = self
            .flag_header_bytes(array.path().as_str())?
            .saturating_mul(4)
            .saturating_add(array_workspace(dataset, array, variable, buffers)?);
        admit(bytes, self.available)
    }
}

fn array_workspace(
    dataset: &DatasetHeader,
    array: &FlagArray,
    variable: &str,
    buffers: usize,
) -> Result<usize, ObservationError> {
    Ok(seed_directory_bytes(array, &dataset.name, variable)
        .saturating_add(chunk_bytes(array)?.saturating_mul(buffers)))
}

impl DatasetHeader {
    fn groups(&self) -> Result<&Map<String, Value>, ObservationError> {
        self.document
            .pointer("/attributes/data_groups")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid(format!("{} has no data groups", self.name)))
    }

    fn groups_mut(&mut self) -> Result<&mut Map<String, Value>, ObservationError> {
        self.document
            .pointer_mut("/attributes/data_groups")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid(format!("{} has no data groups", self.name)))
    }

    fn active(&self) -> Result<&Value, ObservationError> {
        let groups = self.groups()?;
        groups
            .get("base")
            .or_else(|| {
                groups
                    .iter()
                    .find(|(name, _)| !name.starts_with(GROUP_PREFIX))
                    .map(|(_, group)| group)
            })
            .ok_or_else(|| invalid(format!("{} has no active flag group", self.name)))
    }

    fn independent_active_flag(&self) -> Result<&str, ObservationError> {
        let active = flag_variable(self.active()?)?;
        for (group, record) in self.groups()? {
            if group.starts_with(GROUP_PREFIX) && flag_variable(record)? == active {
                return Err(request_error(format!(
                    "active flags share an array with snapshot {group} in {}",
                    self.name
                )));
            }
        }
        Ok(active)
    }

    fn array_path(&self, variable: &str) -> String {
        format!("/{}/{variable}", self.name)
    }

    fn references(&self, variable: &str) -> Result<bool, ObservationError> {
        Ok(self.groups()?.values().any(|group| {
            GROUP_ROLES
                .iter()
                .any(|role| group.get(role).and_then(Value::as_str) == Some(variable))
        }))
    }

    fn cache_covers_groups(
        &self,
        nodes: &Map<String, Value>,
        prefix: &str,
    ) -> Result<bool, ObservationError> {
        Ok(self.groups()?.values().all(|group| {
            GROUP_ROLES.iter().all(|role| {
                group
                    .get(role)
                    .and_then(Value::as_str)
                    .is_none_or(|name| nodes.contains_key(&format!("{prefix}{name}")))
            })
        }))
    }

    fn update_cache(&mut self, edit: &ArrayCacheEdit) {
        if let Some(nodes) = self
            .document
            .pointer_mut("/consolidated_metadata/metadata")
            .and_then(Value::as_object_mut)
        {
            edit.apply(nodes, "");
        }
    }

    fn publish(&mut self, store: &ReplacingStore) -> Result<(), ObservationError> {
        if let Some(nodes) = self
            .document
            .pointer("/consolidated_metadata/metadata")
            .and_then(Value::as_object)
            && !self.cache_covers_groups(nodes, "")?
        {
            take_metadata_cache(&mut self.document);
        }
        publish(store, &metadata_key(&self.name)?, &self.document)
    }
}

fn version_key(name: &str) -> Result<String, ObservationError> {
    if name.is_empty() || name == "main" || name.contains('/') {
        return Err(request_error(format!("illegal flag version name {name:?}")));
    }
    Ok(format!("{GROUP_PREFIX}{name}"))
}

fn flag_variable(group: &Value) -> Result<&str, ObservationError> {
    group
        .get("flag")
        .and_then(Value::as_str)
        .filter(|name| is_safe_segment(name))
        .ok_or_else(|| invalid("a data group lacks a safe flag array name"))
}

fn read_document(
    store: &ReplacingStore,
    key: &StoreKey,
    held: &mut usize,
    budget: usize,
) -> Result<Value, ObservationError> {
    let missing = || invalid(format!("missing Zarr metadata {}", key.as_str()));
    let size = store.size_key(key).map_err(storage)?.ok_or_else(missing)?;
    *held = held.saturating_add(super::decoded_group_metadata_bytes(size));
    admit(*held, budget)?;
    let raw = store.get(key).map_err(storage)?.ok_or_else(missing)?;
    serde_json::from_slice(&raw).map_err(storage)
}

fn take_metadata_cache(document: &mut Value) -> Option<Value> {
    document
        .as_object_mut()
        .and_then(|fields| fields.remove("consolidated_metadata"))
}

fn publish(
    store: &ReplacingStore,
    key: &StoreKey,
    document: &Value,
) -> Result<(), ObservationError> {
    let bytes = serde_json::to_vec_pretty(document).map_err(storage)?;
    store.set(key, bytes.into()).map_err(storage)?;
    store.sync().map_err(storage)
}

fn admit(required: usize, budget: usize) -> Result<(), ObservationError> {
    if required > budget {
        return Err(ObservationError::OverBudget {
            what: "MSv4 flag versions",
            required,
            budget,
        });
    }
    Ok(())
}

fn stage_flags(
    store: &Arc<ReplacingStore>,
    dataset: &DatasetHeader,
    active: &FlagArray,
    variable: &str,
) -> Result<(), ObservationError> {
    let destination = dataset.array_path(variable);
    let header = metadata_key(active.path().as_str())?;
    let raw_header = store
        .get(&header)
        .map_err(storage)?
        .ok_or_else(|| invalid(format!("missing Zarr metadata {}", header.as_str())))?;
    let copy = Array::new_with_metadata(Arc::clone(store), &destination, active.metadata().clone())
        .map_err(storage)?;
    store
        .set(&metadata_key(&destination)?, raw_header)
        .map_err(storage)?;
    copy_array_chunks(store, active, &copy, false)?;
    store.sync().map_err(storage)
}

fn remove_unused(
    store: &Arc<ReplacingStore>,
    dataset: &DatasetHeader,
    variable: &str,
) -> Result<(), ObservationError> {
    if dataset.references(variable)? {
        return Ok(());
    }
    let path = dataset.array_path(variable);
    if store
        .size_key(&metadata_key(&path)?)
        .map_err(storage)?
        .is_none()
    {
        return Ok(());
    }
    let array = Array::open(Arc::clone(store), &path).map_err(storage)?;
    erase_seed_chunks(store, &array)?;
    store.erase(&metadata_key(&path)?).map_err(storage)?;
    store.sync().map_err(storage)
}

fn merge_flags(
    active: &FlagArray,
    saved: &FlagArray,
    combine: impl Fn(bool, bool) -> bool,
) -> Result<(), ObservationError> {
    let options = super::codec_options();
    for indices in &ArraySubset::new_with_shape(active.chunk_grid_shape().to_vec()).indices() {
        let current = active
            .retrieve_chunk_opt::<Vec<bool>>(&indices, &options)
            .map_err(storage)?;
        let snapshot = saved
            .retrieve_chunk_opt::<Vec<bool>>(&indices, &options)
            .map_err(storage)?;
        let merged: Vec<_> = current
            .into_iter()
            .zip(snapshot)
            .map(|(a, b)| combine(a, b))
            .collect();
        active
            .store_chunk_opt(&indices, merged.as_slice(), &options)
            .map_err(storage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation_io::msv4::store::FailurePoint;

    #[test]
    fn failed_snapshot_copy_preserves_the_previous_version() {
        let scratch = tempfile::tempdir().unwrap();
        let trial = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(trial.as_slice()))
            .unpack(scratch.path())
            .unwrap();
        let path = scratch.path().join("ms_trial.ps.zarr");
        let mut versions = Msv4FlagVersions::open(&path).unwrap();
        versions.save("original", "keep this mask").unwrap();
        let before = versions.list().unwrap();
        let dataset = path.join("ms_trial_0");
        let header = std::fs::read(dataset.join("zarr.json")).unwrap();
        drop(versions);

        let mut versions = Msv4FlagVersions::open(&path).unwrap();
        versions.store.fail_after(1, FailurePoint::BeforeWrite);
        assert!(versions.save("original", "replacement").is_err());
        assert_eq!(std::fs::read(dataset.join("zarr.json")).unwrap(), header);
        assert_eq!(versions.list().unwrap(), before);
        versions.restore("original", FlagMerge::Replace).unwrap();
        let stored_arrays = std::fs::read_dir(&dataset)
            .unwrap()
            .flatten()
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(ARRAY_PREFIX)
                    && entry.path().join("zarr.json").exists()
            })
            .count();
        assert_eq!(stored_arrays, 1);
    }
}
