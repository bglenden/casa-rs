// SPDX-License-Identifier: LGPL-3.0-or-later
//! Write complete model records under a fresh, jointly locked snapshot.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use casa_core::Value;
use casa_tables::{Table, TableWriteLock};

use crate::schema::SubtableId;
use crate::scratch_columns::{Write, change_in_place};
use crate::{MeasurementSet, MsResult};

use super::{
    ModelState, VirtualModelEntry, add_model, clear_model_selection, delete_images, invalid,
    record_images, virtual_model_target_for_field,
};

/// Check a planned placement against a fresh SOURCE snapshot under MAIN.
#[doc(hidden)]
pub fn verify_virtual_model_target_holding(
    ms: &mut MeasurementSet,
    lock: &mut TableWriteLock,
    first_field: i32,
    expected: &Path,
) -> MsResult<()> {
    with_model_locks(ms, Some(lock), |ms, _, _| {
        verify_target(ms, first_field, expected)
    })
}

fn verify_target(ms: &MeasurementSet, field: i32, expected: &Path) -> MsResult<()> {
    let current = virtual_model_target_for_field(ms, field)?
        .canonicalize()
        .map_err(|error| invalid(error.to_string()))?;
    if current != expected {
        return Err(invalid("the virtual model storage target changed"));
    }
    Ok(())
}

/// One attempted publication of all virtual entries for an independent target.
/// Keep this value when retrying the same operation with the same entries.
#[doc(hidden)]
#[derive(Default)]
pub struct VirtualModelPublication {
    stage: PublicationStage,
}

#[derive(Default)]
enum PublicationStage {
    #[default]
    Unwritten,
    // A storage error can leave a recipe readable even when save reports
    // failure. Retrying an increment with an unknown outcome is unsafe.
    Uncertain,
    MainCleanup {
        removed: Vec<(String, Value)>,
        retired_images: Vec<PathBuf>,
    },
    Published,
}

impl VirtualModelPublication {
    /// Whether a record can already refer to the supplied Fourier images.
    pub fn may_reference_images(&self) -> bool {
        !matches!(self.stage, PublicationStage::Unwritten)
    }

    /// Write one complete record (including all Taylor terms) while the
    /// caller holds MAIN. An interrupted MAIN cleanup can be resumed.
    pub fn publish_holding<'a>(
        &mut self,
        ms: &mut MeasurementSet,
        entries: impl IntoIterator<Item = (&'a VirtualModelEntry, bool)>,
        lock: &mut TableWriteLock,
        expected: (i32, &Path),
    ) -> MsResult<()> {
        self.publish(ms, entries, Some(lock), Some(expected), None)
    }

    /// Replace a field's selected windows, retaining its other windows.
    /// Stage the clear and all new entries under the same storage lock.
    pub fn replace_windows_holding<'a>(
        &mut self,
        ms: &mut MeasurementSet,
        entries: impl IntoIterator<Item = &'a VirtualModelEntry>,
        lock: &mut TableWriteLock,
        field: i32,
        spws: &[i32],
    ) -> MsResult<()> {
        self.publish(
            ms,
            entries.into_iter().map(|entry| (entry, true)),
            Some(lock),
            None,
            Some((field, spws)),
        )
    }

    /// Replace the windows only when the planned storage target still owns them.
    /// Verify the route and publish under the same locks.
    pub fn replace_windows_at_holding<'a>(
        &mut self,
        ms: &mut MeasurementSet,
        entries: impl IntoIterator<Item = &'a VirtualModelEntry>,
        lock: &mut TableWriteLock,
        field: i32,
        spws: &[i32],
        expected: &Path,
    ) -> MsResult<()> {
        self.publish(
            ms,
            entries.into_iter().map(|entry| (entry, true)),
            Some(lock),
            Some((field, expected)),
            Some((field, spws)),
        )
    }

    pub(super) fn publish<'a>(
        &mut self,
        ms: &mut MeasurementSet,
        entries: impl IntoIterator<Item = (&'a VirtualModelEntry, bool)>,
        lock: Option<&mut TableWriteLock>,
        expected: Option<(i32, &Path)>,
        replace: Option<(i32, &[i32])>,
    ) -> MsResult<()> {
        match self.stage {
            PublicationStage::Published => return Ok(()),
            PublicationStage::Uncertain => {
                return Err(invalid(
                    "the previous virtual-model write has an uncertain outcome",
                ));
            }
            _ => {}
        }
        let resuming_cleanup = matches!(self.stage, PublicationStage::MainCleanup { .. });
        with_model_locks(ms, lock, |ms, main, source| {
            if let Some((field, path)) = expected {
                verify_target(ms, field, path)?;
            }
            if resuming_cleanup && ms.main_table().path().is_some() {
                // The preceding save and its best-effort reload may both
                // have failed. Confirm the on-disk keywords before cleanup.
                ms.main_table_mut().resync()?;
            }
            if matches!(self.stage, PublicationStage::Unwritten) {
                let mut state = ModelState::read(ms)?;
                let mut retired_images = match replace {
                    Some((field, spws)) => clear_model_selection(ms, &mut state, &[field], spws)?,
                    None => Vec::new(),
                };
                for (entry, incremental) in entries {
                    retired_images.extend(add_model(ms, &mut state, entry, incremental)?);
                }
                if state.source.as_ref().is_some_and(|source| source.changed) {
                    let prior_main = ms.main_table().keywords();
                    let main_upserted = state
                        .main
                        .fields()
                        .iter()
                        .any(|field| prior_main.get(&field.name) != Some(&field.value));
                    if main_upserted {
                        return Err(invalid(
                            "one virtual model publication must target SOURCE or MAIN",
                        ));
                    }
                    let removed = prior_main
                        .fields()
                        .iter()
                        .filter(|field| state.main.get(&field.name).is_none())
                        .map(|field| (field.name.clone(), field.value.clone()))
                        .collect::<Vec<_>>();
                    state.write_source(ms, source, || {
                        self.stage = PublicationStage::Uncertain;
                    })?;
                    self.stage = PublicationStage::MainCleanup {
                        removed,
                        retired_images,
                    };
                } else {
                    self.stage = PublicationStage::Uncertain;
                    state.write_main(ms, main)?;
                    self.stage = PublicationStage::Published;
                    delete_unreferenced_images(ms, retired_images);
                    return Ok(());
                }
            }

            if let PublicationStage::MainCleanup {
                removed,
                retired_images,
            } = &self.stage
            {
                let table = ms.main_table_mut();
                if removed
                    .iter()
                    .any(|(name, value)| table.keywords().get(name) == Some(value))
                {
                    change_in_place(table, 0, Write::Metadata, main, |table| {
                        let keywords = table.keywords_mut();
                        for (name, value) in removed {
                            if keywords.get(name) == Some(value) {
                                keywords.remove(name);
                            }
                        }
                        Ok(())
                    })?;
                }
                delete_unreferenced_images(ms, retired_images.clone());
                self.stage = PublicationStage::Published;
            }
            Ok(())
        })
    }
}

fn delete_unreferenced_images(ms: &MeasurementSet, mut retired: Vec<PathBuf>) {
    // A SOURCE table has no reverse pointers to the MAINs that use it.
    // Another MAIN can still name a grid currently or formerly in SOURCE.
    // Only remove retired grids whose directory belongs to this MAIN.
    let Some(main) = ms
        .main_table()
        .path()
        .and_then(|path| path.canonicalize().ok())
    else {
        return;
    };
    retired.retain(|grid| {
        grid.parent()
            .is_some_and(|parent| parent.canonicalize().is_ok_and(|parent| parent == main))
    });
    if let Some(unreferenced) = filter_unreferenced_images(ms, retired) {
        delete_images(ms, &unreferenced);
    }
}

/// Retain only those candidate grids in `retired` not referenced by any
/// surviving model record in `ms` (MAIN or SOURCE). Returns `None` if any
/// surviving record cannot be read so candidate grids are left intact.
pub(super) fn filter_unreferenced_images(
    ms: &MeasurementSet,
    mut retired: Vec<PathBuf>,
) -> Option<Vec<PathBuf>> {
    if retired.is_empty() {
        return Some(retired);
    }
    // A second field or a legacy MAIN record can still refer to an image
    // removed from the record just updated. An unreadable record leaves the
    // candidate grids intact.
    let referenced = (|| -> MsResult<BTreeSet<PathBuf>> {
        let mut state = ModelState::read(ms)?;
        let mut keys = BTreeSet::new();
        for field in state.main.fields().iter().chain(
            state
                .source
                .iter()
                .flat_map(|source| source.keywords.fields()),
        ) {
            if field.name.starts_with("model_") {
                keys.insert(field.name.clone());
            } else if field.name.starts_with("definedmodel_field_")
                && let Value::Scalar(casa_core::ScalarValue::String(target)) = &field.value
                && !target.is_empty()
                && state.is_defined(target)
            {
                keys.insert(target.clone());
            }
        }
        let mut images = BTreeSet::new();
        for key in keys {
            images.extend(record_images(&state.record(ms, &key)?));
            if let Some(Value::Record(record)) = state.main.get(&key) {
                images.extend(record_images(record));
            }
        }
        Ok(images)
    })()
    .ok()?;
    let referenced = referenced
        .iter()
        .filter_map(|path| path.canonicalize().ok())
        .collect::<BTreeSet<_>>();
    retired.retain(|path| {
        path.canonicalize()
            .is_ok_and(|path| !referenced.contains(&path))
    });
    retired.sort();
    retired.dedup();
    Some(retired)
}

// MAIN fixes the identity of SOURCE and the selected fields. Keep SOURCE
// locked from its reread through record replacement and backing-image cleanup.
pub(super) fn with_model_locks(
    ms: &mut MeasurementSet,
    main: Option<&mut TableWriteLock>,
    edit: impl FnOnce(
        &mut MeasurementSet,
        Option<&mut TableWriteLock>,
        Option<&mut TableWriteLock>,
    ) -> MsResult<()>,
) -> MsResult<()> {
    let mut own_main = if main.is_some() {
        ModelTableLock::Unneeded
    } else {
        ModelTableLock::acquire(ms.main_table_mut(), 0, None)?
    };
    let result = (|| {
        let mut source = match ms.subtable_mut(SubtableId::Source) {
            Some(table) => ModelTableLock::acquire(table, 1, main.as_deref())?,
            None => ModelTableLock::Unneeded,
        };
        let edited = edit(ms, main.or_else(|| own_main.guard()), source.guard());
        let released = match ms.subtable_mut(SubtableId::Source) {
            Some(table) => source.release(table),
            None => Ok(()),
        };
        edited.and(released)
    })();
    let released = own_main.release(ms.main_table_mut());
    result.and(released)
}

enum ModelTableLock {
    Unneeded,
    Separate(TableWriteLock),
    #[cfg(unix)]
    InTable,
}

impl ModelTableLock {
    fn acquire(table: &mut Table, attempts: u32, main: Option<&TableWriteLock>) -> MsResult<Self> {
        let Some(path) = table.path().map(Path::to_path_buf) else {
            return Ok(Self::Unneeded);
        };
        #[cfg(unix)]
        if table.lock_options().is_some() {
            if table.has_lock(casa_tables::LockType::Write) {
                return Ok(Self::Unneeded);
            }
            let result = table.lock(casa_tables::LockType::Write, attempts);
            return match result {
                Ok(true) => Ok(Self::InTable),
                Ok(false) => Err(casa_tables::TableError::LockFailed {
                    path: path.display().to_string(),
                    message: "another process holds the table's lock".to_string(),
                }
                .into()),
                Err(error) => {
                    if table.has_lock(casa_tables::LockType::Write) {
                        let _ = table.unlock_metadata_only_or_discard();
                    }
                    Err(error.into())
                }
            };
        }
        let lock = match main {
            Some(main) => main.acquire_related_to_reread(&path, attempts)?,
            None => TableWriteLock::acquire_to_reread(&path, attempts)?,
        };
        table.resync()?;
        Ok(Self::Separate(lock))
    }

    fn guard(&mut self) -> Option<&mut TableWriteLock> {
        match self {
            Self::Separate(lock) => Some(lock),
            _ => None,
        }
    }

    fn release(self, _table: &mut Table) -> MsResult<()> {
        match self {
            Self::Unneeded => Ok(()),
            Self::Separate(lock) => Ok(lock.release()?),
            #[cfg(unix)]
            Self::InTable => Ok(_table.unlock_metadata_only_or_discard()?),
        }
    }
}

#[cfg(test)]
mod review_tests {
    use std::path::Path;

    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, TableOptions, TableSchema};

    use super::super::*;

    fn unpack(root: &Path, archive: &str, name: &str) -> PathBuf {
        let archive = Path::new(env!("CARGO_MANIFEST_DIR")).join(archive);
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).expect("fixture"),
        ))
        .unpack(root)
        .expect("unpack");
        root.join(name)
    }

    fn text(value: &str) -> Value {
        Value::Scalar(ScalarValue::String(value.to_string()))
    }

    fn entry_with_image(
        combinations: &[[i32; 4]],
        label: &str,
        image: Option<&Path>,
    ) -> VirtualModelEntry {
        let mut fields = vec![RecordField::new("name", text(label))];
        if let Some(path) = image {
            fields.push(RecordField::new("diskimage", text(&path.to_string_lossy())));
        }
        VirtualModelEntry {
            kind: VirtualModelKind::FtMachine,
            index_combination: combinations.to_vec(),
            channel_selection: vec![[0, 0, 2, 1]],
            container: RecordValue::new(fields),
        }
    }

    fn make_dummy_grid(path: &Path) {
        std::fs::create_dir_all(path).expect("grid dir");
        std::fs::write(path.join("table.dat"), b"grid").expect("table.dat");
    }

    #[test]
    fn f7_virtual_model_clear_ids_uses_casa_selection_and_rejects_unmatched_or_huge_ranges() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack(
            root.path(),
            "tests/fixtures/mssel_test_small_multifield_spw.ms.tgz",
            "mssel_test_small_multifield_spw.ms",
        );
        let ms = MeasurementSet::open(&path).expect("open");
        assert_eq!(
            virtual_model_clear_ids(&ms, Some(""), Some("")).expect("empty strings"),
            (vec![], vec![])
        );
        assert!(
            virtual_model_clear_ids(&ms, Some("999"), None).is_err(),
            "unmatched numeric field must error rather than return empty fields"
        );
        assert!(
            virtual_model_clear_ids(&ms, None, Some("0~999999999")).is_err(),
            "unbounded numeric spw range must error without OOM"
        );
        let (fields, spws) = virtual_model_clear_ids(&ms, Some("*"), Some("*")).expect("wildcards");
        assert!(!fields.is_empty());
        assert!(!spws.is_empty());
        let (_, less_spws) = virtual_model_clear_ids(&ms, None, Some("<1")).expect("<1");
        assert_eq!(less_spws, vec![0]);
    }

    #[test]
    fn f8_non_incremental_shared_source_row_replaces_overlap_and_keeps_disjoint() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack(
            root.path(),
            "tests/fixtures/mssel_test_small_multifield_spw.ms.tgz",
            "mssel_test_small_multifield_spw.ms",
        );
        // Point fields 0 and 1 to the same SOURCE_ID (0) so they share SOURCE row 0.
        let field_path = path.join("FIELD");
        let mut field_tbl = Table::open(TableOptions::new(&field_path)).expect("FIELD");
        for row in [0usize, 1usize] {
            field_tbl
                .cell_accessor_mut(row, "SOURCE_ID")
                .expect("SOURCE_ID")
                .set(Value::Scalar(ScalarValue::Int32(0)))
                .expect("set SOURCE_ID");
        }
        field_tbl
            .save(TableOptions::new(&field_path))
            .expect("save FIELD");

        let mut ms = MeasurementSet::open(&path).expect("open");
        let f0 = entry_with_image(&[[0, 0, 1, -1]], "f0_old", None);
        put_virtual_model(&mut ms, &f0, false).expect("put f0");

        // Disjoint field 1 on same SOURCE row preserves field 0.
        let f1 = entry_with_image(&[[1, 0, 1, -1]], "f1_disjoint", None);
        put_virtual_model(&mut ms, &f1, false).expect("put f1 disjoint");
        let after_disjoint = virtual_model(&ms, 0).expect("read").expect("model").record;
        assert_eq!(
            VirtualModelEntry::entries(&after_disjoint)
                .expect("entries")
                .len(),
            2
        );

        // Overlapping multi-field non-incremental model replaces both old entries (no 2x flux).
        let combined = entry_with_image(&[[0, 0, 1, -1], [1, 0, 1, -1]], "combined", None);
        put_virtual_model(&mut ms, &combined, false).expect("put combined");
        let after_combined = virtual_model(&ms, 0).expect("read").expect("model").record;
        let entries = VirtualModelEntry::entries(&after_combined).expect("entries");
        assert_eq!(
            entries.len(),
            1,
            "overlapping entries on shared SOURCE row must be pruned"
        );
        assert_eq!(entries[0].container.get("name"), Some(&text("combined")));
    }

    #[test]
    fn f9_relabel_handles_out_of_order_entries_and_ignores_unrelated_fields() {
        let e2 = entry_with_image(&[[0, 2, 1, -1]], "two", None).to_record();
        let e0 = entry_with_image(&[[0, 0, 1, -1]], "zero", None).to_record();
        let mut record = RecordValue::new(vec![
            RecordField::new("version", int(2)),
            RecordField::new("numft", int(2)),
            RecordField::new("ft_2", Value::Record(e2)),
            RecordField::new("draft_note", text("keep")),
            RecordField::new("ft_0", Value::Record(e0)),
        ]);
        relabel(&mut record, VirtualModelKind::FtMachine);
        let entries = VirtualModelEntry::entries(&record).expect("contiguous after relabel");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].container.get("name"), Some(&text("two")));
        assert_eq!(entries[1].container.get("name"), Some(&text("zero")));
        assert_eq!(record.get("draft_note"), Some(&text("keep")));
    }

    #[test]
    fn f10_f13_partial_spw_clear_retires_dropped_grid_and_preserves_shared_and_custom_key_grids() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack(
            root.path(),
            "tests/fixtures/ms_trial/ms_trial.ms.tgz",
            "ms_trial.ms",
        );
        let grid_spw0 = path.join("FT_MODEL_spw0");
        let grid_spw1 = path.join("FT_MODEL_spw1");
        let grid_shared = path.join("FT_MODEL_shared");
        make_dummy_grid(&grid_spw0);
        make_dummy_grid(&grid_spw1);
        make_dummy_grid(&grid_shared);

        let mut ms = MeasurementSet::open(&path).expect("open");
        put_virtual_model(
            &mut ms,
            &entry_with_image(&[[0, 0, 1, -1]], "s0", Some(&grid_spw0)),
            true,
        )
        .expect("put spw0");
        put_virtual_model(
            &mut ms,
            &entry_with_image(&[[0, 1, 1, -1]], "s1", Some(&grid_spw1)),
            true,
        )
        .expect("put spw1");
        clear_virtual_model(&mut ms, &[0], &[0]).expect("clear spw0 only");
        assert!(!grid_spw0.exists(), "dropped spw0 grid must be deleted");
        assert!(grid_spw1.exists(), "surviving spw1 grid must remain");

        // Field 0 and custom-named field 1 model both reference grid_shared.
        put_virtual_model(
            &mut ms,
            &entry_with_image(&[[0, 0, 1, -1]], "f0", Some(&grid_shared)),
            true,
        )
        .expect("put f0 shared");
        let custom_rec = RecordValue::new(vec![
            RecordField::new("version", int(2)),
            RecordField::new("numft", int(1)),
            RecordField::new(
                "ft_0",
                Value::Record(
                    entry_with_image(&[[1, 0, 1, -1]], "f1", Some(&grid_shared)).to_record(),
                ),
            ),
        ]);
        let mut lock = TableWriteLock::acquire_to_reread(&path, 1).expect("lock");
        ms.main_table_mut()
            .keywords_mut()
            .upsert("definedmodel_field_1", text("custom_key"));
        ms.main_table_mut()
            .keywords_mut()
            .upsert("custom_key", Value::Record(custom_rec));
        lock.record_write();
        ms.main_table_mut()
            .save_metadata_with_write_lock(TableOptions::new(&path), &lock)
            .expect("save custom");
        lock.release().expect("release");

        clear_virtual_model(&mut ms, &[0], &[]).expect("clear field 0");
        assert!(
            grid_shared.exists(),
            "grid referenced by custom_key for field 1 must not be deleted"
        );
    }

    #[test]
    fn f11_corrupt_counts_do_not_spin_or_underflow() {
        let mut huge = RecordValue::new(vec![
            RecordField::new("version", int(2)),
            RecordField::new("numft", int(i32::MAX)),
        ]);
        assert!(record_images(&huge).is_empty());
        assert!(remove_spw(&mut huge, &[0], &[0]));

        let mut min_count = RecordValue::new(vec![
            RecordField::new("version", int(2)),
            RecordField::new("numft", int(i32::MIN)),
            RecordField::new("ft_0", Value::Record(RecordValue::default())),
        ]);
        remove_entry(&mut min_count, VirtualModelKind::FtMachine, "ft_0", false);
        assert_eq!(int_field(&min_count, "numft"), Some(0));
    }

    #[test]
    fn f12_replace_windows_migrates_multi_spw_main_model_to_source() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack(
            root.path(),
            "tests/fixtures/mssel_test_small.ms.tgz",
            "mssel_test_small.ms",
        );
        // Seed a legacy multi-SPW model in MAIN keywords even though SOURCE has rows.
        let legacy = RecordValue::new(vec![
            RecordField::new("version", int(2)),
            RecordField::new("numft", int(2)),
            RecordField::new(
                "ft_0",
                Value::Record(entry_with_image(&[[0, 0, 1, -1]], "old0", None).to_record()),
            ),
            RecordField::new(
                "ft_1",
                Value::Record(entry_with_image(&[[0, 1, 1, -1]], "old1", None).to_record()),
            ),
        ]);
        let mut ms = MeasurementSet::open(&path).expect("open");
        let mut lock = TableWriteLock::acquire_to_reread(&path, 1).expect("lock");
        ms.main_table_mut()
            .keywords_mut()
            .upsert("definedmodel_field_0", text("model_0"));
        ms.main_table_mut()
            .keywords_mut()
            .upsert("model_0", Value::Record(legacy));
        lock.record_write();
        ms.main_table_mut()
            .save_metadata_with_write_lock(TableOptions::new(&path), &lock)
            .expect("seed legacy main");

        let replacement = entry_with_image(&[[0, 0, 1, -1]], "new0", None);
        let mut publication = VirtualModelPublication::default();
        publication
            .replace_windows_holding(&mut ms, [&replacement], &mut lock, 0, &[0])
            .expect("replacing spw 0 should migrate legacy MAIN model to SOURCE");
        lock.release().expect("release");

        let reopened = MeasurementSet::open(&path).expect("reopen");
        assert!(reopened.main_table().keywords().get("model_0").is_none());
        let found = virtual_model(&reopened, 0).expect("read").expect("model");
        assert!(found.source_row.is_some());
        let entries = VirtualModelEntry::entries(&found.record).expect("entries");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].container.get("name"), Some(&text("old1")));
        assert_eq!(entries[1].container.get("name"), Some(&text("new0")));
    }

    #[test]
    fn f15_image_path_uses_main_when_source_table_is_empty() {
        let root = tempfile::tempdir().expect("root");
        let path = unpack(
            root.path(),
            "tests/fixtures/ms_trial/ms_trial.ms.tgz",
            "ms_trial.ms",
        );
        // Create an empty on-disk SOURCE subtable linked from MAIN.
        let src_dir = path.join("SOURCE");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("SOURCE_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("NAME", PrimitiveType::String),
        ])
        .expect("schema");
        Table::with_schema(schema)
            .save(TableOptions::new(&src_dir))
            .expect("save empty SOURCE");
        let mut ms = MeasurementSet::open(&path).expect("open");
        let mut lock = TableWriteLock::acquire_to_reread(&path, 1).expect("lock");
        ms.main_table_mut()
            .keywords_mut()
            .upsert("SOURCE", Value::TableRef("./SOURCE".to_string()));
        lock.record_write();
        ms.main_table_mut()
            .save_metadata_with_write_lock(TableOptions::new(&path), &lock)
            .expect("link empty SOURCE");
        lock.release().expect("release");

        let reopened = MeasurementSet::open(&path).expect("reopen");
        assert_eq!(
            reopened
                .subtable(SubtableId::Source)
                .expect("SOURCE")
                .row_count(),
            0
        );
        let img = virtual_model_image_path(&reopened).expect("path");
        assert_eq!(
            std::fs::canonicalize(img.parent().expect("parent")).expect("parent canon"),
            std::fs::canonicalize(&path).expect("main canon")
        );
    }
}
