// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Read the image log including CASA priority, timestamp, and location.
pub fn image_history_entries(path: impl AsRef<Path>) -> Result<Vec<ImageHistoryEntry>, ImageError> {
    Ok(image_history_rows(path)?
        .into_iter()
        .map(|row| row.entry)
        .collect())
}

/// Reads the original log rows including their object identifiers.
pub fn image_history_rows(path: impl AsRef<Path>) -> Result<Vec<ImageHistoryRow>, ImageError> {
    let image = path.as_ref();
    if image.is_file() {
        return crate::fits_read::history_rows(image);
    }
    let logtable_path = image.join(LOGTABLE_NAME);
    if !logtable_path.exists() {
        let table = Table::open_metadata_only(TableOptions::new(image))?;
        if table.keywords().get(LOGTABLE_KEYWORD).is_some() {
            return Err(ImageError::InvalidMetadata(
                "image history table is missing".into(),
            ));
        }
        return Ok(Vec::new());
    }
    let table = Table::open(TableOptions::new(logtable_path))?;
    let mut entries = Vec::with_capacity(table.row_count());
    for row in 0..table.row_count() {
        let time = table.cell_accessor(row, "TIME")?.value()?;
        let priority = table
            .cell_accessor(row, "PRIORITY")
            .ok()
            .and_then(|cell| cell.value().ok().flatten())
            .and_then(|value| match value {
                Value::Scalar(ScalarValue::String(priority)) if !priority.trim().is_empty() => {
                    Some(priority.trim().to_string())
                }
                _ => None,
            })
            .unwrap_or_else(|| "INFO".to_string());
        let location = table.cell_accessor(row, "LOCATION")?.value()?;
        let message = table.cell_accessor(row, "MESSAGE")?.value()?;
        let object_id = match table
            .cell_accessor(row, "OBJECT_ID")
            .ok()
            .and_then(|cell| cell.value().ok().flatten())
        {
            Some(Value::Scalar(ScalarValue::String(value))) => value.clone(),
            _ => String::new(),
        };
        match (time, location, message) {
            (
                Some(Value::Scalar(ScalarValue::Float64(time))),
                Some(Value::Scalar(ScalarValue::String(location))),
                Some(Value::Scalar(ScalarValue::String(message))),
            ) => entries.push(ImageHistoryRow {
                entry: ImageHistoryEntry {
                    time_mjd_seconds: *time,
                    priority,
                    location: location.clone(),
                    message: message.clone(),
                },
                object_id,
            }),
            _ => {
                return Err(ImageError::InvalidMetadata(format!(
                    "invalid history entry at row {row}"
                )));
            }
        }
    }
    Ok(entries)
}

/// Appends `messages` from `origin` to the `logtable` of the image at `image`,
/// whatever its pixel type, as `image.sethistory` does: its `LogOrigin` gives
/// each the location `::origin`.
///
/// # Errors
///
/// When the `logtable` can't be opened or saved.
pub fn add_image_history(
    image: &Path,
    origin: &str,
    messages: &[String],
) -> Result<(), ImageError> {
    PagedImage::<f32>::append_logtable_rows(
        &image.join(LOGTABLE_NAME),
        &format!("::{origin}"),
        messages,
    )
}

/// Appends full [`ImageHistoryEntry`] rows to the `logtable` of `image` in
/// a single table write, preserving timestamps, priorities, and locations.
///
/// # Errors
///
/// When the `logtable` cannot be opened or saved.
pub fn append_image_history_entries(
    image: &Path,
    entries: &[ImageHistoryEntry],
) -> Result<(), ImageError> {
    PagedImage::<f32>::append_logtable_entries(
        &image.join(LOGTABLE_NAME),
        entries.iter().map(|entry| {
            (
                entry.time_mjd_seconds,
                entry.location.as_str(),
                entry.message.as_str(),
                entry.priority.as_str(),
                "",
            )
        }),
    )
}

impl<T: ImagePixel> PagedImage<T> {
    /// Returns the history entries associated with the image.
    pub fn history(&self) -> Result<Vec<String>, ImageError> {
        match &self.path {
            Some(path) => Self::read_logtable(&Self::logtable_path(path)),
            None => Ok(self.temp_history.clone()),
        }
    }

    /// Appends a history message.
    pub fn add_history(&mut self, msg: impl Into<String>) -> Result<(), ImageError> {
        self.check_writable()?;
        let msg = msg.into();
        match self.path.clone() {
            Some(path) => {
                self.ensure_logtable()?;
                Self::append_logtable_row(&Self::logtable_path(&path), &msg)?;
                Ok(())
            }
            None => {
                self.temp_history.push(msg);
                Ok(())
            }
        }
    }

    /// Appends a group of history messages with a casacore `LOCATION` value.
    ///
    /// # Errors
    /// Returns an error if the log table cannot be created, written or locked.
    pub fn append_history_at(
        &mut self,
        location: &str,
        messages: &[String],
    ) -> Result<(), ImageError> {
        self.check_writable()?;
        if messages.is_empty() {
            return Ok(());
        }
        if let Some(path) = self.path.clone() {
            self.ensure_logtable()?;
            Self::append_logtable_rows(&Self::logtable_path(&path), location, messages)
        } else {
            self.temp_history.extend_from_slice(messages);
            Ok(())
        }
    }

    /// Saves a replacement misc-info record and appends history only after
    /// the image save succeeds. Call with the image write lock held.
    ///
    /// # Errors
    /// On a failed save, restore the previous keyword so a later flush
    /// cannot publish the refused record. Report any failure to restore it.
    pub fn save_misc_info_with_history(
        &mut self,
        info: RecordValue,
        location: &str,
        messages: &[String],
    ) -> Result<(), ImageError> {
        self.check_writable()?;
        let base = self.path.clone().ok_or(ImageError::NotPersistent)?;
        // Preflight before ensure_logtable(), replace_misc_info(), or any
        // staged mask/history flush. The atomic save still checks O_WRONLY
        // at commit time to close TOCTOU races.
        casa_tables::publication::check_write_access(&base.join("table.dat"))
            .map_err(|error| ImageError::Io(error.to_string()))?;
        #[cfg(unix)]
        let can_reload =
            self.has_lock(casa_tables::LockType::Write) && !self.table.holds_unflushed_changes();
        #[cfg(not(unix))]
        let can_reload = false;
        let log = if messages.is_empty() {
            None
        } else {
            self.ensure_logtable()?;
            Some(Self::logtable_path(&base))
        };
        let previous = self.replace_misc_info(info);
        let publish = self.save().and_then(|()| match log {
            Some(path) => Self::append_logtable_rows(&path, location, messages),
            None => Ok(()),
        });
        if let Err(error) = publish {
            return Err(self.rollback_keyword("miscinfo", previous, can_reload, error));
        }
        Ok(())
    }

    /// Saves image metadata with history while holding the native log write lock.
    /// With `info == None` the operation appends history only.
    ///
    /// # Errors
    /// Returns an error if the record is invalid or if the image or its log
    /// cannot be read, locked or written.
    pub fn save_image_info_with_history(
        &mut self,
        info: Option<&RecordValue>,
        location: &str,
        messages: &[String],
    ) -> Result<(), ImageError> {
        self.check_writable()?;
        let base = self.path.clone().ok_or(ImageError::NotPersistent)?;
        if let Some(record) = info {
            ImageInfo::from_record(record)?;
        }
        casa_tables::publication::check_write_access(&base.join("table.dat"))
            .map_err(|error| ImageError::Io(error.to_string()))?;
        #[cfg(unix)]
        let can_reload =
            self.has_lock(casa_tables::LockType::Write) && !self.table.holds_unflushed_changes();
        #[cfg(not(unix))]
        let can_reload = false;
        let prepared_log = if messages.is_empty() {
            None
        } else {
            let log_path = Self::logtable_path(&base);
            self.ensure_logtable()?;
            let lock = TableWriteLock::acquire_to_reread(&log_path, 0)?;
            let mut log = Table::open(TableOptions::new(&log_path))?;
            let time = ImageHistoryEntry::current_time()?;
            Self::add_logtable_entries(
                &mut log,
                messages
                    .iter()
                    .map(|message| (time, location, message.as_str(), "INFO", "")),
            )?;
            Some((log_path, lock, log))
        };
        let previous = info.map(|_| self.table.keywords().get("imageinfo").cloned());
        if let Some(record) = info {
            self.set_image_info_record(record.clone())?;
        }
        let (publish, lock) = match prepared_log {
            Some((log_path, lock, log)) => {
                let result = self.save().and_then(|()| {
                    log.save_with_write_lock(TableOptions::new(&log_path), Some(&lock))
                        .map_err(ImageError::from)
                });
                (result, Some(lock))
            }
            None => (self.save(), None),
        };
        if let Err(error) = publish {
            if let Some(previous) = previous {
                return Err(self.rollback_keyword("imageinfo", previous, can_reload, error));
            }
            return Err(error);
        }
        if let Some(lock) = lock {
            lock.release()?;
        }
        Ok(())
    }

    fn rollback_keyword(
        &mut self,
        name: &str,
        previous: Option<Value>,
        can_reload: bool,
        error: ImageError,
    ) -> ImageError {
        // A failure can precede table.dat publication or follow it
        // (table.info or history). A reload proves the old record survived
        // only if it distinguishes the two values (e.g. +0 == -0).
        if can_reload
            && self.table.keywords().get(name) != previous.as_ref()
            && self.table.resync().is_ok()
            && self.table.keywords().get(name) == previous.as_ref()
        {
            return error;
        }
        if let Err(restore) = self.restore_keyword(name, previous, &error) {
            if can_reload {
                let _ = self.table.resync_or_discard();
            }
            return restore;
        }
        error
    }

    fn restore_keyword(
        &mut self,
        name: &str,
        previous: Option<Value>,
        error: &ImageError,
    ) -> Result<(), ImageError> {
        let keywords = self.table.keywords_mut();
        if let Some(previous) = previous {
            keywords.upsert(name, previous);
        } else {
            keywords.remove(name);
        }
        self.save().map_err(|restore| {
            ImageError::Io(format!(
                "{error}; restoring the previous image metadata also failed: {restore}"
            ))
        })
    }

    /// Append imported history with its original location and MJD time.
    ///
    /// # Errors
    /// Returns an error if the image log cannot be created, written or locked.
    pub fn append_history_entries(
        &mut self,
        entries: &[ImageHistoryRow],
    ) -> Result<(), ImageError> {
        self.check_writable()?;
        if entries.is_empty() {
            return Ok(());
        }
        if let Some(path) = self.path.clone() {
            self.ensure_logtable()?;
            Self::append_logtable_entries(
                &Self::logtable_path(&path),
                entries.iter().map(|entry| {
                    (
                        entry.entry.time_mjd_seconds,
                        entry.entry.location.as_str(),
                        entry.entry.message.as_str(),
                        entry.entry.priority.as_str(),
                        entry.object_id.as_str(),
                    )
                }),
            )
        } else {
            self.temp_history
                .extend(entries.iter().map(|row| row.entry.message.clone()));
            Ok(())
        }
    }

    /// Clears the history log.
    pub fn clear_history(&mut self) -> Result<(), ImageError> {
        self.check_writable()?;
        match self.path.clone() {
            Some(path) => {
                self.ensure_logtable()?;
                Self::reset_logtable(&Self::logtable_path(&path))?;
                Ok(())
            }
            None => {
                self.temp_history.clear();
                Ok(())
            }
        }
    }
}

impl<T: ImagePixel> PagedImage<T> {
    pub(super) fn ensure_logtable(&mut self) -> Result<(), ImageError> {
        if let Some(path) = &self.path {
            let logtable_path = Self::logtable_path(path);
            if !logtable_path.exists() {
                Self::reset_logtable(&logtable_path)?;
            }
            let expected = Value::TableRef(subtable_reference(LOGTABLE_NAME));
            if self.table.keywords().get(LOGTABLE_KEYWORD) != Some(&expected) {
                self.table.keywords_mut().upsert(LOGTABLE_KEYWORD, expected);
            }
        }
        Ok(())
    }

    pub(super) fn logtable_path(path: &Path) -> PathBuf {
        path.join(LOGTABLE_NAME)
    }

    /// Resets a paged image's history table. Propagates failures to open or update its persisted
    /// metadata.
    pub fn reset_logtable(path: &Path) -> Result<(), ImageError> {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("PRIORITY", PrimitiveType::String),
            ColumnSchema::scalar("MESSAGE", PrimitiveType::String),
            ColumnSchema::scalar("LOCATION", PrimitiveType::String),
            ColumnSchema::scalar("OBJECT_ID", PrimitiveType::String),
        ])
        .map_err(|e| ImageError::Table(e.to_string()))?;
        let table = Table::with_schema(schema);
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.is_symlink() => {
                return Err(ImageError::InvalidMetadata(format!(
                    "refusing to reset symlinked logtable {}",
                    path.display()
                )));
            }
            Ok(meta) if meta.is_dir() => {
                if path.join("table.dat").is_file() {
                    // Overwrite atomically in place so Table::save enforces
                    // locks, stages/rolls back on error, and publishes sync data.
                    table.save(TableOptions::new(path))?;
                    return Ok(());
                }
                std::fs::remove_dir_all(path).map_err(|e| ImageError::Io(e.to_string()))?;
            }
            Ok(_) => {
                return Err(ImageError::Io(format!(
                    "logtable path is not a directory: {}",
                    path.display()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(ImageError::Io(error.to_string())),
        }
        table.save(TableOptions::new(path))?;
        Ok(())
    }

    pub(super) fn append_logtable_row(path: &Path, message: &str) -> Result<(), ImageError> {
        Self::append_logtable_rows(
            path,
            "casa-images",
            std::slice::from_ref(&message.to_string()),
        )
    }

    /// Appends `messages` in one save, each at `location`, with `TIME` in
    /// MJD seconds, as casacore's `TableLogSink` writes it.
    pub(crate) fn append_logtable_rows(
        path: &Path,
        location: &str,
        messages: &[String],
    ) -> Result<(), ImageError> {
        let time = ImageHistoryEntry::current_time()?;
        Self::append_logtable_entries(
            path,
            messages
                .iter()
                .map(|message| (time, location, message.as_str(), "INFO", "")),
        )
    }

    pub(crate) fn append_logtable_entries<'a>(
        path: &Path,
        entries: impl IntoIterator<Item = (f64, &'a str, &'a str, &'a str, &'a str)>,
    ) -> Result<(), ImageError> {
        let mut entries = entries.into_iter().peekable();
        if entries.peek().is_none() {
            return Ok(());
        }
        // casacore takes a reopened table's row count from the sync data in
        // `table.lock`, which this lock publishes: a save alone leaves a
        // `logtable` CASA wrote unreadable to it.
        let lock = TableWriteLock::acquire(path, 1)?;
        let mut table = Table::open(TableOptions::new(path))?;
        Self::add_logtable_entries(&mut table, entries)?;
        table.save_with_write_lock(TableOptions::new(path), Some(&lock))?;
        lock.release()?;
        Ok(())
    }

    pub(super) fn add_logtable_entries<'a>(
        table: &mut Table,
        entries: impl IntoIterator<Item = (f64, &'a str, &'a str, &'a str, &'a str)>,
    ) -> Result<(), ImageError> {
        for (time, location, message, priority, object_id) in entries {
            table.add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                RecordField::new(
                    "PRIORITY",
                    Value::Scalar(ScalarValue::String(priority.into())),
                ),
                RecordField::new(
                    "MESSAGE",
                    Value::Scalar(ScalarValue::String(message.into())),
                ),
                RecordField::new(
                    "LOCATION",
                    Value::Scalar(ScalarValue::String(location.into())),
                ),
                RecordField::new(
                    "OBJECT_ID",
                    Value::Scalar(ScalarValue::String(object_id.into())),
                ),
            ]))?;
        }
        Ok(())
    }

    pub(super) fn read_logtable(path: &Path) -> Result<Vec<String>, ImageError> {
        if !path.exists() {
            return Ok(Vec::new());
        }
        let table = Table::open(TableOptions::new(path))?;
        let mut messages = Vec::new();
        for row in 0..table.row_count() {
            if let Ok(Some(Value::Scalar(ScalarValue::String(message)))) = table
                .cell_accessor(row, "MESSAGE")
                .and_then(|cell| cell.value())
            {
                messages.push(message.clone());
            }
        }
        Ok(messages)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use casa_tables::LockType;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn save_image_info_with_history_preflights_validation_and_writability() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("imginfo.image");
        let mut created =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &path).unwrap();
        created.save().unwrap();
        drop(created);
        let log_dir = path.join(LOGTABLE_NAME);
        std::fs::remove_dir_all(&log_dir).unwrap();

        let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(image.lock(LockType::Write, 1).unwrap());

        // Malformed imageinfo must be rejected before creating logtable or dirtying keywords.
        let mut invalid = RecordValue::default();
        invalid.upsert("imagetype", Value::Scalar(ScalarValue::Int32(42)));
        let err = image
            .save_image_info_with_history(Some(&invalid), "::test", &["msg".into()])
            .unwrap_err();
        assert!(matches!(err, ImageError::InvalidMetadata(_)), "{err:?}");
        assert!(!log_dir.exists());
        assert!(!image.table().holds_unflushed_changes());

        // Read-only table.dat must be rejected cleanly before creating logtable.
        let control = path.join("table.dat");
        std::fs::set_permissions(&control, std::fs::Permissions::from_mode(0o444)).unwrap();
        let valid = ImageInfo {
            object_name: "M31".into(),
            ..ImageInfo::default()
        }
        .to_record();
        let err = image
            .save_image_info_with_history(Some(&valid), "::test", &["msg".into()])
            .unwrap_err();
        assert!(
            !err.to_string()
                .contains("restoring the previous image metadata"),
            "{err}"
        );
        assert!(!log_dir.exists());
        assert!(!image.table().holds_unflushed_changes());
        std::fs::set_permissions(&control, std::fs::Permissions::from_mode(0o644)).unwrap();

        // Empty messages saves imageinfo without creating/rewriting logtable.
        image
            .save_image_info_with_history(Some(&valid), "::test", &[])
            .unwrap();
        assert_eq!(image.image_info().unwrap().object_name, "M31");
        image.unlock().unwrap();
    }

    #[test]
    fn reset_logtable_refuses_symlink_and_preserves_locked_table() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("other");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("keep"), b"ok").unwrap();
        let link = dir.path().join("logtable_link");
        symlink(&target, &link).unwrap();
        assert!(PagedImage::<f32>::reset_logtable(&link).is_err());
        assert_eq!(std::fs::read(target.join("keep")).unwrap(), b"ok");

        let img_path = dir.path().join("locked_log.image");
        let mut img =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &img_path).unwrap();
        img.add_history("keep-me").unwrap();
        img.save().unwrap();
        let log_path = img_path.join(LOGTABLE_NAME);
        let held = TableWriteLock::acquire(&log_path, 1).unwrap();
        assert!(PagedImage::<f32>::reset_logtable(&log_path).is_err());
        held.release().unwrap();
        assert_eq!(img.history().unwrap(), vec!["keep-me".to_string()]);

        // Unlocked reset succeeds atomically and bumps the lock counter.
        let before = TableWriteLock::acquire(&log_path, 1)
            .and_then(|l| l.modify_counter())
            .unwrap();
        PagedImage::<f32>::reset_logtable(&log_path).unwrap();
        let after = TableWriteLock::acquire(&log_path, 1)
            .and_then(|l| l.modify_counter())
            .unwrap();
        assert!(img.history().unwrap().is_empty());
        assert_ne!(before, after);
    }

    #[test]
    fn ensure_logtable_does_not_dirty_clean_table_when_keyword_matches() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("clean_log.image");
        let mut created =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &path).unwrap();
        created.save().unwrap();
        drop(created);

        let mut locked = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(locked.lock(LockType::Write, 1).unwrap());
        assert!(!locked.table().holds_unflushed_changes());
        locked.ensure_logtable().unwrap();
        assert!(!locked.table().holds_unflushed_changes());
        locked.unlock().unwrap();
    }
}
