// SPDX-License-Identifier: LGPL-3.0-or-later

use std::borrow::Cow;

use crate::ImageError;
use crate::image::{ImageHistoryEntry, ImageHistoryRow, ImagePixel, PagedImage};

use super::TempImage;

impl<T: ImagePixel> TempImage<T> {
    fn history_directory(&self) -> Option<&std::path::Path> {
        self.read_only.as_ref()?.source.history_directory()
    }

    /// Returns the history entries.
    pub fn history(&self) -> Result<Vec<String>, ImageError> {
        Ok(self
            .history_rows()?
            .iter()
            .map(|row| row.entry.message.clone())
            .collect())
    }

    /// Appends a history message.
    pub fn add_history(&mut self, msg: impl Into<String>) -> Result<(), ImageError> {
        self.append_history_at("casa-images", &[msg.into()])
    }

    /// Appends history messages with a location retained by future saves.
    ///
    /// # Errors
    /// Returns an error if the system clock is earlier than the UNIX epoch.
    pub fn append_history_at(
        &mut self,
        location: &str,
        messages: &[String],
    ) -> Result<(), ImageError> {
        if messages.is_empty() {
            return Ok(());
        }
        if let Some(path) = self.history_directory() {
            return PagedImage::<f32>::append_logtable_rows(
                &path.join("logtable"),
                location,
                messages,
            );
        }
        let time = ImageHistoryEntry::current_time()?;
        self.history.extend(messages.iter().map(|message| {
            ImageHistoryRow::informational(ImageHistoryEntry {
                priority: "INFO".into(),
                time_mjd_seconds: time,
                location: location.into(),
                message: message.clone(),
            })
        }));
        Ok(())
    }

    /// Append the original FITS or CASA log entries for future saves.
    pub fn append_history_entries(
        &mut self,
        entries: &[ImageHistoryRow],
    ) -> Result<(), ImageError> {
        if entries.is_empty() {
            return Ok(());
        }
        if let Some(path) = self.history_directory() {
            return PagedImage::<f32>::append_logtable_entries(
                &path.join("logtable"),
                entries.iter().map(|row| {
                    (
                        row.entry.time_mjd_seconds,
                        row.entry.location.as_str(),
                        row.entry.message.as_str(),
                        row.entry.priority.as_str(),
                        row.object_id.as_str(),
                    )
                }),
            );
        }
        self.history.extend_from_slice(entries);
        Ok(())
    }

    /// Returns the image's original log rows for derived images.
    ///
    /// # Errors
    /// Returns an error if the native component image's history is unreadable.
    pub fn history_rows(&self) -> Result<Cow<'_, [ImageHistoryRow]>, ImageError> {
        if let Some(path) = self.history_directory() {
            return crate::image::image_history_rows(path).map(Cow::Owned);
        }
        Ok(Cow::Borrowed(&self.history))
    }

    /// Clears the history log.
    pub fn clear_history(&mut self) -> Result<(), ImageError> {
        if let Some(path) = self.history_directory() {
            let logtable = path.join("logtable");
            if logtable.exists() {
                PagedImage::<f32>::reset_logtable(&logtable)?;
            }
            return Ok(());
        }
        self.history.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::path::{Path, PathBuf};

    use casa_coordinates::CoordinateSystem;
    use casa_core::{ArrayD, RecordValue};
    use casa_lattices::{Lattice, LatticeError};
    use ndarray::IxDyn;

    use crate::{ImageError, ImageInfo, ImageInterface, PagedImage, TempImage};

    struct DirHistorySource {
        dir: PathBuf,
        coords: CoordinateSystem,
    }

    impl Lattice<f32> for DirHistorySource {
        fn shape(&self) -> &[usize] {
            &[2, 2]
        }

        fn get_at(&self, _position: &[usize]) -> Result<f32, LatticeError> {
            Ok(1.0)
        }

        fn get_slice(
            &self,
            _start: &[usize],
            shape: &[usize],
            _stride: &[usize],
        ) -> Result<ArrayD<f32>, LatticeError> {
            Ok(ArrayD::from_elem(IxDyn(shape), 1.0))
        }
    }

    impl ImageInterface<f32> for DirHistorySource {
        fn as_any(&self) -> Option<&dyn Any> {
            Some(self)
        }

        fn history_directory(&self) -> Option<&Path> {
            Some(&self.dir)
        }

        fn coordinates(&self) -> &CoordinateSystem {
            &self.coords
        }

        fn units(&self) -> &str {
            "Jy/pixel"
        }

        fn misc_info(&self) -> RecordValue {
            RecordValue::default()
        }

        fn image_info(&self) -> Result<ImageInfo, ImageError> {
            Ok(ImageInfo::default())
        }

        fn name(&self) -> Option<&Path> {
            Some(&self.dir)
        }
    }

    #[test]
    fn history_directory_clear_and_save_as_stay_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let src_dir = dir.path().join("src.im");
        std::fs::create_dir_all(&src_dir).unwrap();
        PagedImage::<f32>::reset_logtable(&src_dir.join("logtable")).unwrap();

        let source = DirHistorySource {
            dir: src_dir.clone(),
            coords: CoordinateSystem::new(),
        };
        let mut img = TempImage::from_read_only_image(source, "TestSource", "read-only").unwrap();
        img.append_history_at("test", &[]).unwrap();
        img.append_history_entries(&[]).unwrap();
        img.add_history("entry-1").unwrap();
        assert_eq!(img.history().unwrap(), vec!["entry-1".to_string()]);

        // save_as must preserve history_directory entries.
        let saved = img.save_as(dir.path().join("saved.im")).unwrap();
        assert_eq!(saved.history().unwrap(), vec!["entry-1".to_string()]);

        // clear_history must clear the backing logtable, not only self.history.
        img.clear_history().unwrap();
        assert!(img.history().unwrap().is_empty());
    }
}
