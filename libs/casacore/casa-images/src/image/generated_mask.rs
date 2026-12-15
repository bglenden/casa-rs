// SPDX-License-Identifier: LGPL-3.0-or-later
//! Updates to an image's generated mask, preserving unrelated tables.

use super::{ArrayD, ImageError, ImagePixel, MASKS_KEYWORD, PagedImage, Value};
use casa_tables::{LockType, TableWriteLock};

impl<T: ImagePixel> PagedImage<T> {
    /// Create or refresh a local generated mask0 under the image write lock.
    /// Refuse a custom default, a shared mask table or an unregistered path.
    /// The caller saves the image metadata after updating pixels.
    pub fn update_generated_mask(&mut self, data: &ArrayD<bool>) -> Result<(), ImageError> {
        const NAME: &str = "mask0";
        let conflict =
            || ImageError::InvalidMetadata("Cannot replace a custom or shared image mask".into());
        if !self.has_lock(LockType::Write) || self.default_mask_name().is_some_and(|s| s != NAME) {
            return Err(conflict());
        }
        if data.shape() != self.shape.as_slice() {
            return Err(ImageError::ShapeMismatch {
                expected: self.shape.clone(),
                got: data.shape().to_vec(),
            });
        }
        let base = self.path.as_ref().ok_or(ImageError::NotPersistent)?;
        let path = base.join(NAME);
        let mut registered = false;
        if let Some(Value::Record(masks)) = self.table.keywords().get(MASKS_KEYWORD) {
            for field in masks.fields() {
                let Value::Record(record) = &field.value else {
                    if field.name == NAME {
                        return Err(conflict());
                    }
                    continue;
                };
                let reference = Self::persistent_mask_relative_path(record)?;
                let local = casa_tables::add_directory(&reference, base) == path;
                if local != (field.name == NAME) {
                    return Err(conflict());
                }
                registered |= local;
            }
        }
        if path.is_symlink()
            || path
                .try_exists()
                .map_err(|e| ImageError::Io(e.to_string()))?
                != registered
        {
            return Err(conflict());
        }
        let lock = registered
            .then(|| TableWriteLock::acquire(&path, 1))
            .transpose()?;
        self.put_mask_slice(NAME, data, &vec![0; data.ndim()])?;
        if let Some(mut lock) = lock {
            lock.record_write();
            lock.release()?;
        }
        self.set_default_mask(NAME)
    }
}
