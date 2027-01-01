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
        self.check_writable()?;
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
        let expected_path = casa_tables::lexical_absolute(&path);
        let mut registered = false;
        match self.table.keywords().get(MASKS_KEYWORD) {
            Some(Value::Record(masks)) => {
                for field in masks.fields() {
                    let Value::Record(record) = &field.value else {
                        if field.name == NAME {
                            return Err(conflict());
                        }
                        continue;
                    };
                    let reference = Self::persistent_mask_relative_path(record)?;
                    let resolved =
                        casa_tables::try_add_directory(&reference, base).ok_or_else(conflict)?;
                    let local = casa_tables::lexical_absolute(&resolved) == expected_path;
                    if local != (field.name == NAME) {
                        return Err(conflict());
                    }
                    registered |= local;
                }
            }
            None => {}
            Some(_) => return Err(conflict()),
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::image::make_paged_mask_record;
    use casa_coordinates::CoordinateSystem;
    use casa_core::ScalarValue;
    use ndarray::IxDyn;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn update_generated_mask_rejects_unnormalized_shared_alias_and_non_record_masks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.image");
        let shape = vec![2, 2];
        let initial = ArrayD::from_elem(IxDyn(&shape), true);
        let mut created =
            PagedImage::<f32>::create(shape.clone(), CoordinateSystem::new(), &path).unwrap();
        created.put_mask("mask0", &initial).unwrap();
        created.set_default_mask("mask0").unwrap();
        let Some(Value::Record(mut masks)) = created.table.keywords().get(MASKS_KEYWORD).cloned()
        else {
            panic!("missing masks");
        };
        // Alias using `..` that resolves lexically to the same local mask0 directory.
        masks.upsert(
            "alias",
            Value::Record(make_paged_mask_record("././sub/../mask0", &shape)),
        );
        created
            .table
            .keywords_mut()
            .upsert(MASKS_KEYWORD, Value::Record(masks));
        created.save().unwrap();
        drop(created);

        let mut locked = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(locked.lock(LockType::Write, 1).unwrap());
        let replacement = ArrayD::from_elem(IxDyn(&shape), false);
        assert!(matches!(
            locked.update_generated_mask(&replacement),
            Err(ImageError::InvalidMetadata(_))
        ));
        assert_eq!(locked.get_mask().unwrap(), Some(initial.clone()));

        // Degenerate empty/dot mask reference is also refused.
        let Some(Value::Record(mut masks)) = locked.table.keywords().get(MASKS_KEYWORD).cloned()
        else {
            panic!("missing masks");
        };
        masks.upsert("alias", Value::Record(make_paged_mask_record(".", &shape)));
        locked
            .table
            .keywords_mut()
            .upsert(MASKS_KEYWORD, Value::Record(masks));
        assert!(matches!(
            locked.update_generated_mask(&replacement),
            Err(ImageError::InvalidMetadata(_))
        ));

        // Malformed non-record MASKS_KEYWORD is refused.
        locked.table.keywords_mut().upsert(
            MASKS_KEYWORD,
            Value::Scalar(ScalarValue::String("bad".into())),
        );
        assert!(matches!(
            locked.update_generated_mask(&replacement),
            Err(ImageError::InvalidMetadata(_))
        ));
        locked.unlock().unwrap();
    }

    #[test]
    fn update_generated_mask_rejects_read_only_advisory_image() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("readonly.image");
        let shape = vec![2, 2];
        let mut created =
            PagedImage::<f32>::create(shape.clone(), CoordinateSystem::new(), &path).unwrap();
        created.save().unwrap();
        drop(created);
        let lock_file = path.join("table.lock");
        if lock_file.exists() {
            std::fs::remove_file(&lock_file).unwrap();
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();
        let mut locked = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(locked.uses_advisory_locks());
        let err = locked
            .update_generated_mask(&ArrayD::from_elem(IxDyn(&shape), true))
            .unwrap_err();
        assert!(matches!(err, ImageError::CasaSelection(_)), "{err:?}");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}
