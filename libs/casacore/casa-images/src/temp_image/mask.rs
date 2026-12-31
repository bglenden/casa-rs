// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_core::ArrayD;
use casa_lattices::{
    Lattice, LatticeMut, ScratchSpace, TempLattice, TempStoragePolicy, TraversalCursorIter,
    TraversalSpec,
};
use ndarray::IxDyn;

use crate::image::{assign_mask_slice, slice_mask_array, validate_mask_slice_write};
use crate::{ImageError, ImageInterface, ImagePixel, MutableImageInterface, PagedImage};

use super::TempImage;

fn validate_mask_name(name: &str) -> Result<(), ImageError> {
    if Path::new(name).file_name().and_then(|n| n.to_str()) != Some(name) {
        return Err(ImageError::InvalidMetadata(format!(
            "Invalid mask name {name}"
        )));
    }
    Ok(())
}

pub(super) enum TempMask {
    Dense(ArrayD<bool>),
    Paged(TempLattice<bool>),
}

impl TempMask {
    pub(super) fn filled(
        shape: &[usize],
        value: bool,
        scratch: Option<&ScratchSpace>,
    ) -> Result<Self, ImageError> {
        let Some(scratch) = scratch else {
            return Ok(Self::Dense(ArrayD::from_elem(IxDyn(shape), value)));
        };
        let mut mask = TempLattice::new(
            shape.to_vec(),
            TempStoragePolicy::Paged {
                scratch: scratch.clone(),
            },
        )?;
        mask.set(value)?;
        Ok(Self::Paged(mask))
    }

    pub(super) fn read(&self) -> Result<ArrayD<bool>, ImageError> {
        match self {
            Self::Dense(data) => Ok(data.clone()),
            Self::Paged(mask) => Ok(mask.get()?),
        }
    }

    pub(super) fn read_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        match self {
            Self::Dense(data) => slice_mask_array(data, start, shape, stride),
            Self::Paged(mask) => Ok(mask.get_slice(start, shape, stride)?),
        }
    }

    pub(super) fn write_slice(
        &mut self,
        data: &ArrayD<bool>,
        start: &[usize],
    ) -> Result<(), ImageError> {
        match self {
            Self::Dense(mask) => assign_mask_slice(mask, data, start),
            Self::Paged(mask) => Ok(mask.put_slice(data, start)?),
        }
    }

    pub(super) fn temp_close(&mut self) -> Result<(), ImageError> {
        if let Self::Paged(mask) = self {
            mask.temp_close()?;
        }
        Ok(())
    }

    pub(super) fn reopen(&mut self) -> Result<(), ImageError> {
        if let Self::Paged(mask) = self {
            mask.reopen()?;
        }
        Ok(())
    }

    pub(super) fn save<T: ImagePixel>(
        &self,
        image: &mut PagedImage<T>,
        name: &str,
    ) -> Result<(), ImageError> {
        let mask = match self {
            Self::Dense(data) => return image.put_mask(name, data),
            Self::Paged(mask) => mask,
        };
        image.create_filled_mask(name, false)?;
        let stride = vec![1; mask.ndim()];
        image.with_mask_slice_writer(name, |write| {
            for cursor in TraversalCursorIter::new(
                mask.shape().to_vec(),
                mask.nice_cursor_shape(),
                TraversalSpec::tiles(),
            ) {
                let cursor = cursor?;
                let data = mask.get_slice(&cursor.position, &cursor.shape, &stride)?;
                write(&data, &cursor.position)?;
            }
            Ok(())
        })
    }
}

// ---- Masks ------------------------------------------------------------------

impl<T: ImagePixel> TempImage<T> {
    /// Creates a full-image mask with the given name.
    pub fn make_mask(
        &mut self,
        name: impl Into<String>,
        set_default: bool,
        initial: bool,
    ) -> Result<(), ImageError> {
        <Self as MutableImageInterface<T>>::make_mask(self, name, set_default, initial)
    }

    /// Returns the default mask contents if a default mask is configured.
    pub fn get_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        <Self as ImageInterface<T>>::get_mask(self)
    }

    /// Set the active pixel mask without registering a named mask.
    ///
    /// # Errors
    /// Returns an error for read-only storage or a mask of the wrong shape.
    pub fn set_anonymous_mask(&mut self, mask: ArrayD<bool>) -> Result<(), ImageError> {
        self.require_local_mask_storage()?;
        if mask.shape() != self.shape() {
            return Err(ImageError::ShapeMismatch {
                expected: self.shape().to_vec(),
                got: mask.shape().to_vec(),
            });
        }
        self.default_mask = None;
        self.anonymous_mask = Some(TempMask::Dense(mask));
        Ok(())
    }

    /// Returns a named mask as a full-image boolean array.
    pub fn get_named_mask(&self, name: &str) -> Result<ArrayD<bool>, ImageError> {
        if let Some(image) = &self.read_only {
            return image.source.get_named_mask(name);
        }
        self.find_named_mask(name)?.read()
    }

    pub(super) fn find_named_mask(&self, name: &str) -> Result<&TempMask, ImageError> {
        self.masks
            .iter()
            .find(|(candidate, _)| candidate == name)
            .map(|(_, mask)| mask)
            .ok_or_else(|| ImageError::MaskNotFound(name.to_string()))
    }

    /// Replaces a named mask.
    pub fn put_mask(&mut self, name: &str, data: &ArrayD<bool>) -> Result<(), ImageError> {
        if let Some(table) = self.stored_masks() {
            return table.define_mask(Some(name), true, false, self.shape(), data);
        }
        self.require_local_mask_storage()?;
        validate_mask_name(name)?;
        if data.shape() != self.shape() {
            return Err(ImageError::ShapeMismatch {
                expected: self.shape().to_vec(),
                got: data.shape().to_vec(),
            });
        }
        if let Some((_, mask)) = self
            .masks
            .iter_mut()
            .find(|(candidate, _)| candidate == name)
        {
            match mask {
                TempMask::Dense(mask) => *mask = data.clone(),
                TempMask::Paged(mask) => mask.put_slice(data, &vec![0; data.ndim()])?,
            }
        } else if let Some(scratch) = self.mask_scratch.as_ref() {
            let mut mask = TempMask::filled(self.shape(), false, Some(scratch))?;
            mask.write_slice(data, &vec![0; data.ndim()])?;
            self.masks.push((name.to_owned(), mask));
        } else {
            self.masks
                .push((name.to_owned(), TempMask::Dense(data.clone())));
        }
        Ok(())
    }

    /// Define a native component-image mask under the table's write lock.
    /// A missing name selects the first unused generated name. Returns
    /// `false` if this attachment uses another kind of image.
    ///
    /// # Errors
    /// Returns an error for invalid data, conflicting names, or failed I/O.
    pub fn define_stored_mask(
        &mut self,
        name: Option<&str>,
        overwrite: bool,
        set_default: bool,
        data: &ArrayD<bool>,
    ) -> Result<bool, ImageError> {
        let Some(table) = self.stored_masks() else {
            return Ok(false);
        };
        table.define_mask(name, overwrite, set_default, self.shape(), data)?;
        Ok(true)
    }

    /// Copies a rectangular block into a named mask, allocating an all-false
    /// mask if this is the first write for that name.
    ///
    /// # Errors
    /// Returns an error for read-only storage or a block outside the image shape.
    pub fn put_mask_slice(
        &mut self,
        name: &str,
        data: &ArrayD<bool>,
        start: &[usize],
    ) -> Result<(), ImageError> {
        if let Some(source) = self.concat_source()
            && name.is_empty()
        {
            return source.write_mask_slice(data, start);
        }
        if self.stored_masks().is_some() {
            return Err(ImageError::CasaSelection(
                "MaskedLattice::pixelMask - no pixelmask available".into(),
            ));
        }
        self.require_local_mask_storage()?;
        if name.is_empty() {
            return self
                .anonymous_mask
                .as_mut()
                .ok_or_else(|| ImageError::MaskNotFound(String::new()))?
                .write_slice(data, start);
        }
        validate_mask_name(name)?;
        if let Some((_, mask)) = self
            .masks
            .iter_mut()
            .find(|(candidate, _)| candidate == name)
        {
            return mask.write_slice(data, start);
        }
        validate_mask_slice_write(self.shape(), data.shape(), start)?;
        let mut mask = TempMask::filled(self.shape(), false, self.mask_scratch.as_ref())?;
        mask.write_slice(data, start)?;
        self.masks.push((name.to_owned(), mask));
        Ok(())
    }

    /// Removes a named mask.
    pub fn remove_mask(&mut self, name: &str) -> Result<(), ImageError> {
        if let Some(table) = self.stored_masks() {
            return table.remove_mask(name);
        }
        self.require_local_mask_storage()?;
        let index = self
            .masks
            .iter()
            .position(|(candidate, _)| candidate == name)
            .ok_or_else(|| ImageError::MaskNotFound(name.into()))?;
        self.masks.remove(index);
        if self.default_mask.as_deref() == Some(name) {
            self.default_mask = None;
        }
        Ok(())
    }

    /// Renames a mask in its original order and keeps it selected if default.
    ///
    /// # Errors
    /// Returns an error if the source is absent or the destination exists.
    pub fn rename_mask(&mut self, from: &str, to: &str) -> Result<(), ImageError> {
        if let Some(table) = self.stored_masks() {
            return table.rename_mask(from, to);
        }
        self.require_local_mask_storage()?;
        validate_mask_name(from)?;
        validate_mask_name(to)?;
        if self.masks.iter().any(|(name, _)| name == to) {
            return Err(ImageError::InvalidMetadata(format!(
                "Mask {to} already exists"
            )));
        }
        let (name, _) = self
            .masks
            .iter_mut()
            .find(|(name, _)| name == from)
            .ok_or_else(|| ImageError::MaskNotFound(from.into()))?;
        *name = to.into();
        if self.default_mask.as_deref() == Some(from) {
            self.default_mask = Some(to.into());
        }
        Ok(())
    }

    /// Sets the default mask name, validating that it exists.
    pub fn set_default_mask(&mut self, name: &str) -> Result<(), ImageError> {
        if let Some(table) = self.stored_masks() {
            return table.set_default_mask(Some(name), self.shape());
        }
        self.require_local_mask_storage()?;
        if !self.masks.iter().any(|(candidate, _)| candidate == name) {
            return Err(ImageError::MaskNotFound(name.to_string()));
        }
        self.default_mask = Some(name.to_string());
        self.anonymous_mask = None;
        Ok(())
    }

    /// Unsets the default mask.
    pub fn unset_default_mask(&mut self) -> Result<(), ImageError> {
        if let Some(table) = self.stored_masks() {
            return table.set_default_mask(None, self.shape());
        }
        self.require_local_mask_storage()?;
        self.default_mask = None;
        self.anonymous_mask = None;
        Ok(())
    }

    /// Returns `true` if a default pixel mask is configured.
    pub fn has_pixel_mask(&self) -> bool {
        <Self as ImageInterface<T>>::has_pixel_mask(self)
    }

    /// Returns the default mask name if present.
    pub fn default_mask_name(&self) -> Option<String> {
        self.read_only.as_ref().map_or_else(
            || self.default_mask.clone(),
            |image| image.source.default_mask_name(),
        )
    }

    /// Returns the names of all stored masks.
    pub fn mask_names(&self) -> Vec<String> {
        self.read_only.as_ref().map_or_else(
            || self.masks.iter().map(|(name, _)| name.clone()).collect(),
            |image| image.source.mask_names(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::CoordinateSystem;
    use casa_core::RecordValue;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use crate::concatenate::{ConcatInput, ConcatenationPlan};
    use crate::image_expr::ImageExprBuilder;
    use crate::virtual_concat::{ConcatImage, ConcatLockState, ConcatMember};
    use crate::{ImageInfo, StoredImageMasks};

    #[test]
    fn mask_names_validate_single_component_and_empty_slice_requires_anonymous_mask() {
        let mut img = TempImage::<f32>::new(
            vec![3, 3],
            CoordinateSystem::new(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        let full = ArrayD::from_elem(IxDyn(&[3, 3]), true);
        let block = ArrayD::from_elem(IxDyn(&[1, 1]), true);

        for bad in ["", ".", "..", "a/b", "/abs"] {
            assert!(img.put_mask(bad, &full).is_err(), "put_mask({bad:?})");
            assert!(
                img.put_mask_slice(bad, &block, &[0, 0]).is_err(),
                "put_mask_slice({bad:?})"
            );
        }
        assert!(img.mask_names().is_empty());

        img.put_mask("m1", &full).unwrap();
        for bad in ["", ".", "..", "a/b", "/abs"] {
            assert!(img.rename_mask("m1", bad).is_err(), "rename_mask({bad:?})");
        }
        assert_eq!(img.mask_names(), vec!["m1".to_string()]);
    }

    #[test]
    fn paged_temp_image_spills_put_mask_and_put_mask_slice_and_temp_closes_masks() {
        let dir = tempfile::tempdir().unwrap();
        let mut img = TempImage::<f32>::new(
            vec![4, 4],
            CoordinateSystem::new(),
            TempStoragePolicy::Paged {
                scratch: ScratchSpace::Directory(dir.path().to_path_buf()),
            },
        )
        .unwrap();
        let full = ArrayD::from_elem(IxDyn(&[4, 4]), true);
        img.put_mask("m1", &full).unwrap();
        assert!(matches!(
            img.find_named_mask("m1").unwrap(),
            TempMask::Paged(_)
        ));

        let block = ArrayD::from_elem(IxDyn(&[2, 2]), true);
        img.put_mask_slice("m2", &block, &[1, 1]).unwrap();
        assert!(matches!(
            img.find_named_mask("m2").unwrap(),
            TempMask::Paged(_)
        ));

        img.temp_close().unwrap();
        img.reopen().unwrap();
        assert_eq!(img.get_named_mask("m1").unwrap(), full);
        assert!(img.get_named_mask("m2").unwrap()[[1, 1]]);
        assert!(!img.get_named_mask("m2").unwrap()[[0, 0]]);
    }

    #[test]
    fn read_only_expression_and_wrapped_image_enforce_mask_contracts() {
        let mut src = TempImage::<f32>::new(
            vec![3, 2],
            CoordinateSystem::new(),
            TempStoragePolicy::Memory,
        )
        .unwrap();
        src.set(2.0).unwrap();
        let mut mask = ArrayD::from_elem(IxDyn(&[3, 2]), true);
        mask[[1, 0]] = false;
        src.put_mask("primary", &mask).unwrap();
        src.put_mask("secondary", &ArrayD::from_elem(IxDyn(&[3, 2]), false))
            .unwrap();
        src.set_default_mask("primary").unwrap();

        let expr = ImageExprBuilder::from_image(&src)
            .unwrap()
            .negate()
            .compile()
            .unwrap();
        let mut expr_view = TempImage::from_expression(expr).unwrap();
        assert!(expr_view.unset_default_mask().is_err());
        assert!(expr_view.remove_mask("mask0").is_err());
        assert!(expr_view.rename_mask("mask0", "mask1").is_err());
        assert!(expr_view.set_default_mask("mask0").is_err());
        assert!(expr_view.has_pixel_mask());

        // General read-only wrapper (without StoredImageMasks) delegates named mask inspection
        // and save_as preserves all named masks and the default mask.
        let read_only_source = DynamicStoredMasks {
            shape: vec![3, 2],
            masks: Mutex::new(MaskStore {
                entries: vec![
                    ("primary".into(), mask.clone()),
                    ("secondary".into(), ArrayD::from_elem(IxDyn(&[3, 2]), false)),
                ],
                default: Some("primary".into()),
            }),
            coords: CoordinateSystem::new(),
            expose_stored_masks: false,
        };
        let mut wrapped = TempImage::from_read_only_image(
            read_only_source,
            "WrappedReadOnly",
            "wrapped is read-only",
        )
        .unwrap();
        assert_eq!(
            wrapped.mask_names(),
            vec!["primary".to_string(), "secondary".to_string()]
        );
        assert_eq!(wrapped.default_mask_name().as_deref(), Some("primary"));
        assert_eq!(wrapped.get_named_mask("primary").unwrap(), mask);
        assert!(
            !wrapped
                .get_named_mask_slice("primary", &[1, 0], &[1, 1], &[1, 1])
                .unwrap()[[0, 0]]
        );
        assert!(wrapped.unset_default_mask().is_err());

        let dir = tempfile::tempdir().unwrap();
        let saved = wrapped.save_as(dir.path().join("wrapped.im")).unwrap();
        assert_eq!(
            saved.mask_names(),
            vec!["primary".to_string(), "secondary".to_string()]
        );
        assert_eq!(saved.default_mask_name().as_deref(), Some("primary"));
        assert_eq!(saved.get_named_mask("primary").unwrap(), mask);
    }

    struct WritableConcatMember {
        path: PathBuf,
        has_mask: Arc<Mutex<bool>>,
    }

    impl ConcatMember<f32> for WritableConcatMember {
        fn path(&self) -> &Path {
            &self.path
        }
        fn shape(&self) -> &[usize] {
            &[2, 2]
        }
        fn is_writable(&self) -> bool {
            true
        }
        fn has_mask(&self) -> bool {
            *self.has_mask.lock().unwrap()
        }
        fn mask_writable(&self) -> bool {
            true
        }
        fn read(
            &self,
            _start: &[usize],
            count: &[usize],
            _stride: &[usize],
        ) -> Result<ArrayD<f32>, ImageError> {
            Ok(ArrayD::from_elem(IxDyn(count), 1.0))
        }
        fn read_mask(
            &self,
            _start: &[usize],
            count: &[usize],
            _stride: &[usize],
        ) -> Result<Option<ArrayD<bool>>, ImageError> {
            Ok(self
                .has_mask()
                .then(|| ArrayD::from_elem(IxDyn(count), true)))
        }
        fn write(&self, _values: &ArrayD<f32>, _start: &[usize]) -> Result<(), ImageError> {
            Ok(())
        }
        fn write_mask(&self, _values: &ArrayD<bool>, _start: &[usize]) -> Result<(), ImageError> {
            Ok(())
        }
        fn write_image_info(
            &self,
            _info: &ImageInfo,
            _record: &RecordValue,
            _axis: usize,
            _offset: usize,
        ) -> Result<(), ImageError> {
            Ok(())
        }
        fn lock(&self, _kind: casa_tables::LockType, _attempts: u32) -> Result<bool, ImageError> {
            Ok(true)
        }
        fn has_lock(&self, _kind: casa_tables::LockType) -> bool {
            false
        }
        fn lock_state(&self) -> ConcatLockState {
            ConcatLockState::Leaf(None)
        }
        fn restore_locks(&self, _state: ConcatLockState) -> Result<(), ImageError> {
            Ok(())
        }
        fn unlock(&self) -> Result<(), ImageError> {
            Ok(())
        }
        fn release_requested_lock(&self) -> Result<(), ImageError> {
            Ok(())
        }
    }

    #[test]
    fn writable_concat_rejects_shadowed_local_masks_and_tracks_dynamic_has_mask() {
        let dir = tempfile::tempdir().unwrap();
        let flag = Arc::new(Mutex::new(false));
        let path0 = dir.path().join("m0.im");
        let path1 = dir.path().join("m1.im");
        let m0 = Arc::new(WritableConcatMember {
            path: path0.clone(),
            has_mask: flag.clone(),
        });
        let m1 = Arc::new(WritableConcatMember {
            path: path1.clone(),
            has_mask: flag.clone(),
        });
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(casa_coordinates::LinearCoordinate::new(
            2,
            vec!["X".into(), "Y".into()],
            vec!["pix".into(), "pix".into()],
        ));
        let info = ImageInfo::default();
        let inputs = [
            ConcatInput {
                path: &path0,
                shape: &[2, 2],
                coordinates: &coords,
                image_info: &info,
                brightness_unit: "",
            },
            ConcatInput {
                path: &path1,
                shape: &[2, 2],
                coordinates: &coords,
                image_info: &info,
                brightness_unit: "",
            },
        ];
        let plan = ConcatenationPlan::new(&inputs, 0, true, false).unwrap();
        let concat = ConcatImage::new(
            dir.path().to_path_buf(),
            plan,
            vec![m0, m1],
            Vec::new(),
            RecordValue::default(),
            String::new(),
            false,
        )
        .unwrap();
        let mut img = TempImage::from_virtual_concat(concat, RecordValue::default()).unwrap();
        assert!(img.is_writable());
        assert!(!img.has_pixel_mask());

        let full = ArrayD::from_elem(IxDyn(&[4, 2]), true);
        assert!(img.put_mask("local", &full).is_err());
        assert!(img.create_filled_mask("local", true).is_err());
        assert!(img.create_filled_pixel_mask(true).is_err());
        assert!(img.set_anonymous_mask(full.clone()).is_err());
        assert!(img.put_mask_slice("local", &full, &[0, 0]).is_err());
        assert!(img.unset_default_mask().is_err());
        assert!(img.mask_names().is_empty());

        // Dynamic member mask changes are reflected immediately (no stale construction snapshot).
        *flag.lock().unwrap() = true;
        assert!(img.has_pixel_mask());
        // Empty-name intrinsic mask write still routes to ConcatImage.
        img.put_mask_slice("", &full, &[0, 0]).unwrap();
    }

    struct MaskStore {
        entries: Vec<(String, ArrayD<bool>)>,
        default: Option<String>,
    }

    struct DynamicStoredMasks {
        shape: Vec<usize>,
        masks: Mutex<MaskStore>,
        coords: CoordinateSystem,
        expose_stored_masks: bool,
    }

    impl StoredImageMasks for DynamicStoredMasks {
        fn define_mask(
            &self,
            requested_name: Option<&str>,
            _overwrite: bool,
            set_default: bool,
            _image_shape: &[usize],
            data: &ArrayD<bool>,
        ) -> Result<(), ImageError> {
            let mut guard = self.masks.lock().unwrap();
            let name = requested_name.unwrap_or("mask0").to_string();
            guard.entries.retain(|(n, _)| n != &name);
            guard.entries.push((name.clone(), data.clone()));
            if set_default {
                guard.default = Some(name);
            }
            Ok(())
        }
        fn create_filled_mask(
            &self,
            name: &str,
            image_shape: &[usize],
            value: bool,
        ) -> Result<(), ImageError> {
            self.define_mask(
                Some(name),
                true,
                false,
                image_shape,
                &ArrayD::from_elem(IxDyn(image_shape), value),
            )
        }
        fn set_default_mask(
            &self,
            name: Option<&str>,
            _image_shape: &[usize],
        ) -> Result<(), ImageError> {
            self.masks.lock().unwrap().default = name.map(str::to_owned);
            Ok(())
        }
        fn rename_mask(&self, _from: &str, _to: &str) -> Result<(), ImageError> {
            Ok(())
        }
        fn remove_mask(&self, name: &str) -> Result<(), ImageError> {
            let mut guard = self.masks.lock().unwrap();
            guard.entries.retain(|(n, _)| n != name);
            if guard.default.as_deref() == Some(name) {
                guard.default = None;
            }
            Ok(())
        }
    }

    impl Lattice<f32> for DynamicStoredMasks {
        fn shape(&self) -> &[usize] {
            &self.shape
        }
        fn get_at(&self, _position: &[usize]) -> Result<f32, casa_lattices::LatticeError> {
            Ok(3.0)
        }
        fn get_slice(
            &self,
            _start: &[usize],
            shape: &[usize],
            _stride: &[usize],
        ) -> Result<ArrayD<f32>, casa_lattices::LatticeError> {
            Ok(ArrayD::from_elem(IxDyn(shape), 3.0))
        }
    }

    impl ImageInterface<f32> for DynamicStoredMasks {
        fn as_any(&self) -> Option<&dyn std::any::Any> {
            Some(self)
        }
        fn stored_masks(&self) -> Option<&dyn StoredImageMasks> {
            self.expose_stored_masks
                .then_some(self as &dyn StoredImageMasks)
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
            None
        }
        fn default_mask_name(&self) -> Option<String> {
            self.masks.lock().unwrap().default.clone()
        }
        fn mask_names(&self) -> Vec<String> {
            self.masks
                .lock()
                .unwrap()
                .entries
                .iter()
                .map(|(n, _)| n.clone())
                .collect()
        }
        fn get_named_mask(&self, name: &str) -> Result<ArrayD<bool>, ImageError> {
            self.masks
                .lock()
                .unwrap()
                .entries
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, data)| data.clone())
                .ok_or_else(|| ImageError::MaskNotFound(name.to_string()))
        }
        fn has_pixel_mask(&self) -> bool {
            self.default_mask_name().is_some()
        }
    }

    #[test]
    fn save_as_reflects_masks_added_or_removed_after_read_only_attachment() {
        let dir = tempfile::tempdir().unwrap();
        let source = DynamicStoredMasks {
            shape: vec![2, 2],
            masks: Mutex::new(MaskStore {
                entries: Vec::new(),
                default: None,
            }),
            coords: CoordinateSystem::new(),
            expose_stored_masks: true,
        };
        let mut img = TempImage::from_read_only_image(source, "Dynamic", "read-only").unwrap();
        assert!(!img.has_pixel_mask());

        // Add mask AFTER opening: save_as must not drop it due to stale construction-time has_mask.
        let mut m = ArrayD::from_elem(IxDyn(&[2, 2]), true);
        m[[0, 1]] = false;
        img.define_stored_mask(Some("added"), true, true, &m)
            .unwrap();
        let saved_with = img.save_as(dir.path().join("with_mask.im")).unwrap();
        assert_eq!(saved_with.default_mask_name().as_deref(), Some("added"));
        assert_eq!(saved_with.get_mask().unwrap(), Some(m));

        // Remove mask AFTER opening: save_as must not fabricate a bogus mask0.
        img.remove_mask("added").unwrap();
        let saved_without = img.save_as(dir.path().join("without_mask.im")).unwrap();
        assert!(saved_without.mask_names().is_empty());
        assert!(saved_without.default_mask_name().is_none());
    }
}
