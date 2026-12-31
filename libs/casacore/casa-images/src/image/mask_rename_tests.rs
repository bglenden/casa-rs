// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_coordinates::CoordinateSystem;
use casa_core::{ArrayValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn};

use super::{MASKS_KEYWORD, PagedImage, make_paged_mask_record, subtable_reference};
use crate::ImageError;

const SHAPE: [usize; 2] = [7, 5];

fn quality_pattern() -> ArrayD<bool> {
    ArrayD::from_shape_fn(IxDyn(&SHAPE), |idx| (idx[0] + 3 * idx[1]) % 3 != 0)
}

fn independent_pattern() -> ArrayD<bool> {
    ArrayD::from_shape_fn(IxDyn(&SHAPE), |idx| (idx[0] + idx[1]) % 2 == 0)
}

fn replacement_pattern() -> ArrayD<bool> {
    ArrayD::from_shape_fn(IxDyn(&SHAPE), |idx| (2 * idx[0] + idx[1]) % 5 == 1)
}

fn mask_ref(image: &PagedImage<f32>, name: &str) -> Option<Value> {
    let Some(Value::Record(masks)) = image.table.keywords().get(MASKS_KEYWORD) else {
        return None;
    };
    let Some(Value::Record(region)) = masks.get(name) else {
        return None;
    };
    region.get("mask").cloned()
}

fn create_shared_fixture(path: &Path, default: &str, extra_string_alias: bool) {
    let mut image = PagedImage::<f32>::create(SHAPE.to_vec(), CoordinateSystem::new(), path)
        .expect("create image");
    image.put_mask("quality", &quality_pattern()).unwrap();
    image
        .put_mask("independent", &independent_pattern())
        .unwrap();
    let Some(Value::Record(masks)) = image.table.keywords_mut().get_mut(MASKS_KEYWORD) else {
        panic!("missing masks keyword");
    };
    let quality_record = masks.get("quality").expect("quality mask").clone();
    masks.upsert("alternate", quality_record);
    if extra_string_alias {
        let mut region = make_paged_mask_record("quality", &SHAPE);
        region.upsert("mask", Value::Scalar(ScalarValue::String("quality".into())));
        masks.upsert("legacy_alias", Value::Record(region));
    }
    image.set_default_mask(default).unwrap();
    image.save().unwrap();
}

#[test]
fn renaming_shared_mask_alias_preserves_backing_table_and_bindings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("alias_rename.image");
    create_shared_fixture(&path, "alternate", false);

    let expected = quality_pattern();
    let independent = independent_pattern();
    let replacement = replacement_pattern();

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(image.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(image.get_named_mask("quality").unwrap(), expected);
    assert_eq!(image.get_named_mask("independent").unwrap(), independent);

    image.rename_mask("alternate", "selected").unwrap();
    assert_eq!(
        image.mask_names(),
        vec!["quality", "independent", "selected"]
    );
    assert_eq!(image.default_mask_name().as_deref(), Some("selected"));
    assert!(path.join("quality").exists());
    assert!(!path.join("selected").exists());
    assert_eq!(
        mask_ref(&image, "selected"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    assert_eq!(
        mask_ref(&image, "quality"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    let cache = image.persistent_masks.borrow();
    assert!(!cache.contains_key("alternate"));
    assert!(cache.contains_key("quality"));
    assert!(cache.contains_key("independent"));
    drop(cache);

    assert_eq!(image.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(image.get_named_mask("selected").unwrap(), expected);
    assert_eq!(image.get_named_mask("quality").unwrap(), expected);
    assert_eq!(image.get_named_mask("independent").unwrap(), independent);
    image.save().unwrap();
    drop(image);

    let mut reopened = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(
        reopened.mask_names(),
        vec!["quality", "independent", "selected"]
    );
    assert_eq!(reopened.default_mask_name().as_deref(), Some("selected"));
    assert_eq!(reopened.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(reopened.get_named_mask("quality").unwrap(), expected);
    assert_eq!(reopened.get_named_mask("independent").unwrap(), independent);

    reopened.put_mask("selected", &replacement).unwrap();
    assert!(!path.join("selected").exists());
    assert_eq!(
        mask_ref(&reopened, "selected"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    let cache = reopened.persistent_masks.borrow();
    assert!(!cache.contains_key("selected"));
    assert!(!cache.contains_key("quality"));
    assert!(cache.contains_key("independent"));
    drop(cache);
    assert_eq!(reopened.get_mask().unwrap(), Some(replacement.clone()));
    assert_eq!(reopened.get_named_mask("quality").unwrap(), replacement);
    assert_eq!(reopened.get_named_mask("independent").unwrap(), independent);
    reopened.save().unwrap();
    drop(reopened);

    let final_image = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(final_image.get_mask().unwrap(), Some(replacement.clone()));
    assert_eq!(final_image.get_named_mask("quality").unwrap(), replacement);
    assert_eq!(
        final_image.get_named_mask("independent").unwrap(),
        independent
    );
}

#[test]
fn renaming_shared_mask_owner_moves_table_and_updates_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner_rename.image");
    create_shared_fixture(&path, "alternate", true);

    let expected = quality_pattern();
    let independent = independent_pattern();
    let replacement = replacement_pattern();

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(image.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(image.get_named_mask("quality").unwrap(), expected);
    assert_eq!(image.get_named_mask("legacy_alias").unwrap(), expected);
    assert_eq!(image.get_named_mask("independent").unwrap(), independent);

    image.rename_mask("quality", "selected").unwrap();
    assert_eq!(
        image.mask_names(),
        vec!["selected", "independent", "alternate", "legacy_alias"]
    );
    assert_eq!(image.default_mask_name().as_deref(), Some("alternate"));
    assert!(path.join("selected").exists());
    assert!(!path.join("quality").exists());
    let expected_ref = Some(Value::TableRef(subtable_reference("selected")));
    assert_eq!(mask_ref(&image, "selected"), expected_ref);
    assert_eq!(mask_ref(&image, "alternate"), expected_ref);
    assert_eq!(mask_ref(&image, "legacy_alias"), expected_ref);
    assert_eq!(
        mask_ref(&image, "independent"),
        Some(Value::TableRef(subtable_reference("independent")))
    );
    let cache = image.persistent_masks.borrow();
    assert!(!cache.contains_key("quality"));
    assert!(!cache.contains_key("alternate"));
    assert!(!cache.contains_key("legacy_alias"));
    assert!(cache.contains_key("independent"));
    drop(cache);

    assert_eq!(image.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(image.get_named_mask("selected").unwrap(), expected);
    assert_eq!(image.get_named_mask("legacy_alias").unwrap(), expected);
    assert_eq!(image.get_named_mask("independent").unwrap(), independent);
    image.save().unwrap();
    drop(image);

    let mut reopened = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(
        reopened.mask_names(),
        vec!["selected", "independent", "alternate", "legacy_alias"]
    );
    assert_eq!(reopened.default_mask_name().as_deref(), Some("alternate"));
    assert_eq!(reopened.get_mask().unwrap(), Some(expected.clone()));
    assert_eq!(reopened.get_named_mask("selected").unwrap(), expected);
    assert_eq!(reopened.get_named_mask("legacy_alias").unwrap(), expected);
    assert_eq!(reopened.get_named_mask("independent").unwrap(), independent);

    reopened.put_mask("selected", &replacement).unwrap();
    let cache = reopened.persistent_masks.borrow();
    assert!(!cache.contains_key("selected"));
    assert!(!cache.contains_key("alternate"));
    assert!(!cache.contains_key("legacy_alias"));
    assert!(cache.contains_key("independent"));
    drop(cache);
    assert_eq!(reopened.get_mask().unwrap(), Some(replacement.clone()));
    assert_eq!(reopened.get_named_mask("selected").unwrap(), replacement);
    assert_eq!(
        reopened.get_named_mask("legacy_alias").unwrap(),
        replacement
    );
    assert_eq!(reopened.get_named_mask("independent").unwrap(), independent);
    reopened.save().unwrap();
    drop(reopened);

    let final_image = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(final_image.get_mask().unwrap(), Some(replacement.clone()));
    assert_eq!(final_image.get_named_mask("selected").unwrap(), replacement);
    assert_eq!(
        final_image.get_named_mask("legacy_alias").unwrap(),
        replacement
    );
    assert_eq!(
        final_image.get_named_mask("independent").unwrap(),
        independent
    );
}

#[test]
fn renaming_default_shared_owner_updates_default_and_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("default_owner_rename.image");
    create_shared_fixture(&path, "quality", false);

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    image.rename_mask("quality", "selected").unwrap();
    assert_eq!(image.default_mask_name().as_deref(), Some("selected"));
    let expected_ref = Some(Value::TableRef(subtable_reference("selected")));
    assert_eq!(mask_ref(&image, "selected"), expected_ref);
    assert_eq!(mask_ref(&image, "alternate"), expected_ref);
    assert_eq!(image.get_mask().unwrap(), Some(quality_pattern()));
    assert_eq!(
        image.get_named_mask("alternate").unwrap(),
        quality_pattern()
    );
    image.save().unwrap();
}

#[test]
fn alias_rename_ignores_unrelated_directory_matching_alias_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("orphan_alias_dir.image");
    create_shared_fixture(&path, "alternate", false);
    let orphan = path.join("alternate");
    std::fs::create_dir(&orphan).unwrap();
    std::fs::write(orphan.join("sentinel"), b"keep").unwrap();

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    image.rename_mask("alternate", "selected").unwrap();
    assert!(orphan.join("sentinel").exists());
    assert!(!path.join("selected").exists());
    assert_eq!(
        mask_ref(&image, "selected"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    assert_eq!(image.get_mask().unwrap(), Some(quality_pattern()));
}

#[test]
fn rename_mask_refuses_occupied_destination_without_moving_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("occupied_dest.image");
    create_shared_fixture(&path, "alternate", false);
    let occupied = path.join("selected");
    std::fs::create_dir(&occupied).unwrap();
    std::fs::write(occupied.join("sentinel"), b"stay").unwrap();

    let mut image = PagedImage::<f32>::open(&path).unwrap();
    assert!(matches!(
        image.rename_mask("quality", "selected"),
        Err(ImageError::Io(_))
    ));
    assert!(path.join("quality").exists());
    assert!(occupied.join("sentinel").exists());
    assert_eq!(
        image.mask_names(),
        vec!["quality", "independent", "alternate"]
    );
    assert_eq!(image.default_mask_name().as_deref(), Some("alternate"));
    assert_eq!(
        mask_ref(&image, "quality"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    assert_eq!(
        mask_ref(&image, "alternate"),
        Some(Value::TableRef(subtable_reference("quality")))
    );
    assert_eq!(image.get_mask().unwrap(), Some(quality_pattern()));
}

#[test]
fn inline_mask_rename_ignores_unrelated_directory_with_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inline_mask.image");
    let mut image = PagedImage::<f32>::create(SHAPE.to_vec(), CoordinateSystem::new(), &path)
        .expect("create image");
    let inline = quality_pattern();
    let mut masks = casa_core::RecordValue::default();
    masks.upsert("inline", Value::Array(ArrayValue::Bool(inline.clone())));
    image
        .table
        .keywords_mut()
        .upsert(MASKS_KEYWORD, Value::Record(masks));
    image.set_default_mask("inline").unwrap();
    let unrelated = path.join("inline");
    std::fs::create_dir(&unrelated).unwrap();
    std::fs::write(unrelated.join("sentinel"), b"keep").unwrap();

    image.rename_mask("inline", "renamed_inline").unwrap();
    assert!(unrelated.join("sentinel").exists());
    assert!(!path.join("renamed_inline").exists());
    assert_eq!(image.mask_names(), vec!["renamed_inline"]);
    assert_eq!(image.default_mask_name().as_deref(), Some("renamed_inline"));
    assert_eq!(image.get_mask().unwrap(), Some(inline));
}
