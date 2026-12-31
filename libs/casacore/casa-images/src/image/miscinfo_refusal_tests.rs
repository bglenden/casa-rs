// SPDX-License-Identifier: LGPL-3.0-or-later

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::LockType;

use super::*;

struct ModeGuard {
    path: PathBuf,
    mode: u32,
}

impl ModeGuard {
    fn set(path: impl Into<PathBuf>, temporary_mode: u32, restore_mode: u32) -> Self {
        let path = path.into();
        fs::set_permissions(&path, fs::Permissions::from_mode(temporary_mode)).unwrap();
        Self {
            path,
            mode: restore_mode,
        }
    }
}

impl Drop for ModeGuard {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.path, fs::Permissions::from_mode(self.mode));
    }
}

fn make_record(label: &str, value: f64) -> RecordValue {
    RecordValue::new(vec![
        RecordField::new("label", Value::Scalar(ScalarValue::String(label.into()))),
        RecordField::new("offset", Value::Scalar(ScalarValue::Float64(value))),
    ])
}

fn create_image(path: &Path, initial: Option<RecordValue>) -> ArrayD<f32> {
    let pixels = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0_f32, 2.5, -3.0, 4.25]).unwrap();
    let mut image = PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), path).unwrap();
    image.put_slice(&pixels, &[0, 0]).unwrap();
    image
        .put_mask(
            "mask0",
            &ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![true, false, true, true]).unwrap(),
        )
        .unwrap();
    image.set_default_mask("mask0").unwrap();
    image.set_units("Jy/pixel").unwrap();
    if let Some(info) = initial {
        image.set_misc_info(info).unwrap();
    }
    image.save().unwrap();
    pixels
}

fn assert_single_permission_error(result: Result<(), ImageError>) {
    let error = result
        .expect_err("read-only table.dat must refuse setmiscinfo")
        .to_string();
    assert!(
        !error.contains("restoring the previous image metadata"),
        "preflight should refuse before mutating or attempting rollback: {error}"
    );
}

#[test]
fn fresh_read_only_table_dat_refuses_without_mutating_or_persisting() {
    for explicit_write_lock in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        let original = make_record("orig", 1.5);
        let pixels = create_image(&path, Some(original.clone()));
        let expected_mask = PagedImage::<f32>::open(&path)
            .unwrap()
            .get_mask()
            .unwrap()
            .unwrap();
        let log_dir = path.join(LOGTABLE_NAME);
        fs::remove_dir_all(&log_dir).unwrap();
        assert!(!log_dir.exists());

        let control = path.join("table.dat");
        let guard = ModeGuard::set(&control, 0o444, 0o644);
        let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        if explicit_write_lock {
            assert!(image.lock(LockType::Write, 1).unwrap());
        }
        let messages = vec!["Ran ia.setmiscinfo".to_owned()];
        let refused = make_record("refused", 99.0);
        assert_single_permission_error(image.save_misc_info_with_history(
            refused,
            "::image::setmiscinfo",
            &messages,
        ));
        assert_eq!(image.misc_info_ref(), Some(&original));
        assert!(!image.table().holds_unflushed_changes());
        assert!(
            !log_dir.exists(),
            "refused update must not create a missing logtable directory"
        );

        drop(guard);
        image.set_units("K").unwrap();
        image.save().unwrap();
        image.unlock().unwrap();
        drop(image);

        let reopened = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(reopened.misc_info_ref(), Some(&original));
        assert_eq!(reopened.units(), "K");
        assert_eq!(reopened.get().unwrap(), pixels);
        assert_eq!(reopened.get_mask().unwrap().unwrap(), expected_mask);
        assert!(reopened.history().unwrap().is_empty());
        drop(reopened);

        // Retrying after restoring permissions succeeds cleanly.
        let mut writer = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(writer.lock(LockType::Write, 1).unwrap());
        let retried = make_record("retried", 7.25);
        writer
            .save_misc_info_with_history(retried.clone(), "::image::setmiscinfo", &messages)
            .unwrap();
        writer.unlock().unwrap();
        drop(writer);

        let reopened = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(reopened.misc_info_ref(), Some(&retried));
        assert_eq!(reopened.history().unwrap(), messages);
    }
}

#[test]
fn refused_signed_zero_miscinfo_preserves_sign_bit_and_single_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    let original = make_record("same", 0.0);
    create_image(&path, Some(original.clone()));

    let control = path.join("table.dat");
    let guard = ModeGuard::set(&control, 0o444, 0o644);
    let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(image.lock(LockType::Write, 1).unwrap());
    let attempted = make_record("same", -0.0);
    assert_single_permission_error(image.save_misc_info_with_history(
        attempted,
        "::image::setmiscinfo",
        &[],
    ));
    let Some(Value::Scalar(ScalarValue::Float64(in_mem))) =
        image.misc_info_ref().and_then(|rec| rec.get("offset"))
    else {
        panic!("expected offset f64");
    };
    assert_eq!(in_mem.to_bits(), 0.0_f64.to_bits());
    assert!(!image.table().holds_unflushed_changes());

    drop(guard);
    image.unlock().unwrap();
    drop(image);

    let reopened = PagedImage::<f32>::open(&path).unwrap();
    let Some(Value::Scalar(ScalarValue::Float64(on_disk))) =
        reopened.misc_info_ref().and_then(|rec| rec.get("offset"))
    else {
        panic!("expected offset f64");
    };
    assert_eq!(on_disk.to_bits(), 0.0_f64.to_bits());
}

#[test]
fn refused_miscinfo_preserves_pending_edits_and_temp_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    create_image(&path, None);

    let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(image.lock(LockType::Write, 1).unwrap());
    image.set_units("K").unwrap();
    image.temp_history.push("pending note".to_owned());
    assert!(image.table().holds_unflushed_changes());

    let control = path.join("table.dat");
    let guard = ModeGuard::set(&control, 0o444, 0o644);
    assert_single_permission_error(image.save_misc_info_with_history(
        make_record("refused", 3.0),
        "::image::setmiscinfo",
        &["Ran ia.setmiscinfo".to_owned()],
    ));
    assert!(image.misc_info_ref().is_none());
    assert!(image.table().holds_unflushed_changes());
    assert_eq!(image.temp_history, vec!["pending note".to_owned()]);
    assert!(image.history().unwrap().is_empty());

    drop(guard);
    image.save().unwrap();
    image.unlock().unwrap();
    drop(image);

    let reopened = PagedImage::<f32>::open(&path).unwrap();
    assert!(reopened.misc_info_ref().is_none());
    assert_eq!(reopened.units(), "K");
    assert_eq!(reopened.history().unwrap(), vec!["pending note".to_owned()]);
}

#[test]
fn previously_writable_handle_refuses_after_table_dat_becomes_read_only() {
    for unlock_before in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        let v0 = make_record("v0", 1.0);
        let v1 = make_record("v1", 2.0);
        create_image(&path, Some(v0));

        let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert!(image.lock(LockType::Write, 1).unwrap());
        image
            .save_misc_info_with_history(
                v1.clone(),
                "::image::setmiscinfo",
                &["initial".to_owned()],
            )
            .unwrap();
        if unlock_before {
            image.unlock().unwrap();
        }

        let control = path.join("table.dat");
        let guard = ModeGuard::set(&control, 0o444, 0o644);
        assert_single_permission_error(image.save_misc_info_with_history(
            make_record("after_chmod", 9.0),
            "::image::setmiscinfo",
            &["refused".to_owned()],
        ));
        assert_eq!(image.misc_info_ref(), Some(&v1));
        assert_eq!(image.history().unwrap(), vec!["initial".to_owned()]);

        drop(guard);
        if image.has_lock(LockType::Write) {
            image.unlock().unwrap();
        }
        drop(image);

        let reopened = PagedImage::<f32>::open(&path).unwrap();
        assert_eq!(reopened.misc_info_ref(), Some(&v1));
        assert_eq!(reopened.history().unwrap(), vec!["initial".to_owned()]);
    }
}

#[test]
fn ensure_logtable_failure_does_not_dirty_keywords() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    create_image(&path, None);
    let mut setup = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(setup.lock(LockType::Write, 1).unwrap());
    setup.table.keywords_mut().remove(LOGTABLE_KEYWORD);
    setup.save().unwrap();
    setup.unlock().unwrap();
    drop(setup);
    fs::remove_dir_all(path.join(LOGTABLE_NAME)).unwrap();

    let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(image.lock(LockType::Write, 1).unwrap());
    let dir_guard = ModeGuard::set(&path, 0o555, 0o755);
    let result = image.ensure_logtable();
    assert!(result.is_err());
    assert!(image.table().keywords().get(LOGTABLE_KEYWORD).is_none());
    assert!(!image.table().holds_unflushed_changes());
    drop(dir_guard);
    image.unlock().unwrap();
}

#[test]
fn ordinary_writable_miscinfo_round_trips_types_and_preserves_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("image");
    let pixels = create_image(&path, None);
    let mask = PagedImage::<f32>::open(&path)
        .unwrap()
        .get_mask()
        .unwrap()
        .unwrap();

    let rich = RecordValue::new(vec![
        RecordField::new("flag", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new("count", Value::Scalar(ScalarValue::Int32(-7))),
        RecordField::new("scale", Value::Scalar(ScalarValue::Float64(1.25))),
        RecordField::new("text", Value::Scalar(ScalarValue::String("ok".into()))),
        RecordField::new(
            "weights",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
            )),
        ),
        RecordField::new("nested", Value::Record(make_record("inner", -0.0))),
    ]);

    let mut image = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(image.lock(LockType::Write, 1).unwrap());
    image
        .save_misc_info_with_history(rich.clone(), "::image::setmiscinfo", &["set".to_owned()])
        .unwrap();
    assert_eq!(image.misc_info_ref(), Some(&rich));
    image.unlock().unwrap();
    drop(image);

    let reopened = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(reopened.misc_info_ref(), Some(&rich));
    assert_eq!(reopened.units(), "Jy/pixel");
    assert_eq!(reopened.get().unwrap(), pixels);
    assert_eq!(reopened.get_mask().unwrap().unwrap(), mask);
    assert_eq!(reopened.history().unwrap(), vec!["set".to_owned()]);
    let Some(Value::Record(nested)) = reopened.misc_info_ref().and_then(|rec| rec.get("nested"))
    else {
        panic!("expected nested record");
    };
    let Some(Value::Scalar(ScalarValue::Float64(offset))) = nested.get("offset") else {
        panic!("expected nested offset");
    };
    assert_eq!(offset.to_bits(), (-0.0_f64).to_bits());
    drop(reopened);

    let mut clearer = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
    assert!(clearer.lock(LockType::Write, 1).unwrap());
    clearer
        .save_misc_info_with_history(RecordValue::default(), "::image::setmiscinfo", &[])
        .unwrap();
    clearer.unlock().unwrap();
    drop(clearer);

    let reopened = PagedImage::<f32>::open(&path).unwrap();
    assert_eq!(reopened.misc_info(), RecordValue::default());
}
