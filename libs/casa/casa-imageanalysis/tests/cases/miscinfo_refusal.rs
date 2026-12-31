// SPDX-License-Identifier: LGPL-3.0-or-later

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_imageanalysis::tool::attachment::{AttachedImage, no_external_open};
use casa_imageanalysis::tool::create::{PixelArrayInput, create_from_array};
use casa_imageanalysis::tool::locking::{has_lock, lock_image, unlock_image};
use casa_imageanalysis::tool::metadata::{
    brightness_unit, image_history, misc_info, set_brightness_unit, set_misc_info,
};
use casa_imageanalysis::tool::pixels::{ChunkData, PixelChunk, read_chunk_casa, write_chunk_casa};
use ndarray::{ArrayD, IxDyn};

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

fn make_image(path: &Path, initial: &RecordValue) -> ArrayD<f32> {
    let data = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0_f32, 2.0, 3.0, 4.0]).unwrap();
    let (handle, _) = create_from_array(
        path.to_str().unwrap(),
        PixelArrayInput::Float(data.clone()),
        None,
        false,
        false,
        true,
        true,
        &no_external_open,
    )
    .unwrap();
    drop(handle);

    let attached = AttachedImage::open(path).unwrap();
    set_brightness_unit(&attached, "Jy/pixel", true).unwrap();
    set_misc_info(&attached, initial.clone(), true).unwrap();
    unlock_image(&attached).unwrap();
    data
}

fn read_pixels(attached: &AttachedImage) -> Vec<f64> {
    match read_chunk_casa(attached, &[], &[], &[], &[], false, false).unwrap() {
        ChunkData::Floats { values, .. } => values,
        other => panic!("expected float chunk, got {other:?}"),
    }
}

#[test]
fn fresh_read_only_table_dat_refuses_without_acquiring_write_lock() {
    for explicit_write_lock in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fresh.im");
        let original = make_record("orig", 1.0);
        make_image(&path, &original);

        let control = path.join("table.dat");
        let guard = ModeGuard::set(&control, 0o444, 0o644);
        let attached = AttachedImage::open(&path).unwrap();
        if explicit_write_lock {
            assert!(lock_image(&attached, "write", 1).unwrap());
        }
        let locks_before = has_lock(&attached, None).unwrap();
        assert_eq!(locks_before, vec![true, explicit_write_lock]);
        let history_before = image_history(&attached).unwrap();

        let err = set_misc_info(&attached, make_record("refused", 99.0), true)
            .expect_err("fresh read-only table.dat must refuse setmiscinfo");
        assert!(
            !err.to_string().contains("restoring"),
            "unexpected rollback error: {err}"
        );
        assert_eq!(has_lock(&attached, None).unwrap(), locks_before);
        assert_eq!(misc_info(&attached).unwrap(), original);
        assert_eq!(image_history(&attached).unwrap(), history_before);

        drop(guard);
        set_brightness_unit(&attached, "K", true).unwrap();
        unlock_image(&attached).unwrap();
        drop(attached);

        let reopened = AttachedImage::open(&path).unwrap();
        assert_eq!(misc_info(&reopened).unwrap(), original);
        assert_eq!(brightness_unit(&reopened), "K");
        assert_eq!(
            image_history(&reopened).unwrap().len(),
            history_before.len() + 2
        );
        assert_eq!(read_pixels(&reopened), vec![1.0, 3.0, 2.0, 4.0]);
    }
}

#[test]
fn previously_writable_handles_refuse_after_table_dat_becomes_read_only() {
    for prior_write in ["miscinfo", "unit", "pixel"] {
        for unlock_before in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("{prior_write}-{unlock_before}.im"));
            let v0 = make_record("v0", 0.5);
            make_image(&path, &v0);

            let attached = AttachedImage::open(&path).unwrap();
            let expected_misc = match prior_write {
                "miscinfo" => {
                    let v1 = make_record("v1", 2.0);
                    set_misc_info(&attached, v1.clone(), true).unwrap();
                    v1
                }
                "unit" => {
                    set_brightness_unit(&attached, "Jy/beam", true).unwrap();
                    v0.clone()
                }
                "pixel" => {
                    let updated =
                        ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![5.0_f32, 6.0, 7.0, 8.0])
                            .unwrap();
                    write_chunk_casa(
                        &attached,
                        PixelChunk::Float(updated),
                        &[],
                        &[],
                        false,
                        false,
                        Some("ia.putchunk(...)".to_owned()),
                    )
                    .unwrap();
                    v0.clone()
                }
                _ => unreachable!(),
            };
            if unlock_before {
                unlock_image(&attached).unwrap();
            }
            let history_before = image_history(&attached).unwrap();

            let control = path.join("table.dat");
            let guard = ModeGuard::set(&control, 0o444, 0o644);
            let err = set_misc_info(&attached, make_record("after_chmod", 42.0), true)
                .expect_err("read-only table.dat must refuse setmiscinfo immediately");
            assert!(
                !err.to_string().contains("restoring"),
                "unexpected rollback error: {err}"
            );
            assert_eq!(misc_info(&attached).unwrap(), expected_misc);
            assert_eq!(image_history(&attached).unwrap(), history_before);

            drop(guard);
            unlock_image(&attached).unwrap();
            drop(attached);

            let reopened = AttachedImage::open(&path).unwrap();
            assert_eq!(misc_info(&reopened).unwrap(), expected_misc);
            assert_eq!(image_history(&reopened).unwrap(), history_before);
            if prior_write == "unit" {
                assert_eq!(brightness_unit(&reopened), "Jy/beam");
            }
            if prior_write == "pixel" {
                assert_eq!(read_pixels(&reopened), vec![5.0, 7.0, 6.0, 8.0]);
            }
        }
    }
}
