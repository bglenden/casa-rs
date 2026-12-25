// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_aipsio::{ArrayValue, ByteOrder, ScalarValue, TypeTag, Value, decode_value, encode_value};
use ndarray::{ArrayD, array, s};
use std::process::Command;

use super::*;
use crate::aipsio_oracle::{
    AipsIoOracle, flatten_array_value_fortran, prepare_primitive_case,
    reshape_array_value_from_fortran, restore_decoded_shape,
};
use casa_core::{PrimitiveType, RecordValue};
use std::sync::Mutex;
use tempfile::tempdir;

static TEST_ENV_LOCK: Mutex<()> = Mutex::new(());

unsafe fn restore_env_var(key: &str, value: Option<std::ffi::OsString>) {
    match value {
        Some(value) => unsafe { std::env::set_var(key, value) },
        None => unsafe { std::env::remove_var(key) },
    }
}

#[test]
fn strided_input_uses_fortran_wire_order_and_restores_c_order() {
    let view = array![[0, -1, 1, -1, 2], [3, -1, 4, -1, 5]].slice_move(s![.., ..;2]);
    let original = Value::Array(ArrayValue::Int32(view.into_dyn()));
    let case = prepare_primitive_case(&original).unwrap();
    assert_eq!(case.original_shape, Some([2, 3].as_slice()));
    assert_eq!(
        case.wire_value.as_ref(),
        &Value::Array(ArrayValue::from_i32_vec(vec![0, 3, 1, 4, 2, 5]))
    );

    let restored =
        restore_decoded_shape(case.wire_value.into_owned(), case.original_shape).unwrap();
    assert_eq!(restored, original);
    let Value::Array(ArrayValue::Int32(array)) = restored else {
        panic!("expected Int32 array");
    };
    assert!(array.is_standard_layout());
}

#[test]
fn rust_backend_round_trip_for_primitive_cases() {
    let mut tags = std::collections::HashSet::new();
    for value in primitive_cross_check_values() {
        let tag = value.type_tag().expect("primitive case has tag");
        let case = prepare_primitive_case(&value).expect("case should be supported");
        tags.insert(tag);
        assert_eq!(case.wire_value.type_tag(), Some(tag));
        for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
            let wire = encode_value(&case.wire_value, order).expect("rust encode should succeed");
            let decoded = decode_value(&wire, tag, order).expect("rust decode should succeed");
            let decoded =
                restore_decoded_shape(decoded, case.original_shape).expect("restore decoded shape");
            assert_eq!(decoded, value, "{order:?}");
        }
    }
    assert_eq!(tags.len(), 2 * 12, "scalar and array coverage: {tags:?}");
}

#[test]
fn primitive_case_preparation_rejects_non_primitive_values() {
    let record = Value::Record(RecordValue::default());
    let table_ref = Value::TableRef("ANTENNA".to_string());

    assert!(matches!(
        prepare_primitive_case(&record),
        Err(AipsIoCrossError::UnsupportedValue(message))
            if message.contains("record values")
    ));
    assert!(matches!(
        prepare_primitive_case(&table_ref),
        Err(AipsIoCrossError::UnsupportedValue(message))
            if message.contains("table references")
    ));
}

#[test]
fn restore_decoded_shape_requires_array_when_shape_is_present() {
    let decoded = Value::Scalar(ScalarValue::Int32(42));
    assert!(matches!(
        restore_decoded_shape(decoded, Some(&[2, 2])),
        Err(AipsIoCrossError::UnsupportedValue(message))
            if message.contains("expected to be an array")
    ));
}

#[test]
fn root_lookup_prefers_the_first_existing_candidate() {
    let directory = tempdir().unwrap();
    let configured = directory.path().join("configured");
    let fallback = directory.path().join("fallback");
    std::fs::create_dir(&configured).unwrap();
    std::fs::create_dir(&fallback).unwrap();

    assert_eq!(
        existing_path_from_candidates([Some(configured.clone()), Some(fallback.clone())]),
        Some(normalize_existing_path(&configured))
    );
    std::fs::remove_dir(&configured).unwrap();
    assert_eq!(
        existing_path_from_candidates([Some(configured), Some(fallback.clone())]),
        Some(normalize_existing_path(&fallback))
    );
}

#[test]
fn normalize_existing_path_preserves_missing_paths() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert_eq!(normalize_existing_path(&missing), missing);
}

#[test]
fn casatestdata_env_override_and_path_join_are_honored() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("casatestdata");
    std::fs::create_dir(&root).unwrap();

    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let old_root = std::env::var_os("CASA_RS_TESTDATA_ROOT");
    unsafe { std::env::set_var("CASA_RS_TESTDATA_ROOT", &root) };
    assert_eq!(casatestdata_root(), Some(normalize_existing_path(&root)));
    assert_eq!(
        casatestdata_path("measurementset/demo.ms"),
        Some(normalize_existing_path(&root).join("measurementset/demo.ms"))
    );
    unsafe { restore_env_var("CASA_RS_TESTDATA_ROOT", old_root) };
}

#[test]
fn tutorial_dataset_path_uses_separate_tutorial_root() {
    let dir = tempdir().unwrap();
    let tutorial_root = dir.path().join("casa-tutorial-data");
    std::fs::create_dir(&tutorial_root).unwrap();

    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let old_tutorial_root = std::env::var_os("CASA_RS_TUTORIAL_DATA_ROOT");
    unsafe { std::env::set_var("CASA_RS_TUTORIAL_DATA_ROOT", &tutorial_root) };
    let path = tutorial_dataset_path("alma/first-look/twhya/calibrated-ms").unwrap();
    assert_eq!(
        path,
        normalize_existing_path(&tutorial_root)
            .join("tutorial-parity/alma/first-look/twhya/twhya_calibrated.ms.tar")
    );
    unsafe { restore_env_var("CASA_RS_TUTORIAL_DATA_ROOT", old_tutorial_root) };
}

#[test]
fn tutorial_data_root_requires_an_existing_configured_path() {
    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let directory = tempdir().unwrap();
    let old_root = std::env::var_os("CASA_RS_TUTORIAL_DATA_ROOT");
    unsafe { std::env::remove_var("CASA_RS_TUTORIAL_DATA_ROOT") };
    assert_eq!(casa_tutorial_data_root(), None);
    unsafe {
        std::env::set_var(
            "CASA_RS_TUTORIAL_DATA_ROOT",
            directory.path().join("missing"),
        )
    };
    assert_eq!(casa_tutorial_data_root(), None);
    unsafe { restore_env_var("CASA_RS_TUTORIAL_DATA_ROOT", old_root) };
}

#[test]
fn tutorial_dataset_registry_contains_first_wave_candidates() {
    let twhya = tutorial_dataset("alma/first-look/twhya/calibrated-ms").unwrap();
    assert_eq!(twhya.expected_filename, "twhya_calibrated.ms.tar");
    assert_eq!(twhya.expected_size_bytes, Some(435_742_720));
    assert_eq!(
        twhya.expected_sha256,
        Some("f0cfeee5b9dec09ac9ed4d3e4e048d5eb28023c11cbc8295c09ddefe6b8a97b2")
    );
    assert_eq!(twhya.tier, CasaTestDataTier::TutorialParity);
    assert!(twhya.relative_path.starts_with("tutorial-parity/"));

    let irc10216 = tutorial_dataset("vla/irc10216/ms-10s").unwrap();
    assert_eq!(irc10216.expected_size_bytes, Some(1_068_298_240));
    assert_eq!(irc10216.tier, CasaTestDataTier::SlowParity);

    let c391_final = tutorial_dataset("vla/3c391/final-calibrated-mosaic-ms").unwrap();
    assert_eq!(
        c391_final.expected_filename,
        "EVLA_3C391_FinalCalibratedMosaicMS.tgz"
    );
    assert_eq!(c391_final.expected_size_bytes, Some(1_410_442_215));
    assert_eq!(c391_final.tier, CasaTestDataTier::TutorialParity);

    let c391_raw = tutorial_dataset("vla/3c391/raw-10s-spw0").unwrap();
    assert_eq!(c391_raw.expected_size_bytes, Some(221_474_816));
    assert_eq!(c391_raw.tier, CasaTestDataTier::SlowParity);

    let m100_reference = tutorial_dataset("alma/m100/band3-combine/reference-images").unwrap();
    assert_eq!(
        m100_reference.expected_filename,
        "M100_Band3_DataComb_ReferenceImages_5.1.tgz"
    );
    assert_eq!(m100_reference.expected_size_bytes, Some(411_602_337));
    assert_eq!(m100_reference.tier, CasaTestDataTier::TutorialParity);

    let m100_12m = tutorial_dataset("alma/m100/band3-combine/12m-calibrated-data").unwrap();
    assert_eq!(m100_12m.expected_size_bytes, Some(15_580_494_468));
    assert_eq!(m100_12m.tier, CasaTestDataTier::SlowParity);

    let m100_7m = tutorial_dataset("alma/m100/band3-combine/7m-calibrated-data").unwrap();
    assert_eq!(m100_7m.expected_size_bytes, Some(9_774_558_254));
    assert_eq!(m100_7m.tier, CasaTestDataTier::SlowParity);

    let m100_tp = tutorial_dataset("alma/m100/band3-combine/tp-calibrated-data").unwrap();
    assert_eq!(m100_tp.expected_size_bytes, Some(14_372_792_248));
    assert_eq!(m100_tp.tier, CasaTestDataTier::SlowParity);

    let tutorial_keys = tutorial_datasets_for_tier(CasaTestDataTier::TutorialParity)
        .map(|dataset| dataset.key)
        .collect::<Vec<_>>();
    assert!(tutorial_keys.contains(&"alma/first-look/twhya/calibrated-ms"));
    assert!(tutorial_keys.contains(&"alma/automasking/contsub-ms"));
    assert!(tutorial_keys.contains(&"alma/antennae/band7/calibrated-data"));
    assert!(tutorial_keys.contains(&"alma/antennae/band7/reference-images"));
    assert!(tutorial_keys.contains(&"alma/m100/band3-combine/aca-reference-images"));
    assert!(tutorial_keys.contains(&"alma/m100/band3-combine/reference-images"));
    assert!(tutorial_keys.contains(&"vla/irc10216/fors1-fits"));
    assert!(tutorial_keys.contains(&"vla/3c391/final-calibrated-mosaic-ms"));
    assert!(!tutorial_keys.contains(&"alma/m100/band3-combine/12m-calibrated-data"));
    assert!(!tutorial_keys.contains(&"alma/m100/band3-combine/7m-calibrated-data"));
    assert!(!tutorial_keys.contains(&"alma/m100/band3-combine/tp-calibrated-data"));
    assert!(!tutorial_keys.contains(&"vla/irc10216/ms-10s"));
    assert!(!tutorial_keys.contains(&"vla/3c391/raw-10s-spw0"));

    let antennae = tutorial_dataset("alma/antennae/band7/calibrated-data").unwrap();
    assert_eq!(antennae.expected_size_bytes, Some(912_711_095));
    assert_eq!(antennae.casa_guide_version, Some("6.6.6"));

    let automasking = tutorial_dataset("alma/automasking/contsub-ms").unwrap();
    assert_eq!(
        automasking.expected_filename,
        "twhya_selfcal.ms.contsub.tar"
    );
    assert_eq!(automasking.expected_size_bytes, Some(257_537_974));
    assert_eq!(
        automasking.expected_sha256,
        Some("9cd1b5f9a3bc80a5758e945d1c398e79a64fec9e2d40cad4336edbe7ea787de6")
    );

    let ppdisk = tutorial_dataset("simulation/vla-ppdisk/model-fits").unwrap();
    assert_eq!(ppdisk.casa_guide_version, Some("6.7.2"));

    assert_eq!(CasaTestDataTier::DefaultFixture.as_str(), "default-fixture");
    assert_eq!(CasaTestDataTier::TutorialParity.as_str(), "tutorial-parity");
    assert_eq!(CasaTestDataTier::SlowParity.as_str(), "slow-parity");
    assert!(tutorial_dataset("missing/key").is_none());
}

#[test]
fn source_root_discovery_prefers_project_variables_over_legacy_variables() {
    let dir = tempdir().unwrap();
    let casa_root = dir.path().join("casa-src");
    let casacore_root = dir.path().join("casacore-src");
    std::fs::create_dir(&casa_root).unwrap();
    std::fs::create_dir(&casacore_root).unwrap();

    let _guard = TEST_ENV_LOCK.lock().unwrap();
    unsafe {
        std::env::set_var("CASA_RS_CASA_ROOT", &casa_root);
        std::env::set_var("CASA_RS_CASACORE_ROOT", &casacore_root);
        std::env::set_var("CASA_ROOT", dir.path().join("ignored-casa"));
        std::env::set_var("CASACORE_ROOT", dir.path().join("ignored-casacore"));
    }

    assert_eq!(
        casa_source_root(),
        Some(normalize_existing_path(&casa_root))
    );
    assert_eq!(
        casacore_source_root(),
        Some(normalize_existing_path(&casacore_root))
    );

    unsafe {
        std::env::remove_var("CASA_RS_CASA_ROOT");
        std::env::remove_var("CASA_RS_CASACORE_ROOT");
        std::env::remove_var("CASA_ROOT");
        std::env::remove_var("CASACORE_ROOT");
    }
}

#[test]
fn source_root_discovery_uses_explicit_legacy_environment() {
    let dir = tempdir().unwrap();
    let casa_root = dir.path().join("legacy-casa");
    let casacore_root = dir.path().join("legacy-casacore");
    std::fs::create_dir(&casa_root).unwrap();
    std::fs::create_dir(&casacore_root).unwrap();

    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let old_casa_rs_root = std::env::var_os("CASA_RS_CASA_ROOT");
    let old_casa_root = std::env::var_os("CASA_ROOT");
    let old_casacore_rs_root = std::env::var_os("CASA_RS_CASACORE_ROOT");
    let old_casacore_root = std::env::var_os("CASACORE_ROOT");
    unsafe {
        std::env::remove_var("CASA_RS_CASA_ROOT");
        std::env::remove_var("CASA_RS_CASACORE_ROOT");
        std::env::set_var("CASA_ROOT", &casa_root);
        std::env::set_var("CASACORE_ROOT", &casacore_root);
    }

    assert_eq!(
        casa_source_root(),
        Some(normalize_existing_path(&casa_root))
    );
    assert_eq!(
        casacore_source_root(),
        Some(normalize_existing_path(&casacore_root))
    );

    unsafe {
        std::env::remove_var("CASA_ROOT");
        std::env::remove_var("CASACORE_ROOT");
    }
    assert_eq!(casa_source_root(), None);
    assert_eq!(casacore_source_root(), None);

    unsafe {
        restore_env_var("CASA_RS_CASA_ROOT", old_casa_rs_root);
        restore_env_var("CASA_ROOT", old_casa_root);
        restore_env_var("CASA_RS_CASACORE_ROOT", old_casacore_rs_root);
        restore_env_var("CASACORE_ROOT", old_casacore_root);
    }
}

#[test]
fn casa_python_discovery_uses_env_candidates_and_callable_probes() {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir().unwrap();
        let fake_python = dir.path().join("python");
        std::fs::write(
            &fake_python,
            "#!/bin/sh\necho 'measures update unavailable'\necho 'CASA_RS_TASKS true false'\necho '1'\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_python).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_python, perms).unwrap();

        let _guard = TEST_ENV_LOCK.lock().unwrap();
        let old_casa_rs_python = std::env::var_os("CASA_RS_CASA_PYTHON");
        let old_casa_python = std::env::var_os("CASA_PYTHON");
        unsafe {
            std::env::set_var("CASA_RS_CASA_PYTHON", &fake_python);
            std::env::set_var("CASA_PYTHON", &fake_python);
        }

        let candidates = casa_python_candidates();
        assert_eq!(candidates.first(), Some(&fake_python));
        assert_eq!(
            candidates
                .iter()
                .filter(|path| *path == &fake_python)
                .count(),
            1
        );
        let discovered = discover_casa_python().unwrap();
        assert_eq!(discovered.program, fake_python);
        assert!(discovered.plotms_available);
        assert!(!discovered.tclean_available);

        std::fs::write(&fake_python, "#!/bin/sh\necho '1'\n").unwrap();
        assert!(probe_casa_python(fake_python.clone()).is_none());
        std::fs::write(
            &fake_python,
            "#!/bin/sh\necho 'CASA_RS_TASKS true true'\nexit 1\n",
        )
        .unwrap();
        assert!(probe_casa_python(fake_python).is_none());

        unsafe {
            restore_env_var("CASA_RS_CASA_PYTHON", old_casa_rs_python);
            restore_env_var("CASA_PYTHON", old_casa_python);
        }
    }
}

#[test]
fn git_head_commit_reports_only_successful_nonempty_revisions() {
    let dir = tempdir().unwrap();
    let repo = dir.path().join("repo");
    assert_eq!(git_head_commit(&repo), None);
    std::fs::create_dir(&repo).unwrap();
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .arg("init")
            .status()
            .unwrap()
            .success()
    );
    // An empty repository has no HEAD even when TMPDIR is inside a checkout.
    assert_eq!(git_head_commit(&repo), None);
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["config", "user.email", "codex@example.invalid"])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["config", "user.name", "Codex"])
            .status()
            .unwrap()
            .success()
    );
    std::fs::write(repo.join("README.md"), "fixture\n").unwrap();
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["add", "README.md"])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["commit", "-m", "fixture"])
            .status()
            .unwrap()
            .success()
    );

    let head = git_head_commit(&repo).unwrap();
    assert_eq!(head.len(), 40);
    assert!(head.chars().all(|ch| ch.is_ascii_hexdigit()));
}

#[test]
fn cpp_backend_matches_build_configuration() {
    assert_eq!(casacore_oracle_available(), cfg!(has_casacore_cpp));

    let value = Value::Scalar(ScalarValue::Int32(7));
    let wire = [0, 0, 0, 7];
    let tag = TypeTag::scalar(PrimitiveType::Int32);
    let order = ByteOrder::BigEndian;
    assert_eq!(encode_value(&value, order).unwrap(), wire);
    assert_eq!(decode_value(&wire, tag, order).unwrap(), value);

    let encoded = AipsIoOracle::encode_value(&value, order);
    let decoded = AipsIoOracle::decode_value(&wire, tag, order);
    if cfg!(has_casacore_cpp) {
        assert_eq!(encoded.unwrap(), wire);
        assert_eq!(decoded.unwrap(), value);
    } else {
        assert_eq!(
            encoded.unwrap_err(),
            OracleError::Unavailable {
                capability: "aipsio.encode_value"
            }
        );
        assert_eq!(
            decoded.unwrap_err(),
            OracleError::Unavailable {
                capability: "aipsio.decode_value"
            }
        );
    }
}

#[test]
fn every_array_variant_preserves_fortran_wire_order() {
    use casa_core::{Complex32, Complex64};

    #[track_caller]
    fn check<T: Clone>(wrap: fn(ArrayD<T>) -> ArrayValue, cells: [T; 4]) {
        let original = wrap(ArrayD::from_shape_vec(vec![2, 2], cells.to_vec()).unwrap());
        let [a, b, c, d] = cells;
        let wire = wrap(array![a, c, b, d].into_dyn());
        assert_eq!(flatten_array_value_fortran(&original), wire);
        assert_eq!(
            reshape_array_value_from_fortran(wire, &[2, 2]).unwrap(),
            original
        );
    }

    check(ArrayValue::Bool, [true, false, true, false]);
    check(ArrayValue::UInt8, [1, 2, 3, 4]);
    check(ArrayValue::UInt16, [1, 2, 3, 4]);
    check(ArrayValue::UInt32, [1, 2, 3, 4]);
    check(ArrayValue::Int16, [1, -2, 3, -4]);
    check(ArrayValue::Int32, [1, -2, 3, -4]);
    check(ArrayValue::Int64, [1, -2, 3, -4]);
    check(ArrayValue::Float32, [1.0, 2.0, 3.0, 4.0]);
    check(ArrayValue::Float64, [1.0, 2.0, 3.0, 4.0]);
    check(
        ArrayValue::Complex32,
        [1., 2., 3., 4.].map(|x| Complex32::new(x, -x)),
    );
    check(
        ArrayValue::Complex64,
        [1., 2., 3., 4.].map(|x| Complex64::new(x, -x)),
    );
    check(ArrayValue::String, ["a", "b", "c", "d"].map(String::from));
}

#[test]
fn reshape_accepts_empty_axes_and_rejects_wrong_lengths_and_overflow() {
    let empty = ArrayValue::from_u8_vec(vec![]);
    let restored = reshape_array_value_from_fortran(empty.clone(), &[2, 0, 3]).unwrap();
    assert_eq!(restored.shape(), &[2, 0, 3]);
    assert_eq!(flatten_array_value_fortran(&restored), empty);
    for (shape, reason) in [([2, 2], "length"), ([usize::MAX, 2], "overflow")] {
        let wire = ArrayValue::from_u8_vec(vec![1, 2, 3]);
        assert!(
            matches!(
                reshape_array_value_from_fortran(wire, &shape),
                Err(AipsIoCrossError::UnsupportedValue(message)) if message.contains(reason)
            ),
            "{shape:?}: expected {reason}"
        );
    }
}

#[cfg(not(has_casacore_cpp))]
fn assert_cpp_unavailable<T>(result: Result<T, OracleError>) {
    match result {
        Err(OracleError::Unavailable { .. }) => {}
        Err(error) => panic!("expected unavailable C++ backend error, got {error}"),
        Ok(_) => panic!("expected unavailable C++ backend error"),
    }
}

#[cfg(not(has_casacore_cpp))]
#[test]
fn cpp_unavailable_fallbacks_are_explicit_for_image_and_lattice_helpers() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("fixture.image");
    let shape = [2, 2];
    let tile = [1, 1];
    let data_f32 = [1.0f32, 2.0, 3.0, 4.0];
    let data_f64 = [1.0f64, 2.0, 3.0, 4.0];
    let data_c32 = [Complex32::new(1.0, 0.5), Complex32::new(2.0, -0.5)];
    let data_c64 = [Complex64::new(1.0, 0.5), Complex64::new(2.0, -0.5)];
    let cell_slice = CellSliceBenchParams {
        nrows: 4,
        dim0: 4,
        dim1: 4,
        slice_start0: 1,
        slice_start1: 1,
        slice_end0: 3,
        slice_end1: 3,
    };

    assert_cpp_unavailable(TableOracle::table_write(
        CppTableFixture::ScalarPrimitives,
        &path,
    ));
    assert_cpp_unavailable(TableOracle::table_verify(
        CppTableFixture::ScalarPrimitives,
        &path,
    ));
    assert_cpp_unavailable(TableOracle::columns_index_time_lookups(&path, 1, 4));
    assert_cpp_unavailable(TableOracle::vararray_bench(&path, 4));
    assert_cpp_unavailable(TableOracle::set_algebra_bench(&path, 8, 3, 5));
    assert_cpp_unavailable(TableOracle::copy_rows_bench(&path, 8));
    assert_cpp_unavailable(TableOracle::cell_slice_bench(&path, &cell_slice));
    assert_cpp_unavailable(TableOracle::bulk_scalar_io_bench(&path, 8));
    assert_cpp_unavailable(TableOracle::deep_copy_bench(&path, 8));
    assert_cpp_unavailable(ImageOracle::create_image(&path, &shape, &data_f32, "Jy"));
    assert_cpp_unavailable(ImageOracle::create_image_tiled(
        &path, &shape, &tile, &data_f32, "Jy",
    ));
    assert_cpp_unavailable(ImageOracle::read_image_data(&path, 16));
    assert_cpp_unavailable(ImageOracle::create_image_f64(
        &path, &shape, &data_f64, "Jy",
    ));
    assert_cpp_unavailable(ImageOracle::read_image_data_f64(&path, 16));
    assert_cpp_unavailable(ImageOracle::create_image_complex32(
        &path, &shape, &data_c32, "Jy",
    ));
    assert_cpp_unavailable(ImageOracle::read_image_data_complex32(&path, 16));
    assert_cpp_unavailable(ImageOracle::create_image_complex64(
        &path, &shape, &data_c64, "Jy",
    ));
    assert_cpp_unavailable(ImageOracle::read_image_data_complex64(&path, 16));
    assert_cpp_unavailable(ImageOracle::read_image_shape(&path));
    assert_cpp_unavailable(ImageOracle::read_image_units(&path));
    assert_cpp_unavailable(ImageOracle::create_temp_image_materialized(
        &path,
        &shape,
        &data_f32,
        "Jy",
        "obj",
        "Intensity",
    ));
    assert_cpp_unavailable(ImageOracle::read_image_coordinate_count(&path));
    assert_cpp_unavailable(ImageOracle::read_image_default_mask_name(&path));
    assert_cpp_unavailable(ImageOracle::read_image_default_mask(&path, 16));
    assert_cpp_unavailable(ImageOracle::read_image_info_object_name(&path));
    assert_cpp_unavailable(ImageOracle::read_image_info_type(&path));
    assert_cpp_unavailable(ImageOracle::read_image_slice(&path, &[0, 0], &[1, 2]));
    assert_cpp_unavailable(ImageOracle::eval_image_expr_unary(
        &path,
        CppImageExprUnaryOp::Exp,
        16,
    ));
    assert_cpp_unavailable(ImageOracle::eval_image_expr_binary(
        &path,
        &path,
        CppImageExprBinaryOp::Add,
        16,
    ));
    assert_cpp_unavailable(ImageOracle::eval_image_expr_scalar(
        &path,
        2.0,
        CppImageExprBinaryOp::Multiply,
        16,
    ));
    assert_cpp_unavailable(ImageOracle::eval_image_mask_range(
        &path,
        CppImageExprCompareOp::GreaterThan,
        1.0,
        CppMaskLogicalOp::And,
        CppImageExprCompareOp::LessEqual,
        4.0,
        16,
    ));
    assert_cpp_unavailable(ImageOracle::eval_image_expr_closeout_slice(
        &path,
        &[0, 0],
        &[1, 2],
    ));
    assert_cpp_unavailable(ImageOracle::eval_lel_expr("1+2", 8));
    assert_cpp_unavailable(ImageOracle::profile_lel_scalar_expr("1+2", 2));
    assert_cpp_unavailable(ImageOracle::eval_lel_expr_mask("1>0", 8));
    assert_cpp_unavailable(ImageOracle::save_lel_expr_file("1+2", &path));
    assert_cpp_unavailable(ImageOracle::open_lel_expr_file(&path, 8));
    assert_cpp_unavailable(ImageOracle::bench_image_plane_by_plane(
        &path, &shape, &tile, 0,
    ));
    assert_cpp_unavailable(ImageOracle::bench_image_spectrum_by_spectrum(
        &path, &shape, &tile, 0,
    ));
    assert_cpp_unavailable(ImageOracle::bench_image_plane_by_plane_complex(
        &path, &shape, &tile, 0,
    ));
    assert_cpp_unavailable(LatticeOracle::lattice_statistics_forced_io_bench(
        &path,
        &[2, 2, 2],
        &[1, 1, 1],
        1,
    ));
    assert_cpp_unavailable(LatticeOracle::lattice_statistics_forced_io_repeated_basic(
        &path,
        &[2, 2, 2],
        &[1, 1, 1],
        1,
        2,
    ));
}
