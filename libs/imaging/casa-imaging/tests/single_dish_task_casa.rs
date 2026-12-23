// SPDX-License-Identifier: LGPL-3.0-or-later
//! The task adapter reads actual CASA MS data through casa-observation.
use base64::{Engine, engine::general_purpose::STANDARD};
use casa_coordinates::{DirectionCoordinate, Projection, ProjectionType};
use casa_core::measures::direction::DirectionRef;
use casa_imaging::{
    Cancel, RunContext,
    single_dish::{StokesSelection, TotalPowerProducts, TotalPowerRequest, image_observation},
};
use casa_imaging_runtime::{HostResources, ResourcePolicy};
use casa_imaging_singledish::{GridFunction, KernelParameters};
use flate2::read::GzDecoder;
use serde_json::Value;
use std::path::Path;

const ARCSEC: f64 = std::f64::consts::PI / (180. * 3600.);

fn pixels(value: &Value) -> Vec<f32> {
    STANDARD
        .decode(value.as_str().unwrap())
        .unwrap()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|v| f32::from_le_bytes(*v))
        .collect()
}
fn compare(actual: &[f32], expected: &Value) {
    let expected = pixels(expected);
    assert_eq!(actual.len(), expected.len());
    let mut error = 0.;
    let mut power = 0.;
    for (&a, e) in actual.iter().zip(expected) {
        assert!(a.is_finite() && e.is_finite());
        error += (f64::from(a) - f64::from(e)).powi(2);
        power += f64::from(e).powi(2);
    }
    let nrms = (error / power).sqrt();
    println!("NRMS {nrms:e}");
    assert!(nrms <= 1e-3);
}
fn kernel(case: &Value) -> GridFunction {
    let p = &case["params"];
    let parameter = |name: &str| {
        p[name].as_f64().unwrap_or_else(|| {
            let text = p[name].as_str().unwrap_or("-1");
            text.strip_suffix("arcsec")
                .map(|v| v.parse::<f64>().unwrap() / 3.)
                .unwrap_or(-1.)
        })
    };
    GridFunction::from_casa(
        p["gridfunction"].as_str().unwrap(),
        KernelParameters {
            convsupport: p["convsupport"].as_i64().unwrap_or(-1),
            truncate: parameter("truncate"),
            gwidth: parameter("gwidth"),
            jwidth: parameter("jwidth"),
        },
    )
    .unwrap()
}
#[test]
fn grids_actual_casa_total_power_measurement_sets() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let oracle: Value = serde_json::from_reader(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_task_casa.json.gz")).unwrap(),
    ))
    .unwrap();
    let scratch = tempfile::tempdir().unwrap();
    tar::Archive::new(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_task_inputs.tar.gz")).unwrap(),
    ))
    .unpack(scratch.path())
    .unwrap();
    for case in oracle["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        println!("CASE {name}");
        let ms = scratch
            .path()
            .join(format!("{}.ms", case["ms"].as_str().unwrap()));
        let observation = casa_ms::observation_io::open(ms, &Default::default()).unwrap();
        let request = TotalPowerRequest {
            direction: DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [270f64.to_radians(), (-23f64).to_radians()],
                [-3. * ARCSEC, 3. * ARCSEC],
                [20., 20.],
            ),
            size: [40, 40],
            channels: 0..3,
            intent: "OBSERVE_TARGET#ON_SOURCE".into(),
            kernel: kernel(case),
            rest_frequency_hz: None,
            windows: Vec::new(),
            window_channels: Default::default(),
            antennas: Vec::new(),
            fields: Vec::new(),
            scans: Vec::new(),
            moving_source: None,
            spectral: None,
            stokes: StokesSelection::default(),
        };
        let result = image_observation(
            observation.as_ref(),
            &request,
            &TotalPowerProducts {
                outfile: scratch.path().join(name),
                overwrite: false,
                minweight: 0.1,
                brightness_unit: "Jy/beam".into(),
            },
            &RunContext {
                host: HostResources {
                    threads: 4,
                    performance_cores: 4,
                    available_memory: 2 << 30,
                    metal: false,
                },
                policy: ResourcePolicy::Explicit {
                    workers: 1,
                    memory: 1 << 30,
                },
                cancel: Cancel::new(),
                summary: None,
            },
        )
        .unwrap();
        let expected = if name == "sf_gapped" {
            oracle["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["name"] == "sf6")
                .unwrap()
        } else {
            case
        };
        let image = casa_images::PagedImage::<f32>::open(&result.image).unwrap();
        let weight = casa_images::PagedImage::<f32>::open(&result.weight).unwrap();
        compare(
            image.get().unwrap().as_slice_memory_order().unwrap(),
            &expected["image"]["pixels"],
        );
        compare(
            weight.get().unwrap().as_slice_memory_order().unwrap(),
            &expected["weight"]["pixels"],
        );
        let mask = image.get_mask().unwrap().unwrap();
        if name != "sf_small_weights" {
            let expected_mask = STANDARD
                .decode(expected["image"]["mask"].as_str().unwrap())
                .unwrap();
            assert_eq!(
                mask.as_slice_memory_order()
                    .unwrap()
                    .iter()
                    .map(|v| u8::from(*v))
                    .collect::<Vec<_>>(),
                expected_mask,
                "{name} mask"
            );
        } else {
            // CASA formats this tiny threshold with six decimals and masks at
            // zero. The existing SD-core deviation keeps the true threshold.
            let weights = pixels(&expected["weight"]["pixels"]);
            let mut positive: Vec<_> = weights.iter().copied().filter(|v| *v > 0.).collect();
            positive.sort_by(f32::total_cmp);
            let middle = positive.len() / 2;
            let median = if positive.len() % 2 == 0 {
                (f64::from(positive[middle - 1]) + f64::from(positive[middle])) / 2.
            } else {
                f64::from(positive[middle])
            };
            assert!(
                mask.as_slice_memory_order()
                    .unwrap()
                    .iter()
                    .zip(weights)
                    .all(|(&valid, weight)| valid == (f64::from(weight) > median * 0.1))
            );
        }
        assert_eq!(image.units(), "Jy/beam");
        assert_eq!(weight.units(), "");
        let raw = case["image"]["beam_arcsec"].as_f64().unwrap();
        let beam = result.beam.unwrap().major / ARCSEC;
        let relative = beam / raw - 1.;
        let allowed = match request.kernel {
            GridFunction::Box { .. } => -1e-7..=1e-7,
            GridFunction::Spheroidal { .. } => 0.0..=1e-3,
            GridFunction::Gauss { .. } => 5e-3..=4e-2,
            GridFunction::Gjinc { .. } => -4e-3..=3e-4,
            GridFunction::PrimaryBeam => -1e-3..=0.0,
        };
        println!("beam {beam} vs CASA {raw}, relative {relative:e}");
        assert!(
            allowed.contains(&relative),
            "{name}: beam departure outside the existing core's approved bounds"
        );
    }
}

#[test]
fn converted_msv4_keeps_total_power_pixels_weights_and_pointings() {
    use casa_mstransform::convert::{ConversionOptions, LossKind, PaddingRows, to_msv4};
    let root = tempfile::tempdir().unwrap();
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    tar::Archive::new(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_task_inputs.tar.gz")).unwrap(),
    ))
    .unpack(root.path())
    .unwrap();
    let source = root.path().join("map.ms");
    let destination = root.path().join("map.ps.zarr");
    to_msv4(
        &source,
        &destination,
        &ConversionOptions {
            data_groups: None,
            accept: vec![
                LossKind::Sigma,
                LossKind::Tables,
                LossKind::Columns,
                LossKind::Defaulted,
                LossKind::RowFlags,
            ],
            batch_bytes: 1 << 20,
            workers: 1,
            chunks: [32, 0, 0, 0],
            codec: casa_ms::observation_io::Msv4Codec::BloscLz4,
            padding: PaddingRows::Flagged,
            creator: "casa-rs".into(),
            creation_date: "2026-11-15T00:00:00+00:00".into(),
        },
    )
    .unwrap();
    let request = TotalPowerRequest {
        direction: DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [270f64.to_radians(), (-23f64).to_radians()],
            [-3. * ARCSEC, 3. * ARCSEC],
            [20., 20.],
        ),
        size: [40, 40],
        channels: 0..3,
        intent: "OBSERVE_TARGET#ON_SOURCE".into(),
        kernel: GridFunction::Spheroidal { support: 6 },
        rest_frequency_hz: None,
        windows: Vec::new(),
        window_channels: Default::default(),
        antennas: Vec::new(),
        fields: Vec::new(),
        scans: Vec::new(),
        moving_source: None,
        spectral: None,
        stokes: StokesSelection::default(),
    };
    let context = RunContext {
        host: HostResources {
            threads: 4,
            performance_cores: 4,
            available_memory: 2 << 30,
            metal: false,
        },
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: 1 << 30,
        },
        cancel: Cancel::new(),
        summary: None,
    };
    let mut outcomes = Vec::new();
    for path in [source, destination] {
        let observation = casa_ms::observation_io::open(path, &Default::default()).unwrap();
        outcomes.push(
            casa_imaging::single_dish::grid_observation(observation.as_ref(), &request, &context)
                .unwrap(),
        );
    }
    assert_eq!(outcomes[0].arrays.value, outcomes[1].arrays.value);
    assert_eq!(outcomes[0].sampling.len(), outcomes[1].sampling.len());
    for (a, b) in outcomes[0].sampling.iter().zip(&outcomes[1].sampling) {
        assert_eq!(a.direction_rad, b.direction_rad);
        // MSv4 uses its own time origin; raster sampling depends on intervals.
        assert!(
            ((a.time_s - outcomes[0].sampling[0].time_s)
                - (b.time_s - outcomes[1].sampling[0].time_s))
                .abs()
                <= 1e-6
        );
    }
}

#[test]
fn preparation_failure_preserves_both_previous_products() {
    let root = tempfile::tempdir().unwrap();
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    tar::Archive::new(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_task_inputs.tar.gz")).unwrap(),
    ))
    .unpack(root.path())
    .unwrap();
    let observation =
        casa_ms::observation_io::open(root.path().join("map.ms"), &Default::default()).unwrap();
    let mut request = TotalPowerRequest {
        direction: DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [270f64.to_radians(), (-23f64).to_radians()],
            [-3. * ARCSEC, 3. * ARCSEC],
            [20., 20.],
        ),
        size: [40, 40],
        channels: 0..3,
        intent: "OBSERVE_TARGET#ON_SOURCE".into(),
        kernel: GridFunction::BOX,
        rest_frequency_hz: None,
        windows: Vec::new(),
        window_channels: Default::default(),
        antennas: Vec::new(),
        fields: Vec::new(),
        scans: Vec::new(),
        moving_source: None,
        spectral: None,
        stokes: StokesSelection::default(),
    };
    let mut products = TotalPowerProducts {
        outfile: root.path().join("image"),
        overwrite: false,
        minweight: 0.1,
        brightness_unit: "Jy/beam".into(),
    };
    let context = RunContext {
        host: HostResources {
            threads: 4,
            performance_cores: 4,
            available_memory: 2 << 30,
            metal: false,
        },
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: 1 << 30,
        },
        cancel: Cancel::new(),
        summary: None,
    };
    let result = image_observation(observation.as_ref(), &request, &products, &context).unwrap();
    let before: Vec<_> = [&result.image, &result.weight]
        .map(|path| {
            casa_images::PagedImage::<f32>::open(path)
                .unwrap()
                .get()
                .unwrap()
        })
        .into();
    assert!(image_observation(observation.as_ref(), &request, &products, &context).is_err());
    products.overwrite = true;
    request.size = [usize::MAX, 40];
    assert!(image_observation(observation.as_ref(), &request, &products, &context).is_err());
    for (path, expected) in [&result.image, &result.weight].into_iter().zip(before) {
        assert_eq!(
            casa_images::PagedImage::<f32>::open(path)
                .unwrap()
                .get()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn pointing_frames_coverage_fallback_and_explicit_later_refusals() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    let oracle: Value = serde_json::from_reader(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_pointing_casa.json.gz")).unwrap(),
    ))
    .unwrap();
    assert_eq!(oracle["casa_version"], "6.7.6.14");
    let scratch = tempfile::tempdir().unwrap();
    tar::Archive::new(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_pointing_inputs.tar.gz")).unwrap(),
    ))
    .unpack(scratch.path())
    .unwrap();
    for case in oracle["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        if name == "target_column" {
            continue;
        } // Nondefault column refusal belongs to the task parameter boundary (#938).
        println!("POINTING CASE {name}");
        let observation = casa_ms::observation_io::open(
            scratch.path().join(format!("{name}.ms")),
            &Default::default(),
        )
        .unwrap();
        let request = TotalPowerRequest {
            direction: DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [270f64.to_radians(), (-23f64).to_radians()],
                [-3. * ARCSEC, 3. * ARCSEC],
                [20., 20.],
            ),
            size: [40, 40],
            channels: 0..3,
            intent: "OBSERVE_TARGET#ON_SOURCE".into(),
            kernel: GridFunction::Spheroidal { support: 6 },
            rest_frequency_hz: None,
            windows: Vec::new(),
            window_channels: Default::default(),
            antennas: Vec::new(),
            fields: Vec::new(),
            scans: Vec::new(),
            moving_source: None,
            spectral: None,
            stokes: StokesSelection::default(),
        };
        let result = image_observation(
            observation.as_ref(),
            &request,
            &TotalPowerProducts {
                outfile: scratch.path().join(name),
                overwrite: false,
                minweight: 0.1,
                brightness_unit: "Jy/beam".into(),
            },
            &RunContext {
                host: HostResources {
                    threads: 4,
                    performance_cores: 4,
                    available_memory: 2 << 30,
                    metal: false,
                },
                policy: ResourcePolicy::Explicit {
                    workers: 1,
                    memory: 1 << 30,
                },
                cancel: Cancel::new(),
                summary: None,
            },
        );
        if name == "flagged_state" {
            assert!(case.get("error").is_some());
            assert!(result.is_err());
        } else {
            if name == "empty_pointing" {
                assert!(case.get("error").is_some() && case.get("control").is_some());
            } else {
                assert!(case.get("error").is_none(), "CASA reference failed: {case}");
            }
            let result = result.unwrap();
            let image = casa_images::PagedImage::<f32>::open(result.image).unwrap();
            let weight = casa_images::PagedImage::<f32>::open(result.weight).unwrap();
            compare(
                image.get().unwrap().as_slice_memory_order().unwrap(),
                &case["image"]["pixels"],
            );
            compare(
                weight.get().unwrap().as_slice_memory_order().unwrap(),
                &case["weight"]["pixels"],
            );
        }
    }
}

fn default_test_context() -> RunContext {
    RunContext {
        host: HostResources {
            threads: 4,
            performance_cores: 4,
            available_memory: 2 << 30,
            metal: false,
        },
        policy: ResourcePolicy::Explicit {
            workers: 2,
            memory: 1 << 30,
        },
        cancel: Cancel::new(),
        summary: None,
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copy_dir_recursive(&from, &to);
        } else {
            std::fs::copy(&from, &to).unwrap();
        }
    }
}

fn unpack_map_ms(dst_root: &Path) -> std::path::PathBuf {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data");
    tar::Archive::new(GzDecoder::new(
        std::fs::File::open(data.join("tsdimaging_task_inputs.tar.gz")).unwrap(),
    ))
    .unpack(dst_root)
    .unwrap();
    dst_root.join("map.ms")
}

/// Build a 64-channel TOPO MS from `map.ms` matching the CASA 6.7.6.14 spectral
/// oracle setup (`f0=114.65 GHz`, `df=1.5 MHz`, Gaussian line at ch 48), with an
/// optional timestamp shift in days and optional single-pol flag on channel 50.
fn build_topo64_ms(src: &Path, dst: &Path, time_shift_days: f64, flag_pol0_ch: Option<usize>) {
    use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
    use casa_ms::{MeasurementSet, SubtableId};
    use casa_tables::{ColumnAddition, ColumnSchema};
    use ndarray::{ArrayD, IxDyn};
    use num_complex::Complex32;

    copy_dir_recursive(src, dst);
    let mut ms = MeasurementSet::open(dst).unwrap();
    let nchan = 64usize;
    let f0 = 114.65e9_f64;
    let df = 1.5e6_f64;
    let freqs: Vec<f64> = (0..nchan).map(|i| f0 + i as f64 * df).collect();
    let widths = vec![df; nchan];
    {
        let mut spw = ms.spectral_window_mut().unwrap();
        spw.set_i32(0, "NUM_CHAN", nchan as i32).unwrap();
        spw.set_i32(0, "MEAS_FREQ_REF", 5).unwrap();
        spw.set_f64(0, "REF_FREQUENCY", f0).unwrap();
        spw.set_f64(0, "TOTAL_BANDWIDTH", df * nchan as f64)
            .unwrap();
        let freq_arr = ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[nchan]), freqs).unwrap());
        let width_arr =
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[nchan]), widths).unwrap());
        spw.set_array(0, "CHAN_FREQ", freq_arr).unwrap();
        spw.set_array(0, "CHAN_WIDTH", width_arr.clone()).unwrap();
        spw.set_array(0, "EFFECTIVE_BW", width_arr.clone()).unwrap();
        spw.set_array(0, "RESOLUTION", width_arr).unwrap();
    }
    if time_shift_days != 0.0 {
        let dt = time_shift_days * 86_400.0;
        let pt = ms.subtable_mut(SubtableId::Pointing).unwrap();
        let pt_rows = pt.row_count();
        for r in 0..pt_rows {
            let ScalarValue::Float64(t) = *pt.cell_accessor(r, "TIME").unwrap().scalar().unwrap()
            else {
                panic!("TIME not f64");
            };
            pt.row_accessor_mut()
                .set_cell(r, "TIME", Value::Scalar(ScalarValue::Float64(t + dt)))
                .unwrap();
        }
    }
    let main = ms.main_table_mut();
    let nrow = main.row_count();
    if time_shift_days != 0.0 {
        let dt = time_shift_days * 86_400.0;
        for col in ["TIME", "TIME_CENTROID"] {
            for r in 0..nrow {
                let ScalarValue::Float64(t) =
                    *main.cell_accessor(r, col).unwrap().scalar().unwrap()
                else {
                    panic!("{col} not f64");
                };
                main.row_accessor_mut()
                    .set_cell(r, col, Value::Scalar(ScalarValue::Float64(t + dt)))
                    .unwrap();
            }
        }
    }
    let to_drop: Vec<&str> = ["DATA", "FLAG", "MODEL_DATA", "CORRECTED_DATA"]
        .into_iter()
        .filter(|name| main.schema().is_some_and(|s| s.contains_column(name)))
        .collect();
    main.remove_columns_in_place(&to_drop).unwrap();
    // Build a deterministic 2-pol 64-ch spectrum with a Gaussian line at ch 48.
    let mut data_cell =
        ndarray::Array2::<Complex32>::from_elem((2, nchan), Complex32::new(0.0, 0.0));
    let mut flag_cell = ndarray::Array2::<bool>::from_elem((2, nchan), false);
    for ch in 0..nchan {
        let z = (ch as f64 - 48.0) / 2.5;
        let val = (1.0 + 10.0 * (-0.5 * z * z).exp()) as f32;
        data_cell[[0, ch]] = Complex32::new(val, 0.0);
        data_cell[[1, ch]] = Complex32::new(val * 1.1, 0.0);
        flag_cell[[0, ch]] = flag_pol0_ch == Some(ch);
    }
    main.add_columns_in_place(
        vec![
            ColumnAddition {
                schema: ColumnSchema::array_fixed("DATA", PrimitiveType::Complex32, vec![2, nchan]),
                default: Some(Value::Array(ArrayValue::Complex32(data_cell.into_dyn()))),
                keywords: RecordValue::default(),
                manager_type: None,
                manager_group: None,
            },
            ColumnAddition {
                schema: ColumnSchema::array_fixed("FLAG", PrimitiveType::Bool, vec![2, nchan]),
                default: Some(Value::Array(ArrayValue::Bool(flag_cell.into_dyn()))),
                keywords: RecordValue::default(),
                manager_type: None,
                manager_group: None,
            },
        ],
        None,
    )
    .unwrap();
    ms.save().unwrap();
}

fn split_ms_in_two(src: &Path, part1: &Path, part2: &Path) {
    use casa_ms::MeasurementSet;

    copy_dir_recursive(src, part1);
    copy_dir_recursive(src, part2);
    let nrow = MeasurementSet::open(src).unwrap().main_table().row_count();
    let mid = nrow / 2;
    {
        let mut ms1 = MeasurementSet::open(part1).unwrap();
        let drop1: Vec<usize> = (mid..nrow).collect();
        ms1.main_table_mut().remove_rows(&drop1).unwrap();
        ms1.save().unwrap();
    }
    {
        let mut ms2 = MeasurementSet::open(part2).unwrap();
        let drop2: Vec<usize> = (0..mid).collect();
        ms2.main_table_mut().remove_rows(&drop2).unwrap();
        ms2.save().unwrap();
    }
}

#[test]
fn multi_ms_infiles_matches_single_ms_and_sorts_chronologically() {
    use casa_imaging::single_dish::image_from_sparse_parameters;
    use serde_json::json;

    let scratch = tempfile::tempdir().unwrap();
    let map_ms = unpack_map_ms(scratch.path());
    let ms1 = scratch.path().join("part1.ms");
    let ms2 = scratch.path().join("part2.ms");
    split_ms_in_two(&map_ms, &ms1, &ms2);
    let context = default_test_context();

    let run = |name: &str, infiles: Value, extra: Value| {
        let mut params = json!({
            "infiles": infiles,
            "outfile": scratch.path().join(name),
            "overwrite": true,
            "imsize": [40, 40],
            "cell": "3arcsec",
            "phasecenter": "J2000 270deg -23deg",
            "gridfunction": "SF",
            "convsupport": 6
        });
        for (k, v) in extra.as_object().unwrap() {
            params.as_object_mut().unwrap().insert(k.clone(), v.clone());
        }
        image_from_sparse_parameters(params.as_object().unwrap(), &context).unwrap()
    };

    let single = run("single", json!(map_ms), json!({}));
    let multi_fwd = run("multi_fwd", json!([&ms1, &ms2]), json!({}));
    let multi_rev = run(
        "multi_rev",
        json!([&ms2, &ms1]),
        json!({"spw": ["0", "0"], "field": ["tp.aca.tp_*", "0~99"], "intent": ["OBSERVE_TARGET#ON_SOURCE", "OBSERVE_TARGET#ON_SOURCE"]}),
    );

    let single_img = casa_images::PagedImage::<f32>::open(&single.image)
        .unwrap()
        .get()
        .unwrap();
    let single_wt = casa_images::PagedImage::<f32>::open(&single.weight)
        .unwrap()
        .get()
        .unwrap();
    for (label, published) in [("fwd", &multi_fwd), ("rev", &multi_rev)] {
        let img = casa_images::PagedImage::<f32>::open(&published.image)
            .unwrap()
            .get()
            .unwrap();
        let wt = casa_images::PagedImage::<f32>::open(&published.weight)
            .unwrap()
            .get()
            .unwrap();
        assert_eq!(img.shape(), single_img.shape(), "{label} shape");
        let max_img_diff = img
            .iter()
            .zip(single_img.iter())
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f32, f32::max);
        let max_wt_diff = wt
            .iter()
            .zip(single_wt.iter())
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f32, f32::max);
        assert!(max_img_diff < 1e-5, "{label} img diff {max_img_diff}");
        assert!(max_wt_diff < 1e-4, "{label} wt diff {max_wt_diff}");
    }

    // Mismatched per-MS selector length must fail cleanly before creating products.
    let bad = json!({
        "infiles": [&ms1, &ms2],
        "outfile": scratch.path().join("bad_sel"),
        "overwrite": true,
        "spw": ["0", "0", "0"],
        "imsize": [20, 20],
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg"
    });
    assert!(image_from_sparse_parameters(bad.as_object().unwrap(), &context).is_err());
    assert!(!scratch.path().join("bad_sel.image").exists());
}

#[test]
fn velocity_mode_lsrk_radio_optical_and_doppler_shift() {
    use casa_coordinates::{Coordinate, CoordinateModel};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_imaging::single_dish::image_from_sparse_parameters;
    use serde_json::json;

    let scratch = tempfile::tempdir().unwrap();
    let map_ms = unpack_map_ms(scratch.path());
    let topo_ms = scratch.path().join("topo64.ms");
    let topo_60d_ms = scratch.path().join("topo64_60d.ms");
    build_topo64_ms(&map_ms, &topo_ms, 0.0, None);
    build_topo64_ms(&map_ms, &topo_60d_ms, 60.0, None);
    let context = default_test_context();

    // Guide #27 radio velocity cube in LSRK (1400 km/s, 5 km/s, 115.271204 GHz).
    let radio_params = json!({
        "infiles": &topo_ms,
        "outfile": scratch.path().join("vel_radio"),
        "overwrite": true,
        "imsize": 20,
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg",
        "gridfunction": "SF",
        "convsupport": 6,
        "mode": "velocity",
        "start": "1400km/s",
        "width": "5km/s",
        "nchan": 10,
        "outframe": "lsrk",
        "veltype": "radio",
        "restfreq": "115.271204GHz"
    });
    let radio = image_from_sparse_parameters(radio_params.as_object().unwrap(), &context).unwrap();
    let img = casa_images::PagedImage::<f32>::open(&radio.image).unwrap();
    let wt = casa_images::PagedImage::<f32>::open(&radio.weight).unwrap();
    let pix = img.get().unwrap();
    let w = wt.get().unwrap();
    assert_eq!(pix.shape(), &[20, 20, 1, 10]);
    let CoordinateModel::Spectral(sp) = img.coordinates().coordinate(2) else {
        panic!("missing spectral coordinate");
    };
    assert_eq!(sp.frequency_ref(), FrequencyRef::LSRK);
    assert!((sp.reference_value()[0] - 114_732_899_311.894_68).abs() < 1e-2);
    assert!((sp.increment()[0] - (-1_922_516.743_194_58)).abs() < 1e-2);
    assert!((sp.reference_pixel()[0] - 0.0).abs() < 1e-12);
    assert!((sp.rest_frequency() - 115.271_204e9).abs() < 1e-2);
    // Spectral line peaks near ch 48 (~114.722 GHz TOPO -> ~114.7116 GHz LSRK -> output ch ~11),
    // so output ch 9 (114.7156 GHz) is brighter than ch 0 (114.7329 GHz).
    let ch_sum = |arr: &ndarray::ArrayD<f32>, c: usize| -> f64 {
        (0..20)
            .flat_map(|x| (0..20).map(move |y| f64::from(arr[[x, y, 0, c]])))
            .sum()
    };
    assert!(ch_sum(&pix, 9) > ch_sum(&pix, 0) * 1.5);
    assert!((ch_sum(&w, 0) - ch_sum(&w, 9)).abs() / ch_sum(&w, 0) < 1e-5);

    // Wide velocity channels (10 km/s = 2 fine grid points/ch -> 2x weight per channel).
    let wide_params = json!({
        "infiles": &topo_ms,
        "outfile": scratch.path().join("vel_wide"),
        "overwrite": true,
        "imsize": [20, 20],
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg",
        "gridfunction": "SF",
        "convsupport": 6,
        "mode": "velocity",
        "start": "1400km/s",
        "width": "10km/s",
        "nchan": 5,
        "outframe": "lsrk",
        "veltype": "radio",
        "restfreq": "115.271204GHz"
    });
    let wide = image_from_sparse_parameters(wide_params.as_object().unwrap(), &context).unwrap();
    let wide_wt = casa_images::PagedImage::<f32>::open(&wide.weight)
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(wide_wt.shape(), &[20, 20, 1, 5]);
    assert!((ch_sum(&wide_wt, 0) / ch_sum(&w, 0) - 2.0).abs() < 1e-4);

    // Optical velocity produces a tabular LSRK spectral coordinate and does not extrapolate ch 0.
    let opt_params = json!({
        "infiles": &topo_ms,
        "outfile": scratch.path().join("vel_opt"),
        "overwrite": true,
        "imsize": [20, 20],
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg",
        "gridfunction": "SF",
        "convsupport": 6,
        "mode": "velocity",
        "start": "1400km/s",
        "width": "5km/s",
        "nchan": 10,
        "outframe": "lsrk",
        "veltype": "optical",
        "restfreq": "115.271204GHz"
    });
    let opt = image_from_sparse_parameters(opt_params.as_object().unwrap(), &context).unwrap();
    let opt_img = casa_images::PagedImage::<f32>::open(&opt.image).unwrap();
    let CoordinateModel::Spectral(opt_sp) = opt_img.coordinates().coordinate(2) else {
        panic!("missing optical spectral coordinate");
    };
    assert_eq!(opt_sp.frequency_ref(), FrequencyRef::LSRK);
    assert!(!opt_sp.has_linear_mapping());
    assert!((opt_sp.world_frequency_hz(0.0).unwrap() - 114_735_401_391.539_3).abs() < 1e-1);
    assert!((opt_sp.world_frequency_hz(1.0).unwrap() - 114_733_496_753.136_12).abs() < 1e-1);
    let opt_pix = opt_img.get().unwrap();
    assert_eq!(ch_sum(&opt_pix, 0), 0.0);
    assert!(ch_sum(&opt_pix, 9) > 0.0);

    // Shifting observation epoch by +60 days changes the Earth-orbit TOPO->LSRK Doppler shift.
    let shifted_params = json!({
        "infiles": &topo_60d_ms,
        "outfile": scratch.path().join("vel_60d"),
        "overwrite": true,
        "imsize": [20, 20],
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg",
        "gridfunction": "SF",
        "convsupport": 6,
        "mode": "velocity",
        "start": "1400km/s",
        "width": "5km/s",
        "nchan": 10,
        "outframe": "lsrk",
        "veltype": "radio",
        "restfreq": "115.271204GHz"
    });
    let shifted =
        image_from_sparse_parameters(shifted_params.as_object().unwrap(), &context).unwrap();
    let shifted_pix = casa_images::PagedImage::<f32>::open(&shifted.image)
        .unwrap()
        .get()
        .unwrap();
    assert!((ch_sum(&shifted_pix, 9) - ch_sum(&pix, 9)).abs() > 10.0);
}

#[test]
fn frequency_mode_frames_and_channel_averaging() {
    use casa_coordinates::{Coordinate, CoordinateModel};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_imaging::single_dish::image_from_sparse_parameters;
    use serde_json::json;

    let scratch = tempfile::tempdir().unwrap();
    let map_ms = unpack_map_ms(scratch.path());
    let topo_ms = scratch.path().join("topo64.ms");
    build_topo64_ms(&map_ms, &topo_ms, 0.0, None);
    let context = default_test_context();

    for (frame_name, expected_ref) in [
        ("bary", FrequencyRef::BARY),
        ("lsrd", FrequencyRef::LSRD),
        ("topo", FrequencyRef::TOPO),
    ] {
        let params = json!({
            "infiles": &topo_ms,
            "outfile": scratch.path().join(format!("freq_{frame_name}")),
            "overwrite": true,
            "imsize": [20, 20],
            "cell": "6arcsec",
            "phasecenter": "J2000 270deg -23deg",
            "gridfunction": "SF",
            "convsupport": 6,
            "mode": "frequency",
            "start": "114.68GHz",
            "width": "2MHz",
            "nchan": 5,
            "outframe": frame_name
        });
        let out = image_from_sparse_parameters(params.as_object().unwrap(), &context).unwrap();
        let img = casa_images::PagedImage::<f32>::open(&out.image).unwrap();
        assert_eq!(img.get().unwrap().shape(), &[20, 20, 1, 5]);
        let CoordinateModel::Spectral(sp) = img.coordinates().coordinate(2) else {
            panic!("missing spectral coordinate");
        };
        assert_eq!(sp.frequency_ref(), expected_ref);
        assert!((sp.reference_value()[0] - 114.68e9).abs() < 1e-2);
        assert!((sp.increment()[0] - 2.0e6).abs() < 1e-2);
    }

    // Default outframe="" on a TOPO MS resolves to LSRK in cube mode.
    let def_params = json!({
        "infiles": &topo_ms,
        "outfile": scratch.path().join("chan_def"),
        "overwrite": true,
        "imsize": [20, 20],
        "cell": "6arcsec",
        "phasecenter": "J2000 270deg -23deg",
        "mode": "channel",
        "start": 2,
        "width": 3,
        "nchan": 5,
        "outframe": ""
    });
    let def_out = image_from_sparse_parameters(def_params.as_object().unwrap(), &context).unwrap();
    let def_img = casa_images::PagedImage::<f32>::open(&def_out.image).unwrap();
    assert_eq!(def_img.get().unwrap().shape(), &[20, 20, 1, 5]);
    let CoordinateModel::Spectral(sp) = def_img.coordinates().coordinate(2) else {
        panic!("missing spectral coordinate");
    };
    assert_eq!(sp.frequency_ref(), FrequencyRef::LSRK);
    assert!((sp.increment()[0] - 4.5e6).abs() < 5e3);
}

#[test]
fn stokes_selection_planes_weights_and_flag_merge() {
    use casa_coordinates::{CoordinateModel, StokesType};
    use casa_imaging::single_dish::image_from_sparse_parameters;
    use serde_json::json;

    let scratch = tempfile::tempdir().unwrap();
    let map_ms = unpack_map_ms(scratch.path());
    let topo_ms = scratch.path().join("topo64_flag.ms");
    // Flag pol 0 on ch 48 only so Stokes I (AnyCorrelation) vs pseudoI (PerCorrelation) diverge.
    build_topo64_ms(&map_ms, &topo_ms, 0.0, Some(48));
    let context = default_test_context();

    let run = |name: &str, stokes: &str, mode: &str, extra: Value| {
        let mut params = json!({
            "infiles": &topo_ms,
            "outfile": scratch.path().join(name),
            "overwrite": true,
            "imsize": [20, 20],
            "cell": "6arcsec",
            "phasecenter": "J2000 270deg -23deg",
            "gridfunction": "SF",
            "convsupport": 6,
            "mode": mode,
            "stokes": stokes
        });
        for (k, v) in extra.as_object().unwrap() {
            params.as_object_mut().unwrap().insert(k.clone(), v.clone());
        }
        image_from_sparse_parameters(params.as_object().unwrap(), &context).unwrap()
    };

    let vel_extra = json!({
        "start": "1400km/s",
        "width": "5km/s",
        "nchan": 5,
        "outframe": "lsrk",
        "restfreq": "115.271204GHz"
    });
    let st_i = run("st_i", "I", "velocity", vel_extra.clone());
    let st_empty = run("st_empty", "", "velocity", vel_extra.clone());
    let st_xxyy = run("st_xxyy", "XXYY", "velocity", vel_extra.clone());
    let st_xx = run("st_xx", "XX", "velocity", vel_extra.clone());
    let st_yy = run("st_yy", "YY", "velocity", vel_extra);

    let img_i = casa_images::PagedImage::<f32>::open(&st_i.image).unwrap();
    let img_empty = casa_images::PagedImage::<f32>::open(&st_empty.image).unwrap();
    assert_eq!(img_i.get().unwrap(), img_empty.get().unwrap());

    let img_xxyy = casa_images::PagedImage::<f32>::open(&st_xxyy.image).unwrap();
    let wt_xxyy = casa_images::PagedImage::<f32>::open(&st_xxyy.weight)
        .unwrap()
        .get()
        .unwrap();
    let wt_i = casa_images::PagedImage::<f32>::open(&st_i.weight)
        .unwrap()
        .get()
        .unwrap();
    let pix_xxyy = img_xxyy.get().unwrap();
    assert_eq!(pix_xxyy.shape(), &[20, 20, 2, 5]);
    let CoordinateModel::Stokes(sc) = img_xxyy.coordinates().coordinate(1) else {
        panic!("missing stokes coordinate");
    };
    assert_eq!(sc.stokes(), &[StokesType::XX, StokesType::YY]);

    // Each XX/YY plane carries half the Stokes I weight and matches single-hand XX/YY runs.
    let pix_xx = casa_images::PagedImage::<f32>::open(&st_xx.image)
        .unwrap()
        .get()
        .unwrap();
    let pix_yy = casa_images::PagedImage::<f32>::open(&st_yy.image)
        .unwrap()
        .get()
        .unwrap();
    for x in 0..20 {
        for y in 0..20 {
            assert!((pix_xxyy[[x, y, 0, 2]] - pix_xx[[x, y, 0, 2]]).abs() < 1e-5);
            assert!((pix_xxyy[[x, y, 1, 2]] - pix_yy[[x, y, 0, 2]]).abs() < 1e-5);
            let wi = wt_i[[x, y, 0, 2]];
            let wx2 = wt_xxyy[[x, y, 0, 2]] * 2.0;
            let tol = 1e-5 * wi.abs().max(1.0);
            assert!(
                (wx2 - wi).abs() <= tol,
                "pixel ({x},{y}): 2*wt_xxyy={wx2} vs wt_i={wi}"
            );
        }
    }

    // In nearest/channel mode, ch 48 has pol 0 flagged and pol 1 unflagged:
    // stokes='I' drops ch 48 entirely, while stokes='pseudoI' keeps pol 1.
    let chan_extra = json!({"start": 47, "width": 1, "nchan": 3, "outframe": "topo", "interpolation": "nearest"});
    let ch_i = run("ch_i", "I", "channel", chan_extra.clone());
    let ch_pseudo = run("ch_pseudo", "pseudoI", "channel", chan_extra);
    let wt_ch_i = casa_images::PagedImage::<f32>::open(&ch_i.weight)
        .unwrap()
        .get()
        .unwrap();
    let wt_ch_pseudo = casa_images::PagedImage::<f32>::open(&ch_pseudo.weight)
        .unwrap()
        .get()
        .unwrap();
    let sum_ch = |arr: &ndarray::ArrayD<f32>, c: usize| -> f32 {
        (0..20)
            .flat_map(|x| (0..20).map(move |y| arr[[x, y, 0, c]]))
            .sum()
    };
    assert_eq!(sum_ch(&wt_ch_i, 1), 0.0);
    assert!(sum_ch(&wt_ch_pseudo, 1) > 0.0);
}
