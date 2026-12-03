// SPDX-License-Identifier: LGPL-3.0-or-later

//! MSv4 imaging (#932 step 6c): the store product law. A
//! request imaged on a T1 track and on its MSv4 conversion reads the same
//! visibilities, flags and weights, and its geometry is equal to 1e-12
//! (the store geometry law), so every product agrees to rounding and the
//! two runs take the same cycles. The conversion is casa-rs's own
//! (`to_msv4`), which XRADIO reads back (`tools/ms-trial/check_convert.py`).

use std::path::PathBuf;

use casa_ms::observation_io::Msv4Codec;
use casa_mstransform::convert::{ConversionOptions, LossKind, PaddingRows, to_msv4};
use serde_json::{Value, json};

use super::fixture::{Component, Observation};

/// The products' largest difference, relative to the MeasurementSet's RMS:
/// the blocking comparison's product threshold. The stores hold the same
/// values and their geometry agrees to 1e-12, so what differs is rounding
/// (the standard gridder's products are bit-equal; a mosaic's differ by
/// about 1e-9).
const PRODUCT_NRMS: f64 = 1.0e-6;

const POINT: Component = Component {
    offset_px: [24, 16],
    flux_jy: 1.0,
    fwhm_px: None,
    spectral_index: 0.0,
};
const GAUSSIAN: Component = Component {
    offset_px: [-30, -26],
    flux_jy: 0.5,
    fwhm_px: Some(8.0),
    spectral_index: 0.0,
};

/// `observation`'s track converted to MSv4, every data group, the losses a
/// simulated track has accepted (its `SIGMA`, row flags and the subtables
/// MSv4 does not carry).
fn converted(observation: &Observation, name: &str) -> PathBuf {
    let path = observation.scratch(name);
    to_msv4(
        observation.measurement_set(),
        &path,
        &ConversionOptions {
            data_groups: None,
            accept: vec![
                LossKind::Sigma,
                LossKind::RowFlags,
                LossKind::FlagCategories,
                LossKind::Tables,
                LossKind::Columns,
            ],
            batch_bytes: 64 << 20,
            workers: 1,
            chunks: [0, 0, 0, 0],
            codec: Msv4Codec::Zstd,
            padding: PaddingRows::Flagged,
            creator: "casars-imager t1".to_string(),
            creation_date: "2026-10-29T00:00:00".to_string(),
        },
    )
    .expect("the track as MSv4");
    path
}

/// RMS of `values`.
fn rms(values: impl Iterator<Item = f64>) -> f64 {
    let (sum, count) = values.fold((0.0, 0usize), |(sum, count), value| {
        (sum + value * value, count + 1)
    });
    (sum / count.max(1) as f64).sqrt()
}

/// Image `observation` and `store`, its MSv4 conversion, under `controls`,
/// and hold the store product law: the same products, each within
/// [`PRODUCT_NRMS`] of the MeasurementSet's, the same restoring beam, and
/// the same minor iterations and major cycles.
fn assert_store_products(
    observation: &Observation,
    store: &std::path::Path,
    name: &str,
    controls: Value,
) {
    let (ours, measurement_set) = observation.image(&format!("{name}-msv2"), controls.clone());
    let (theirs, msv4) = observation
        .try_image_store(store, &format!("{name}-msv4"), controls)
        .expect("the MSv4 conversion images");
    assert_eq!(
        measurement_set.suffixes(),
        msv4.suffixes(),
        "{name}: products"
    );
    for suffix in measurement_set.suffixes() {
        let (expected, got) = (
            measurement_set.get(&suffix).values(),
            msv4.get(&suffix).values(),
        );
        assert_eq!(expected.shape(), got.shape(), "{name}{suffix}: shape");
        let scale = rms(expected.iter().map(|value| f64::from(*value)));
        let difference = rms(expected
            .iter()
            .zip(&got)
            .map(|(a, b)| f64::from(*a) - f64::from(*b)));
        let nrms = if scale > 0.0 {
            difference / scale
        } else {
            difference
        };
        eprintln!("T1 {name}{suffix}: MSv4 against MSv2 NRMS {nrms:.3e}");
        assert!(
            nrms <= PRODUCT_NRMS,
            "{name}{suffix}: the MSv4 product departs by NRMS {nrms:.3e}"
        );
    }
    if measurement_set.suffixes().contains(".image") {
        let beams = |products: &super::fixture::Products| {
            products
                .get(".image")
                .image
                .image_info()
                .expect("image info")
                .beam_set
        };
        let (a, b) = (beams(&measurement_set), beams(&msv4));
        assert_eq!(a.nchan(), b.nchan(), "{name}: restoring beams");
        for channel in 0..a.nchan() {
            let (a, b) = (a.beam(channel, 0), b.beam(channel, 0));
            for (x, y) in [
                (a.major, b.major),
                (a.minor, b.minor),
                (a.position_angle, b.position_angle),
            ] {
                assert!(
                    (x - y).abs() <= 1.0e-9 * x.abs().max(1.0e-12),
                    "{name}: channel {channel}'s restoring beam"
                );
            }
        }
    }
    assert_eq!(
        (ours.actual_minor_iterations, ours.major_cycles),
        (theirs.actual_minor_iterations, theirs.major_cycles),
        "{name}: cycles"
    );
}

/// The standard gridder: a dirty image and Hogbom and multiscale cleans of
/// the point and the Gaussian, natural and Briggs weighting.
#[test]
fn standard_mfs_images_the_msv4_conversion_as_the_measurement_set() {
    let observation = Observation::synthesise(&[("point", POINT), ("gaussian", GAUSSIAN)]);
    let store = converted(&observation, "mfs.ps.zarr");
    for (name, controls) in [
        ("mfs-dirty", json!({ "weighting": "natural", "niter": 0 })),
        (
            "mfs-hogbom",
            json!({ "weighting": "briggs", "robust": 0.5, "deconvolver": "hogbom",
                    "niter": 500, "threshold": "0.005Jy" }),
        ),
        (
            "mfs-multiscale",
            json!({ "weighting": "natural", "deconvolver": "multiscale", "scales": [0, 6],
                    "niter": 300, "threshold": "0.005Jy" }),
        ),
    ] {
        assert_store_products(&observation, &store, name, controls);
    }
}

/// A flagged channel with NaN weights is not an entirely padded sample:
/// another native channel remains acquired and images on either store.
#[test]
fn a_flagged_first_channel_does_not_hide_a_later_acquired_channel() {
    use casa_core::{ArrayValue, Value};
    use casa_ms::{MeasurementSet, OptionalMainColumn};
    let observation = Observation::synthesise_band(2, &[("point", POINT)]);
    let mut ms = MeasurementSet::open(observation.measurement_set()).unwrap();
    if !ms
        .main_table()
        .schema()
        .unwrap()
        .contains_column("WEIGHT_SPECTRUM")
    {
        let schema =
            casa_ms::build_table_schema(&[*OptionalMainColumn::WeightSpectrum.column_def()])
                .unwrap();
        ms.main_table_mut()
            .add_column(schema.column("WEIGHT_SPECTRUM").unwrap().clone(), None)
            .unwrap();
    }
    for row in 0..ms.row_count() {
        let ArrayValue::Bool(mut flags) = ms.flag_column().get(row).unwrap().clone() else {
            panic!("boolean FLAG");
        };
        let weights = ndarray::ArrayD::from_shape_fn(flags.raw_dim(), |index| {
            if index[1] == 0 { f32::NAN } else { 1.0 }
        });
        for (index, flag) in flags.indexed_iter_mut() {
            if index[1] == 0 {
                *flag = true;
            }
        }
        for (name, value) in [
            (
                "WEIGHT_SPECTRUM",
                Value::Array(ArrayValue::Float32(weights)),
            ),
            ("FLAG", Value::Array(ArrayValue::Bool(flags))),
        ] {
            ms.main_table_mut()
                .cell_accessor_mut(row, name)
                .unwrap()
                .set(value)
                .unwrap();
        }
    }
    ms.save().unwrap();
    drop(ms);
    let store = converted(&observation, "later-channel.ps.zarr");
    assert_store_products(
        &observation,
        &store,
        "later-channel",
        json!({
            "spw": "0:1", "weighting": "natural", "niter": 0,
        }),
    );
}

/// Invalid coordinates in acquired samples produce an actionable failure
/// in either store, rather than losing the window or treating rows as padding.
#[test]
fn acquired_nonfinite_uvw_is_refused_in_both_stores() {
    use casa_core::{ArrayValue, Value};
    use casa_ms::MeasurementSet;
    let observation = Observation::synthesise_band(2, &[("point", POINT)]);
    let mut ms = MeasurementSet::open(observation.measurement_set()).unwrap();
    for row in 0..ms.row_count() {
        ms.main_table_mut()
            .cell_accessor_mut(row, "UVW")
            .unwrap()
            .set(Value::Array(ArrayValue::Float64(
                ndarray::arr1(&[f64::NAN; 3]).into_dyn(),
            )))
            .unwrap();
    }
    ms.save().unwrap();
    drop(ms);
    let store = converted(&observation, "invalid-uvw.ps.zarr");
    for (name, path) in [
        ("invalid-v2", observation.measurement_set()),
        ("invalid-v4", store.as_path()),
    ] {
        let error = observation
            .try_image_store(
                path,
                name,
                json!({
                    "gridder": "wproject", "wprojplanes": 4, "niter": 0,
                    "weighting": "natural", "spw": "0",
                }),
            )
            .err()
            .expect("invalid acquired UVW must be refused");
        assert!(
            error.contains("non-finite UVW in partition"),
            "{name}: {error}"
        );
    }
}

/// A cube in the LSRK frame and a two-term MTMFS over sixteen channels,
/// with the primary beam.
#[test]
fn a_cube_and_mtmfs_image_the_msv4_conversion_as_the_measurement_set() {
    let observation = Observation::synthesise_band(16, &[("point", POINT)]);
    let store = converted(&observation, "band.ps.zarr");
    for (name, controls) in [
        (
            "cube",
            json!({ "specmode": "cube", "channel_count": 16, "weighting": "natural",
                    "deconvolver": "hogbom", "niter": 500, "threshold": "0.01Jy",
                    "write_pb": true }),
        ),
        (
            "mtmfs",
            json!({ "weighting": "natural", "deconvolver": "mtmfs", "nterms": 2,
                    "niter": 300, "threshold": "0.005Jy", "write_pb": true,
                    "pblimit": 0.2 }),
        ),
    ] {
        assert_store_products(&observation, &store, name, controls);
    }
}

/// A three-pointing mosaic: each field's centre and the mosaic's primary
/// beams come from the MSv4's fields as from the MeasurementSet's.
#[test]
fn a_mosaic_images_the_msv4_conversion_as_the_measurement_set() {
    let (observation, controls) = super::mosaic::mosaic_run(false);
    let store = converted(&observation, "mosaic.ps.zarr");
    assert_store_products(&observation, &store, "mosaic", controls);
}

/// A later store refusing write intent must leave the first store untouched.
#[test]
fn a_refused_second_msv4_writer_does_not_create_the_first_model_group() {
    use casa_ms::observation_io::{OpenOptions, open_update};
    use casa_observation::{UpdateTarget, WritableRole};

    let observation = Observation::synthesise(&[("point", POINT)]);
    let first = converted(&observation, "a-first.ps.zarr");
    let second = converted(&observation, "z-held.ps.zarr");
    let reader = casa_ms::observation_io::Msv4Observation::open(&first).unwrap();
    let dataset = reader.dataset_name(reader.catalogue().partition_ids()[0]);
    let attrs = first.join(dataset).join("zarr.json");
    let model = first.join(dataset).join("VISIBILITY_MODEL");
    let original = std::fs::read(&attrs).unwrap();
    drop(reader);
    let held = open_update(
        &second,
        &OpenOptions::default(),
        &[UpdateTarget::new("base", WritableRole::Flags)],
    )
    .expect("hold the second store's write intent");

    let result = observation.try_image_stores(
        &[&first, &second],
        "refused-model-column",
        json!({"niter": 2, "savemodel": "modelcolumn"}),
    );
    let Err(error) = result else {
        panic!("the second store allowed a second writer");
    };
    assert!(
        error.contains("already holds") && error.contains("z-held.ps.zarr"),
        "{error}"
    );
    assert!(
        std::fs::read(&attrs).unwrap() == original,
        "first dataset's metadata changed"
    );
    assert!(!model.exists(), "first dataset acquired a model array");
    drop(held);
}

/// An imaging run with `savemodel="modelcolumn"` creates and seeds the `model`
/// data group (`VISIBILITY_MODEL`) on an MSv4 store that lacked one, and
/// predicts the same model visibilities as `MODEL_DATA` on the MeasurementSet.
#[test]
fn saving_the_model_into_an_msv4_creates_and_writes_the_model_group() {
    use casa_core::ArrayValue;
    use casa_ms::{MeasurementSet, VisibilityDataColumn};

    let observation = Observation::synthesise(&[("point", POINT)]);
    let store = converted(&observation, "no-model.ps.zarr");
    let before = casa_ms::observation_io::open(&store, &Default::default()).expect("open MSv4");
    assert!(
        before.catalogue().partitions[0]
            .data_group("model")
            .is_none(),
        "converted MSv4 initially has no model data group"
    );
    drop(before);

    assert_store_products(
        &observation,
        &store,
        "msv4-model-column",
        json!({
            "weighting": "natural",
            "deconvolver": "hogbom",
            "niter": 100,
            "threshold": "0.005Jy",
            "savemodel": "modelcolumn",
        }),
    );

    let after = casa_ms::observation_io::open(&store, &Default::default()).expect("reopen MSv4");
    let (_, model_group) = after.catalogue().partitions[0]
        .data_group("model")
        .expect("savemodel created the model data group on the MSv4 store");
    assert_eq!(
        model_group.visibilities, "VISIBILITY_MODEL",
        "created model group variable"
    );
    drop(after);

    let roundtrip_ms = observation.scratch("with-model-roundtrip.ms");
    casa_mstransform::convert::to_msv2(
        &store,
        &roundtrip_ms,
        &ConversionOptions {
            data_groups: None,
            accept: vec![
                LossKind::Sigma,
                LossKind::RowFlags,
                LossKind::FlagCategories,
                LossKind::Tables,
                LossKind::Columns,
                LossKind::DataGroups,
                LossKind::Defaulted,
            ],
            batch_bytes: 64 << 20,
            workers: 1,
            chunks: [0, 0, 0, 0],
            codec: Msv4Codec::Zstd,
            padding: PaddingRows::Flagged,
            creator: "casars-imager t1".to_string(),
            creation_date: "2026-10-29T00:00:00".to_string(),
        },
    )
    .expect("round-trip updated MSv4 to MSv2");

    let ms_v2 = MeasurementSet::open(observation.measurement_set()).expect("open MSv2");
    let ms_v4 = MeasurementSet::open(&roundtrip_ms).expect("open round-tripped MSv2");
    assert_eq!(ms_v2.row_count(), ms_v4.row_count(), "row count");
    let col_v2 = ms_v2
        .data_column(VisibilityDataColumn::ModelData)
        .expect("MSv2 MODEL_DATA");
    let col_v4 = ms_v4
        .data_column(VisibilityDataColumn::ModelData)
        .expect("round-tripped MODEL_DATA");
    let (mut err_sq, mut ref_sq) = (0.0_f64, 0.0_f64);
    for row in 0..ms_v2.row_count() {
        let (ArrayValue::Complex32(a), ArrayValue::Complex32(b)) = (
            col_v2.get(row).expect("v2 row"),
            col_v4.get(row).expect("v4 row"),
        ) else {
            panic!("MODEL_DATA must be Complex32");
        };
        assert_eq!(a.shape(), b.shape(), "row {row}: MODEL_DATA shape mismatch");
        for (va, vb) in a.iter().zip(b.iter()) {
            let dr = f64::from(va.re) - f64::from(vb.re);
            let di = f64::from(va.im) - f64::from(vb.im);
            err_sq += dr * dr + di * di;
            ref_sq += f64::from(va.re).powi(2) + f64::from(va.im).powi(2);
        }
    }
    assert!(ref_sq > 0.0, "saved MODEL_DATA must be non-zero");
    let nrms = (err_sq / ref_sq).sqrt();
    assert!(
        nrms <= 1.0e-5,
        "MSv4 saved model departs by NRMS {nrms:.3e}"
    );
}

/// A field that follows an ephemeris, tracked (`TRACKFIELD`). Without a
/// `phasecenter` the image is centred on the field's reference direction,
/// the body at the FIELD row's `TIME`, which an MSv4 does not carry (the
/// conversion reports it lost): an MSv4 field is taken at its first
/// selected time instead, and the image moves with the body between the
/// two (#932, step 6c).
#[test]
fn a_tracked_moving_field_images_the_msv4_conversion_as_the_measurement_set() {
    let observation = super::ephemeris::moving_track();
    let store = converted(&observation, "moving.ps.zarr");
    assert_store_products(
        &observation,
        &store,
        "moving-trackfield",
        json!({ "weighting": "natural", "niter": 0, "phasecenter": "TRACKFIELD" }),
    );
}
