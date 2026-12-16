// SPDX-License-Identifier: LGPL-3.0-or-later

//! A list of MeasurementSets images as one observation (#980), as CASA's
//! tclean images its `vis` list: one track's band split by channel into two
//! MeasurementSets images as the whole band does in one, sample for sample,
//! weighting density included, whichever order the list names them in; a
//! cube on the first one's channels reads the second where it reaches the
//! cube; the final model is written into each one's `MODEL_DATA`; and a
//! mosaic keeps each one's windows and `mosweight` densities apart. A list
//! naming one MeasurementSet twice is refused, as CASA refuses it.

use std::path::Path;

use casa_core::{ArrayValue, Complex32};
use casa_ms::{MeasurementSet, VisibilityDataColumn};
use casa_simulation::synthetic::SpectralSetup;
use ndarray::Array2;
use serde_json::{Value, json};

use super::fixture::{Component, Observation, Products, Setup};

const POINT: Component = Component {
    offset_px: [24, 16],
    flux_jy: 1.0,
    fwhm_px: None,
    spectral_index: -0.7,
};

const CHANNEL_WIDTH_HZ: f64 = 128.0e6;

/// The track of the T1 fixture without noise, in one window of `channels`
/// channels from `first` 128 MHz above 44 GHz: every MeasurementSet holds
/// the same samples of the channels it holds, bit for bit.
fn track(first: usize, channels: usize) -> Observation {
    let mut setup = Setup::vla_q_band(channels);
    setup.noise_jy = 0.0;
    setup.spectral_windows = vec![SpectralSetup {
        name: "t1-qband".to_string(),
        start_frequency_hz: 44.0e9 + first as f64 * CHANNEL_WIDTH_HZ,
        channel_width_hz: CHANNEL_WIDTH_HZ,
        channel_count: channels,
    }];
    Observation::synthesise_setup(setup, &[("point", POINT)])
}

/// The band's two halves and the whole band.
struct Split {
    low: Observation,
    high: Observation,
    whole: Observation,
}

impl Split {
    fn new() -> Self {
        Self {
            low: track(0, 2),
            high: track(2, 2),
            whole: track(0, 4),
        }
    }

    fn halves(&self) -> [&Path; 2] {
        [self.low.measurement_set(), self.high.measurement_set()]
    }
}

/// The largest difference between every plane of `suffix` in `actual` and
/// `expected`, relative to `expected`'s largest magnitude.
fn relative_difference(actual: &Products, expected: &Products, suffix: &str) -> f64 {
    let (actual, expected) = (actual.get(suffix), expected.get(suffix));
    assert_eq!(actual.image.shape(), expected.image.shape(), "{suffix}");
    let (actual, expected) = (actual.values(), expected.values());
    let scale = expected
        .iter()
        .fold(0.0_f64, |most, value| most.max(f64::from(value.abs())));
    let largest = actual
        .iter()
        .zip(expected.iter())
        .fold(0.0_f64, |most, (a, e)| most.max(f64::from((a - e).abs())));
    largest / scale.max(f64::MIN_POSITIVE)
}

/// Assert that `actual`'s products match `expected`'s to rounding.
fn assert_products(actual: &Products, expected: &Products, suffixes: &[&str], label: &str) {
    assert_eq!(actual.suffixes(), expected.suffixes(), "{label}");
    for suffix in suffixes {
        let difference = relative_difference(actual, expected, suffix);
        eprintln!("T1 vis list {label} {suffix}: relative difference {difference:.3e}");
        assert!(difference < 1.0e-5, "{label} {suffix}: {difference}");
    }
}

/// Briggs weighting grids one density over every MeasurementSet's samples,
/// as CASA's `VisImagingWeight` iterates over all of them, so the halves of
/// a band image exactly as the whole band: the same samples gridded, the
/// same sums of weights, the same PSF, residual and model; and so does the
/// list in the other order, which images the same samples.
#[test]
fn two_measurement_sets_image_as_their_concatenation() {
    let split = Split::new();
    let controls = json!({
        "weighting": "briggs",
        "robust": 0.5,
        "deconvolver": "hogbom",
        "niter": 30,
    });
    let (whole_run, whole) = split.whole.image("whole", controls.clone());
    let [low, high] = split.halves();
    for (label, stores) in [("in order", [low, high]), ("reversed", [high, low])] {
        let (run, products) = split.whole.image_stores(&stores, label, controls.clone());
        assert_eq!(run.gridded_samples, whole_run.gridded_samples, "{label}");
        assert_eq!(run.minor_iterations, whole_run.minor_iterations, "{label}");
        assert_products(
            &products,
            &whole,
            &[".sumwt", ".psf", ".residual", ".model", ".image"],
            label,
        );
        // One continuum plane over the whole band, at its centre.
        let frequency = products.get(".image").channel_frequency_hz(0);
        assert!(
            (frequency - whole.get(".image").channel_frequency_hz(0)).abs() < 1.0,
            "{label}: {frequency} Hz"
        );
    }
}

/// A cube is laid on the channels of the MeasurementSet holding its start
/// (CASA's `buildCoordinateSystem`, CAS-12877), whichever place the list
/// gives it, and reads the other where its channels reach the cube: the
/// halves' cube is the whole band's.
#[test]
fn a_cube_over_two_measurement_sets_reads_each_where_it_reaches_the_cube() {
    let split = Split::new();
    let controls = json!({
        "specmode": "cube",
        "start": "44.128GHz",
        "nchan": 3,
        "interpolation": "nearest",
        "deconvolver": "hogbom",
        "niter": 20,
    });
    let (whole_run, whole) = split.whole.image("whole-cube", controls.clone());
    let [low, high] = split.halves();
    for (label, stores) in [
        ("cube in order", [low, high]),
        ("cube reversed", [high, low]),
    ] {
        let (run, products) = split.whole.image_stores(&stores, label, controls.clone());
        assert_eq!(run.gridded_samples, whole_run.gridded_samples, "{label}");
        assert_eq!(products.get(".image").channels(), 3, "{label}");
        for channel in 0..3 {
            let (actual, expected) = (
                products.get(".image").channel_frequency_hz(channel),
                whole.get(".image").channel_frequency_hz(channel),
            );
            assert!((actual - expected).abs() < 1.0, "{label} {channel}");
        }
        assert_products(&products, &whole, &[".sumwt", ".psf", ".residual"], label);
    }
}

/// An unset `start` and `nchan` read the selected band over every
/// MeasurementSet, and lay the axis on the first one's channels, from its first
/// selected channel to its last whatever it selects (#1081;
/// `SynthesisParamsImage::buildCoordinateSystem`).
#[test]
fn a_cubes_default_axis_reads_the_band_selected_over_every_measurement_set() {
    let (low, high) = (track(0, 4), track(4, 2));
    let stores = [low.measurement_set(), high.measurement_set()];
    let cube = |name: &str, stores: &[&Path], spw: Value| {
        low.image_stores(
            stores,
            name,
            json!({"specmode": "cube", "spw": spw, "interpolation": "nearest", "niter": 0}),
        )
        .1
    };
    let first_alone = cube("first-alone", &stores[..1], json!("0"));
    assert_eq!(first_alone.get(".image").channels(), 4);
    let selected = cube("selected", &stores, json!(["0:1~2", "0:1~1"]));
    let image = selected.get(".image");
    assert_eq!(image.channels(), 3);
    let expected = first_alone.get(".image").channel_frequency_hz(1);
    assert!((image.channel_frequency_hz(0) - expected).abs() < 1.0);
    // Overlapping, the second selection lying below the first's: the band
    // takes the lower edge from one and the upper from the other.
    let overlap = track(1, 2);
    let stores = [low.measurement_set(), overlap.measurement_set()];
    let lower = cube("overlap", &stores, json!(["0:3", "0:1"]));
    let image = lower.get(".image");
    assert_eq!(image.channels(), 2);
    let expected = first_alone.get(".image").channel_frequency_hz(2);
    assert!((image.channel_frequency_hz(0) - expected).abs() < 1.0);
}

/// `MODEL_DATA` of each MeasurementSet of the list (CASA's
/// `predictModel` over every one): each half's is the whole band's at its
/// channels.
#[test]
fn the_model_is_written_into_each_measurement_set() {
    let split = Split::new();
    let controls = json!({
        "deconvolver": "hogbom",
        "niter": 30,
        "savemodel": "modelcolumn",
    });
    let (whole_run, _) = split.whole.image("whole-model", controls.clone());
    let (run, _) = split
        .whole
        .image_stores(&split.halves(), "halves-model", controls);
    let predicted = |run: &casa_tasks::imaging::ImagerRunReport| {
        run.visibility_products
            .as_ref()
            .expect("a run that writes MODEL_DATA reports it")
            .sample_count
    };
    assert_eq!(predicted(&run), predicted(&whole_run));
    let whole = model_rows(split.whole.measurement_set());
    let low = model_rows(split.low.measurement_set());
    let high = model_rows(split.high.measurement_set());
    assert_eq!(whole.len(), low.len());
    assert_eq!(whole.len(), high.len());
    let mut largest = 0.0_f32;
    let mut scale = 0.0_f32;
    for ((whole, low), high) in whole.iter().zip(&low).zip(&high) {
        for correlation in 0..whole.nrows() {
            for channel in 0..4 {
                let half = if channel < 2 {
                    low[[correlation, channel]]
                } else {
                    high[[correlation, channel - 2]]
                };
                let expected = whole[[correlation, channel]];
                largest = largest.max((half - expected).norm());
                scale = scale.max(expected.norm());
            }
        }
    }
    eprintln!("T1 vis list MODEL_DATA: largest difference {largest:.3e} of {scale:.3e}");
    assert!(scale > 0.5, "the model predicts the point source: {scale}");
    assert!(largest < 1.0e-5 * scale, "{largest} of {scale}");
}

/// A MeasurementSet named twice is refused with CASA's message
/// (`check_mslist`). So is a repeat after another entry, which CASA's check
/// lets through (it compares each later entry with the first only), and a
/// repeat under another spelling of its path.
#[test]
fn a_measurement_set_named_twice_is_refused() {
    let split = Split::new();
    let [low, high] = split.halves();
    let parent = low.parent().expect("the MeasurementSet's directory");
    let spelled = parent
        .join(".")
        .join(low.file_name().expect("the MeasurementSet's name"));
    for stores in [vec![low, low], vec![low, high, high], vec![low, &spelled]] {
        let Err(refusal) = split.whole.try_image_stores(&stores, "twice", json!({})) else {
            panic!("{stores:?} was accepted");
        };
        assert!(
            refusal.contains("is contained in the list more than once."),
            "{refusal}"
        );
    }
}

/// A cube on the first MeasurementSet's channels (its default axis) reads
/// a second whose channels lie outside it, which places nothing: the cube
/// and the first one's `MODEL_DATA` are the first one's alone, and the
/// second's `MODEL_DATA` holds the cube model's prediction there, zero, as
/// CASA writes it (test_modelvis_29).
#[test]
fn a_measurement_set_outside_the_cube_holds_a_zero_model() {
    let split = Split::new();
    let controls = json!({
        "specmode": "cube",
        "interpolation": "nearest",
        "deconvolver": "hogbom",
        "niter": 20,
        "savemodel": "modelcolumn",
    });
    let (alone_run, alone) =
        split
            .whole
            .image_stores(&[split.low.measurement_set()], "alone", controls.clone());
    let alone_model = model_rows(split.low.measurement_set());
    let (run, products) = split
        .whole
        .image_stores(&split.halves(), "outside", controls);
    assert_eq!(run.gridded_samples, alone_run.gridded_samples);
    assert_products(
        &products,
        &alone,
        &[".sumwt", ".psf", ".residual", ".model"],
        "outside",
    );
    let low = model_rows(split.low.measurement_set());
    let largest = low
        .iter()
        .zip(&alone_model)
        .flat_map(|(low, alone)| low.iter().zip(alone).map(|(a, b)| (a - b).norm()))
        .fold(0.0_f32, f32::max);
    assert!(largest < 1.0e-6, "the first MODEL_DATA moved by {largest}");
    let high = model_rows(split.high.measurement_set());
    assert!(!high.is_empty());
    assert!(
        high.iter()
            .flatten()
            .all(|value| *value == Complex32::new(0.0, 0.0)),
        "the second MeasurementSet's MODEL_DATA is the zero prediction"
    );
}

/// Every MAIN row's `MODEL_DATA`, `[correlation, channel]`.
pub(super) fn model_rows(path: &Path) -> Vec<Array2<Complex32>> {
    let ms = MeasurementSet::open(path).expect("reopen the MeasurementSet");
    let model = ms
        .data_column(VisibilityDataColumn::ModelData)
        .expect("MODEL_DATA was written");
    (0..ms.row_count())
        .map(|row| {
            let ArrayValue::Complex32(values) = model.get(row).expect("MODEL_DATA row") else {
                panic!("MODEL_DATA is complex");
            };
            values
                .clone()
                .into_dimensionality()
                .expect("a [correlation, channel] cell")
        })
        .collect()
}

/// The imager refuses a selector list whose length is neither one nor the
/// list's, with CASA's message.
#[test]
fn a_selector_list_must_match_the_measurement_sets() {
    let split = Split::new();
    let Err(refusal) = split.whole.try_image_stores(
        &split.halves(),
        "mismatched",
        json!({ "spw": ["0", "0", "0"] }),
    ) else {
        panic!("three spw selectors for two MeasurementSets were accepted");
    };
    assert!(
        refusal.contains("spw must have a single entry, or 2 entries to match vis list"),
        "{refusal}"
    );
    // One selector, or a list of one, is every MeasurementSet's.
    for spw in [json!("0"), json!(["0"]), json!(["0", "0:0~1"])] {
        let (run, _) =
            split
                .whole
                .image_stores(&split.halves(), "selected", json!({ "spw": spw.clone() }));
        assert!(run.gridded_samples > 0, "{spw}");
    }
}

#[test]
fn the_observation_selector_is_one_string_for_all_measurement_sets() {
    let split = Split::new();
    let (run, _) = split.whole.image_stores(
        &split.halves(),
        "observation-text",
        json!({ "observation": "<=0" }),
    );
    assert!(run.gridded_samples > 0);
    for observation in [
        json!(["0"]),
        json!(["0", "0"]),
        json!(0),
        json!(false),
        json!(0.0),
    ] {
        let Err(refusal) = split.whole.try_image_stores(
            &split.halves(),
            "invalid-observation-type",
            json!({ "observation": observation }),
        ) else {
            panic!("accepted observation={observation}");
        };
        assert!(refusal.contains("observation"), "{refusal}");
    }
}

#[test]
fn an_empty_numeric_predicate_skips_only_a_later_measurement_set() {
    let split = Split::new();
    let (only_first, expected) = split.low.image("first-only", json!({ "niter": 0 }));
    let (actual, products) = split.whole.image_stores(
        &split.halves(),
        "empty-later-input",
        json!({ "niter": 0, "scan": ["", ">0&<1"] }),
    );
    assert_eq!(actual.gridded_samples, only_first.gridded_samples);
    assert_products(
        &products,
        &expected,
        &[".sumwt", ".psf", ".residual", ".model", ".image"],
        "empty later input",
    );

    for (scan, message) in [
        (json!([">0&<1", ""]), "selection resolved to no samples"),
        (json!(["", ">=0&<1"]), "invalid scan selector term"),
    ] {
        let Err(refusal) = split.whole.try_image_stores(
            &split.halves(),
            "refused-numeric-input",
            json!({ "niter": 0, "scan": scan }),
        ) else {
            panic!("accepted scan={scan}");
        };
        assert!(refusal.contains(message), "{refusal}");
    }
}

/// The T1 mosaic's three pointings without noise, observed in `windows`
/// windows of one 2 GHz channel each, at 50 GHz and 25 GHz above it.
fn mosaic_track(windows: &[usize]) -> Observation {
    let mut setup = super::mosaic::setup();
    setup.noise_jy = 0.0;
    setup.spectral_windows = windows
        .iter()
        .map(|window| SpectralSetup {
            name: format!("t1-mosaic-{window}"),
            start_frequency_hz: 50.0e9 + *window as f64 * 25.0e9,
            channel_width_hz: 2.0e9,
            channel_count: 1,
        })
        .collect();
    Observation::synthesise_setup(setup, &[("point", POINT)])
}

/// The mosaic's controls: a dirty image at the centre pointing, with its
/// primary beam.
fn mosaic_controls(weighting: &str) -> serde_json::Value {
    json!({
        "gridder": "mosaic",
        "mosweight": true,
        "weighting": weighting,
        "phasecenter": "1",
        "niter": 0,
        "write_pb": true,
    })
}

/// A mosaic keys each MeasurementSet's windows apart (CASA's `msId_spw`):
/// one band per MeasurementSet, both numbered window 0, images as the two
/// windows of one MeasurementSet do, the second band's beams on its own
/// frequencies.
#[test]
fn a_mosaic_over_two_measurement_sets_keeps_each_ones_beams() {
    let whole = mosaic_track(&[0, 1]);
    let low = mosaic_track(&[0]);
    let high = mosaic_track(&[1]);
    let controls = mosaic_controls("natural");
    let (whole_run, expected) = whole.image("mosaic-whole", controls.clone());
    let (run, products) = whole.image_stores(
        &[low.measurement_set(), high.measurement_set()],
        "mosaic-halves",
        controls,
    );
    assert_eq!(run.gridded_samples, whole_run.gridded_samples);
    assert_products(
        &products,
        &expected,
        &[".sumwt", ".weight", ".pb", ".psf", ".residual"],
        "mosaic",
    );
}

/// A `mosweight` density is each MeasurementSet's field's (CASA's
/// `msId_field`): two copies of one track weigh each sample as the track
/// alone does, so the PSF and residual are the track's and the sum of
/// weights twice its; one density over both copies would halve every
/// uniform weight.
#[test]
fn a_mosweight_density_keeps_each_measurement_sets_fields_apart() {
    let first = mosaic_track(&[0]);
    let second = mosaic_track(&[0]);
    let controls = mosaic_controls("uniform");
    let (_, alone) = first.image("mosweight-alone", controls.clone());
    let (_, products) = first.image_stores(
        &[first.measurement_set(), second.measurement_set()],
        "mosweight-copies",
        controls,
    );
    assert_products(
        &products,
        &alone,
        &[".psf", ".residual", ".pb"],
        "mosweight",
    );
    let [twice, once] =
        [&products, &alone].map(|products| products.get(".sumwt").channel_values()[0]);
    assert!(
        (f64::from(twice) - 2.0 * f64::from(once)).abs() < 1.0e-5 * f64::from(once),
        "sumwt {twice} over the copies, {once} over one"
    );
}

/// CASA keys per-channel density by both MS and field in a frequency
/// mosaic. Repeating the same field IDs in a different MS doubles the
/// weight in each plane without altering the response.
#[test]
fn per_field_cube_density_is_independent_across_measurement_sets() {
    let track = || {
        let mut setup = super::mosaic::setup();
        setup.noise_jy = 0.0;
        setup.spectral_windows = vec![SpectralSetup {
            name: "mosaic-cube".into(),
            start_frequency_hz: 50e9,
            channel_width_hz: 1e6,
            channel_count: 4,
        }];
        Observation::synthesise_setup(setup, &[("point", POINT)])
    };
    let first = track();
    let other = track();
    let mut params = mosaic_controls("briggsbwtaper");
    params["specmode"] = json!("cube");
    params["perchanweightdensity"] = json!(true);
    params["nchan"] = json!(4);
    let (_, alone) = first.image("cube-single", params.clone());
    let stores = [first.measurement_set(), other.measurement_set()];
    let (_, both) = first.image_stores(&stores, "cube-pair", params.clone());
    assert_products(&both, &alone, &[".psf", ".residual", ".pb"], "cube pair");
    let one = alone.get(".sumwt").channel_values();
    let two = both.get(".sumwt").channel_values();
    assert_eq!(one.len(), 4);
    assert_eq!(two.len(), 4);
    for (once, twice) in one.into_iter().zip(two) {
        assert!(
            once > 0. && (twice - 2. * once).abs() < 1e-5 * once,
            "sumwt {twice} vs {once} for one MS"
        );
    }
    params["mosweight"] = json!(false);
    let Err(reason) = first.try_image_stores(&stores, "cube-shared", params) else {
        panic!("shared multi-MS cube density requires a separate swing estimate");
    };
    assert!(reason.contains("#980"), "{reason}");
}

/// A cube's passes skip a window compile finds no channel of reaching the
/// axis only if its rows confirm it (#1081), so what a pass places is what a
/// write places, which reads every window: a run saving the model refuses a
/// refresh that places a different number of samples. Compile's test looks
/// over the whole window's channels at a few epochs, so a window can pass it
/// and still place samples.
fn assert_passes_place_what_a_write_places(
    observation: &Observation,
    stores: &[&Path],
    label: &str,
    controls: &Value,
) {
    let (read, read_products) = observation.image_stores(stores, label, controls.clone());
    let mut saving = controls.clone();
    saving["savemodel"] = json!("modelcolumn");
    let (write, write_products) =
        observation.image_stores(stores, &format!("{label}-write"), saving);
    assert_eq!(read.gridded_samples, write.gridded_samples, "{label}");
    assert_eq!(
        read_products.get(".sumwt").channel_values(),
        write_products.get(".sumwt").channel_values(),
        "{label}"
    );
}

/// Linear interpolation pairs the channels on either side of a selection's
/// gap, so a window whose gap holds the axis has no selected channel in it
/// and places every sample there.
#[test]
fn a_selections_gap_over_the_axis_is_read_by_every_pass() {
    let (gapped, whole) = (track(0, 16), track(0, 16));
    let stores = [gapped.measurement_set(), whole.measurement_set()];
    let controls = json!({
        "specmode": "cubedata",
        "spw": ["0:0~1;14~15", "0"],
        "start": "44.896GHz",
        "width": "128MHz",
        "nchan": 2,
        "interpolation": "linear",
        "deconvolver": "hogbom",
        "niter": 5,
    });
    assert_passes_place_what_a_write_places(&whole, &stores, "gap", &controls);
    let (run, _) = whole.image_stores(&stores, "gap-counted", controls);
    let (alone, _) = whole.image_stores(
        &stores[1..],
        "gap-alone",
        json!({
            "specmode": "cubedata", "spw": "0", "start": "44.896GHz", "width": "128MHz",
            "nchan": 2, "interpolation": "linear", "deconvolver": "hogbom", "niter": 5,
        }),
    );
    assert_eq!(run.gridded_samples, 2 * alone.gridded_samples);
}

/// A TOPO window `first_hz` above 44 GHz, of `channels` channels of 2 kHz,
/// where an hour's Doppler shift is several channels; over two fields half
/// a degree apart when `fields`, whose LSRK shifts differ.
fn drifting(first_hz: f64, channels: usize, fields: bool) -> Observation {
    use casa_core::measures::frequency::FrequencyRef;
    let mut setup = Setup::vla_q_band(channels);
    setup.noise_jy = 0.0;
    if fields {
        setup.fields = vec![Setup::pointing([0.0, 0.0]), Setup::pointing([0.0087, 0.0])];
    }
    setup.spectral_windows = vec![SpectralSetup {
        name: "narrow".to_string(),
        start_frequency_hz: 44.0e9 + first_hz,
        channel_width_hz: 2.0e3,
        channel_count: channels,
    }];
    let observation = Observation::synthesise_setup(setup, &[("point", POINT)]);
    let mut ms = MeasurementSet::open(observation.measurement_set()).unwrap();
    ms.spectral_window_mut()
        .unwrap()
        .set_i32(0, "MEAS_FREQ_REF", FrequencyRef::TOPO.casacore_code())
        .unwrap();
    ms.save().unwrap();
    drop(ms);
    observation
}

/// The conversion a row takes moves a neighbouring window's channels onto
/// the planes at some times, where compile's test at a few epochs and one
/// field, or with no conversion between equal frames, finds none there.
#[test]
fn a_window_a_rows_conversion_moves_onto_the_axis_is_read_by_every_pass() {
    const CHANNEL: f64 = 2.0e3;
    for (label, fields, frame, gap, interpolation) in [
        ("topo-4", false, "TOPO", 4.0, "linear"),
        ("topo-5", false, "TOPO", 5.0, "linear"),
        ("topo-5-nearest", false, "TOPO", 5.0, "nearest"),
        ("lsrk-17", true, "LSRK", 17.0, "linear"),
        ("lsrk-20", true, "LSRK", 20.0, "linear"),
        ("lsrk-20-nearest", true, "LSRK", 20.0, "nearest"),
    ] {
        let cube = drifting(0.0, 16, fields);
        let above = drifting((7.0 + gap) * CHANNEL, 4, fields);
        let below = drifting((6.0 - gap - 3.0) * CHANNEL, 4, fields);
        let stores = [
            cube.measurement_set(),
            above.measurement_set(),
            below.measurement_set(),
        ];
        let start = if frame == "TOPO" {
            json!(format!("{}Hz", 44.0e9 + 6.0 * CHANNEL))
        } else {
            json!(6)
        };
        let width = if frame == "TOPO" {
            json!(format!("{CHANNEL}Hz"))
        } else {
            json!(1)
        };
        let controls = json!({
            "specmode": "cube", "outframe": frame, "start": start, "width": width, "nchan": 2,
            "interpolation": interpolation, "deconvolver": "hogbom", "niter": 5,
        });
        assert_passes_place_what_a_write_places(&cube, &stores, label, &controls);
    }
}
