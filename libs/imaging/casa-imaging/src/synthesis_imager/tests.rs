// SPDX-License-Identifier: LGPL-3.0-or-later

use super::setup::{parse_freq_hz, set_data_record, set_image_records};
use super::tune::format_tuned_hz;
use super::{
    Imager, MemoryEstimate, PhaseCenterInput, SetDataInput, SetImageInput, SpectralAxisInput,
};
use crate::synthesis_params::Input;

fn default_set_data(msname: &str) -> SetDataInput {
    SetDataInput {
        msname: msname.to_string(),
        spw: String::new(),
        freqbeg: String::new(),
        freqend: String::new(),
        freqframe: "LSRK".to_string(),
        field: String::new(),
        antenna: String::new(),
        timestr: String::new(),
        scan: String::new(),
        obs: String::new(),
        state: String::new(),
        uvdist: String::new(),
        taql: String::new(),
        usescratch: false,
        readonly: true,
        incrmodel: false,
    }
}

fn default_set_image(imagename: &str) -> SetImageInput {
    SetImageInput {
        imagename: imagename.to_string(),
        nx: 32,
        ny: -1,
        cellx: "10arcsec".to_string(),
        celly: String::new(),
        stokes: "I".to_string(),
        phasecenter: PhaseCenterInput::DefaultField,
        nchan: -1,
        freqstart: SpectralAxisInput::Unset,
        freqstep: SpectralAxisInput::Unset,
        restfreq: Vec::new(),
        facets: 1,
        ftmachine: "gridft".to_string(),
        ntaylorterms: 1,
        reffreq: String::new(),
        projection: "SIN".to_string(),
        distance: String::new(),
        freqframe: "LSRK".to_string(),
        tracksource: false,
        trackdir: String::new(),
        overwrite: true,
        padding: 1.0,
        useautocorr: false,
        usedoubleprec: true,
        wprojplanes: 1,
        convfunc: "SF".to_string(),
        startmodel: String::new(),
        aterm: true,
        psterm: true,
        mterm: false,
        wbawp: true,
        cfcache: String::new(),
        usepointing: false,
        pointingoffsetsigdev: Vec::new(),
        dopbcorr: true,
        conjbeams: false,
        computepastep: 360.0,
        rotatepastep: 5.0,
    }
}

#[test]
fn memory_estimate_kib_rounds_up_to_kib() {
    let est = MemoryEstimate {
        measures_bytes: 16 << 20,
        source_bytes: 4096,
        facet_weights_bytes: 0,
        kernels_bytes: 8192,
        weights_pass_bytes: 0,
        weights_retained_bytes: 0,
        cube_cache_bytes: 0,
        pass_bytes: 65_536,
        products_bytes: 32_768,
        peak_bytes: (16 << 20) + 1,
        workers: 1,
    };
    assert_eq!(est.kib(), 16_385);
}

#[test]
fn format_tuned_hz_matches_casa_six_decimal_places() {
    assert_eq!(
        format_tuned_hz(1_412_628_452.675_025),
        "1412628452.675025Hz"
    );
}

#[test]
fn parse_freq_hz_accepts_units_and_rejects_invalid() {
    assert!((parse_freq_hz("1.42GHz", "freqbeg").unwrap() - 1.42e9).abs() < 1e-3);
    assert!((parse_freq_hz("1412.8MHz", "freqbeg").unwrap() - 1.4128e9).abs() < 1e-3);
    assert!(parse_freq_hz("0Hz", "freqbeg").is_err());
    assert!(parse_freq_hz("-5MHz", "freqbeg").is_err());
    assert!(parse_freq_hz("10arcsec", "freqbeg").is_err());
}

#[test]
fn set_data_record_maps_defaults_and_frame() {
    let mut input = default_set_data("test.ms");
    input.freqframe = "TOPO".into();
    input.spw = "0:3~6".into();
    input.field = "0".into();
    let rec = set_data_record(input);
    let p = Input(&rec);
    assert_eq!(p.text("msname", "").unwrap(), "test.ms");
    assert_eq!(p.text("spw", "").unwrap(), "0:3~6");
    assert_eq!(p.text("field", "").unwrap(), "0");
    assert_eq!(p.text("outframe", "").unwrap(), "TOPO");
    assert_eq!(p.text("freqframe", "").unwrap(), "TOPO");
    assert_eq!(p.text("datacolumn", "").unwrap(), "corrected");
    assert!(p.flag("readonly", false).unwrap());
}

#[test]
fn set_image_records_maps_mfs_cube_and_defaults() {
    let mut mfs = default_set_image("sky");
    mfs.ny = -1;
    mfs.cellx = String::new();
    mfs.celly = String::new();
    let (im, gr) = set_image_records(mfs).unwrap();
    assert_eq!(Input(&im).text("specmode", "").unwrap(), "mfs");
    assert_eq!(Input(&im).integer("nchan", 0).unwrap(), 1);
    assert_eq!(Input(&gr).float("padding", 0.0).unwrap(), 1.0);

    let mut cube = default_set_image("cube");
    cube.nchan = 4;
    cube.freqstart = SpectralAxisInput::Channel(5);
    cube.freqstep = SpectralAxisInput::Channel(2);
    cube.padding = 1.2;
    let (im, gr) = set_image_records(cube).unwrap();
    assert_eq!(Input(&im).text("specmode", "").unwrap(), "cube");
    assert_eq!(Input(&im).integer("nchan", 0).unwrap(), 4);
    assert_eq!(Input(&im).integer("start", -1).unwrap(), 5);
    assert_eq!(Input(&im).integer("width", -1).unwrap(), 2);
    assert!((Input(&gr).float("padding", 0.0).unwrap() - 1.2).abs() < 1e-6);

    let mut all_ch = default_set_image("allch");
    all_ch.nchan = 0;
    let (im, _) = set_image_records(all_ch).unwrap();
    assert_eq!(Input(&im).text("specmode", "").unwrap(), "cube");
    assert_eq!(Input(&im).integer("nchan", 0).unwrap(), -1);
}

#[test]
fn set_image_records_rejects_invalid_size_and_negative_field_id() {
    let mut bad_nx = default_set_image("bad");
    bad_nx.nx = 0;
    assert!(set_image_records(bad_nx).is_err());

    let mut bad_field = default_set_image("bad");
    bad_field.phasecenter = PhaseCenterInput::FieldId(-1);
    assert!(set_image_records(bad_field).is_err());
}

#[test]
fn fresh_imager_rejects_out_of_order_calls_safely() {
    let mut imager = Imager::default();
    assert!(imager.estimate_memory().is_err());
    assert!(imager.tune_select_data().is_err());
    assert!(imager.set_image(default_set_image("x")).is_err());
    assert_eq!(imager.channels().unwrap(), -1);
}
