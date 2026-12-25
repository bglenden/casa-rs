// SPDX-License-Identifier: LGPL-3.0-or-later

use serde_json::{Map, Value, json};

use crate::counting_heap::{SINGLE_WORKER, context};
use crate::{
    ApparentSensError, ApparentSensRequest, TcleanRefusal, apparent_sensitivity,
    default_apparentsens_parameters,
};

fn params_with(overrides: Value) -> Map<String, Value> {
    let mut map = default_apparentsens_parameters();
    if let Some(obj) = overrides.as_object() {
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    map
}

#[test]
fn request_validation_checks_required_fields_and_bounds() {
    let missing_vis =
        ApparentSensRequest::from_parameters(&params_with(json!({ "cell": "2arcsec" })))
            .unwrap_err();
    assert_eq!(missing_vis.parameter, "vis");

    let missing_cell =
        ApparentSensRequest::from_parameters(&params_with(json!({ "vis": "in.ms" }))).unwrap_err();
    assert_eq!(missing_cell.parameter, "cell");

    let bad_robust = ApparentSensRequest::from_parameters(&params_with(json!({
        "vis": "in.ms",
        "cell": "2arcsec",
        "robust": 2.5
    })))
    .unwrap_err();
    assert_eq!(bad_robust.parameter, "robust");

    let bad_weighting = ApparentSensRequest::from_parameters(&params_with(json!({
        "vis": "in.ms",
        "cell": "2arcsec",
        "weighting": "briggsbwtaper"
    })))
    .unwrap_err();
    assert_eq!(bad_weighting.parameter, "weighting");

    let pseudo_i = ApparentSensRequest::from_parameters(&params_with(json!({
        "vis": "in.ms",
        "cell": 2.0,
        "imsize": 128,
        "observation": 0,
        "stokes": "pseudoI",
        "specmode": "cube",
        "weighting": "briggs",
        "robust": 0.5
    })))
    .expect("valid apparentsens parameters");
    assert_eq!(pseudo_i.imsize, [128, 128]);
    assert_eq!(pseudo_i.cell, [2.0, 2.0]);
    assert_eq!(pseudo_i.vis[0].observation.as_deref(), Some("0"));
}

#[test]
fn cancelled_sensitivity_does_not_open_the_measurement_set() {
    let dir = tempfile::tempdir().unwrap();
    let req = ApparentSensRequest::from_parameters(&params_with(json!({
        "vis": dir.path().join("missing.ms"),
        "cell": "2arcsec",
    })))
    .unwrap();
    let ctx = context(SINGLE_WORKER);
    ctx.cancel.cancel();
    assert!(matches!(
        apparent_sensitivity(&req, &ctx),
        Err(ApparentSensError::Cancelled)
    ));
}

#[test]
fn synthetic_ms_matches_analytical_sensitivity_across_weights_and_flags() {
    use casa_core::{ArrayValue, ScalarValue, Value as CoreValue};
    use casa_tables::{Table, TableOptions};

    let dir = tempfile::tempdir().unwrap();
    let ms_path = crate::counting_heap::synthetic_observation::observation(dir.path(), 2);

    let (expected_unflagged, expected_sum_2w) = {
        let mut table = Table::open(TableOptions::new(&ms_path)).unwrap();
        let nrows = table.row_count();
        assert!(nrows > 4);
        for r in 0..nrows {
            let weights =
                ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[2]), vec![2.0_f32, 6.0_f32])
                    .unwrap();
            table
                .row_accessor_mut()
                .set_cell(r, "WEIGHT", CoreValue::Array(ArrayValue::Float32(weights)))
                .unwrap();
        }
        let mut flags = match table.row_accessor().array_cell(0, "FLAG").unwrap().clone() {
            ArrayValue::Bool(arr) => arr,
            _ => panic!("expected bool FLAG"),
        };
        flags[[0, 0]] = true;
        table
            .row_accessor_mut()
            .set_cell(0, "FLAG", CoreValue::Array(ArrayValue::Bool(flags)))
            .unwrap();
        let a1 = match table.row_accessor().scalar_cell(1, "ANTENNA1").unwrap() {
            ScalarValue::Int32(id) => *id,
            _ => panic!("expected Int32 ANTENNA1"),
        };
        table
            .row_accessor_mut()
            .set_cell(1, "ANTENNA2", CoreValue::Scalar(ScalarValue::Int32(a1)))
            .unwrap();
        table.save(TableOptions::new(&ms_path)).unwrap();

        let cross_rows = nrows - 1;
        let unflagged = (cross_rows * 2 - 1) as u64;
        (unflagged, unflagged as f64 * 8.0)
    };

    let req = ApparentSensRequest::from_parameters(&params_with(json!({
        "vis": ms_path.display().to_string(),
        "imsize": 65,
        "cell": "0.012arcsec",
        "weighting": "natural",
    })))
    .unwrap();
    let ctx = context(SINGLE_WORKER);
    let out = apparent_sensitivity(&req, &ctx).unwrap();
    let expected = 1.0_f64 / expected_sum_2w.sqrt();
    assert!(
        (out.eff_sens - expected).abs() < 1e-12,
        "{} != {expected}",
        out.eff_sens
    );
    assert!((out.rel_to_nat - 1.0).abs() < 1e-12);
    assert_eq!(out.accepted_samples, expected_unflagged);
}

#[test]
fn parity_against_casa_6_7_6_14_on_refim_point_ms() {
    let Some(ms_path) = casa_test_support::refim_point_ms() else {
        return;
    };
    let ctx = context(SINGLE_WORKER);
    type ParityCase<'a> = (
        &'a str,
        f64,
        usize,
        &'a [&'a str],
        &'a str,
        &'a str,
        f64,
        f64,
    );
    let cases: [ParityCase<'_>; 10] = [
        ("natural", 0.5, 0, &[""], "", "", 0.0003941862122340273, 1.0),
        (
            "uniform",
            0.5,
            0,
            &[""],
            "",
            "",
            0.005344925912090361,
            13.559393368424294,
        ),
        (
            "superuniform",
            0.5,
            0,
            &[""],
            "",
            "",
            0.0009051916581763047,
            2.2963554535461395,
        ),
        (
            "superuniform",
            0.5,
            2,
            &[""],
            "",
            "",
            0.0013653124474262187,
            3.4636230417304303,
        ),
        (
            "briggs",
            0.5,
            0,
            &[""],
            "",
            "",
            0.0004524403585824094,
            1.1477833179862638,
        ),
        (
            "briggs",
            -2.0,
            0,
            &[""],
            "",
            "",
            0.005059963658036372,
            12.83648057946858,
        ),
        (
            "briggs",
            2.0,
            0,
            &[""],
            "",
            "",
            0.00039418712374133586,
            1.0000023123774506,
        ),
        (
            "briggs",
            0.5,
            64,
            &[""],
            "",
            "",
            0.00045540917431648544,
            1.1553148237617967,
        ),
        (
            "radial",
            0.5,
            0,
            &[""],
            "",
            "",
            0.00046832388481145884,
            1.188077792364326,
        ),
        (
            "natural",
            0.5,
            0,
            &["10arcsec"],
            "",
            "",
            0.0003946810647568774,
            1.001255377553785,
        ),
    ];

    for (weighting, robust, npixels, uvtaper, spw, field, exp_eff, exp_rel) in cases {
        let req = ApparentSensRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imsize": 128,
            "cell": "2arcsec",
            "stokes": "I",
            "specmode": "mfs",
            "weighting": weighting,
            "robust": robust,
            "npixels": npixels,
            "uvtaper": uvtaper,
            "spw": spw,
            "field": field,
        })))
        .unwrap();
        let out = apparent_sensitivity(&req, &ctx).unwrap();
        let rel_err_eff = (out.eff_sens - exp_eff).abs() / exp_eff;
        let rel_err_ratio = (out.rel_to_nat - exp_rel).abs() / exp_rel;
        assert!(
            rel_err_eff < 1e-5,
            "weighting={weighting} rob={robust} npix={npixels} taper={uvtaper:?}: got eff={}, expected {exp_eff}",
            out.eff_sens
        );
        assert!(
            rel_err_ratio < 1e-5,
            "weighting={weighting} rob={robust} npix={npixels} taper={uvtaper:?}: got rel={}, expected {exp_rel}",
            out.rel_to_nat
        );
    }

    // Tapered Briggs + SPW selection checks.
    for (weighting, robust, uvtaper, spw, field, exp_eff, exp_rel) in [
        (
            "briggs",
            0.0,
            vec!["20arcsec", "10arcsec", "30deg"],
            "",
            "",
            0.0005836574469901023,
            1.480664287272398,
        ),
        (
            "natural",
            0.5,
            vec![""],
            "0:0~9",
            "0",
            0.0005574634874418406,
            1.0,
        ),
    ] {
        let req = ApparentSensRequest::from_parameters(&params_with(json!({
            "vis": ms_path.display().to_string(),
            "imsize": 128,
            "cell": "2arcsec",
            "weighting": weighting,
            "robust": robust,
            "uvtaper": uvtaper,
            "spw": spw,
            "field": field,
        })))
        .unwrap();
        let out = apparent_sensitivity(&req, &ctx).unwrap();
        assert!((out.eff_sens - exp_eff).abs() / exp_eff < 1e-5);
        assert!((out.rel_to_nat - exp_rel).abs() / exp_rel < 1e-5);
    }
}

#[test]
fn refusal_preserves_tclean_refusal_type() {
    let err: TcleanRefusal =
        ApparentSensRequest::from_parameters(&params_with(json!({ "vis": "a.ms", "cell": [] })))
            .unwrap_err();
    assert_eq!(err.parameter, "cell");
}
