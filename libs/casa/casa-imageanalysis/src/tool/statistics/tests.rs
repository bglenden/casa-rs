// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_lattices::StatisticsAlgorithm;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::{StatisticsRequest, image_statistics, parse_statistics_algorithm};
use crate::tool::attachment::no_external_open;
use crate::tool::create::{PixelArrayInput, create_from_array};

fn request(algorithm: &str, fence: f64) -> StatisticsRequest<'_> {
    StatisticsRequest {
        axes: None,
        region: None,
        mask: None,
        stretch: false,
        includepix: None,
        excludepix: None,
        list: false,
        robust: true,
        logfile: None,
        append: false,
        algorithm,
        fence,
        center: "mean",
        lside: true,
        zscore: -1.0,
        maxiter: -1,
        clmethod: "auto",
        niter: 3,
        disk: false,
        verbose: false,
    }
}

#[test]
fn parse_statistics_algorithm_rejects_nan_hinges_fence_only() {
    for (alg, fence) in [
        ("hinges-fences", f64::NAN),
        ("H", -f64::NAN),
        ("hinges", f64::from_bits(0x7ff8_0000_0000_0001)),
    ] {
        assert_eq!(
            parse_statistics_algorithm(&request(alg, fence))
                .unwrap_err()
                .message(),
            "hinges-fences fence must not be NaN"
        );
    }
    assert_eq!(
        parse_statistics_algorithm(&request("classic", f64::NAN)).unwrap(),
        StatisticsAlgorithm::Classic
    );
    for fence in [-1.0, 0.0, 1.0, f64::NEG_INFINITY, f64::INFINITY] {
        assert_eq!(
            parse_statistics_algorithm(&request("hinges-fences", fence)).unwrap(),
            StatisticsAlgorithm::HingesFences { fence }
        );
    }
}

#[test]
fn image_statistics_rejects_nan_fence_and_returns_int64_positions() {
    let values = [
        10.0_f32, 31.0, 0.0, 20.0, -11.0, -10.0, 3.0, 30.0, 1.0, 7.0, 8.0, 9.0,
    ];
    let array = ArrayD::from_shape_vec(IxDyn(&[values.len(), 1]).f(), values.to_vec()).unwrap();
    let (attached, _) = create_from_array(
        "",
        PixelArrayInput::Float(array),
        None,
        true,
        true,
        false,
        false,
        &no_external_open,
    )
    .unwrap();

    for empty_mask in [None, Some("F")] {
        let mut nan_req = request("hinges-fences", f64::NAN);
        nan_req.mask = empty_mask;
        assert_eq!(
            image_statistics(&attached, &nan_req).unwrap_err().message(),
            "hinges-fences fence must not be NaN"
        );
    }

    let mut unit_req = request("hinges-fences", 1.0);
    unit_req.list = true;
    let stats = image_statistics(&attached, &unit_req).unwrap();
    assert_eq!(stats.npts[[0]], 9.0);
    assert_eq!(stats.sum[[0]], 48.0);
    for (key, expected) in [
        ("blc", vec![0_i64, 0]),
        ("trc", vec![11_i64, 0]),
        ("minpos", vec![5_i64, 0]),
        ("maxpos", vec![3_i64, 0]),
    ] {
        match stats.record.get(key) {
            Some(Value::Array(ArrayValue::Int64(arr))) => {
                assert_eq!(arr.iter().copied().collect::<Vec<_>>(), expected, "{key}");
            }
            other => panic!("expected Int64 array for {key}, got {other:?}"),
        }
    }
    for (key, field) in [
        ("blcf", &stats.blcf),
        ("trcf", &stats.trcf),
        ("minposf", &stats.minposf),
        ("maxposf", &stats.maxposf),
    ] {
        assert!(
            matches!(stats.record.get(key), Some(Value::Scalar(ScalarValue::String(text))) if !text.is_empty()),
            "expected non-empty string for {key}"
        );
        assert!(!field.is_empty(), "expected typed {key} field");
        assert!(
            stats
                .logs
                .iter()
                .any(|line| line.message.contains(&format!("[{key}]:"))
                    && line.message.ends_with(field.as_str())),
            "expected report line for {key}"
        );
    }

    let mut empty_req = request("classic", -1.0);
    empty_req.mask = Some("F");
    let empty = image_statistics(&attached, &empty_req).unwrap();
    assert_eq!(empty.npts.len(), 0);
    for (key, expected) in [("blc", vec![0_i64, 0]), ("trc", vec![11_i64, 0])] {
        match empty.record.get(key) {
            Some(Value::Array(ArrayValue::Int64(arr))) => {
                assert_eq!(arr.iter().copied().collect::<Vec<_>>(), expected, "{key}");
            }
            other => panic!("expected Int64 array for {key}, got {other:?}"),
        }
    }
}
