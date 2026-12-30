// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn add_processor(ms: &mut MeasurementSet, mode: i32) {
    ms.subtable_mut(SubtableId::Processor)
        .expect("PROCESSOR")
        .add_row(required_row(
            schema::processor::REQUIRED_COLUMNS,
            &[
                (
                    "TYPE",
                    Value::Scalar(ScalarValue::String("CORRELATOR".into())),
                ),
                ("MODE_ID", int(mode)),
            ],
        ))
        .expect("processor");
}

/// Two acquisitions of the same baseline at the same time, with a
/// different field, scan, or processor. Both are phase-centred, with
/// per-hand weights 1 and 3 and fluxes 2 and 6 Jy. The dirty image must
/// therefore have 5 Jy at the phase centre and a sum of weights of 8.
/// A regular grid with the same visibilities, UVW and weights at distinct
/// times supplies the full-plane comparison. In the processor case
/// only the second physical row has spectral weights, and its processor
/// sorts first. The original weight extent uses scalar weights for both.
#[test]
fn simultaneous_acquisitions_contribute_their_own_flux_and_weight() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    let root = tempfile::tempdir().expect("root");
    let mut reference: Option<PathBuf> = None;
    for (column, label, moved) in [
        ("TIME", "regular", 0),
        ("FIELD_ID", "field", 1),
        ("SCAN_NUMBER", "scan", 2),
        ("PROCESSOR_ID", "processor", 0),
    ] {
        let path = unequal_linear_parallel_hand_measurement_set(
            root.path(),
            &format!("{label}.ms"),
            [1.0, 1.0],
        );
        let mut ms = MeasurementSet::open(&path).expect("fixture");
        if column == "FIELD_ID" {
            let fields = ms.subtable_mut(SubtableId::Field).expect("FIELD");
            let field = fields.row_accessor().row(0).expect("first field").clone();
            fields.add_row(field).expect("second field");
        }
        let processor_case = column == "PROCESSOR_ID";
        if processor_case {
            add_processor(&mut ms, 0);
            add_processor(&mut ms, 1);
        }
        let main = ms.main_table_mut();
        main.row_accessor_mut()
            .set_cell(0, "PROCESSOR_ID", int(i32::from(processor_case)))
            .expect("first processor");
        main.add_row(main.row_accessor().row(0).expect("first row").clone())
            .expect("second acquisition");
        for (row, flux, weight) in [(0, 2.0, 1.0), (1, 6.0, 3.0)] {
            let data = ArrayD::from_elem(vec![4, 1], Complex32::new(flux, 0.0));
            let weights = ArrayD::from_elem(vec![4], weight);
            main.row_accessor_mut()
                .set_cell(row, "DATA", Value::Array(ArrayValue::Complex32(data)))
                .expect("DATA");
            main.row_accessor_mut()
                .set_cell(row, "WEIGHT", Value::Array(ArrayValue::Float32(weights)))
                .expect("WEIGHT");
        }
        if column == "TIME" {
            for time_column in ["TIME", "TIME_CENTROID"] {
                let ScalarValue::Float64(time) = main
                    .cell_accessor(0, time_column)
                    .and_then(|cell| cell.scalar())
                    .expect(time_column)
                else {
                    panic!("timestamp");
                };
                let next = float(time + 10.0);
                main.row_accessor_mut()
                    .set_cell(1, time_column, next)
                    .expect(time_column);
            }
        } else {
            main.row_accessor_mut()
                .set_cell(1, column, int(moved))
                .expect("second row's key");
        }
        if processor_case {
            let schema =
                casa_ms::build_table_schema(&[*OptionalMainColumn::WeightSpectrum.column_def()])
                    .expect("weight schema");
            main.add_column(
                schema.column("WEIGHT_SPECTRUM").expect("column").clone(),
                None,
            )
            .expect("spectral weight column");
            main.row_accessor_mut()
                .set_cell(
                    1,
                    "WEIGHT_SPECTRUM",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(vec![4, 1], 50.0))),
                )
                .expect("spectral weights for the physically second row");
        }
        ms.save().expect("save");
        drop(ms);

        let image = root.path().join(label);
        let imaging = request(
            &path,
            &image,
            json!({
                "niter": 0, "field": "", "weighting": "natural",
                "backend": "cpu", "gridprecision": "f64",
            }),
        );
        let outcome = casa_imaging::execute(
            &imaging,
            context_with(ResourcePolicy::Explicit {
                workers: 1,
                memory: 512 << 20,
            }),
        )
        .unwrap_or_else(|error| panic!("{label}: {error}"));
        assert_dirty_products(&image, &outcome.product_names());
        let sumwt = product_plane(&image, ".sumwt")[[0, 0, 0, 0]];
        let flux = product_plane(&image, ".residual")[[8, 8, 0, 0]];
        eprintln!(
            "{label}: sumwt {sumwt}, centre flux {flux}; {:?} {:?}, {} worker, {} bytes",
            outcome.summary.backend,
            outcome.summary.precision,
            outcome.summary.workers,
            outcome.summary.capacity_bytes,
        );
        assert!((sumwt - 8.0).abs() <= 8.0 * 5e-5, "{label}: sumwt {sumwt}");
        assert!((flux - 5.0).abs() <= 5.0 * 1e-3, "{label}: flux {flux}");
        if let Some(reference) = &reference {
            for suffix in DIRTY_PRODUCT_SUFFIXES {
                let nrms = casa_test_support::image_nrms(
                    &reference.with_extension(&suffix[1..]),
                    &image.with_extension(&suffix[1..]),
                )
                .expect("comparable products");
                eprintln!("{label} {suffix}: NRMS {nrms:.6e}");
                assert!(nrms <= casa_test_support::IMAGING_NRMS_TOLERANCE);
            }
        } else {
            reference = Some(image);
        }
    }
}

/// #3365. Only scans 2 and 3 contribute. The first physical row of
/// each selected integration decides the source before flag rejection.
/// An undefined interior cell of a spectral integration is a read error.
#[test]
fn selected_integrations_choose_stored_weights_before_gridding() {
    let _execution_guard = EXECUTION_LOCK.lock().expect("execution lock");
    for (case, expected, mean) in [
        ("excluded-hole", 10800.0, 10.777778),
        ("excluded-only", 960.0, 10.0),
        ("first-hole", 9840.0, 11.067073),
        ("interior-hole", 0.0, 0.0),
        ("one-array", 6960.0, 12.413793),
        ("two-arrays", 960.0, 10.0),
        ("simultaneous-arrays", 3256.0, 10.601966),
    ] {
        let root = tempfile::tempdir().expect("root");
        let path = selected_weights_measurement_set(root.path());
        let mut ms = MeasurementSet::open(&path).expect("fixture");
        let main = ms.main_table_mut();
        for row in 0..180 {
            let scan = (row / 60 + 1) as i32;
            let data = ArrayD::from_shape_fn(vec![4, 16], |index| {
                Complex32::new((scan * scan + index[1] as i32) as f32, 0.0)
            });
            let mut cells = main.row_accessor_mut();
            cells.set_cell(row, "SCAN_NUMBER", int(scan)).expect("scan");
            cells
                .set_cell(row, "DATA", Value::Array(ArrayValue::Complex32(data)))
                .expect("data");
            // The same spectral window on another array retains the
            // previous array's last source. In the simultaneous case
            // array 0 alternates, ending on scalar, and array 1 stays scalar.
            let second = match case {
                "two-arrays" => scan == 3,
                "simultaneous-arrays" => row % 15 < 8,
                _ => false,
            };
            cells
                .set_cell(row, "ARRAY_ID", int(i32::from(second)))
                .expect("array");
            if match case {
                "excluded-hole" => row == 0,
                "excluded-only" => scan != 1,
                "first-hole" => row == 60,
                "one-array" | "two-arrays" => scan != 3,
                "simultaneous-arrays" => !second && row / 15 % 2 == 1,
                _ => row == 61,
            } {
                continue;
            }
            let spectrum =
                ArrayD::from_shape_fn(vec![4, 16], |index| (scan * (index[1] as i32 + 1)) as f32);
            cells
                .set_cell(
                    row,
                    "WEIGHT_SPECTRUM",
                    Value::Array(ArrayValue::Float32(spectrum)),
                )
                .expect("spectrum");
        }
        ms.save().expect("save");
        drop(ms);
        for workers in [1, 3] {
            let image = root.path().join(format!("out-{workers}"));
            let imaging = request(
                &path,
                &image,
                json!({
                    "niter": 0, "scan": "2,3", "channel_start": 2, "channel_count": 4,
                    "weighting": "natural", "backend": "cpu", "gridprecision": "f64",
                }),
            );
            let outcome = casa_imaging::execute(
                &imaging,
                context_with(ResourcePolicy::Explicit {
                    workers,
                    memory: 512 << 20,
                }),
            );
            if case == "interior-hole" {
                let error = outcome.err().expect("incomplete spectral integration");
                assert!(error.to_string().contains("WEIGHT_SPECTRUM"), "{error}");
                continue;
            }
            let result = outcome.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                result.problem.observation().sources()[0]
                    .selection()
                    .samples(),
                120
            );
            let sum = product_plane(&image, ".sumwt")[[0, 0, 0, 0]];
            let flux = product_plane(&image, ".residual")[[8, 8, 0, 0]];
            assert_eq!(sum, expected, "{case} on {workers} worker(s)");
            assert!((flux - mean).abs() < 1e-3, "{case}: {flux}");
        }
    }
}
