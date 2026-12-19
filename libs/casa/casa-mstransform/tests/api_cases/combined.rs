// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_mstransform::{MsTransformTaskOptions, mstransform_task};

#[test]
fn combined_spw_retains_unselected_window_on_the_frequency_grid() {
    let dir = tempfile::tempdir().expect("tempdir");
    let input_ms = common::create_msexplore_averaging_fixture_ms(dir.path());
    // Replace the generic 1x1x1 placeholder with categories matching DATA.
    {
        let mut input = MeasurementSet::open(&input_ms).unwrap();
        let rows = input.row_count();
        let mut patch = input.main_table_mut().prepare_patch().unwrap();
        let shape = [common::NUM_CORR, common::NUM_CHAN, 1];
        for row in 0..rows {
            patch
                .set_cell(
                    row,
                    "FLAG_CATEGORY",
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&shape), false))),
                )
                .unwrap();
        }
        patch.save_selected_columns(&["FLAG_CATEGORY"]).unwrap();
    }
    let output_ms = dir.path().join("combined.ms");
    // SPW 0 starts at 1 GHz. Only the first six 1 MHz channels of SPW 1
    // (1.1 GHz) contribute rows, but preserve_ids keeps both on the grid.
    mstransform_task(
        &MsTransformRequest {
            input_ms,
            output_ms: output_ms.clone(),
            spw: "1:0~5".into(),
            width: 1,
            data_column: TransformDataColumn::Data,
            selection: MsSelection::new().field(&[0]),
            keep_flags: true,
        },
        &MsTransformTaskOptions {
            combine_spws: true,
            preserve_ids: true,
            ..Default::default()
        },
    )
    .expect("combine with retained windows");
    let output = MeasurementSet::open(&output_ms).expect("open combined MS");
    let spw = output.spectral_window().unwrap();
    assert_eq!(spw.row_count(), 1);
    let frequencies = spw.chan_freq(0).unwrap();
    assert_eq!(frequencies.len(), 106);
    assert_eq!(frequencies[0], 1.0e9);
    assert_eq!(frequencies[105], 1.105e9);
    assert_eq!(output.row_count(), 3);
    let data = output.data_column(VisibilityDataColumn::Data).unwrap();
    for row in 0..output.row_count() {
        assert_eq!(data.shape(row).unwrap(), vec![4, frequencies.len()]);
    }
}

#[test]
fn hanningsmooth_fast_path_skips_excluded_hanning_windows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let input_ms = common::create_msexplore_spectrum_fixture_ms(dir.path(), true, &[]);
    let output_ms = dir.path().join("hanning_excluded.ms");

    let report = mstransform_task(
        &MsTransformRequest {
            input_ms: input_ms.clone(),
            output_ms: output_ms.clone(),
            spw: "0:1~6".to_string(),
            width: 1,
            data_column: TransformDataColumn::Data,
            selection: MsSelection::new(),
            keep_flags: true,
        },
        &MsTransformTaskOptions {
            hanning: true,
            hanning_windows: vec![std::ops::RangeInclusive::new(7, 9)],
            ..Default::default()
        },
    )
    .expect("hanning with excluded smooth_spw");
    assert_eq!(report.row_count, 4);

    let in_t = Table::open(TableOptions::new(&input_ms)).expect("open input");
    let out_t = Table::open(TableOptions::new(&output_ms)).expect("open output");
    for row in 0..4 {
        let ArrayValue::Complex32(d_in) = in_t.cell_accessor(row, "DATA").unwrap().array().unwrap()
        else {
            panic!("expected Complex32 input DATA");
        };
        let ArrayValue::Complex32(d_out) =
            out_t.cell_accessor(row, "DATA").unwrap().array().unwrap()
        else {
            panic!("expected Complex32 output DATA");
        };
        let ArrayValue::Bool(f_in) = in_t.cell_accessor(row, "FLAG").unwrap().array().unwrap()
        else {
            panic!("expected Bool input FLAG");
        };
        let ArrayValue::Bool(f_out) = out_t.cell_accessor(row, "FLAG").unwrap().array().unwrap()
        else {
            panic!("expected Bool output FLAG");
        };
        assert_eq!(d_out.shape(), &[common::NUM_CORR, 6]);
        assert_eq!(f_out.shape(), &[common::NUM_CORR, 6]);
        for corr in 0..common::NUM_CORR {
            for ch in 0..6 {
                assert_eq!(
                    d_out[[corr, ch]].re.to_bits(),
                    d_in[[corr, ch + 1]].re.to_bits()
                );
                assert_eq!(
                    d_out[[corr, ch]].im.to_bits(),
                    d_in[[corr, ch + 1]].im.to_bits()
                );
                assert_eq!(f_out[[corr, ch]], f_in[[corr, ch + 1]]);
            }
        }
    }
}
