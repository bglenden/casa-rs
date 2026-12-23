// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed-strip execution path for [`SpectrumBaseline`] operations.

use std::path::Path;

use num_complex::Complex32;

use super::baseline::{PackedBaselineData, PackedBaselineStrip, SpectrumRow};
use super::channel_average::sigma_from_weight;
use super::fast_arrays::{FastArrayPath, FastWriteColumns, ScalarNoiseAlign, VisOutput};
use super::fast_hanning;
use super::strip_reader::{StripShape, VisInput};
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn stage_baseline(
    fast: &mut FastArrayPath,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    shape: &StripShape,
    strip_rows: &[SpectrumRow],
    visibility: &VisibilityColumns,
    handler: &mut dyn SpectrumBaseline,
    write_session: &mut MeasurementSetWriteSession,
    output_path: &Path,
) -> Result<bool, MsTransformError> {
    let dims = shape.dims;
    let (n, in_corr, out_corr) = (dims.n, dims.in_corr, dims.out_corr);
    let out_chans = bins.len();
    let zero_copy = shape.contiguous_unit && corr_axes.is_none();
    let updates_weight = handler.updates_weight();

    if let Some(axes) = corr_axes {
        fast_hanning::gather_1d_strip(
            &fast.front.weight_in,
            &mut fast.weight_out,
            axes,
            n,
            in_corr,
            0.0,
        );
        fast_hanning::gather_1d_strip(
            &fast.front.sigma_in,
            &mut fast.sigma_out,
            axes,
            n,
            in_corr,
            0.0,
        );
    }

    if updates_weight {
        let (src_weight, src_sigma) = if corr_axes.is_some() {
            (&fast.weight_out[..], &fast.sigma_out[..])
        } else {
            (&fast.front.weight_in[..], &fast.front.sigma_in[..])
        };
        fast.w_scalar_out.clear();
        fast.w_scalar_out.extend_from_slice(src_weight);
        fast.s_scalar_out.clear();
        fast.s_scalar_out.extend_from_slice(src_sigma);
        if visibility.corrected_becomes_data() {
            for (dst_sigma, &src_weight) in
                fast.s_scalar_out.iter_mut().zip(fast.w_scalar_out.iter())
            {
                *dst_sigma = sigma_from_weight(src_weight);
            }
        }
    }

    let handled = if zero_copy {
        let data = match &mut fast.front.vis_in[0] {
            VisInput::Complex(input) => PackedBaselineData::Complex32(input),
            VisInput::Float(input) => PackedBaselineData::Float32(input),
        };
        handler
            .process_packed_strip(PackedBaselineStrip {
                rows: strip_rows,
                correlations: out_corr,
                channels: out_chans,
                data,
                flags: &mut fast.front.flag_in,
                scalar_weights: updates_weight.then_some(&mut fast.w_scalar_out[..]),
            })
            .map_err(MsTransformError::Spectrum)?
    } else {
        match (&mut fast.vis_cols[0].output, &fast.front.vis_in[0]) {
            (VisOutput::Complex(output), VisInput::Complex(input)) => {
                fast_hanning::gather_2d_strip(
                    input,
                    output,
                    bins,
                    corr_axes,
                    dims,
                    Complex32::default(),
                );
            }
            (VisOutput::Float(output), VisInput::Float(input)) => {
                fast_hanning::gather_2d_strip(input, output, bins, corr_axes, dims, 0.0_f32);
            }
            _ => unreachable!("vis input/output types match"),
        }
        fast_hanning::gather_2d_strip(
            &fast.front.flag_in,
            &mut fast.flag_out,
            bins,
            corr_axes,
            dims,
            false,
        );
        let data = match &mut fast.vis_cols[0].output {
            VisOutput::Complex(output) => PackedBaselineData::Complex32(output),
            VisOutput::Float(output) => PackedBaselineData::Float32(output),
        };
        handler
            .process_packed_strip(PackedBaselineStrip {
                rows: strip_rows,
                correlations: out_corr,
                channels: out_chans,
                data,
                flags: &mut fast.flag_out,
                scalar_weights: updates_weight.then_some(&mut fast.w_scalar_out[..]),
            })
            .map_err(MsTransformError::Spectrum)?
    };
    if !handled {
        return Ok(false);
    }

    let Some(write_cols) = fast.write_cols else {
        return Ok(true);
    };

    write_baseline_strip(
        fast,
        write_cols,
        bins,
        corr_axes,
        shape,
        zero_copy,
        updates_weight,
        visibility,
        write_session,
        output_path,
    )?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn write_baseline_strip(
    fast: &mut FastArrayPath,
    write_cols: FastWriteColumns,
    bins: &[Vec<usize>],
    corr_axes: Option<&[usize]>,
    shape: &StripShape,
    zero_copy: bool,
    updates_weight: bool,
    visibility: &VisibilityColumns,
    write_session: &mut MeasurementSetWriteSession,
    output_path: &Path,
) -> Result<(), MsTransformError> {
    let dims = shape.dims;
    let (n, out_corr) = (dims.n, dims.out_corr);
    let out_chans = bins.len();
    let write_err =
        |error: casa_ms::MeasurementSetWriteError| MsTransformError::WriteMeasurementSet {
            path: output_path.display().to_string(),
            reason: error.to_string(),
        };

    let vis_output_id = fast.vis_cols[0]
        .output_id
        .expect("writing baseline strip requires visibility output column");
    if zero_copy {
        match &fast.front.vis_in[0] {
            VisInput::Complex(values) => {
                write_session
                    .push_complex32_rows(vis_output_id, &[out_corr, out_chans], n, values)
                    .map_err(write_err)?;
            }
            VisInput::Float(values) => {
                write_session
                    .push_f32_rows(vis_output_id, &[out_corr, out_chans], n, values)
                    .map_err(write_err)?;
            }
        }
    } else {
        match &fast.vis_cols[0].output {
            VisOutput::Complex(values) => {
                write_session
                    .push_complex32_rows(vis_output_id, &[out_corr, out_chans], n, values)
                    .map_err(write_err)?;
            }
            VisOutput::Float(values) => {
                write_session
                    .push_f32_rows(vis_output_id, &[out_corr, out_chans], n, values)
                    .map_err(write_err)?;
            }
        }
    }

    let flags: &[bool] = if zero_copy {
        &fast.front.flag_in
    } else {
        &fast.flag_out
    };
    write_session
        .push_bool_rows(write_cols.flag_id, &[out_corr, out_chans], n, flags)
        .map_err(write_err)?;
    write_session
        .push_undefined_rows(write_cols.flag_category_id, n)
        .map_err(write_err)?;
    write_session
        .push_f64_rows(write_cols.uvw_id, &[3], n, &fast.front.uvw_in)
        .map_err(write_err)?;

    if updates_weight {
        write_session
            .push_f32_rows(write_cols.weight_id, &[out_corr], n, &fast.w_scalar_out)
            .map_err(write_err)?;
        write_session
            .push_f32_rows(write_cols.sigma_id, &[out_corr], n, &fast.s_scalar_out)
            .map_err(write_err)?;
        for id in [write_cols.write_weight_spec, write_cols.write_sigma_spec]
            .into_iter()
            .flatten()
        {
            write_session
                .push_undefined_rows(id, n)
                .map_err(write_err)?;
        }
        return Ok(());
    }

    let align_mode = fast.align_mode;
    let (weights, sigmas) = if corr_axes.is_some() {
        (&mut fast.weight_out[..], &mut fast.sigma_out[..])
    } else {
        (&mut fast.front.weight_in[..], &mut fast.front.sigma_in[..])
    };
    match align_mode {
        ScalarNoiseAlign::None => {}
        ScalarNoiseAlign::Transform => {
            visibility.align_scalar_weights_slices(weights, sigmas);
        }
        ScalarNoiseAlign::Split => {
            legacy_split::align_row_noise_slices(visibility, weights, sigmas);
        }
    }
    let (w_slice, s_slice) = if corr_axes.is_some() {
        (&fast.weight_out[..], &fast.sigma_out[..])
    } else {
        (&fast.front.weight_in[..], &fast.front.sigma_in[..])
    };
    write_session
        .push_f32_rows(write_cols.weight_id, &[out_corr], n, w_slice)
        .map_err(write_err)?;
    write_session
        .push_f32_rows(write_cols.sigma_id, &[out_corr], n, s_slice)
        .map_err(write_err)?;

    fast.write_direct_spectra(
        bins,
        corr_axes,
        dims,
        zero_copy,
        visibility.corrected_becomes_data(),
        write_session,
        output_path,
    )
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::schema::main_table::OptionalMainColumn;
    use casa_ms::{MeasurementSet, MeasurementSetBuilder, MsSelection, SubtableId};
    use ndarray::{Array1, ArrayD, Axis, IxDyn, ShapeBuilder};
    use num_complex::Complex32;

    use crate::{
        MsTransformRequest, MsTransformTaskOptions, PackedBaselineData, PackedBaselineStrip,
        SpectrumBaseline, SpectrumRow, SpectrumWeights, TransformDataColumn,
        transform_baseline_spectra,
    };

    struct TestBaseline {
        packed: bool,
        decline_packed: bool,
        writes_rows: bool,
        updates_weight: bool,
        visited_rows: Vec<usize>,
        packed_calls: usize,
    }

    impl SpectrumBaseline for TestBaseline {
        fn writes_rows(&self) -> bool {
            self.writes_rows
        }

        fn updates_weight(&self) -> bool {
            self.updates_weight
        }

        fn omit_spectral_weights(&self) -> bool {
            self.updates_weight
        }

        fn supports_packed_strip(&self) -> bool {
            self.packed
        }

        fn process_packed_strip(
            &mut self,
            mut strip: PackedBaselineStrip<'_>,
        ) -> Result<bool, String> {
            self.packed_calls += 1;
            if self.decline_packed {
                return Ok(false);
            }
            let corr = strip.correlations;
            let chans = strip.channels;
            let row_elems = corr * chans;
            for (r, row) in strip.rows.iter().enumerate() {
                self.visited_rows.push(row.row);
                let base = r * row_elems;
                let f_row = &mut strip.flags[base..base + row_elems];
                let mut w_row = strip
                    .scalar_weights
                    .as_deref_mut()
                    .map(|w| &mut w[r * corr..(r + 1) * corr]);
                match &mut strip.data {
                    PackedBaselineData::Float32(buf) => {
                        let d_row = &mut buf[base..base + row_elems];
                        for pol in 0..corr {
                            let mut sum = 0.0_f64;
                            let mut count = 0usize;
                            for ch in 0..chans {
                                if !f_row[ch * corr + pol] {
                                    sum += f64::from(d_row[ch * corr + pol]);
                                    count += 1;
                                }
                            }
                            if count == 0 {
                                for ch in 0..chans {
                                    f_row[ch * corr + pol] = true;
                                }
                            } else {
                                let mean = (sum / count as f64) as f32;
                                for ch in 0..chans {
                                    d_row[ch * corr + pol] -= mean;
                                }
                                if let Some(w) = w_row.as_deref_mut() {
                                    w[pol] = (count as f32) * 0.25 + pol as f32;
                                }
                            }
                        }
                    }
                    PackedBaselineData::Complex32(buf) => {
                        let d_row = &mut buf[base..base + row_elems];
                        for pol in 0..corr {
                            let mut sum = 0.0_f64;
                            let mut count = 0usize;
                            for ch in 0..chans {
                                if !f_row[ch * corr + pol] {
                                    sum += f64::from(d_row[ch * corr + pol].re);
                                    count += 1;
                                }
                            }
                            if count == 0 {
                                for ch in 0..chans {
                                    f_row[ch * corr + pol] = true;
                                    d_row[ch * corr + pol].im = 0.0;
                                }
                            } else {
                                let mean = (sum / count as f64) as f32;
                                for ch in 0..chans {
                                    let re = d_row[ch * corr + pol].re - mean;
                                    d_row[ch * corr + pol] = Complex32::new(re, 0.0);
                                }
                                if let Some(w) = w_row.as_deref_mut() {
                                    w[pol] = (count as f32) * 0.25 + pol as f32;
                                }
                            }
                        }
                    }
                }
            }
            Ok(true)
        }

        fn process(
            &mut self,
            row: &SpectrumRow,
            data: &mut ArrayValue,
            flags: &mut ArrayD<bool>,
            weights: SpectrumWeights<'_>,
        ) -> Result<Option<ArrayValue>, String> {
            self.visited_rows.push(row.row);
            let &[corr, chans] = flags.shape() else {
                return Err("expected 2D flags".into());
            };
            let mut out_w = self.updates_weight.then(|| {
                if let Some(ArrayValue::Float32(w)) = weights.scalar {
                    w.iter().copied().collect::<Vec<_>>()
                } else {
                    vec![1.0; corr]
                }
            });
            for pol in 0..corr {
                let mut f_pol = flags.index_axis_mut(Axis(0), pol);
                let mut sum = 0.0_f64;
                let mut count = 0usize;
                match data {
                    ArrayValue::Float32(arr) => {
                        let mut d_pol = arr.index_axis_mut(Axis(0), pol);
                        for ch in 0..chans {
                            if !f_pol[ch] {
                                sum += f64::from(d_pol[ch]);
                                count += 1;
                            }
                        }
                        if count == 0 {
                            f_pol.fill(true);
                        } else {
                            let mean = (sum / count as f64) as f32;
                            for ch in 0..chans {
                                d_pol[ch] -= mean;
                            }
                            if let Some(w) = out_w.as_mut() {
                                w[pol] = (count as f32) * 0.25 + pol as f32;
                            }
                        }
                    }
                    ArrayValue::Complex32(arr) => {
                        let mut d_pol = arr.index_axis_mut(Axis(0), pol);
                        for ch in 0..chans {
                            if !f_pol[ch] {
                                sum += f64::from(d_pol[ch].re);
                                count += 1;
                            }
                        }
                        if count == 0 {
                            f_pol.fill(true);
                            for ch in 0..chans {
                                d_pol[ch].im = 0.0;
                            }
                        } else {
                            let mean = (sum / count as f64) as f32;
                            for ch in 0..chans {
                                d_pol[ch] = Complex32::new(d_pol[ch].re - mean, 0.0);
                            }
                            if let Some(w) = out_w.as_mut() {
                                w[pol] = (count as f32) * 0.25 + pol as f32;
                            }
                        }
                    }
                    _ => return Err("unexpected type".into()),
                }
            }
            Ok(out_w.map(|w| ArrayValue::Float32(Array1::from_vec(w).into_dyn())))
        }
    }

    fn populate_sd_subtables(ms: &mut MeasurementSet, chans: usize) {
        let freqs: Vec<f64> = (0..chans).map(|c| 1.15e11 + c as f64 * 1e5).collect();
        let widths = vec![1e5_f64; chans];
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(chans as i32))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                RecordField::new(
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[chans]), freqs).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[chans]), widths.clone()).unwrap(),
                    )),
                ),
                RecordField::new(
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[chans]), widths.clone()).unwrap(),
                    )),
                ),
                RecordField::new(
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[chans]), widths).unwrap(),
                    )),
                ),
                RecordField::new(
                    "REF_FREQUENCY",
                    Value::Scalar(ScalarValue::Float64(1.15e11)),
                ),
                RecordField::new(
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(chans as f64 * 1e5)),
                ),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new(
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![9, 12]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![0, 0, 1, 1]).unwrap(),
                    )),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::Antenna)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("PM01".into()))),
                RecordField::new("STATION", Value::Scalar(ScalarValue::String("A1".into()))),
                RecordField::new(
                    "TYPE",
                    Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
                ),
                RecordField::new("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
                RecordField::new(
                    "POSITION",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "OFFSET",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![0.0, 0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(12.0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::Field)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("M100".into()))),
                RecordField::new("CODE", Value::Scalar(ScalarValue::String(String::new()))),
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(5e9))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "DELAY_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "PHASE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "REFERENCE_DIR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap(),
                    )),
                ),
                RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
    }

    fn create_sd_ms(path: &std::path::Path, rows: usize, chans: usize) {
        let builder = MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::FloatData)
            .with_main_column(OptionalMainColumn::CorrectedData);
        let mut ms = MeasurementSet::create(path, builder).unwrap();
        populate_sd_subtables(&mut ms, chans);
        for r in 0..rows {
            let mut float_data = ArrayD::from_elem(IxDyn(&[2, chans]).f(), 0.0_f32);
            let mut corr_data = ArrayD::from_elem(IxDyn(&[2, chans]).f(), Complex32::new(0.0, 0.0));
            let mut flags = ArrayD::from_elem(IxDyn(&[2, chans]).f(), false);
            for pol in 0..2 {
                let all_flagged = r == 11 && pol == 1;
                for ch in 0..chans {
                    let val = 3.0 + r as f32 * 0.1 + pol as f32 * 0.5 + (ch as f32) * 0.02;
                    float_data[[pol, ch]] = val;
                    corr_data[[pol, ch]] = Complex32::new(val, 0.75 + pol as f32);
                    flags[[pol, ch]] = all_flagged || (r % 7 == 0 && ch < 3);
                }
            }
            let row_rec = RecordValue::new(vec![
                RecordField::new(
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[3]), vec![r as f64, 1.0, 2.0]).unwrap(),
                    )),
                ),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flags))),
                RecordField::new("FLOAT_DATA", Value::Array(ArrayValue::Float32(float_data))),
                RecordField::new(
                    "CORRECTED_DATA",
                    Value::Array(ArrayValue::Complex32(corr_data)),
                ),
                RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![4.0 + r as f32 * 0.25, 9.0])
                            .unwrap(),
                    )),
                ),
                RecordField::new(
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![0.5, 0.25]).unwrap(),
                    )),
                ),
                RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("EXPOSURE", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(1.0))),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(5.0e9 + r as f64)),
                ),
                RecordField::new(
                    "TIME_CENTROID",
                    Value::Scalar(ScalarValue::Float64(5.0e9 + r as f64)),
                ),
            ]);
            ms.main_table_mut().add_row(row_rec).unwrap();
        }
        ms.save().unwrap();
    }

    fn compare_ms_columns(left: &std::path::Path, right: &std::path::Path, columns: &[&str]) {
        let l_ms = MeasurementSet::open(left).unwrap();
        let r_ms = MeasurementSet::open(right).unwrap();
        let rows = l_ms.main_table().row_count();
        assert_eq!(rows, r_ms.main_table().row_count());
        let indices: Vec<usize> = (0..rows).collect();
        for &col in columns {
            let l_vals = l_ms
                .main_table()
                .column_accessor(col)
                .unwrap()
                .array_cells_owned_uncached(&indices)
                .unwrap();
            let r_vals = r_ms
                .main_table()
                .column_accessor(col)
                .unwrap()
                .array_cells_owned_uncached(&indices)
                .unwrap();
            assert_eq!(
                l_vals, r_vals,
                "column {col} differs between packed and fallback"
            );
        }
    }

    #[test]
    fn fast_baseline_strip_matches_fallback_bit_for_bit() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.ms");
        create_sd_ms(&input, 96, 32);

        for (tag, data_column, out_col, updates_weight, correlation, writes_rows, decline) in [
            (
                "float_nowt",
                TransformDataColumn::FloatData,
                "FLOAT_DATA",
                false,
                None,
                true,
                false,
            ),
            (
                "float_wt",
                TransformDataColumn::FloatData,
                "FLOAT_DATA",
                true,
                None,
                true,
                false,
            ),
            (
                "corr_nowt",
                TransformDataColumn::CorrectedData,
                "DATA",
                false,
                None,
                true,
                false,
            ),
            (
                "corr_wt",
                TransformDataColumn::CorrectedData,
                "DATA",
                true,
                None,
                true,
                false,
            ),
            (
                "corr_subpol",
                TransformDataColumn::CorrectedData,
                "DATA",
                true,
                Some("YY"),
                true,
                false,
            ),
            (
                "nowrite",
                TransformDataColumn::FloatData,
                "FLOAT_DATA",
                false,
                None,
                false,
                false,
            ),
            (
                "declined",
                TransformDataColumn::FloatData,
                "FLOAT_DATA",
                true,
                None,
                true,
                true,
            ),
        ] {
            let fast_out = dir.path().join(format!("fast_{tag}.ms"));
            let slow_out = dir.path().join(format!("slow_{tag}.ms"));
            let selection = MsSelection {
                correlation: correlation.map(str::to_owned),
                ..MsSelection::default()
            };
            let mut fast_worker = TestBaseline {
                packed: true,
                decline_packed: decline,
                writes_rows,
                updates_weight,
                visited_rows: Vec::new(),
                packed_calls: 0,
            };
            let mut slow_worker = TestBaseline {
                packed: false,
                decline_packed: false,
                writes_rows,
                updates_weight,
                visited_rows: Vec::new(),
                packed_calls: 0,
            };
            let options = MsTransformTaskOptions::default();
            let fast_report = transform_baseline_spectra(
                &MsTransformRequest {
                    input_ms: input.clone(),
                    output_ms: fast_out.clone(),
                    spw: "*".into(),
                    width: 1,
                    data_column,
                    selection: selection.clone(),
                    keep_flags: true,
                },
                &options,
                true,
                &mut fast_worker,
            )
            .unwrap_or_else(|e| panic!("{tag}: fast failed: {e}"));
            let slow_report = transform_baseline_spectra(
                &MsTransformRequest {
                    input_ms: input.clone(),
                    output_ms: slow_out.clone(),
                    spw: "*".into(),
                    width: 1,
                    data_column,
                    selection,
                    keep_flags: true,
                },
                &options,
                true,
                &mut slow_worker,
            )
            .unwrap_or_else(|e| panic!("{tag}: slow failed: {e}"));

            assert!(
                fast_worker.packed_calls > 0,
                "{tag}: FastArrayPath was not entered"
            );
            assert_eq!(
                fast_worker.visited_rows, slow_worker.visited_rows,
                "{tag}: visited row order differs"
            );
            assert_eq!(fast_report.row_count, slow_report.row_count);
            if writes_rows {
                compare_ms_columns(
                    &fast_out,
                    &slow_out,
                    &[out_col, "FLAG", "WEIGHT", "SIGMA", "UVW"],
                );
            }
        }
    }
}
