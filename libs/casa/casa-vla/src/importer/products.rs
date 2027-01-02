// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn compute_shadowed_antennas(antenna_uvw: &[[f64; 3]]) -> Vec<bool> {
    let mut shadowed = vec![false; antenna_uvw.len()];
    for ant1 in 0..antenna_uvw.len() {
        let [u1, v1, w1] = antenna_uvw[ant1];
        for (ant2, &[u2, v2, w2]) in antenna_uvw.iter().enumerate().skip(ant1 + 1) {
            let du = u1 - u2;
            let dv = v1 - v2;
            if du * du + dv * dv < 625.0 {
                if w1 - w2 > 0.0 {
                    shadowed[ant2] = true;
                } else {
                    shadowed[ant1] = true;
                }
            }
        }
    }
    shadowed
}

pub(super) fn product_flagging(
    record: &LogicalRecord,
    ant1: usize,
    ant2: usize,
    usage: IfUsage,
    shadowed: &[bool],
) -> Result<(bool, [bool; DEFAULT_FLAG_CATEGORIES]), VlaError> {
    let ada1 = record
        .ada(ant1)
        .map_err(|error| VlaError::import(format!("decode ADA {ant1} for flagging: {error}")))?;
    let ada2 = record
        .ada(ant2)
        .map_err(|error| VlaError::import(format!("decode ADA {ant2} for flagging: {error}")))?;
    let status1 = ada1.if_status(usage.ant1).map_err(|error| {
        VlaError::import(format!("decode IF status for antenna {ant1}: {error}"))
    })?;
    let status2 = ada2.if_status(usage.ant2).map_err(|error| {
        VlaError::import(format!("decode IF status for antenna {ant2}: {error}"))
    })?;
    let shadow = shadowed.get(ant1).copied().unwrap_or(false)
        || shadowed.get(ant2).copied().unwrap_or(false);
    let categories = [
        (status1 & 0x01) != 0 || (status2 & 0x01) != 0,
        (status1 & 0x02) != 0 || (status2 & 0x02) != 0,
        (status1 & 0x04) != 0 || (status2 & 0x04) != 0,
        (status1 & 0x08) != 0 || (status2 & 0x08) != 0,
        shadow,
        false,
    ];
    Ok((categories[2] || categories[3] || shadow, categories))
}

pub(super) fn flag_category_index(
    corr_index: usize,
    chan_index: usize,
    category_index: usize,
    n_corr: usize,
    n_chan: usize,
) -> usize {
    corr_index + chan_index * n_corr + category_index * n_corr * n_chan
}

pub(super) fn stokes_code(stokes: StokesProduct) -> i32 {
    match stokes {
        StokesProduct::Rr => 5,
        StokesProduct::Rl => 6,
        StokesProduct::Lr => 7,
        StokesProduct::Ll => 8,
    }
}

/// The imported rows' `MODEL_DATA`: CASA's initial model
/// ([`casa_ms::initial_model_visibility`]), channel by channel. CASA's
/// `importvla` fills it by position instead (`VLAFiller.cc`: with four
/// products the second and third are 0, otherwise every product is 1).
/// The two agree wherever cross hands come with all four products, which
/// this importer orders `RR RL LR LL`; a cross hand in a list of two would
/// hold 1 there and 0 here.
pub(super) fn build_model_data(corr_types: &[i32], n_chan: usize) -> Vec<Complex32> {
    let mut values = Vec::with_capacity(corr_types.len() * n_chan);
    for _ in 0..n_chan {
        values.extend(
            corr_types
                .iter()
                .map(|code| casa_ms::initial_model_visibility(*code)),
        );
    }
    values
}

pub(super) fn visibility_weight_sigma(
    channel_width_hz: f64,
    integration_seconds: f64,
    baseline_sensitivity: f32,
    apply_tsys: bool,
    _is_scaled_by_nominal_sensitivity: bool,
) -> (f32, f32) {
    let nominal_weight = (integration_seconds * 0.12 / 10_000.0 * channel_width_hz) as f32;
    if !nominal_weight.is_finite() || nominal_weight <= 0.0 {
        return (0.0, 0.0);
    }
    let mut weight = nominal_weight;
    let mut sigma = 1.0 / nominal_weight.sqrt();
    if apply_tsys && baseline_sensitivity.is_finite() && baseline_sensitivity > 1.0e-10 {
        weight /= baseline_sensitivity;
        sigma *= baseline_sensitivity.sqrt();
    }
    (weight, sigma)
}

pub(super) fn baseline_sensitivity(
    record: &LogicalRecord,
    ant1: usize,
    ant2: usize,
    usage: IfUsage,
) -> Option<f32> {
    let a1 = record.ada(ant1).ok()?;
    let a2 = record.ada(ant2).ok()?;
    let product = nominal_sensitivity_or_default(&a1, usage.ant1)
        * nominal_sensitivity_or_default(&a2, usage.ant2);
    product.is_finite().then_some(product)
}

pub(super) fn nominal_sensitivity_or_default(
    ada: &crate::record::AntennaDataArea<'_>,
    if_id: IfId,
) -> f32 {
    ada.nominal_sensitivity(if_id)
        .ok()
        .filter(|value| value.is_finite() && *value > 1.0e-10)
        .unwrap_or(0.333)
}

pub(super) fn time_from_archive(obs_day: u32, obs_seconds: f64) -> f64 {
    f64::from(obs_day) * 86_400.0 + obs_seconds
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub(super) fn reorder_baseline_for_ms(
    antenna1_id: i32,
    antenna2_id: i32,
    data: ArrayValue,
    corrected: ArrayValue,
    model: ArrayValue,
    flag: ArrayValue,
    flag_category: ArrayValue,
    weight: ArrayValue,
    sigma: ArrayValue,
    corr_types: &[i32],
) -> Result<
    (
        i32,
        i32,
        ArrayValue,
        ArrayValue,
        ArrayValue,
        ArrayValue,
        ArrayValue,
        ArrayValue,
        ArrayValue,
        Vec<i32>,
    ),
    VlaError,
> {
    if antenna1_id <= antenna2_id {
        return Ok((
            antenna1_id,
            antenna2_id,
            data,
            corrected,
            model,
            flag,
            flag_category,
            weight,
            sigma,
            corr_types.to_vec(),
        ));
    }

    let swapped_corr_types = swap_rl_lr(corr_types);
    Ok((
        antenna2_id,
        antenna1_id,
        reorder_complex_array(&data, corr_types, &swapped_corr_types)?,
        reorder_complex_array(&corrected, corr_types, &swapped_corr_types)?,
        reorder_complex_array(&model, corr_types, &swapped_corr_types)?,
        reorder_flag_array_for_swapped_baseline(&flag, corr_types, &swapped_corr_types)?,
        flag_category,
        reorder_vector_array(&weight, corr_types, &swapped_corr_types)?,
        reorder_vector_array(&sigma, corr_types, &swapped_corr_types)?,
        swapped_corr_types,
    ))
}

pub(super) fn swap_rl_lr(corr_types: &[i32]) -> Vec<i32> {
    corr_types
        .iter()
        .map(|code| match code {
            6 => 7,
            7 => 6,
            _ => *code,
        })
        .collect()
}

fn validate_matrix_reorder_dims(
    shape: &[usize],
    current: &[i32],
    target: &[i32],
    label: &str,
) -> Result<(usize, usize, usize), VlaError> {
    let [n_corr, n_chan] = *shape else {
        return Err(VlaError::import(format!(
            "{label} must be 2-dimensional, got shape {shape:?}"
        )));
    };
    if current.len() != n_corr || target.len() != n_corr {
        return Err(VlaError::import(format!(
            "{label} correlation axis length {n_corr} does not match current={} target={}",
            current.len(),
            target.len()
        )));
    }
    let total = n_corr
        .checked_mul(n_chan)
        .ok_or_else(|| VlaError::import(format!("{label} element count overflow")))?;
    Ok((n_corr, n_chan, total))
}

pub(super) fn reorder_complex_array(
    value: &ArrayValue,
    current: &[i32],
    target: &[i32],
) -> Result<ArrayValue, VlaError> {
    let ArrayValue::Complex32(array) = value else {
        return Err(VlaError::import("expected Complex32 data array"));
    };
    let (n_corr, n_chan, total) =
        validate_matrix_reorder_dims(array.shape(), current, target, "complex array")?;
    let reorder_map = reorder_index_map(current, target, "source array")?;
    let mut reordered = vec![Complex32::new(0.0, 0.0); total];
    for (new_index, &old_index) in reorder_map.iter().enumerate() {
        for chan in 0..n_chan {
            reordered[new_index + chan * n_corr] = array[[old_index, chan]].conj();
        }
    }
    Ok(ArrayValue::Complex32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), reordered)
            .map_err(|error| VlaError::import(format!("shape reordered complex array: {error}")))?,
    ))
}

fn reorder_bool_matrix(
    array: &ArrayD<bool>,
    n_corr: usize,
    n_chan: usize,
    total: usize,
    index_map: &[usize],
    label: &str,
) -> Result<ArrayValue, VlaError> {
    let mut reordered = vec![false; total];
    for (new_index, &old_index) in index_map.iter().enumerate() {
        for chan in 0..n_chan {
            reordered[new_index + chan * n_corr] = array[[old_index, chan]];
        }
    }
    Ok(ArrayValue::Bool(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), reordered)
            .map_err(|error| VlaError::import(format!("shape reordered {label} array: {error}")))?,
    ))
}

pub(super) fn reorder_flag_array_for_swapped_baseline(
    flag: &ArrayValue,
    current: &[i32],
    target: &[i32],
) -> Result<ArrayValue, VlaError> {
    if !(current.contains(&6) && current.contains(&7)) {
        return reorder_bool_array_generic(flag, current, target, "flag");
    }
    let ArrayValue::Bool(flag_array) = flag else {
        return Err(VlaError::import("expected Bool flag array"));
    };
    let (n_corr, n_chan, total) =
        validate_matrix_reorder_dims(flag_array.shape(), current, target, "flag array")?;
    let old_lr_index = current
        .iter()
        .position(|code| *code == 7)
        .ok_or_else(|| VlaError::import("swapped flag array missing LR correlation"))?;
    let reorder_map = reorder_index_map(current, target, "flag array")?;
    let index_map: Vec<usize> = reorder_map
        .into_iter()
        .enumerate()
        .map(|(new_index, mapped_index)| {
            if target[new_index] == 6 {
                old_lr_index
            } else {
                mapped_index
            }
        })
        .collect();
    reorder_bool_matrix(flag_array, n_corr, n_chan, total, &index_map, "flag")
}

pub(super) fn reorder_bool_array_generic(
    value: &ArrayValue,
    current: &[i32],
    target: &[i32],
    label: &str,
) -> Result<ArrayValue, VlaError> {
    let ArrayValue::Bool(array) = value else {
        return Err(VlaError::import(format!("expected Bool {label} array")));
    };
    let (n_corr, n_chan, total) =
        validate_matrix_reorder_dims(array.shape(), current, target, label)?;
    let reorder_map = reorder_index_map(current, target, label)?;
    reorder_bool_matrix(array, n_corr, n_chan, total, &reorder_map, label)
}

pub(super) fn flag_row_value(flag: &ArrayValue) -> Result<bool, VlaError> {
    let ArrayValue::Bool(array) = flag else {
        return Err(VlaError::import("expected Bool flag array"));
    };
    Ok(array.iter().all(|flagged| *flagged))
}

pub(super) fn reorder_vector_array(
    value: &ArrayValue,
    current: &[i32],
    target: &[i32],
) -> Result<ArrayValue, VlaError> {
    let ArrayValue::Float32(array) = value else {
        return Err(VlaError::import("expected Float32 vector array"));
    };
    let [n_corr] = *array.shape() else {
        return Err(VlaError::import(format!(
            "vector array must be 1-dimensional, got shape {:?}",
            array.shape()
        )));
    };
    if current.len() != n_corr || target.len() != n_corr {
        return Err(VlaError::import(format!(
            "vector array length {n_corr} does not match current={} target={}",
            current.len(),
            target.len()
        )));
    }
    let reorder_map = reorder_index_map(current, target, "vector")?;
    let mut reordered = vec![0.0_f32; n_corr];
    for (new_index, &old_index) in reorder_map.iter().enumerate() {
        reordered[new_index] = array[[old_index]];
    }
    Ok(ArrayValue::Float32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr]).f(), reordered)
            .map_err(|error| VlaError::import(format!("shape reordered vector array: {error}")))?,
    ))
}

pub(super) fn reorder_index_map(
    current: &[i32],
    target: &[i32],
    label: &str,
) -> Result<Vec<usize>, VlaError> {
    target
        .iter()
        .map(|code| {
            current
                .iter()
                .position(|existing| existing == code)
                .ok_or_else(|| {
                    VlaError::import(format!(
                        "target correlation code missing from {label} array"
                    ))
                })
        })
        .collect()
}

pub(super) fn corr_product_array(corr_types: &[i32]) -> Result<ArrayValue, VlaError> {
    let mut values = Vec::with_capacity(corr_types.len() * 2);
    for &code in corr_types {
        let (r0, r1) = match code {
            5 => (0, 0),
            6 => (0, 1),
            7 => (1, 0),
            8 => (1, 1),
            _ => return Err(VlaError::import(format!("unsupported Stokes code {code}"))),
        };
        values.push(r0);
        values.push(r1);
    }
    Ok(ArrayValue::Int32(
        ArrayD::from_shape_vec(IxDyn(&[2, corr_types.len()]).f(), values)
            .map_err(|error| VlaError::import(format!("shape CORR_PRODUCT array: {error}")))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reorder_helpers_handle_c_order_arrays_and_reject_mismatched_shapes() {
        // C-order [2, 2] matrix: [[(1,1), (2,2)], [(3,3), (4,4)]]
        let c_order_complex = ArrayValue::Complex32(
            ArrayD::from_shape_vec(
                IxDyn(&[2, 2]),
                vec![
                    Complex32::new(1.0, 1.0),
                    Complex32::new(2.0, 2.0),
                    Complex32::new(3.0, 3.0),
                    Complex32::new(4.0, 4.0),
                ],
            )
            .unwrap(),
        );
        let ArrayValue::Complex32(reordered) =
            reorder_complex_array(&c_order_complex, &[6, 7], &[7, 6]).unwrap()
        else {
            panic!("expected Complex32");
        };
        assert_eq!(reordered[[0, 0]], Complex32::new(3.0, -3.0));
        assert_eq!(reordered[[0, 1]], Complex32::new(4.0, -4.0));
        assert_eq!(reordered[[1, 0]], Complex32::new(1.0, -1.0));
        assert_eq!(reordered[[1, 1]], Complex32::new(2.0, -2.0));

        let c_order_bool = ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![true, false, false, true]).unwrap(),
        );
        let ArrayValue::Bool(reordered_bool) =
            reorder_bool_array_generic(&c_order_bool, &[5, 8], &[8, 5], "flag").unwrap()
        else {
            panic!("expected Bool");
        };
        assert!(!reordered_bool[[0, 0]]);
        assert!(reordered_bool[[0, 1]]);
        assert!(reordered_bool[[1, 0]]);
        assert!(!reordered_bool[[1, 1]]);

        // Mismatched correlation lengths and wrong ndim return errors instead of panicking.
        assert!(reorder_complex_array(&c_order_complex, &[5, 6, 7], &[5, 6, 7]).is_err());
        assert!(reorder_bool_array_generic(&c_order_bool, &[5], &[5], "flag").is_err());
        let cube = ArrayValue::Bool(ArrayD::from_elem(IxDyn(&[2, 1, 1]), false));
        assert!(reorder_bool_array_generic(&cube, &[5, 8], &[8, 5], "flag").is_err());
        let vec_f32 =
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 2.0]).unwrap());
        assert!(reorder_vector_array(&vec_f32, &[5, 6, 7], &[5, 6, 7]).is_err());
        let mat_f32 = ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 1]), 1.0));
        assert!(reorder_vector_array(&mat_f32, &[5, 8], &[8, 5]).is_err());
    }

    #[test]
    fn visibility_weight_sigma_rejects_nonfinite_inputs_and_sensitivity() {
        assert_eq!(
            visibility_weight_sigma(f64::INFINITY, 10.0, 1.0, true, false),
            (0.0, 0.0)
        );
        assert_eq!(
            visibility_weight_sigma(f64::NAN, 10.0, 1.0, true, false),
            (0.0, 0.0)
        );
        assert_eq!(
            visibility_weight_sigma(1.0e6, -5.0, 1.0, true, false),
            (0.0, 0.0)
        );
        // Non-finite baseline sensitivity must not corrupt finite weight/sigma.
        let (w_inf, s_inf) = visibility_weight_sigma(1.0e6, 10.0, f32::INFINITY, true, false);
        let (w_no_tsys, s_no_tsys) = visibility_weight_sigma(1.0e6, 10.0, 1.0, false, false);
        assert_eq!((w_inf, s_inf), (w_no_tsys, s_no_tsys));
    }

    #[test]
    fn compute_shadowed_antennas_marks_back_dish_and_tie_consistently() {
        let uvw = [
            [0.0, 0.0, 10.0],
            [10.0, 0.0, 5.0],  // within 25 m of ant 0, lower w -> shadowed
            [100.0, 0.0, 0.0], // far away -> unshadowed
            [105.0, 0.0, 0.0], // within 25 m of ant 2, dw == 0 -> ant 2 shadowed
        ];
        assert_eq!(
            compute_shadowed_antennas(&uvw),
            vec![false, true, true, false]
        );
    }
}
