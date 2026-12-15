// SPDX-License-Identifier: LGPL-3.0-or-later
//! `specfit` - CASA 1D spectral profile fitting task.

use std::path::PathBuf;

use casa_contracts::ParameterValue;
use casa_imageanalysis::spectral::{ProfileSigmaSource, SpecfitRequest, specfit};
use ndarray::{ArrayD, IxDyn};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    float_list, image_outcome_success, int_list, optional_io_path, optional_record_to_casa,
    parse_task_region, string_or_scalar_list,
};

/// The front end of the `specfit` binary.
pub fn specfit_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("specfit", &["specfit"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let wantreturn = task.flag("wantreturn")?;
    let mask = string_or_scalar_list(task, "mask")?.join(",");
    let request = SpecfitRequest {
        imagename: task.input_path("imagename")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        region: parse_task_region(task, "region")?,
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        axis: task.integer("axis")?,
        mask,
        ngauss: task.integer("ngauss")?,
        poly: task.integer("poly")?,
        estimates: optional_io_path(task, "estimates")?,
        minpts: task.integer("minpts")?,
        multifit: task.flag("multifit")?,
        model: optional_io_path(task, "model")?,
        residual: optional_io_path(task, "residual")?,
        amp: optional_io_path(task, "amp")?,
        amperr: optional_io_path(task, "amperr")?,
        center: optional_io_path(task, "center")?,
        centererr: optional_io_path(task, "centererr")?,
        fwhm: optional_io_path(task, "fwhm")?,
        fwhmerr: optional_io_path(task, "fwhmerr")?,
        integral: optional_io_path(task, "integral")?,
        integralerr: optional_io_path(task, "integralerr")?,
        wantreturn,
        stretch: task.flag("stretch")?,
        logresults: task.flag("logresults")?,
        pampest: float_list(task, "pampest")?,
        pcenterest: float_list(task, "pcenterest")?,
        pfwhmest: float_list(task, "pfwhmest")?,
        pfix: string_or_scalar_list(task, "pfix")?,
        gmncomps: int_list(task, "gmncomps")?,
        gmampcon: float_list(task, "gmampcon")?,
        gmcentercon: float_list(task, "gmcentercon")?,
        gmfwhmcon: float_list(task, "gmfwhmcon")?,
        gmampest: float_list(task, "gmampest")?,
        gmcenterest: float_list(task, "gmcenterest")?,
        gmfwhmest: float_list(task, "gmfwhmest")?,
        gmfix: string_or_scalar_list(task, "gmfix")?,
        logfile: optional_io_path(task, "logfile")?,
        append: task.flag("append")?,
        pfunc: string_or_scalar_list(task, "pfunc")?,
        goodamprange: float_list(task, "goodamprange")?,
        goodcenterrange: float_list(task, "goodcenterrange")?,
        goodfwhmrange: float_list(task, "goodfwhmrange")?,
        sigma: parse_sigma(task, "sigma")?,
        outsigma: optional_io_path(task, "outsigma")?,
    };
    let record = specfit(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let present = record.is_some();
    let value = optional_record_to_casa(record)?;
    image_outcome_success(
        value,
        ImageAnalysisTaskResult::Specfit,
        serde_json::json!({ "wantreturn": wantreturn, "returned": present }),
    )
}

pub(super) fn parse_sigma(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<ProfileSigmaSource, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(ProfileSigmaSource::None);
    };
    parse_sigma_value(task, key, value)
}

fn parse_sigma_value(
    task: &TaskInvocation<'_>,
    key: &str,
    value: &ParameterValue,
) -> Result<ProfileSigmaSource, TaskFailure> {
    match value {
        ParameterValue::String(s) if s.trim().is_empty() => Ok(ProfileSigmaSource::None),
        ParameterValue::String(s) => Ok(ProfileSigmaSource::Paths(vec![task.io_path(s.trim())])),
        ParameterValue::EmptyArray { .. } => Ok(ProfileSigmaSource::None),
        ParameterValue::Array(items) if items.is_empty() => Ok(ProfileSigmaSource::None),
        ParameterValue::Array(items)
            if items.iter().all(|i| matches!(i, ParameterValue::String(_))) =>
        {
            let paths: Vec<PathBuf> = items
                .iter()
                .filter_map(|i| match i {
                    ParameterValue::String(s) if !s.trim().is_empty() => {
                        Some(task.io_path(s.trim()))
                    }
                    _ => None,
                })
                .collect();
            if paths.is_empty() {
                Ok(ProfileSigmaSource::None)
            } else {
                Ok(ProfileSigmaSource::Paths(paths))
            }
        }
        other => {
            let (shape, flat) = extract_numeric_array(other)
                .ok_or_else(|| TaskFailure::validation("unsupported sigma parameter").at(key))?;
            if flat.is_empty() {
                return Ok(ProfileSigmaSource::None);
            }
            let arr = ArrayD::from_shape_vec(IxDyn(&shape), flat)
                .map_err(|e| TaskFailure::validation(e.to_string()).at(key))?;
            Ok(ProfileSigmaSource::Values(arr))
        }
    }
}

fn extract_numeric_array(value: &ParameterValue) -> Option<(Vec<usize>, Vec<f32>)> {
    fn scalar(v: &ParameterValue) -> Option<f32> {
        match v {
            ParameterValue::Float(f) => Some(*f as f32),
            ParameterValue::Integer(i) => Some(*i as f32),
            ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
                scalar(value)
            }
            _ => None,
        }
    }
    if let Some(s) = scalar(value) {
        return Some((vec![1], vec![s]));
    }
    let ParameterValue::Array(items) = value else {
        return None;
    };
    if items.is_empty() {
        return Some((vec![0], Vec::new()));
    }
    if items
        .iter()
        .all(|item| matches!(item, ParameterValue::Array(_)))
    {
        let mut sub_shape = None;
        let mut row_major = Vec::new();
        for item in items {
            let (s, d) = extract_numeric_array(item)?;
            if let Some(ref prev) = sub_shape
                && prev != &s
            {
                return None;
            }
            sub_shape = Some(s);
            row_major.extend(d);
        }
        let inner = sub_shape.unwrap_or_default();
        let mut shape = vec![items.len()];
        shape.extend(inner);
        return Some((shape, row_major));
    }
    let flat = items.iter().map(scalar).collect::<Option<Vec<_>>>()?;
    Some((vec![flat.len()], flat))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_numeric_array_preserves_4d_c_order_coordinates() {
        let nested = ParameterValue::Array(
            (0..2)
                .map(|x| {
                    ParameterValue::Array(
                        (0..3)
                            .map(|y| {
                                ParameterValue::Array(
                                    (0..4)
                                        .map(|z| {
                                            ParameterValue::Array(vec![ParameterValue::Float(
                                                (x * 100 + y * 10 + z) as f64,
                                            )])
                                        })
                                        .collect(),
                                )
                            })
                            .collect(),
                    )
                })
                .collect(),
        );
        let (shape, flat) = extract_numeric_array(&nested).unwrap();
        assert_eq!(shape, vec![2, 3, 4, 1]);
        let arr = ArrayD::from_shape_vec(IxDyn(&shape), flat).unwrap();
        for x in 0..2 {
            for y in 0..3 {
                for z in 0..4 {
                    assert_eq!(arr[IxDyn(&[x, y, z, 0])], (x * 100 + y * 10 + z) as f32);
                }
            }
        }
    }
}
