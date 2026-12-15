// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imval` - CASA image pixel and region value extraction task.

use casa_contracts::{CasaEntry, CasaFloat, CasaKey, CasaValue, ComplexDtype, FloatDtype};
use casa_imageanalysis::spatial::{ImvalData, ImvalOutcome, ImvalRequest, imval};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, parse_task_region};

/// The front end of the `imval` binary.
pub fn imval_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imval", &["imval"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let request = ImvalRequest {
        imagename: task.input_path("imagename")?,
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
    };
    let outcome = imval(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let summary = serde_json::json!({
        "blc": outcome.blc,
        "trc": outcome.trc,
        "unit": outcome.unit,
    });
    let value = outcome_to_casa(outcome);
    image_outcome_success(value, ImageAnalysisTaskResult::Imval, summary)
}

fn outcome_to_casa(outcome: ImvalOutcome) -> CasaValue {
    let axes = CasaValue::List {
        items: outcome
            .axes
            .into_iter()
            .map(|(idx, name)| CasaValue::List {
                items: vec![
                    idx.map_or(CasaValue::None, |i| CasaValue::Int { value: i as i64 }),
                    CasaValue::string(name),
                ],
            })
            .collect(),
    };
    let blc = CasaValue::List {
        items: outcome
            .blc
            .into_iter()
            .map(|v| CasaValue::Int { value: v })
            .collect(),
    };
    let trc = CasaValue::List {
        items: outcome
            .trc
            .into_iter()
            .map(|v| CasaValue::Int { value: v })
            .collect(),
    };
    let data = match outcome.data {
        ImvalData::Floats(arr) => CasaValue::FloatArray {
            dtype: FloatDtype::Float64,
            shape: arr.shape().to_vec(),
            data: arr
                .view()
                .reversed_axes()
                .iter()
                .copied()
                .map(CasaFloat)
                .collect(),
        },
        ImvalData::Complexes(arr) => CasaValue::ComplexArray {
            dtype: ComplexDtype::Complex128,
            shape: arr.shape().to_vec(),
            data: arr
                .view()
                .reversed_axes()
                .iter()
                .map(|c| [CasaFloat(c.re), CasaFloat(c.im)])
                .collect(),
        },
    };
    let mask = CasaValue::BoolArray {
        shape: outcome.mask.shape().to_vec(),
        data: outcome
            .mask
            .view()
            .reversed_axes()
            .iter()
            .copied()
            .collect(),
    };
    let mut entries = vec![
        CasaEntry {
            key: CasaKey::String("axes".into()),
            value: axes,
        },
        CasaEntry {
            key: CasaKey::String("blc".into()),
            value: blc,
        },
        CasaEntry {
            key: CasaKey::String("data".into()),
            value: data,
        },
        CasaEntry {
            key: CasaKey::String("mask".into()),
            value: mask,
        },
        CasaEntry {
            key: CasaKey::String("trc".into()),
            value: trc,
        },
        CasaEntry {
            key: CasaKey::String("unit".into()),
            value: CasaValue::string(outcome.unit),
        },
    ];
    if let Some(coords) = outcome.coords {
        entries.push(CasaEntry {
            key: CasaKey::String("coords".into()),
            value: CasaValue::FloatArray {
                dtype: FloatDtype::Float64,
                shape: coords.shape().to_vec(),
                data: coords
                    .view()
                    .reversed_axes()
                    .iter()
                    .copied()
                    .map(CasaFloat)
                    .collect(),
            },
        });
    }
    CasaValue::Dict { entries }
}
