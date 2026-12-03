// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA’s image transpose task on the image tool’s native operation.

use casa_contracts::{EmptyArrayType, ParameterValue, python_repr};
use casa_imageanalysis::tool::attachment::AttachedImage;
use casa_imageanalysis::tool::transpose::{TransposeOrder, transpose_attached};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::{image_task_front_end, image_task_success};
use super::task_contract::{ImageAnalysisTaskResult, ImtransTaskOutcome};

/// The front end of the `imtrans` binary.
pub fn imtrans_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imtrans", &["imtrans"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let imagename = task.input_path("imagename")?;
    let input = AttachedImage::open(&imagename).map_err(|error| {
        TaskFailure::execution(format!(
            "Unable to open image {}: {error}",
            imagename.display()
        ))
        .at("imagename")
    })?;
    let output = task
        .text("outfile")?
        .filter(|path| !path.is_empty())
        .ok_or_else(|| {
            TaskFailure::validation("outfile parameter must be specified.").at("outfile")
        })?;
    let outfile = task.io_path(&output);
    let order = task
        .value("order")
        .ok_or_else(|| TaskFailure::validation("order must specify the output axes").at("order"))?;
    let product = transpose_attached(
        &input,
        &outfile.to_string_lossy(),
        &transpose_order(order),
        false,
        false,
        &|_| false,
    )
    .map_err(|error| TaskFailure::execution(error.to_string()))?;

    let mut image = product.lock();
    let name = imagename.to_string_lossy();
    let order_text = match order {
        ParameterValue::String(value) => format!("{value:?}"),
        value => python_repr(value),
    };
    let history = [
        concat!("version: casa-rs ", env!("CARGO_PKG_VERSION")).into(),
        format!("imtrans(imagename={name:?}, outfile={output:?}, order={order_text})"),
    ];
    if let Err(error) = image.append_history_at("imtrans", &history) {
        tracing::warn!(%error, "could not write imtrans image history");
    }
    image_task_success(Ok(ImageAnalysisTaskResult::Imtrans(ImtransTaskOutcome {
        outfile,
        shape: image.shape().to_vec(),
    })))
}

fn transpose_order(value: &ParameterValue) -> TransposeOrder {
    let unsupported = match value {
        ParameterValue::String(order) => return TransposeOrder::Digits(order.clone()),
        ParameterValue::Integer(order) => return TransposeOrder::Integer(*order),
        ParameterValue::Array(items) if !items.is_empty() => {
            let names = items.iter().map(|item| match item {
                ParameterValue::String(name) => Some(name.clone()),
                _ => None,
            });
            if let Some(names) = names.collect::<Option<Vec<_>>>() {
                return TransposeOrder::Tokens(names);
            }
            if items
                .iter()
                .any(|item| matches!(item, ParameterValue::Complex(_)))
            {
                "complexvec"
            } else if items
                .iter()
                .all(|item| matches!(item, ParameterValue::Bool(_)))
            {
                "boolvec"
            } else if items
                .iter()
                .all(|item| matches!(item, ParameterValue::Integer(_)))
            {
                "intvec"
            } else {
                "doublevec"
            }
        }
        ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
            return transpose_order(value);
        }
        ParameterValue::Array(_) => "boolvec",
        ParameterValue::EmptyArray { dtype, .. } => match dtype {
            EmptyArrayType::Bool => "boolvec",
            EmptyArrayType::Integer => "intvec",
            EmptyArrayType::Float => "doublevec",
            EmptyArrayType::Complex => "complexvec",
            EmptyArrayType::String => return TransposeOrder::Tokens(Vec::new()),
        },
        ParameterValue::Bool(_) => "bool",
        ParameterValue::Float(_) => "double",
        ParameterValue::Complex(_) => "complex",
        ParameterValue::Table(_) => "record",
    };
    TransposeOrder::Unsupported(unsupported)
}
