// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing transformed observations to staged MSv4 and publishing as MSv4 or
//! MSv2 via `CreationPlan`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_observation::{
    BatchArrays, BatchBuffers, BatchHeader, Catalogue, CorrelationAxis, FieldId, ObservationError,
    PartitionId, Roles, ScanId, Sharing, VisibilityBatch, WeightRule,
};
use ndarray::Array3;
use num_complex::Complex32;

use casa_ms::observation_io::Msv4Writer;
use casa_ms::observation_io::creation::{
    AveragedIntervals, CreationOptions, CreationPlan, LossKind, PaddingRows, default_memory_bytes,
};

use super::super::{
    MsTransformError, MsTransformReport, MsTransformRequest, MsTransformTaskOptions,
    TransformOutputFormat, append_task_history, mean_weight_preferring_unflagged,
};
use super::c6_refusal;
use casa_ms::MeasurementSetWriteTelemetry;

pub(super) struct OutputPublishStats {
    pub(super) intervals: BTreeMap<String, AveragedIntervals>,
    pub(super) row_count: usize,
    pub(super) elapsed_ns: u64,
    pub(super) source_column: String,
    pub(super) output_column: String,
    pub(super) spectral_window_ids: Vec<i32>,
    pub(super) output_channels_by_spw: std::collections::BTreeMap<i32, usize>,
}

pub(super) fn publish_staged_msv4(
    staged_msv4: &Path,
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    stats: OutputPublishStats,
) -> Result<MsTransformReport, MsTransformError> {
    options.check_cancelled()?;
    let final_rows = match options.output_format {
        TransformOutputFormat::Msv4 => {
            std::fs::rename(staged_msv4, &request.output_ms).map_err(|error| {
                MsTransformError::PrepareOutput {
                    path: request.output_ms.display().to_string(),
                    reason: error.to_string(),
                }
            })?;
            stats.row_count
        }
        TransformOutputFormat::Msv2 => {
            let creation_options = CreationOptions {
                copy_pointing: true,
                data_groups: None,
                accept: LossKind::ALL.to_vec(),
                batch_bytes: (16 << 20)
                    .min(default_memory_bytes().map_err(map_obs_err)? / 8)
                    .max(1 << 20),
                memory_bytes: default_memory_bytes().map_err(map_obs_err)?,
                padding: PaddingRows::Omitted,
                tolerance: casa_observation::MergeTolerance::default(),
                history: Vec::new(),
                creation_date: casa_core::quanta::time::utc_now_iso8601(),
            };
            let plan = CreationPlan::from_transform_stage(
                staged_msv4,
                &creation_options,
                &request.output_ms,
                stats.intervals,
            )
            .map_err(|err| map_creation_err(&request.output_ms, err))?;
            let report = plan
                .write()
                .map_err(|err| map_creation_err(&request.output_ms, err))?;
            if let Some(history) = &options.history {
                append_task_history(&request.output_ms, history)?;
            }
            report.rows
        }
    };

    Ok(MsTransformReport {
        input_ms: request.input_ms.clone(),
        output_ms: request.output_ms.clone(),
        row_count: final_rows,
        source_column: stats.source_column,
        output_column: stats.output_column,
        spw: request.spw.clone(),
        spectral_window_ids: stats.spectral_window_ids,
        output_channels_by_spw: stats.output_channels_by_spw,
        width: request.width,
        elapsed_ns: stats.elapsed_ns,
        retained_mms: None,
        write_telemetry: MeasurementSetWriteTelemetry::default(),
    })
}

pub(super) struct TransformedTimeChunk {
    pub(super) times_s: Vec<f64>,
    pub(super) field_per_time: Vec<FieldId>,
    pub(super) scan_per_time: Vec<ScanId>,
    pub(super) values_by_group: Vec<Array3<Complex32>>,
    pub(super) flags: Array3<bool>,
    pub(super) weights: Array3<f32>,
    pub(super) uvw: ndarray::Array2<f64>,
    pub(super) centroid_offsets_s: Vec<f64>,
    pub(super) interval_s: Vec<f64>,
    pub(super) exposure_s: Vec<f64>,
}

// Both the direct and averaged producers allocate complete row-major
// cubes. The checked batch constructor also verifies each storage length.
fn storage<T, D: ndarray::Dimension>(array: ndarray::Array<T, D>) -> Vec<T> {
    assert!(array.is_standard_layout());
    array.into_raw_vec_and_offset().0
}

pub(super) fn write_chunk(
    writer: &mut Msv4Writer,
    out_catalogue: &Arc<Catalogue>,
    out_pid: PartitionId,
    chunk: TransformedTimeChunk,
    collapse_scalar_weights: bool,
) -> Result<usize, MsTransformError> {
    let times = chunk.times_s.len();
    let (samples, channels, _) = chunk.flags.dim();
    if times == 0 || samples == 0 {
        return Ok(0);
    }
    let weights = if collapse_scalar_weights {
        let mut weights = Vec::with_capacity(samples * chunk.weights.dim().2);
        append_scalar_weights(&chunk.flags, &chunk.weights, &mut weights);
        drop(chunk.weights);
        weights
    } else {
        storage(chunk.weights)
    };
    let mut primary = BatchArrays {
        flags: storage(chunk.flags),
        weights,
        uvw: storage(chunk.uvw),
        time_offsets_s: chunk.times_s,
        field: chunk.field_per_time,
        scan: chunk.scan_per_time,
        centroid_offsets_s: chunk.centroid_offsets_s,
        interval_s: chunk.interval_s,
        exposure_s: chunk.exposure_s,
        ..BatchArrays::default()
    };
    let mut buffers: Vec<BatchBuffers> = Vec::with_capacity(chunk.values_by_group.len());
    for (dg_idx, values) in chunk.values_by_group.into_iter().enumerate() {
        let (mut arrays, roles) = if let Some(first) = buffers.first() {
            let arrays = BatchArrays {
                time_offsets_s: first.arrays().time_offsets_s.clone(),
                field: first.arrays().field.clone(),
                ..BatchArrays::default()
            };
            let roles = Roles {
                flags: false,
                weights: false,
                uvw: false,
                ..Roles::PAYLOAD
            };
            (arrays, roles)
        } else {
            (std::mem::take(&mut primary), Roles::ALL)
        };
        arrays.values = storage(values);
        let header = BatchHeader {
            partition: out_pid,
            data_group: dg_idx,
            times,
            first_channel: 0,
            channels,
            correlations: CorrelationAxis::All,
            roles,
            weights_per_channel: !collapse_scalar_weights,
            weight_rule: WeightRule::Stored,
            interval: Sharing::PerSample,
            exposure: Sharing::PerSample,
        };
        buffers
            .push(BatchBuffers::from_arrays(header, out_catalogue, arrays).map_err(map_obs_err)?);
    }
    let refs: Vec<VisibilityBatch<'_>> = buffers
        .iter()
        .map(|b| b.batch().expect("filled batch"))
        .collect();
    writer.write_groups(&refs).map_err(map_obs_err)?;
    Ok(samples)
}

fn append_scalar_weights(flags: &Array3<bool>, weights: &Array3<f32>, out: &mut Vec<f32>) {
    let (samples, channels, corrs) = weights.dim();
    for s in 0..samples {
        for p in 0..corrs {
            let finite = (0..channels).any(|c| weights[[s, c, p]].is_finite());
            if !finite {
                out.push(f32::NAN);
                continue;
            }
            let scalar = mean_weight_preferring_unflagged((0..channels).map(|c| {
                let w = weights[[s, c, p]];
                let val = if w.is_finite() { w } else { 0.0 };
                (flags[[s, c, p]], val)
            }));
            out.push(scalar);
        }
    }
}

pub(super) fn unused_sibling_stage(output: &Path) -> Result<PathBuf, MsTransformError> {
    let parent = output.parent().unwrap_or_else(|| Path::new(""));
    if !parent.as_os_str().is_empty() {
        std::fs::create_dir_all(parent).map_err(|e| MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: e.to_string(),
        })?;
    }
    let name = output
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "transform".to_string());
    let pid = std::process::id();
    (0..1000)
        .map(|n| parent.join(format!(".{name}.transform-{pid}-{n}")))
        .find(|p| std::fs::symlink_metadata(p).is_err())
        .ok_or_else(|| MsTransformError::PrepareOutput {
            path: output.display().to_string(),
            reason: "no unused staging directory beside output".to_string(),
        })
}

pub(super) fn map_obs_err(err: ObservationError) -> MsTransformError {
    match err {
        ObservationError::Unsupported { what } => c6_refusal("vis", what),
        ObservationError::InvalidRequest { reason } => MsTransformError::Spectrum(reason),
        other => MsTransformError::WriteMeasurementSet {
            path: "<observation>".to_string(),
            reason: other.to_string(),
        },
    }
}

fn map_creation_err(path: &Path, err: ObservationError) -> MsTransformError {
    MsTransformError::WriteMeasurementSet {
        path: path.display().to_string(),
        reason: err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_weights_keep_sample_and_correlation_order() {
        let flags = ndarray::array![
            [[false, true], [true, true], [false, true]],
            [[false, false], [false, true], [false, false]],
        ];
        let weights = ndarray::array![
            [[2., 3.], [90., 6.], [6., 9.]],
            [[f32::NAN, 10.], [f32::INFINITY, 80.], [f32::NAN, f32::NAN]],
        ];
        let mut out = Vec::new();
        append_scalar_weights(&flags, &weights, &mut out);
        // Prefer unflagged channels, falling back to all when fully flagged.
        // Missing samples stay NaN. A missing channel in a present sample counts as zero.
        assert_eq!(out.len(), 4);
        assert_eq!(out[..2], [4., 6.]);
        assert!(out[2].is_nan());
        assert_eq!(out[3], 5.);
    }
}
