// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing transformed observations to staged MSv4 and publishing as MSv4 or
//! MSv2 via `CreationPlan`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_observation::{
    BatchBuffers, BatchHeader, Catalogue, CorrelationAxis, FieldId, ObservationError, PartitionId,
    Roles, ScanId, Sharing, VisibilityBatch, WeightRule,
};
use ndarray::Array3;
use num_complex::Complex32;

use casa_ms::observation_io::Msv4Writer;
use casa_ms::observation_io::creation::{
    CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
    default_memory_bytes,
};

use super::super::{
    MsTransformError, MsTransformReport, MsTransformRequest, MsTransformTaskOptions,
    TransformOutputFormat, append_task_history, mean_weight_preferring_unflagged,
};
use super::c6_refusal;
use casa_ms::MeasurementSetWriteTelemetry;

pub(super) struct OutputPublishStats {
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
            let plan = CreationPlan::new(
                &[CreationInput::new(staged_msv4)],
                &creation_options,
                Destination::New(request.output_ms.clone()),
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

pub(super) fn write_chunk(
    writer: &mut Msv4Writer,
    out_catalogue: &Arc<Catalogue>,
    out_pid: PartitionId,
    out_groups: &[String],
    chunk: TransformedTimeChunk,
    collapse_scalar_weights: bool,
) -> Result<usize, MsTransformError> {
    let times = chunk.times_s.len();
    let (samples, channels, _) = chunk.flags.dim();
    if times == 0 || samples == 0 {
        return Ok(0);
    }
    let mut buffers = Vec::with_capacity(out_groups.len());
    for (dg_idx, _name) in out_groups.iter().enumerate() {
        let mut buf = BatchBuffers::default();
        let roles = if dg_idx == 0 {
            Roles::ALL
        } else {
            Roles {
                values: true,
                flags: false,
                weights: false,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            }
        };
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
        let mut fill = buf.begin(header, out_catalogue).map_err(map_obs_err)?;
        let arrays = fill.arrays();
        arrays.values.clear();
        arrays
            .values
            .extend(chunk.values_by_group[dg_idx].iter().copied());
        arrays.time_offsets_s.clone_from(&chunk.times_s);
        arrays.field.clone_from(&chunk.field_per_time);
        if dg_idx == 0 {
            arrays.flags.clear();
            arrays.flags.extend(chunk.flags.iter().copied());
            arrays.weights.clear();
            if collapse_scalar_weights {
                append_scalar_weights(&chunk.flags, &chunk.weights, &mut arrays.weights);
            } else {
                arrays.weights.extend(chunk.weights.iter().copied());
            }
            arrays.uvw.clear();
            arrays.uvw.extend(chunk.uvw.iter().copied());
            arrays
                .centroid_offsets_s
                .clone_from(&chunk.centroid_offsets_s);
            arrays.interval_s.clone_from(&chunk.interval_s);
            arrays.exposure_s.clone_from(&chunk.exposure_s);
            arrays.scan.clone_from(&chunk.scan_per_time);
        }
        fill.finish().map_err(map_obs_err)?;
        buffers.push(buf);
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
