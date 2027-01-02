// SPDX-License-Identifier: LGPL-3.0-or-later
//! Batch remapping and element copying into `Msv4Writer` for MSv4 `concat`.

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_ms::initial_model_visibility;
use casa_ms::observation_io::Msv4Writer;
use casa_observation::{
    BatchBuffers, BatchHeader, Catalogue, CorrelationAxis, FieldId, ObservationError,
    PartitionEntry, Roles, ScanId, Shared, Sharing, VisibilityBatch, WeightRule,
};
use ndarray::ArrayView3;
use num_complex::Complex32;

use super::super::invalid;
use super::{PartitionSpec, scan_intents_key};

#[expect(
    clippy::too_many_arguments,
    reason = "remaps one batch group tuple cleanly without copying whole partitions"
)]
pub(super) fn write_remapped_batches(
    writer: &mut Msv4Writer,
    batches: &[VisibilityBatch<'_>],
    weight_scale: f32,
    out_groups: &[String],
    in_entry: &PartitionEntry,
    in_cat: &Catalogue,
    out_catalogue: &Arc<Catalogue>,
    spec: &PartitionSpec,
    field_map: &[FieldId],
    out_scan_lookup: &BTreeMap<(i32, Vec<String>), ScanId>,
) -> Result<usize, ObservationError> {
    let primary = batches
        .first()
        .ok_or_else(|| invalid("concat batch tuple has no primary data group"))?;
    if in_entry.data_group("base").is_none() || primary.group.entry.name != "base" {
        return Err(invalid("concat input partition lacks base data group"));
    }
    let times = primary.times();
    let samples = primary.samples();
    let channels = primary.channel_count();
    let per_channel_weights = primary
        .group
        .weights
        .is_some_and(|weights| weights.strides()[1] != 0);
    let timing = primary.timing;
    let interval = sharing_of(timing.interval_s);
    let exposure = sharing_of(timing.exposure_s);

    let mut read_index_for_group = BTreeMap::new();
    let mut next_read = 0usize;
    for group in out_groups {
        if in_entry.data_group(group).is_some() {
            if next_read >= batches.len() {
                return Err(invalid("concat batch tuple missing expected data group"));
            }
            read_index_for_group.insert(group.as_str(), Some(next_read));
            next_read += 1;
        } else if group == "corrected" {
            read_index_for_group.insert(group.as_str(), Some(0));
        } else if group == "model" {
            read_index_for_group.insert(group.as_str(), None);
        } else {
            return Err(invalid(format!(
                "concat input partition lacks required data group {group}"
            )));
        }
    }

    let time_offsets = primary.time.offsets_s();
    if time_offsets.len() < times || primary.field.len() < times {
        return Err(invalid(
            "concat batch time or field axis shorter than batch times",
        ));
    }
    let mut buffers = Vec::with_capacity(out_groups.len());
    for (dg_idx, group_name) in out_groups.iter().enumerate() {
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
            partition: spec.out_partition,
            data_group: dg_idx,
            times,
            first_channel: 0,
            channels,
            correlations: CorrelationAxis::All,
            roles,
            weights_per_channel: per_channel_weights,
            weight_rule: WeightRule::Stored,
            interval,
            exposure,
        };
        let mut fill = buf.begin(header, out_catalogue)?;
        let arrays = fill.arrays();
        if let Some(src_idx) = read_index_for_group[group_name.as_str()] {
            let values = batches[src_idx]
                .group
                .values
                .ok_or_else(|| invalid("concat batch missing requested visibilities"))?;
            copy_values(values, &mut arrays.values);
        } else {
            fill_initial_model(
                &mut arrays.values,
                &out_catalogue.partition(spec.out_partition).correlations,
                samples,
                channels,
            )?;
        }
        arrays.time_offsets_s.clear();
        arrays
            .time_offsets_s
            .extend(time_offsets.iter().take(times).copied());
        arrays.field.clear();
        arrays.field.reserve(times);
        for t in 0..times {
            let mapped = field_map
                .get(primary.field[t].0 as usize)
                .copied()
                .ok_or_else(|| invalid("concat batch field ID is out of range"))?;
            arrays.field.push(mapped);
        }
        if dg_idx == 0 {
            let flags = primary
                .group
                .flags
                .ok_or_else(|| invalid("concat batch missing requested flags"))?;
            let weights = primary
                .group
                .weights
                .ok_or_else(|| invalid("concat batch missing requested weights"))?;
            let uvw = primary
                .group
                .uvw
                .ok_or_else(|| invalid("concat batch missing requested UVW"))?;
            copy_flags(flags, &mut arrays.flags);
            copy_scaled_weights(
                weights,
                weight_scale,
                per_channel_weights,
                &mut arrays.weights,
            )?;
            copy_uvw(uvw, &mut arrays.uvw);
            if let Some(centroid) = timing.centroid {
                let centroid_offsets = centroid.offsets_s();
                if centroid_offsets.len() < samples {
                    return Err(invalid(
                        "concat batch time centroid axis shorter than batch samples",
                    ));
                }
                arrays.centroid_offsets_s.clear();
                arrays
                    .centroid_offsets_s
                    .extend(centroid_offsets.iter().take(samples).copied());
            }
            copy_shared(timing.interval_s, samples, &mut arrays.interval_s);
            copy_shared(timing.exposure_s, samples, &mut arrays.exposure_s);
            let in_scans = primary
                .scan
                .ok_or_else(|| invalid("concat batch missing requested scan"))?;
            if in_scans.len() < times {
                return Err(invalid("concat batch scan axis shorter than batch times"));
            }
            arrays.scan.clear();
            arrays.scan.reserve(times);
            for t in 0..times {
                let orig = in_cat
                    .scans
                    .get(in_scans[t].0 as usize)
                    .ok_or_else(|| invalid("concat batch scan ID is out of range"))?;
                let base = orig.number.ok_or_else(|| {
                    invalid("a scan without a casacore number cannot be offset in concat")
                })?;
                let num = base
                    .checked_add(spec.scan_offset)
                    .ok_or_else(|| invalid("offset scan number overflows i32"))?;
                let key = (num, scan_intents_key(orig, in_entry));
                let mapped = out_scan_lookup
                    .get(&key)
                    .copied()
                    .ok_or_else(|| invalid(format!("missing remapped scan {num}")))?;
                arrays.scan.push(mapped);
            }
        }
        fill.finish()?;
        buffers.push(buf);
    }
    let out_batches: Vec<VisibilityBatch<'_>> = buffers
        .iter()
        .map(|b| b.batch().ok_or_else(|| invalid("unfilled concat batch")))
        .collect::<Result<_, _>>()?;
    writer.write_groups(&out_batches)?;
    Ok(samples)
}

fn sharing_of(shared: Option<Shared<'_, f64>>) -> Sharing<f64> {
    match shared {
        Some(Shared::PerSample(_)) => Sharing::PerSample,
        Some(Shared::PerTime(_)) => Sharing::PerTime,
        Some(Shared::Constant(v)) => Sharing::Constant(v),
        None => Sharing::Constant(0.0),
    }
}

fn copy_values(view: ArrayView3<'_, Complex32>, out: &mut Vec<Complex32>) {
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_flags(view: ArrayView3<'_, bool>, out: &mut Vec<bool>) {
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_scaled_weights(
    view: ArrayView3<'_, f32>,
    scale: f32,
    per_channel: bool,
    out: &mut Vec<f32>,
) -> Result<(), ObservationError> {
    out.clear();
    if per_channel {
        out.extend(
            view.iter()
                .map(|&w| if w.is_finite() { w * scale } else { w }),
        );
    } else {
        let (samples, channels, corrs) = view.dim();
        if samples > 0 && corrs > 0 && channels == 0 {
            return Err(invalid("concat weight view has zero channels"));
        }
        let len = samples
            .checked_mul(corrs)
            .ok_or_else(|| invalid("concat weight buffer size overflows usize"))?;
        out.reserve(len);
        for s in 0..samples {
            for c in 0..corrs {
                let w = view[[s, 0, c]];
                out.push(if w.is_finite() { w * scale } else { w });
            }
        }
    }
    Ok(())
}

fn copy_uvw(uvw: casa_core::measures::UvwView<'_>, out: &mut Vec<f64>) {
    let view = uvw.metres();
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_shared(shared: Option<Shared<'_, f64>>, samples: usize, out: &mut Vec<f64>) {
    match shared {
        Some(Shared::PerSample(values)) => {
            out.clear();
            out.extend(values.iter().take(samples).copied());
        }
        Some(Shared::PerTime(values)) => {
            out.clear();
            out.extend(values.iter().copied());
        }
        _ => out.clear(),
    }
}

fn fill_initial_model(
    out: &mut Vec<Complex32>,
    corrs: &[casa_core::Correlation],
    samples: usize,
    channels: usize,
) -> Result<(), ObservationError> {
    let proto: Vec<Complex32> = corrs
        .iter()
        .map(|c| initial_model_visibility(c.casacore_code()))
        .collect();
    let count = samples
        .checked_mul(channels)
        .ok_or_else(|| invalid("concat model sample count overflows usize"))?;
    let total = count
        .checked_mul(corrs.len())
        .ok_or_else(|| invalid("concat model buffer size overflows usize"))?;
    out.clear();
    out.reserve(total);
    for _ in 0..count {
        out.extend_from_slice(&proto);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ndarray::Array3;

    #[test]
    fn copy_scaled_weights_scales_finite_and_preserves_padding_nan() {
        let arr = Array3::from_shape_vec(
            (2, 2, 2),
            vec![
                1.0,
                f32::NAN,
                1.0,
                f32::NAN,
                2.0,
                f32::INFINITY,
                2.0,
                f32::INFINITY,
            ],
        )
        .unwrap();
        let mut out = Vec::new();
        copy_scaled_weights(arr.view(), 3.0, true, &mut out).unwrap();
        assert_eq!(out[0], 3.0);
        assert!(out[1].is_nan());
        assert_eq!(out[4], 6.0);
        assert!(out[5].is_infinite());

        copy_scaled_weights(arr.view(), 0.5, false, &mut out).unwrap();
        assert_eq!(out.len(), 4);
        assert_eq!(out[0], 0.5);
        assert!(out[1].is_nan());
        assert_eq!(out[2], 1.0);
        assert!(out[3].is_infinite());
    }

    #[test]
    fn copy_scaled_weights_rejects_zero_channel_broadcast_view() {
        let arr = Array3::<f32>::zeros((1, 0, 2));
        let mut out = Vec::new();
        assert!(copy_scaled_weights(arr.view(), 2.0, false, &mut out).is_err());
    }
}
