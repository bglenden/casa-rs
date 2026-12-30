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
    let primary = &batches[0];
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
            read_index_for_group.insert(group.as_str(), Some(next_read));
            next_read += 1;
        } else if group == "corrected" {
            read_index_for_group.insert(group.as_str(), Some(0));
        } else {
            read_index_for_group.insert(group.as_str(), None);
        }
    }

    let time_offsets = primary.time.offsets_s();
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
            copy_values(
                batches[src_idx]
                    .group
                    .values
                    .expect("requested values role"),
                &mut arrays.values,
            );
        } else {
            fill_initial_model(
                &mut arrays.values,
                &out_catalogue.partition(spec.out_partition).correlations,
                samples,
                channels,
            );
        }
        arrays.time_offsets_s.resize(times, 0.0);
        for (t, slot) in arrays.time_offsets_s.iter_mut().enumerate() {
            *slot = time_offsets[t];
        }
        arrays.field.resize(times, FieldId(0));
        for (t, slot) in arrays.field.iter_mut().enumerate() {
            *slot = field_map[primary.field[t].0 as usize];
        }
        if dg_idx == 0 {
            copy_flags(
                primary.group.flags.expect("requested flags role"),
                &mut arrays.flags,
            );
            copy_scaled_weights(
                primary.group.weights.expect("requested weights role"),
                weight_scale,
                per_channel_weights,
                &mut arrays.weights,
            );
            copy_uvw(
                primary.group.uvw.expect("requested uvw role"),
                &mut arrays.uvw,
            );
            if let Some(centroid) = timing.centroid {
                let centroid_offsets = centroid.offsets_s();
                arrays.centroid_offsets_s.resize(samples, 0.0);
                for (s, slot) in arrays.centroid_offsets_s.iter_mut().enumerate() {
                    *slot = centroid_offsets[s];
                }
            }
            copy_shared(timing.interval_s, samples, &mut arrays.interval_s);
            copy_shared(timing.exposure_s, samples, &mut arrays.exposure_s);
            arrays.scan.resize(times, ScanId(0));
            let in_scans = primary.scan.expect("requested scan role");
            for (t, slot) in arrays.scan.iter_mut().enumerate() {
                let orig = &in_cat.scans[in_scans[t].0 as usize];
                let num = orig.number.expect("checked scan number") + spec.scan_offset;
                let key = (num, scan_intents_key(orig, in_entry));
                *slot = out_scan_lookup[&key];
            }
        }
        fill.finish()?;
        buffers.push(buf);
    }
    let out_batches: Vec<VisibilityBatch<'_>> = buffers
        .iter()
        .map(|b| b.batch().expect("filled batch"))
        .collect();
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
) {
    out.clear();
    if per_channel {
        out.extend(
            view.iter()
                .map(|&w| if w.is_finite() { w * scale } else { w }),
        );
    } else {
        let (samples, _, corrs) = view.dim();
        out.reserve(samples * corrs);
        for s in 0..samples {
            for c in 0..corrs {
                let w = view[[s, 0, c]];
                out.push(if w.is_finite() { w * scale } else { w });
            }
        }
    }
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
) {
    let proto: Vec<Complex32> = corrs
        .iter()
        .map(|c| initial_model_visibility(c.casacore_code()))
        .collect();
    out.clear();
    out.reserve(samples * channels * corrs.len());
    for _ in 0..(samples * channels) {
        out.extend_from_slice(&proto);
    }
}
