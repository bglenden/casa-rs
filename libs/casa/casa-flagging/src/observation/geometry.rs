// SPDX-License-Identifier: LGPL-3.0-or-later
//! Quack, antenna shadowing, and antenna elevation bounds over [`casa_observation`].

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasuresProvider, MjdHighPrec};
use casa_core::quanta::Unit;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::open_measures_runtime;
use casa_observation::{Catalogue, FieldId, Observation, PartitionId, ScanId, VisibilityBatch};

use crate::flagging::shadow::{Baseline, ShadowAntenna, project_positions, shadowed_antennas};
use crate::{FlagDataRequest, FlaggingError, QuackMode};

use super::any_finite_weight;
use super::memory::MemoryTracker;
use super::streaming::effective_batch_bytes;

pub(crate) struct QuackScanBounds {
    by_scan: BTreeMap<ScanId, (f64, f64)>,
}

impl QuackScanBounds {
    pub(crate) fn scan(
        obs: &dyn Observation,
        selection: &ObservationSelection,
        data_group: &str,
        request: &FlagDataRequest,
        batch_bytes: usize,
        tracker: &mut MemoryTracker,
    ) -> Result<Self, FlaggingError> {
        let cat = obs.catalogue();
        let mut by_scan: BTreeMap<ScanId, (f64, f64)> = BTreeMap::new();
        let mjd0 = MjdHighPrec::new(0.0, 0.0);
        let req_roles = casa_observation::Roles {
            values: false,
            flags: request.quackincrement,
            weights: true,
            uvw: selection.uv_intervals.is_some(),
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: true,
        };
        for (&pid, chans) in &selection.channels_by_partition {
            let entry = cat.partition(pid);
            let eff_batch = effective_batch_bytes(obs, pid, data_group, req_roles, batch_bytes)?;
            let req = casa_observation::AccessRequest {
                partitions: vec![pid],
                data_group: data_group.to_string(),
                roles: req_roles,
                channels: 0..entry.frequencies_hz.len(),
                times: casa_observation::TimeSelection::All,
                fields: casa_observation::FieldSelection::All,
                weights: casa_observation::WeightRequest::Stored,
                correlations: casa_observation::CorrelationRequest::ALL,
                grouping: casa_observation::Grouping::None,
                batch_bytes: eff_batch,
            };
            let per_time_bytes = obs
                .estimate(&req)
                .ok()
                .and_then(|est| est.partitions.first().map(|p| p.held_bytes_per_time()))
                .unwrap_or(entry.baselines.len() * entry.correlations.len() * 4);
            let mut trav = obs
                .bind_read(&req)
                .map_err(|e| FlaggingError::MutateFlags {
                    path: "<observation>".into(),
                    reason: e.to_string(),
                })?;
            let mut buf = casa_observation::BatchBuffers::default();
            let kept_bls = selection.baseline_indices(pid);
            let corrs: Vec<usize> = selection
                .correlation_indices(pid)
                .map(<[usize]>::to_vec)
                .unwrap_or_else(|| (0..entry.correlations.len()).collect());
            while let Some(ev) = trav
                .next(&mut buf)
                .map_err(|e| FlaggingError::MutateFlags {
                    path: "<observation>".into(),
                    reason: e.to_string(),
                })?
            {
                let casa_observation::ReadEvent::Batch(b) = ev else {
                    continue;
                };
                tracker.set_payload("quack scan payload", b.times() * per_time_bytes)?;
                let scans = b.scan.expect("requested scan");
                let weights = b.group.weights.expect("requested weights");
                let in_b = b.samples_per_time();
                let validity = request.quackincrement.then(|| b.validity());
                for t in 0..b.times() {
                    let scan = scans[t];
                    let mjd_s = b.time.seconds_since(t, mjd0);
                    if !selection.field_selected(b.field[t])
                        || !selection.scan_selected(cat, scan)
                        || !selection.scan_intent_selected(cat, pid, scan)
                        || !selection.time_selected(mjd_s)
                    {
                        continue;
                    }
                    let mut has_data = false;
                    for &bl in kept_bls {
                        let s = t * in_b + bl;
                        if let Some(v) = validity {
                            if chans
                                .iter()
                                .any(|&c| corrs.iter().any(|&p| !v.excluded(s, c, p)))
                            {
                                has_data = true;
                                break;
                            }
                        } else if chans
                            .iter()
                            .any(|&c| corrs.iter().any(|&p| weights[[s, c, p]].is_finite()))
                        {
                            has_data = true;
                            break;
                        }
                    }
                    if !has_data {
                        continue;
                    }
                    by_scan
                        .entry(scan)
                        .and_modify(|(lo, hi)| {
                            *lo = lo.min(mjd_s);
                            *hi = hi.max(mjd_s);
                        })
                        .or_insert((mjd_s, mjd_s));
                }
            }
            tracker.set_aggregate("quack scan bounds", by_scan.len() * 32)?;
        }
        Ok(Self { by_scan })
    }

    pub(crate) fn integration_selected(
        &self,
        scan: ScanId,
        mjd_s: f64,
        request: &FlagDataRequest,
    ) -> bool {
        if request.quackmode == QuackMode::Disabled {
            return false;
        }
        let Some(&(beg, end)) = self.by_scan.get(&scan) else {
            return false;
        };
        let dt = request.quackinterval;
        if dt.is_nan() || dt <= 0.0 {
            return false;
        }
        match request.quackmode {
            QuackMode::Beg => mjd_s <= beg + dt,
            QuackMode::End => mjd_s >= end - dt,
            QuackMode::BeforeEnd => mjd_s < end - dt,
            QuackMode::Tail => mjd_s > beg + dt,
            QuackMode::Disabled => false,
        }
    }
}

pub(crate) fn shadowed_antennas_for_time(
    batch: &VisibilityBatch<'_>,
    time: usize,
    field: FieldId,
    cat: &Catalogue,
    sel_chans: &[usize],
    corr_indices: &[usize],
    request: &FlagDataRequest,
) -> Result<Vec<bool>, FlaggingError> {
    if !request.shadow.enabled {
        return Ok(vec![false; cat.antennas.len()]);
    }
    let metre = Unit::new("m").expect("meter unit");
    let mut antennas: Vec<ShadowAntenna> = cat
        .antennas
        .iter()
        .map(|ant| ShadowAntenna {
            position_m: ant.position.as_itrf(),
            diameter_m: ant
                .dish_diameter
                .get_value_in(&metre)
                .unwrap_or(ant.dish_diameter.value()),
        })
        .collect();
    antennas.extend(request.shadow.additional.iter().copied());
    let in_b = batch.samples_per_time();
    let uvw = batch.group.uvw.expect("requested uvw").metres();
    let weights = batch.group.weights.expect("requested weights");
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let centroid = batch.time.seconds_since(time, mjd0);
    let observed: Vec<Baseline> = batch
        .baselines
        .iter()
        .enumerate()
        .filter_map(|(b_idx, bl)| {
            let s = time * in_b + b_idx;
            if !any_finite_weight(weights, s, sel_chans, corr_indices) {
                return None;
            }
            Some(Baseline {
                centroid,
                first: bl.antenna1.0 as usize,
                second: bl.antenna2.0 as usize,
                uvw_m: [uvw[[s, 0]], uvw[[s, 1]], uvw[[s, 2]]],
            })
        })
        .collect();
    let direction = &cat.fields[field.0 as usize].phase_centre;
    shadowed_antennas(&antennas, &observed, request.shadow.tolerance_m, || {
        let measures = open_measures_runtime()?;
        project_positions(&antennas, direction, centroid, measures)
    })
    .map_err(|e| FlaggingError::MutateFlags {
        path: "<shadow>".into(),
        reason: e.to_string(),
    })
}

pub(crate) struct ElevationEvaluator {
    measures: Arc<dyn MeasuresProvider>,
    cached_time_mjd_s: Option<f64>,
    cached_field: Option<FieldId>,
    cached_epoch_ref: Option<EpochRef>,
    elevations_deg: Vec<Option<f64>>,
}

impl ElevationEvaluator {
    pub(crate) fn new(cat: &Catalogue) -> Result<Self, FlaggingError> {
        let measures = open_measures_runtime().map_err(|e| FlaggingError::MutateFlags {
            path: "<measures>".into(),
            reason: e.to_string(),
        })?;
        Ok(Self {
            measures,
            cached_time_mjd_s: None,
            cached_field: None,
            cached_epoch_ref: None,
            elevations_deg: vec![None; cat.antennas.len()],
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "evaluates antenna pair elevation bounds at a cached timestamp"
    )]
    pub(crate) fn sample_outside_limits(
        &mut self,
        cat: &Catalogue,
        pid: PartitionId,
        field: FieldId,
        epoch_ref: EpochRef,
        mjd_s: f64,
        ant1: usize,
        ant2: usize,
        [lower, upper]: [f64; 2],
    ) -> Result<bool, FlaggingError> {
        let _ = pid;
        if self.cached_time_mjd_s != Some(mjd_s)
            || self.cached_field != Some(field)
            || self.cached_epoch_ref != Some(epoch_ref)
        {
            self.cached_time_mjd_s = Some(mjd_s);
            self.cached_field = Some(field);
            self.cached_epoch_ref = Some(epoch_ref);
            self.elevations_deg.fill(None);
        }
        let e1 = self.elevation_deg(cat, field, epoch_ref, mjd_s, ant1)?;
        let e2 = self.elevation_deg(cat, field, epoch_ref, mjd_s, ant2)?;
        Ok(e1 < lower || e2 < lower || e1 > upper || e2 > upper)
    }

    fn elevation_deg(
        &mut self,
        cat: &Catalogue,
        field: FieldId,
        epoch_ref: EpochRef,
        mjd_s: f64,
        antenna: usize,
    ) -> Result<f64, FlaggingError> {
        if let Some(deg) = self.elevations_deg[antenna] {
            return Ok(deg);
        }
        let mjd_days = mjd_s / 86_400.0;
        let ant_pos = cat.antennas[antenna].position.clone();
        let epoch = MEpoch::new(MjdHighPrec::new(mjd_days, 0.0), epoch_ref);
        let frame = MeasFrame::new()
            .with_measures(self.measures.clone())
            .with_epoch(epoch)
            .with_position(ant_pos);
        let field_entry = &cat.fields[field.0 as usize];
        let dir = if let Some(ephem) = &field_entry.ephemeris
            && let Some(sample) = ephem.sample(mjd_days)
        {
            let [x, y, z] = sample.position_m;
            let r = (x * x + y * y + z * z).sqrt().max(1e-30);
            MDirection::from_angles(y.atan2(x), (z / r).asin(), field_entry.phase_centre.refer())
        } else {
            field_entry.phase_centre.clone()
        };
        let azel =
            dir.convert_to(DirectionRef::AZEL, &frame)
                .map_err(|e| FlaggingError::MutateFlags {
                    path: "<elevation>".into(),
                    reason: e.to_string(),
                })?;
        let deg = azel.latitude_rad().to_degrees();
        self.elevations_deg[antenna] = Some(deg);
        Ok(deg)
    }
}
