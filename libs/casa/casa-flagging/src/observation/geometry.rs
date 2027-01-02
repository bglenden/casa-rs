// SPDX-License-Identifier: LGPL-3.0-or-later
//! Quack, antenna shadowing, and antenna elevation bounds over [`casa_observation`].

use std::collections::BTreeMap;
use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame, MeasuresProvider, MjdHighPrec};
use casa_core::quanta::Unit;
use casa_ms::derived::engine::MsCalEngine;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::open_measures_runtime;
use casa_observation::{Catalogue, FieldId, Observation, PartitionId, ScanId, VisibilityBatch};

use crate::flagging::shadow::{
    Baseline, ShadowAntenna, ShadowOptions, project_positions, shadowed_antennas,
};
use crate::{FlagDataRequest, FlaggingError, QuackMode};

use super::map_obs_error;
use super::memory::MemoryTracker;
use super::rflag_growtime::{is_time_selected, row_selected_at};
use super::streaming::effective_batch_bytes;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ScanKey {
    Number(i32),
    Id(ScanId),
}

fn scan_key(cat: &Catalogue, scan: ScanId) -> ScanKey {
    cat.scans
        .get(scan.0 as usize)
        .and_then(|entry| entry.number)
        .map_or(ScanKey::Id(scan), ScanKey::Number)
}

pub(crate) fn quack_disabled(request: &FlagDataRequest) -> bool {
    request.quackmode == QuackMode::Disabled
        || request.quackinterval <= 0.0
        || request.quackinterval.is_nan()
}

pub(crate) struct QuackScanBounds {
    by_scan: BTreeMap<ScanKey, (f64, f64)>,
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
        if quack_disabled(request) {
            return Ok(Self {
                by_scan: BTreeMap::new(),
            });
        }
        let cat = obs.catalogue();
        let mut by_scan: BTreeMap<ScanKey, (f64, f64)> = BTreeMap::new();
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
            request.check_cancelled()?;
            let entry = cat.partition(pid);
            let n_ch_full = entry.frequencies_hz.len();
            let n_corr_full = entry.correlations.len();
            let eff_batch = effective_batch_bytes(obs, pid, data_group, req_roles, batch_bytes)?;
            let req = casa_observation::AccessRequest {
                partitions: vec![pid],
                data_group: data_group.to_string(),
                roles: req_roles,
                channels: 0..n_ch_full,
                times: casa_observation::TimeSelection::All,
                fields: casa_observation::FieldSelection::All,
                weights: casa_observation::WeightRequest::Stored,
                correlations: casa_observation::CorrelationRequest::ALL,
                grouping: casa_observation::Grouping::None,
                batch_bytes: eff_batch,
            };
            let per_time_bytes = obs
                .estimate(&req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
                .partitions
                .first()
                .map_or_else(
                    || {
                        entry
                            .baselines
                            .len()
                            .saturating_mul(n_corr_full)
                            .saturating_mul(4)
                    },
                    casa_observation::PartitionEstimate::held_bytes_per_time,
                );
            let mut trav = obs
                .bind_read(&req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
            let mut buf = casa_observation::BatchBuffers::default();
            let kept_bls = selection.baseline_indices(pid);
            let corrs: Vec<usize> = selection
                .correlation_indices(pid)
                .map(<[usize]>::to_vec)
                .unwrap_or_else(|| (0..n_corr_full).collect());
            while let Some(ev) = trav
                .next(&mut buf)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
            {
                request.check_cancelled()?;
                let casa_observation::ReadEvent::Batch(b) = ev else {
                    continue;
                };
                tracker.set_payload(
                    "quack scan payload",
                    b.times().saturating_mul(per_time_bytes),
                )?;
                let scans = b.scan.expect("requested scan");
                let weights = b.group.weights.expect("requested weights");
                let in_b = b.samples_per_time();
                let validity = request.quackincrement.then(|| b.validity());
                for t in 0..b.times() {
                    let scan = scans[t];
                    let mjd_s = b.time.seconds_since(t, mjd0);
                    if !mjd_s.is_finite()
                        || !is_time_selected(selection, cat, pid, b.field[t], scan, mjd_s)
                    {
                        continue;
                    }
                    let mut has_data = false;
                    for &bl in kept_bls {
                        let s = t * in_b + bl;
                        if !row_selected_at(&b, weights, s, pid, chans, &corrs, selection) {
                            continue;
                        }
                        if let Some(v) = validity {
                            // CASA determines unflagged scan edges from the full row flag cube.
                            if (0..n_ch_full)
                                .any(|c| (0..n_corr_full).any(|p| !v.excluded(s, c, p)))
                            {
                                has_data = true;
                                break;
                            }
                        } else {
                            has_data = true;
                            break;
                        }
                    }
                    if !has_data {
                        continue;
                    }
                    let key = scan_key(cat, scan);
                    let prev_len = by_scan.len();
                    by_scan
                        .entry(key)
                        .and_modify(|(lo, hi)| {
                            *lo = lo.min(mjd_s);
                            *hi = hi.max(mjd_s);
                        })
                        .or_insert((mjd_s, mjd_s));
                    if by_scan.len() != prev_len {
                        tracker
                            .set_aggregate("quack scan bounds", by_scan.len().saturating_mul(32))?;
                    }
                }
            }
            tracker.set_payload("quack scan payload released", 0)?;
        }
        Ok(Self { by_scan })
    }

    pub(crate) fn integration_selected(
        &self,
        cat: &Catalogue,
        scan: ScanId,
        mjd_s: f64,
        request: &FlagDataRequest,
    ) -> bool {
        if quack_disabled(request) || !mjd_s.is_finite() {
            return false;
        }
        let Some(&(beg, end)) = self.by_scan.get(&scan_key(cat, scan)) else {
            return false;
        };
        let dt = request.quackinterval;
        match request.quackmode {
            QuackMode::Beg => mjd_s <= beg + dt,
            QuackMode::End => mjd_s >= end - dt,
            QuackMode::BeforeEnd => mjd_s < end - dt,
            QuackMode::Tail => mjd_s > beg + dt,
            QuackMode::Disabled => false,
        }
    }
}

pub(crate) struct ShadowEvaluator {
    antennas: Vec<ShadowAntenna>,
    tolerance_m: f64,
    measures: Arc<dyn MeasuresProvider>,
    engine: MsCalEngine,
    cached_projection: Option<(FieldId, u64, Vec<[f64; 3]>)>,
}

impl ShadowEvaluator {
    pub(crate) fn new(cat: &Catalogue, options: &ShadowOptions) -> Result<Self, FlaggingError> {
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
        antennas.extend(options.additional.iter().copied());
        let measures = open_measures_runtime().map_err(|e| FlaggingError::MutateFlags {
            path: "<shadow>".into(),
            reason: e.to_string(),
        })?;
        let engine = MsCalEngine::from_catalogue(cat, Arc::clone(&measures)).map_err(|e| {
            FlaggingError::MutateFlags {
                path: "<shadow>".into(),
                reason: e.to_string(),
            }
        })?;
        Ok(Self {
            antennas,
            tolerance_m: options.tolerance_m,
            measures,
            engine,
            cached_projection: None,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "evaluates shadowed flags for one integration's selected baselines"
    )]
    pub(crate) fn eval_integration(
        &mut self,
        batch: &VisibilityBatch<'_>,
        time: usize,
        field: FieldId,
        cat: &Catalogue,
        pid: PartitionId,
        kept_bls: &[usize],
        sel_chans: &[usize],
        corr_indices: &[usize],
        selection: &ObservationSelection,
        mjd_s: f64,
        mjd0: MjdHighPrec,
        out_hits: &mut Vec<bool>,
    ) -> Result<(), FlaggingError> {
        out_hits.clear();
        out_hits.resize(kept_bls.len(), false);
        let in_b = batch.samples_per_time();
        let uvw = batch.group.uvw.expect("requested uvw").metres();
        let weights = batch.group.weights.expect("requested weights");
        let mut rows: Vec<(usize, Baseline)> = Vec::with_capacity(kept_bls.len());
        let mut distinct_centroids = false;
        let mut first_centroid_bits: Option<u64> = None;

        for (pos, &bl_idx) in kept_bls.iter().enumerate() {
            let s = time * in_b + bl_idx;
            if !row_selected_at(batch, weights, s, pid, sel_chans, corr_indices, selection) {
                continue;
            }
            let bl = batch.baselines[bl_idx];
            let first = bl.antenna1.0 as usize;
            let second = bl.antenna2.0 as usize;
            if first >= self.antennas.len() || second >= self.antennas.len() {
                return Err(FlaggingError::MutateFlags {
                    path: "<shadow>".into(),
                    reason: format!(
                        "baseline antenna ID ({first}, {second}) exceeds antenna count {}",
                        self.antennas.len()
                    ),
                });
            }
            let centroid = batch
                .timing
                .centroid
                .map(|c| c.seconds_since(s, mjd0))
                .filter(|v| v.is_finite())
                .unwrap_or(mjd_s);
            let bits = centroid.to_bits();
            if let Some(prev) = first_centroid_bits {
                if prev != bits {
                    distinct_centroids = true;
                }
            } else {
                first_centroid_bits = Some(bits);
            }
            rows.push((
                pos,
                Baseline {
                    centroid,
                    first,
                    second,
                    uvw_m: [uvw[[s, 0]], uvw[[s, 1]], uvw[[s, 2]]],
                },
            ));
        }
        if rows.is_empty() {
            return Ok(());
        }
        if distinct_centroids {
            rows.sort_by(|(_, a), (_, b)| a.centroid.total_cmp(&b.centroid));
        }
        let field_idx = field.0 as usize;
        let field_entry = cat
            .fields
            .get(field_idx)
            .ok_or_else(|| FlaggingError::MutateFlags {
                path: "<shadow>".into(),
                reason: format!("field ID {field_idx} out of bounds"),
            })?;

        for group in rows.chunk_by(|(_, a), (_, b)| a.centroid.to_bits() == b.centroid.to_bits()) {
            let centroid = group[0].1.centroid;
            let centroid_bits = centroid.to_bits();
            let shadowed = shadowed_antennas(
                &self.antennas,
                group.iter().map(|(_, b)| b),
                self.tolerance_m,
                || {
                    if let Some((cached_field, cached_bits, ref positions)) = self.cached_projection
                        && cached_field == field
                        && cached_bits == centroid_bits
                    {
                        return Ok(positions.clone());
                    }
                    let direction = if field_entry.ephemeris.is_some() {
                        self.engine
                            .ephemeris_phase_direction(field_idx, centroid)?
                            .unwrap_or_else(|| field_entry.phase_centre.clone())
                    } else {
                        field_entry.phase_centre.clone()
                    };
                    let projected = project_positions(
                        &self.antennas,
                        &direction,
                        centroid,
                        Arc::clone(&self.measures),
                    )?;
                    self.cached_projection = Some((field, centroid_bits, projected.clone()));
                    Ok(projected)
                },
            )
            .map_err(|e| FlaggingError::MutateFlags {
                path: "<shadow>".into(),
                reason: e.to_string(),
            })?;
            for &(pos, ref bl) in group {
                out_hits[pos] = shadowed[bl.first] || shadowed[bl.second];
            }
        }
        Ok(())
    }
}

pub(crate) struct ElevationEvaluator {
    measures: Arc<dyn MeasuresProvider>,
    engine: MsCalEngine,
    engine_time_ref: EpochRef,
    cached_key: Option<(FieldId, EpochRef, u64)>,
    cached_direction: Option<MDirection>,
    elevations_deg: Vec<Option<f64>>,
}

impl ElevationEvaluator {
    pub(crate) fn new(cat: &Catalogue) -> Result<Self, FlaggingError> {
        let measures = open_measures_runtime().map_err(|e| FlaggingError::MutateFlags {
            path: "<measures>".into(),
            reason: e.to_string(),
        })?;
        let engine = MsCalEngine::from_catalogue(cat, Arc::clone(&measures)).map_err(|e| {
            FlaggingError::MutateFlags {
                path: "<elevation>".into(),
                reason: e.to_string(),
            }
        })?;
        let engine_time_ref = cat
            .partitions
            .first()
            .map_or(EpochRef::UTC, |p| p.time_scale);
        Ok(Self {
            measures,
            engine,
            engine_time_ref,
            cached_key: None,
            cached_direction: None,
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
        field: FieldId,
        epoch_ref: EpochRef,
        mjd_s: f64,
        ant1: usize,
        ant2: usize,
        [lower, upper]: [f64; 2],
    ) -> Result<bool, FlaggingError> {
        if !mjd_s.is_finite() {
            return Err(FlaggingError::MutateFlags {
                path: "<elevation>".into(),
                reason: format!("non-finite integration timestamp {mjd_s}"),
            });
        }
        let key = (field, epoch_ref, mjd_s.to_bits());
        if self.cached_key != Some(key) {
            let field_idx = field.0 as usize;
            let field_entry =
                cat.fields
                    .get(field_idx)
                    .ok_or_else(|| FlaggingError::MutateFlags {
                        path: "<elevation>".into(),
                        reason: format!("field ID {field_idx} out of bounds"),
                    })?;
            let dir = if field_entry.ephemeris.is_some() {
                self.engine
                    .ephemeris_phase_direction(field_idx, mjd_s)
                    .map_err(|e| FlaggingError::MutateFlags {
                        path: "<elevation>".into(),
                        reason: e.to_string(),
                    })?
                    .unwrap_or_else(|| field_entry.phase_centre.clone())
            } else {
                field_entry.phase_centre.clone()
            };
            self.cached_key = Some(key);
            self.cached_direction = Some(dir);
            self.elevations_deg.fill(None);
        }
        let e1 = self.elevation_deg(cat, epoch_ref, mjd_s, ant1)?;
        let e2 = self.elevation_deg(cat, epoch_ref, mjd_s, ant2)?;
        Ok(e1 < lower || e2 < lower || e1 > upper || e2 > upper)
    }

    fn elevation_deg(
        &mut self,
        cat: &Catalogue,
        epoch_ref: EpochRef,
        mjd_s: f64,
        antenna: usize,
    ) -> Result<f64, FlaggingError> {
        if antenna >= self.elevations_deg.len() {
            return Err(FlaggingError::MutateFlags {
                path: "<elevation>".into(),
                reason: format!(
                    "antenna ID {antenna} exceeds antenna count {}",
                    self.elevations_deg.len()
                ),
            });
        }
        if let Some(deg) = self.elevations_deg[antenna] {
            return Ok(deg);
        }
        let frame = if epoch_ref == self.engine_time_ref {
            self.engine
                .antenna_frame(mjd_s, antenna)
                .map_err(|e| FlaggingError::MutateFlags {
                    path: "<elevation>".into(),
                    reason: e.to_string(),
                })?
        } else {
            let ant_pos = cat.antennas[antenna].position.clone();
            let epoch = MEpoch::from_mjd_seconds(mjd_s, epoch_ref);
            MeasFrame::new()
                .with_measures(Arc::clone(&self.measures))
                .with_epoch(epoch)
                .with_position(ant_pos)
        };
        let dir = self
            .cached_direction
            .as_ref()
            .expect("cached direction set before elevation_deg");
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

#[cfg(test)]
mod tests {
    use casa_ms::selection::MsSelection;
    use tempfile::tempdir;

    use crate::observation::rflag_growtime::test_util::{
        SyntheticRowSpec, build_synthetic_ms, read_flags_by_row,
    };
    use crate::observation::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use crate::{FlagDataAction, FlagDataMode, FlagDataRequest, QuackMode};

    #[test]
    fn quack_respects_uvrange_and_full_cube_quackincrement() {
        let tmp = tempdir().unwrap();
        // 4 integrations at t=0,10,20,30s in scan 1.
        // Case A: quackincrement=true with spw="0:0~1": at t=0, ch 0..2 are flagged
        // while ch 2..4 remain unflagged -> CASA treats t=0 as scan start (flags t=0,10 only, NOT t=20).
        let mut rows_a = Vec::new();
        for t in 0..4 {
            let mut flags = vec![false; 4 * 2];
            if t == 0 {
                for ch in 0..2 {
                    for corr in 0..2 {
                        flags[ch * 2 + corr] = true;
                    }
                }
            }
            let mut r = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, flags);
            r.weights = vec![1.0; 2];
            rows_a.push(r);
        }
        let ms_a = build_synthetic_ms(tmp.path(), "quack_inc_spw.ms", 4, 2, &rows_a);
        let req_a = FlagDataRequest {
            mode: FlagDataMode::Quack,
            quackmode: QuackMode::Beg,
            quackinterval: 15.0,
            quackincrement: true,
            spw: Some("0:0~1".into()),
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_a =
            run_observation_flagdata_with_policy(&ms_a, &req_a, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep_a.report.changed_rows, 1); // t=10s newly flagged on ch 0..2
        let flags_a = read_flags_by_row(&ms_a);
        assert!(flags_a[1][0] && flags_a[1][2]); // t=10s ch 0..1 flagged
        assert!(!flags_a[2][0] && !flags_a[2][2]); // t=20s MUST remain unflagged

        // Case B: uvrange excludes t=0 (u=10m); t=10,20,30 have u=100m.
        // With quackinterval=5s and uvrange="50~500m", scan edge must be t=10s -> flags t=10s!
        let mut rows_b = Vec::new();
        for t in 0..4 {
            let mut r = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 8]);
            r.uvw_x = if t == 0 { 10.0 } else { 100.0 };
            r.weights = vec![1.0; 2];
            rows_b.push(r);
        }
        let ms_b = build_synthetic_ms(tmp.path(), "quack_uv.ms", 4, 2, &rows_b);
        let req_b = FlagDataRequest {
            mode: FlagDataMode::Quack,
            quackmode: QuackMode::Beg,
            quackinterval: 5.0,
            selection: MsSelection {
                uvrange: Some("50~500m".into()),
                ..MsSelection::default()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep_b =
            run_observation_flagdata_with_policy(&ms_b, &req_b, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep_b.report.changed_rows, 1);
        let flags_b = read_flags_by_row(&ms_b);
        assert!(flags_b[0].iter().all(|&f| !f)); // t=0 excluded by uvrange
        assert!(flags_b[1].iter().all(|&f| f)); // t=10 flagged as first selected time
        assert!(flags_b[2].iter().all(|&f| !f));

        // Case C: Quack with Unflag clears the flags set at t=10s.
        let unflag_req = FlagDataRequest {
            action: FlagDataAction::Unflag,
            ..req_b
        };
        let rep_c = run_observation_flagdata_with_policy(
            &ms_b,
            &unflag_req,
            true,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        assert_eq!(rep_c.report.changed_rows, 1);
        let flags_c = read_flags_by_row(&ms_b);
        assert!(flags_c[1].iter().all(|&f| !f));
    }

    #[test]
    fn elevation_evaluator_rejects_non_finite_time_and_out_of_bounds_antenna() {
        use super::ElevationEvaluator;
        use casa_core::measures::EpochRef;
        use casa_observation::FieldId;

        let tmp = tempdir().unwrap();
        let mut r = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]);
        r.weights = vec![1.0; 2];
        let ms = build_synthetic_ms(tmp.path(), "elev_bounds.ms", 2, 2, &[r]);
        let obs = casa_ms::observation_io::open(&ms, &Default::default()).unwrap();
        let cat = obs.catalogue();
        let mut eval = ElevationEvaluator::new(cat).unwrap();

        assert!(
            eval.sample_outside_limits(cat, FieldId(0), EpochRef::UTC, f64::NAN, 0, 1, [0.0, 90.0])
                .is_err()
        );
        assert!(
            eval.sample_outside_limits(
                cat,
                FieldId(0),
                EpochRef::UTC,
                5_000_000_000.0,
                0,
                99,
                [0.0, 90.0],
            )
            .is_err()
        );
        // Valid evaluation caches both antennas and agrees with legacy flagdata_path.
        let req = FlagDataRequest {
            mode: FlagDataMode::Elevation,
            elevation_limits_deg: [15.0, 85.0],
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let obs_rep =
            run_observation_flagdata_with_policy(&ms, &req, false, FlaggingRunPolicy::default())
                .unwrap();
        let leg_rep = crate::flagdata_path(&ms, &req).unwrap();
        assert_eq!(obs_rep.report.changed_samples, leg_rep.changed_samples);
    }
}
