// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared hoisted chunk context, packed row kernel, and balanced Rayon partitioning.

use super::*;

mod packed;
use packed::{
    PackedCalwtMode, chain_eligible_for_packed, execute_packed_steps, prepare_packed_steps,
};
pub(in crate::execute) use packed::{PackedStep, apply_packed_row_for_prior};

#[derive(Clone, Copy)]
pub(super) struct TableStepMeta {
    pub(super) is_spline: bool,
    pub(super) is_tsys: bool,
    pub(super) is_sky: bool,
    pub(super) is_x_mueller: bool,
    pub(super) is_bandpass: bool,
    pub(super) is_epower_curve: bool,
    pub(super) position_angle: bool,
    pub(super) pol_matrix: Option<polarization::JonesMatrix>,
    pub(super) is_ionosphere: bool,
    pub(super) bounded_frequency_cache: bool,
    pub(super) resample_frequency: bool,
    pub(super) first_receptor_only_subtype: bool,
    pub(super) ordered_tsys: bool,
    pub(super) ordered_gains: bool,
    pub(super) calibrate_weights: bool,
    pub(super) packed_step_ok: bool,
}

impl TableStepMeta {
    pub(super) fn for_table(
        table_plan: &ApplyCalibrationTablePlan,
        loaded_table: &LoadedCalibrationTable,
        writes_corrected: bool,
        trial: bool,
        forward_model: bool,
        single_dish_solve: bool,
    ) -> Self {
        let subtype = table_plan.summary.table_subtype.as_str();
        let is_spline = subtype == "GSPLINE";
        let is_tsys = subtype == "B TSYS";
        let is_sky = crate::sd_solver::is_sky_subtype(subtype);
        let is_x_mueller = subtype == "X Mueller";
        let is_bandpass = is_tsys || matches!(subtype, "B Jones" | "BPOLY");
        let is_epower_curve = subtype == "EPowerCurve";
        let position_angle = subtype == "PosAng Jones";
        let channelized_polarization = polarization::JonesMatrix::is_channelized(subtype)
            || matches!(subtype, "Xf Jones" | "Xfparang Jones" | "GlinXphf Jones")
            || position_angle;
        let bounded_frequency_cache = is_tsys
            || is_sky
            || channelized_polarization
            || is_spline
            || matches!(subtype, "Mf Mueller" | "TfOpac" | additive::SUBTYPE);
        let resample_frequency =
            is_bandpass || is_sky || channelized_polarization || subtype == "TfOpac";
        let first_receptor_only_subtype = is_bandpass
            || subtype == "G EVLASWPOW"
            || polarization::is_cross_hand_phase(subtype)
            || matches!(subtype, "GSPLINE" | "GlinXph Jones" | "GlinXphf Jones")
            || (subtype == "G Jones"
                && table_plan.summary.keywords.casa_version.as_deref()
                    != Some(crate::constants::LEGACY_NATIVE_G_VERSION));
        let ordered_tsys = is_tsys && single_dish_solve;
        let ordered_gains = ordered_tsys
            || (!forward_model
                && table_plan.spec.callibrary.is_some()
                && matches!(subtype, "B Jones" | "G Jones" | "T Jones"));
        let calibrate_weights = !trial
            && writes_corrected
            && table_plan.calwt
            && loaded_table.supports_calwt
            && subtype != "TfOpac";
        let pol_matrix = polarization::JonesMatrix::from_subtype(subtype);
        let is_ionosphere = loaded_table.ionosphere.is_some();
        let packed_step_ok = !is_x_mueller && !loaded_table.baseline && !ordered_gains;
        Self {
            is_spline,
            is_tsys,
            is_sky,
            is_x_mueller,
            is_bandpass,
            is_epower_curve,
            position_angle,
            pol_matrix,
            is_ionosphere,
            bounded_frequency_cache,
            resample_frequency,
            first_receptor_only_subtype,
            ordered_tsys,
            ordered_gains,
            calibrate_weights,
            packed_step_ok,
        }
    }

    pub(super) fn first_receptor_only(self, corr_len: usize) -> bool {
        self.first_receptor_only_subtype && corr_len == 1
    }
}

pub(super) fn build_step_meta(
    plan: &ApplyPlan,
    chain: &ApplyChain,
    trial: bool,
    forward_model: bool,
) -> Vec<TableStepMeta> {
    plan.calibration_tables
        .iter()
        .zip(&chain.tables)
        .map(|(tp, lt)| {
            TableStepMeta::for_table(
                tp,
                lt,
                plan.apply_mode.writes_corrected_data(),
                trial,
                forward_model,
                chain.single_dish_solve,
            )
        })
        .collect()
}

pub(super) fn resolve_table_header(
    table_index: usize,
    row: &ApplyRowPlan,
    table_plan: &ApplyCalibrationTablePlan,
    chain: &ApplyChain,
    data_freqs_hz: &[f64],
    is_spline: bool,
) -> (i32, usize, i32, f64) {
    let &(cal_spw_id, cal_spw_idx) = chain.table_spw_maps[table_index]
        .get(&row.data_spw_id)
        .expect("planner guarantees spw mapping for selected rows");
    let cal_spw = &table_plan.calibration_spectral_windows[cal_spw_idx];
    let mut field_id = chain.table_nearest_gainfields[table_index]
        .get(&row.field_id)
        .copied()
        .unwrap_or(-1);
    if let Some(library) = table_plan
        .spec
        .callibrary
        .as_ref()
        .filter(|l| !l.field_map.is_empty())
    {
        field_id = usize::try_from(row.field_id)
            .ok()
            .and_then(|id| library.field_map.get(id))
            .copied()
            .unwrap_or(-1);
    }
    let field_id = if is_spline { row.field_id } else { field_id };
    let eval_freq = if is_spline {
        data_freqs_hz.iter().sum::<f64>() / data_freqs_hz.len() as f64
    } else {
        cal_spw_reference_frequency_hz(cal_spw)
    };
    (cal_spw_id, cal_spw_idx, field_id, eval_freq)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn lookup_with_geometry_cache(
    table_index: usize,
    field_id: i32,
    cal_spw_id: i32,
    antenna: i32,
    row: &ApplyRowPlan,
    scan: i32,
    data_spw: &crate::plan::SpectralWindowPlan,
    evaluation_frequency_hz: f64,
    bounded_frequency_cache: bool,
    table_plan: &ApplyCalibrationTablePlan,
    loaded_table: &LoadedCalibrationTable,
    cache: Option<&mut RowGeometryCache>,
) -> Result<Option<fields::GridAtTime>, ApplyExecutionError> {
    let mut key = calibration_lookup_key(
        table_index,
        field_id,
        cal_spw_id,
        antenna,
        row.time_seconds,
        table_plan.interp,
    );
    key.observation_id = row.observation_id;
    key.scan_number = scan;
    key.data_spw_id = row.data_spw_id;
    let calculate = || {
        fields::lookup(
            loaded_table,
            field_id,
            cal_spw_id,
            antenna,
            (row, scan),
            data_spw,
            evaluation_frequency_hz,
        )
    };
    if let Some(cache) = cache {
        cache.calibration_lookup(
            key,
            bounded_frequency_cache.then(|| row.time_seconds.to_bits()),
            calculate,
        )
    } else {
        calculate()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct ChunkKey {
    data_desc_id: i32,
    data_spw_id: i32,
    field_id: i32,
    observation_id: i32,
    calibration_observation_id: i32,
    scan_number: i32,
    time_bits: u64,
}

const MAX_CACHED_ANTENNA_ID: usize = 4096;
const MAX_TSYS_RECENT_ENTRIES: usize = 256;

struct CachedPreparedAntenna {
    grid: Arc<CalibrationGrid>,
    bandpass_power: Option<[f32; 2]>,
    materialized: Option<Arc<CalibrationGrid>>,
    gain_curve: Option<Option<FastReceptorGains>>,
    opacity: Option<f32>,
}

struct CachedAntenna {
    looked_up: Option<fields::GridAtTime>,
    prepared: Option<CachedPreparedAntenna>,
}

type TsysRecentEntry = (Arc<CalibrationGrid>, bool, [f32; 2]);

struct ChunkTableCache {
    header: Option<(i32, usize, i32, f64)>,
    cal_ref_freq_hz: f64,
    applies_chunk: bool,
    spw_available: bool,
    applicable_cursor: usize,
    unavailable_cursor: usize,
    last_row_index: usize,
    antennas: Vec<Option<CachedAntenna>>,
    tsys_recent: HashMap<(i32, i32), TsysRecentEntry>,
}

impl ChunkTableCache {
    /// Check membership in a sorted ascending row-index slice with an O(1)
    /// monotonic cursor, falling back to binary search for out-of-order rows.
    pub(super) fn contains_sorted_row(
        rows: &[usize],
        row_index: usize,
        cursor: &mut usize,
        last_row_index: usize,
    ) -> bool {
        if rows.is_empty() {
            return false;
        }
        if row_index < last_row_index || *cursor > rows.len() {
            return match rows.binary_search(&row_index) {
                Ok(pos) => {
                    *cursor = pos;
                    true
                }
                Err(pos) => {
                    *cursor = pos;
                    false
                }
            };
        }
        let mut steps = 0usize;
        while *cursor < rows.len() && rows[*cursor] < row_index {
            *cursor += 1;
            steps += 1;
            if steps == 8 {
                let tail = &rows[*cursor..];
                return match tail.binary_search(&row_index) {
                    Ok(rel) => {
                        *cursor += rel;
                        true
                    }
                    Err(rel) => {
                        *cursor += rel;
                        false
                    }
                };
            }
        }
        *cursor < rows.len() && rows[*cursor] == row_index
    }
}

pub(crate) struct ChunkContext {
    key: Option<ChunkKey>,
    pub(super) data_spw_idx: Option<usize>,
    tables: Vec<ChunkTableCache>,
}

impl ChunkContext {
    pub(crate) fn new(table_count: usize) -> Self {
        Self {
            key: None,
            data_spw_idx: None,
            tables: (0..table_count)
                .map(|_| ChunkTableCache {
                    header: None,
                    cal_ref_freq_hz: 0.0,
                    applies_chunk: false,
                    spw_available: false,
                    applicable_cursor: 0,
                    unavailable_cursor: 0,
                    last_row_index: 0,
                    antennas: Vec::new(),
                    tsys_recent: HashMap::new(),
                })
                .collect(),
        }
    }

    pub(super) fn antenna_missing(&self, table_index: usize, ant_id: i32) -> bool {
        usize::try_from(ant_id)
            .ok()
            .filter(|&i| i < MAX_CACHED_ANTENNA_ID)
            .and_then(|i| self.tables[table_index].antennas.get(i)?.as_ref())
            .is_some_and(|e| e.looked_up.is_none())
    }

    pub(super) fn table_header(&self, table_index: usize) -> Option<(i32, usize, i32, f64)> {
        self.tables.get(table_index).and_then(|t| t.header)
    }

    pub(super) fn prepare_row(
        &mut self,
        row: &ApplyRowPlan,
        plan: &ApplyPlan,
        chain: &ApplyChain,
        step_meta: &[TableStepMeta],
    ) {
        let key = ChunkKey {
            data_desc_id: row.data_desc_id,
            data_spw_id: row.data_spw_id,
            field_id: row.field_id,
            observation_id: row.observation_id,
            calibration_observation_id: row.calibration_observation_id,
            scan_number: row.scan_number,
            time_bits: row.time_seconds.to_bits(),
        };
        if self.key == Some(key) {
            return;
        }
        self.key = Some(key);
        let data_spw_idx = chain.data_spw_indices.get(&row.data_spw_id).copied();
        self.data_spw_idx = data_spw_idx;
        let data_freqs = data_spw_idx.map_or(&[][..], |i| {
            plan.measurement_set_spectral_windows[i]
                .channel_frequencies_hz
                .as_slice()
        });
        for (ti, tc) in self.tables.iter_mut().enumerate() {
            tc.antennas.clear();
            let tp = &plan.calibration_tables[ti];
            let lt = &chain.tables[ti];
            tc.applies_chunk = tp.spec.apply_to.matches(row)
                && tp.spec.callibrary.as_ref().is_none_or(|lib| {
                    lib.observation_map.covers(row.calibration_observation_id)
                        && lib.scan_map.covers(row.scan_number)
                        && (lib.field_map.is_empty()
                            || usize::try_from(row.field_id)
                                .is_ok_and(|id| id < lib.field_map.len()))
                });
            tc.spw_available = availability::table_spw_available(row.data_spw_id, tp);
            if let Some(&(cal_spw_id, cal_spw_idx)) = chain.table_spw_maps[ti].get(&row.data_spw_id)
            {
                let cal_spw = &tp.calibration_spectral_windows[cal_spw_idx];
                let (_, _, field_id, eval_freq) =
                    resolve_table_header(ti, row, tp, chain, data_freqs, step_meta[ti].is_spline);
                tc.header = Some((cal_spw_id, cal_spw_idx, field_id, eval_freq));
                tc.cal_ref_freq_hz = delay_reference_frequency(cal_spw, tp, lt);
            } else {
                tc.header = None;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn lookup_antenna(
        &mut self,
        table_index: usize,
        antenna: i32,
        row: &ApplyRowPlan,
        scan: i32,
        data_spw: &crate::plan::SpectralWindowPlan,
        cal_spw_id: i32,
        field_id: i32,
        evaluation_frequency_hz: f64,
        bounded_frequency_cache: bool,
        table_plan: &ApplyCalibrationTablePlan,
        loaded_table: &LoadedCalibrationTable,
        cache: Option<&mut RowGeometryCache>,
    ) -> Result<Option<fields::GridAtTime>, ApplyExecutionError> {
        let Ok(ant_idx) = usize::try_from(antenna) else {
            return lookup_with_geometry_cache(
                table_index,
                field_id,
                cal_spw_id,
                antenna,
                row,
                scan,
                data_spw,
                evaluation_frequency_hz,
                bounded_frequency_cache,
                table_plan,
                loaded_table,
                cache,
            );
        };
        if ant_idx >= MAX_CACHED_ANTENNA_ID {
            return lookup_with_geometry_cache(
                table_index,
                field_id,
                cal_spw_id,
                antenna,
                row,
                scan,
                data_spw,
                evaluation_frequency_hz,
                bounded_frequency_cache,
                table_plan,
                loaded_table,
                cache,
            );
        }
        let tc = &mut self.tables[table_index];
        if tc.antennas.len() <= ant_idx {
            tc.antennas.resize_with(ant_idx + 1, || None);
        }
        if let Some(entry) = &tc.antennas[ant_idx] {
            return Ok(entry.looked_up.clone());
        }
        let looked_up = lookup_with_geometry_cache(
            table_index,
            field_id,
            cal_spw_id,
            antenna,
            row,
            scan,
            data_spw,
            evaluation_frequency_hz,
            bounded_frequency_cache,
            table_plan,
            loaded_table,
            cache,
        )?;
        tc.antennas[ant_idx] = Some(CachedAntenna {
            looked_up: looked_up.clone(),
            prepared: None,
        });
        Ok(looked_up)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_antenna(
        &mut self,
        table_index: usize,
        ant_id: i32,
        row: &ApplyRowPlan,
        data_spw: &crate::plan::SpectralWindowPlan,
        cal_spw: &crate::plan::SpectralWindowPlan,
        table_plan: &ApplyCalibrationTablePlan,
        loaded_table: &LoadedCalibrationTable,
        meta: TableStepMeta,
        cache: &mut RowGeometryCache,
    ) -> Result<Option<PreparedAntennaHandle>, ApplyExecutionError> {
        let Some((cal_spw_id, _, field_id, eval_freq)) = self.tables[table_index].header else {
            return Ok(None);
        };
        let cal_ref_freq = self.tables[table_index].cal_ref_freq_hz;
        let Ok(idx) = usize::try_from(ant_id) else {
            return Ok(None);
        };
        if idx >= MAX_CACHED_ANTENNA_ID {
            return Ok(None);
        }
        let _ = self.lookup_antenna(
            table_index,
            ant_id,
            row,
            row.scan_number,
            data_spw,
            cal_spw_id,
            field_id,
            eval_freq,
            meta.bounded_frequency_cache,
            table_plan,
            loaded_table,
            Some(&mut *cache),
        )?;
        let slot = self.tables[table_index].antennas[idx]
            .as_mut()
            .expect("just inserted");
        let Some(raw) = slot.looked_up.as_ref() else {
            return Ok(None);
        };
        if slot.prepared.is_none() {
            let bandpass_power = (meta.is_bandpass && !meta.is_tsys && meta.calibrate_weights)
                .then(|| match raw.grid.as_ref() {
                    CalibrationGrid::Complex(g) => Some([bp_mean_power(g, 0), bp_mean_power(g, 1)]),
                    _ => None,
                })
                .flatten();
            let grid = if meta.resample_frequency {
                bandpass::prepare(
                    Arc::clone(&raw.grid),
                    &cal_spw.channel_frequencies_hz,
                    data_spw,
                    Some(&mut *cache),
                    loaded_table,
                    meta.bounded_frequency_cache && raw.interpolated,
                    false,
                )?
            } else {
                Arc::clone(&raw.grid)
            };
            let (mut materialized, mut gain_curve, mut opacity) = (None, None, None);
            match grid.as_ref() {
                CalibrationGrid::Delay(_) | CalibrationGrid::Antpos(_) => {
                    materialized = Some(materialize_row_dependent_grid(
                        Arc::clone(&grid),
                        row.field_id,
                        ant_id,
                        row.time_seconds,
                        cal_ref_freq,
                        data_spw,
                        loaded_table,
                        Some(&mut *cache),
                    )?);
                }
                CalibrationGrid::GainCurve(gc) => {
                    gain_curve = Some(fast_gain_curve_values(
                        gc,
                        loaded_table.engine.as_deref(),
                        row.field_id,
                        ant_id,
                        row.time_seconds,
                        &loaded_table.path,
                        Some(&mut *cache),
                    )?);
                }
                CalibrationGrid::Opacity(op) => {
                    opacity = Some(fast_opacity_gain(
                        op,
                        loaded_table.engine.as_deref(),
                        row.field_id,
                        ant_id,
                        row.time_seconds,
                        &loaded_table.path,
                        Some(&mut *cache),
                    )?);
                }
                _ => {}
            }
            slot.prepared = Some(CachedPreparedAntenna {
                grid,
                bandpass_power,
                materialized,
                gain_curve,
                opacity,
            });
        }
        let p = slot.prepared.as_ref().expect("populated");
        Ok(Some((
            Arc::clone(&p.grid),
            p.bandpass_power,
            p.materialized.as_ref().map(Arc::clone),
            p.gain_curve,
            p.opacity,
        )))
    }

    pub(super) fn tsys_inv_mean(
        &mut self,
        table_index: usize,
        ant_id: i32,
        data_spw: &crate::plan::SpectralWindowPlan,
        grid: &Arc<CalibrationGrid>,
        ordered_tsys: bool,
    ) -> Option<[f32; 2]> {
        let CalibrationGrid::Complex(gain) = grid.as_ref() else {
            return None;
        };
        let tc = &mut self.tables[table_index];
        let key = (ant_id, data_spw.spw_id);
        if let Some((cached_grid, cached_ordered, values)) = tc.tsys_recent.get(&key)
            && *cached_ordered == ordered_tsys
            && Arc::ptr_eq(cached_grid, grid)
        {
            return Some(*values);
        }
        let channels = DataChannelGrid::all(&data_spw.channel_frequencies_hz);
        let values = bandpass::inverse_mean_tsys_receptors(gain, channels, ordered_tsys);
        if tc.tsys_recent.len() >= MAX_TSYS_RECENT_ENTRIES && !tc.tsys_recent.contains_key(&key) {
            tc.tsys_recent.clear();
        }
        tc.tsys_recent
            .insert(key, (Arc::clone(grid), ordered_tsys, values));
        Some(values)
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_fast_pair<const FORWARD: bool>(
        &mut self,
        table_index: usize,
        row: &ApplyRowPlan,
        corr_types: &[i32],
        data_spw: &crate::plan::SpectralWindowPlan,
        table_plan: &ApplyCalibrationTablePlan,
        loaded_table: &LoadedCalibrationTable,
        meta: TableStepMeta,
        cache: &mut RowGeometryCache,
    ) -> Result<FastStepOutcome, ApplyExecutionError> {
        if FORWARD && meta.calibrate_weights {
            return Ok(FastStepOutcome::Fallback);
        }
        let Some((_, cal_spw_idx, _, _)) = self.tables[table_index].header else {
            return Ok(FastStepOutcome::Fallback);
        };
        let cal_spw = &table_plan.calibration_spectral_windows[cal_spw_idx];
        let a1 = self.prepare_antenna(
            table_index,
            row.antenna1,
            row,
            data_spw,
            cal_spw,
            table_plan,
            loaded_table,
            meta,
            cache,
        )?;
        let a2 = self.prepare_antenna(
            table_index,
            row.antenna2,
            row,
            data_spw,
            cal_spw,
            table_plan,
            loaded_table,
            meta,
            cache,
        )?;
        let (Some(a1), Some(a2)) = (a1, a2) else {
            let miss = |id| {
                usize::try_from(id)
                    .ok()
                    .filter(|&i| i < MAX_CACHED_ANTENNA_ID)
                    .and_then(|i| self.tables[table_index].antennas.get(i)?.as_ref())
                    .is_some_and(|e| e.looked_up.is_none())
            };
            return Ok(if miss(row.antenna1) || miss(row.antenna2) {
                FastStepOutcome::MissingAntenna
            } else {
                FastStepOutcome::Fallback
            });
        };
        let mut wf = None;
        let pair = match (a1.0.as_ref(), a2.0.as_ref()) {
            (CalibrationGrid::Complex(c1), CalibrationGrid::Complex(c2)) => {
                if meta.calibrate_weights {
                    if let (Some(p1), Some(p2)) = (a1.1, a2.1) {
                        wf = Some(corr_factors(corr_types, row.data_desc_id, |r0, r1| {
                            p1[r0] * p2[r1]
                        })?);
                    } else if !meta.is_bandpass && c1.channel_count == 1 && c2.channel_count == 1 {
                        wf = Some(corr_factors(corr_types, row.data_desc_id, |r0, r1| {
                            let r0 = r0.min(c1.receptor_count.saturating_sub(1));
                            let r1 = r1.min(c2.receptor_count.saturating_sub(1));
                            let (l, li) = correcting_gain(c1.value_at(r0, 0), c1.flag_at(r0, 0));
                            let (r, ri) = correcting_gain(c2.value_at(r1, 0), c2.flag_at(r1, 0));
                            if meta.is_epower_curve && (li || ri) {
                                0.0
                            } else {
                                l.norm_sqr() * r.norm_sqr()
                            }
                        })?);
                    } else {
                        return Ok(FastStepOutcome::Fallback);
                    }
                }
                FastGainPair::Complex(a1.0, a2.0)
            }
            (CalibrationGrid::SwitchedPower(s1), CalibrationGrid::SwitchedPower(s2)) => {
                if meta.calibrate_weights {
                    wf = Some(corr_factors(corr_types, row.data_desc_id, |r0, r1| {
                        s1.weight_scale(r0) * s2.weight_scale(r1)
                    })?);
                }
                FastGainPair::SwitchedPower {
                    ant1: [s1.sample(0), s1.sample(1)],
                    ant2: [s2.sample(0), s2.sample(1)],
                }
            }
            (CalibrationGrid::GainCurve(_), CalibrationGrid::GainCurve(_)) => {
                if FORWARD {
                    return Ok(FastStepOutcome::Fallback);
                }
                let (Some(Some(g1)), Some(Some(g2))) = (a1.3, a2.3) else {
                    return Ok(FastStepOutcome::Fallback);
                };
                if meta.calibrate_weights {
                    wf = Some(corr_factors(corr_types, row.data_desc_id, |r0, r1| {
                        let (v1, _) = g1.correcting_value(r0);
                        let (v2, _) = g2.correcting_value(r1);
                        v1 * v1 * v2 * v2
                    })?);
                }
                FastGainPair::GainCurve { ant1: g1, ant2: g2 }
            }
            (CalibrationGrid::Opacity(o1), CalibrationGrid::Opacity(o2)) => {
                if FORWARD {
                    return Ok(FastStepOutcome::Fallback);
                }
                let (Some(v1), Some(v2)) = (a1.4, a2.4) else {
                    return Ok(FastStepOutcome::Fallback);
                };
                let (g1, f1) = correcting_gain(Complex32::new(v1, 0.), o1.flagged);
                let (g2, f2) = correcting_gain(Complex32::new(v2, 0.), o2.flagged);
                let denom = g1 * g2;
                if meta.calibrate_weights {
                    wf = Some([denom.norm_sqr(); FAST_GAIN_RECEPTOR_LIMIT]);
                }
                FastGainPair::Opacity {
                    denom,
                    flagged: f1 || f2,
                }
            }
            (CalibrationGrid::Delay(_), CalibrationGrid::Delay(_))
            | (CalibrationGrid::Antpos(_), CalibrationGrid::Antpos(_)) => {
                let (Some(m1), Some(m2)) = (a1.2, a2.2) else {
                    return Ok(FastStepOutcome::Fallback);
                };
                FastGainPair::Complex(m1, m2)
            }
            _ => return Ok(FastStepOutcome::Fallback),
        };
        Ok(FastStepOutcome::Pair(pair, wf))
    }
}

type PreparedAntennaHandle = (
    Arc<CalibrationGrid>,
    Option<[f32; 2]>,
    Option<Arc<CalibrationGrid>>,
    Option<Option<FastReceptorGains>>,
    Option<f32>,
);

enum FastStepOutcome {
    Pair(FastGainPair, Option<[f32; FAST_GAIN_RECEPTOR_LIMIT]>),
    MissingAntenna,
    Fallback,
}

fn bp_mean_power(grid: &GainGrid, receptor: usize) -> f32 {
    let receptor = receptor.min(grid.receptor_count.saturating_sub(1));
    let (mut total, mut count) = (0.0_f32, 0);
    for ch in 0..grid.channel_count {
        if !grid.flag_at(receptor, ch) {
            let amp = grid.value_at(receptor, ch).norm();
            total += amp * amp;
            count += 1;
        }
    }
    if count == 0 {
        1.0
    } else {
        let rms = (total / count as f32).sqrt();
        rms * rms
    }
}

fn corr_factors(
    corr_types: &[i32],
    data_desc_id: i32,
    f: impl Fn(usize, usize) -> f32,
) -> Result<[f32; FAST_GAIN_RECEPTOR_LIMIT], ApplyExecutionError> {
    let mut out = [1.0_f32; FAST_GAIN_RECEPTOR_LIMIT];
    for (i, &code) in corr_types.iter().enumerate() {
        let (r0, r1) = correlation_receptors(code).ok_or_else(|| {
            ApplyExecutionError::UnsupportedCorrelationLayout {
                data_desc_id,
                correlation_types: corr_types
                    .iter()
                    .map(|c| stokes_name(*c).to_string())
                    .collect(),
            }
        })?;
        out[i] = f(r0, r1);
    }
    Ok(out)
}

fn bandpass_corr_factors(
    corr_types: &[i32],
    data_desc_id: i32,
    f: impl Fn(usize, usize) -> f32,
) -> Result<[f32; FAST_GAIN_RECEPTOR_LIMIT], ApplyExecutionError> {
    let mut out = [1.0_f32; FAST_GAIN_RECEPTOR_LIMIT];
    for (i, slot) in out.iter_mut().enumerate().take(corr_types.len()) {
        let (r0, r1) = bandpass::receptors(corr_types, i).ok_or_else(|| {
            ApplyExecutionError::UnsupportedCorrelationLayout {
                data_desc_id,
                correlation_types: corr_types
                    .iter()
                    .map(|c| stokes_name(*c).to_string())
                    .collect(),
            }
        })?;
        *slot = f(r0, r1);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_packed_row_in_place(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    weight_slice: Option<&mut [f32]>,
    mut ws_slice: Option<&mut [f32]>,
    has_weight_spectrum: bool,
    has_sigma_spectrum: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    step_meta: &[TableStepMeta],
    cache: &mut RowGeometryCache,
    scratch: &mut RowScratch,
    chunk: &mut ChunkContext,
) -> Result<(usize, bool), ApplyExecutionError> {
    let any_calwt = row_uses_calwt(plan, chain, false);
    if chain.steps.is_empty() && !any_calwt {
        return Ok((0, false));
    }
    let n_corr = corr_types.len();
    let n_chan = data_slice.len() / n_corr;
    chunk.prepare_row(row, plan, chain, step_meta);
    let calwt_mode = if any_calwt && has_weight_spectrum {
        PackedCalwtMode::WithSpectrumSlice
    } else {
        PackedCalwtMode::ScalarOnly
    };
    if !prepare_packed_steps::<false>(
        row,
        corr_types,
        flag_slice.is_some(),
        calwt_mode,
        plan,
        chain,
        step_meta,
        cache,
        scratch,
        chunk,
    )? {
        if any_calwt
            && has_weight_spectrum
            && !has_sigma_spectrum
            && let (Some(ws), Some(w)) = (ws_slice.as_deref_mut(), weight_slice.as_deref())
        {
            for ch in ws.chunks_exact_mut(n_corr) {
                ch.copy_from_slice(w);
            }
        }
        return apply_row_slice_via_scratch(
            row,
            corr_types,
            data_slice,
            flag_slice,
            weight_slice,
            ws_slice,
            has_weight_spectrum,
            plan,
            chain,
            Some(cache),
            scratch,
            Some(chunk),
            Some(step_meta),
        );
    }
    let has_per_channel_ws = scratch.packed_steps.iter().any(|step| {
        matches!(
            step,
            PackedStep::Tsys {
                calibrate_ws: true,
                ..
            }
        )
    });
    if any_calwt
        && has_weight_spectrum
        && !has_sigma_spectrum
        && has_per_channel_ws
        && let (Some(ws), Some(w)) = (ws_slice.as_deref_mut(), weight_slice.as_deref())
    {
        for ch in ws.chunks_exact_mut(n_corr) {
            ch.copy_from_slice(w);
        }
    }
    let newly_flagged = execute_packed_steps::<false>(
        row,
        corr_types,
        data_slice,
        flag_slice.as_deref_mut(),
        ws_slice.as_deref_mut(),
        plan,
        chain,
        cache,
        scratch,
        chunk,
    )?;
    if any_calwt && let Some(w_dst) = weight_slice {
        if let Some(ws) = ws_slice {
            if !has_sigma_spectrum && !has_per_channel_ws {
                let mut scaled = [0.0_f32; FAST_GAIN_RECEPTOR_LIMIT];
                for c in 0..n_corr {
                    let mut v = w_dst[c];
                    for f in &scratch.weight_factor_passes {
                        v *= f[c];
                    }
                    scaled[c] = v;
                }
                let row_weights = &scaled[..n_corr];
                for ch in ws.chunks_exact_mut(n_corr) {
                    ch.copy_from_slice(row_weights);
                }
                w_dst.copy_from_slice(row_weights);
            } else {
                let passes = scratch.weight_factor_passes.as_slice();
                match passes {
                    [] => {}
                    [f0] => {
                        for ch in ws.chunks_exact_mut(n_corr) {
                            for (c, slot) in ch.iter_mut().enumerate() {
                                *slot *= f0[c];
                            }
                        }
                    }
                    [f0, f1] => {
                        for ch in ws.chunks_exact_mut(n_corr) {
                            for (c, slot) in ch.iter_mut().enumerate() {
                                *slot = (*slot * f0[c]) * f1[c];
                            }
                        }
                    }
                    [f0, f1, f2] => {
                        for ch in ws.chunks_exact_mut(n_corr) {
                            for (c, slot) in ch.iter_mut().enumerate() {
                                *slot = ((*slot * f0[c]) * f1[c]) * f2[c];
                            }
                        }
                    }
                    _ => {
                        for ch in ws.chunks_exact_mut(n_corr) {
                            for (c, slot) in ch.iter_mut().enumerate() {
                                let mut v = *slot;
                                for f in passes {
                                    v *= f[c];
                                }
                                *slot = v;
                            }
                        }
                    }
                }
                finalize_calwt_weights_slice(
                    w_dst,
                    Some(ws),
                    n_corr,
                    n_chan,
                    &mut scratch.median_scratch,
                );
            }
        } else {
            for f in &scratch.weight_factor_passes {
                for (c, slot) in w_dst.iter_mut().enumerate() {
                    *slot *= f[c];
                }
            }
        }
    }
    let full = newly_flagged > 0 && flag_slice.as_deref().is_some_and(|s| s.iter().all(|&f| f));
    Ok((newly_flagged, full))
}

#[allow(clippy::too_many_arguments)]
fn apply_row_slice_via_scratch(
    row: &ApplyRowPlan,
    corr_types: &[i32],
    data_slice: &mut [Complex32],
    flag_slice: Option<&mut [bool]>,
    weight_slice: Option<&mut [f32]>,
    ws_slice: Option<&mut [f32]>,
    has_weight_spectrum: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    geometry_cache: Option<&mut RowGeometryCache>,
    scratch: &mut RowScratch,
    chunk: Option<&mut ChunkContext>,
    step_meta: Option<&[TableStepMeta]>,
) -> Result<(usize, bool), ApplyExecutionError> {
    let n_corr = corr_types.len();
    let n_chan = data_slice.len() / n_corr;
    let propagate_flags = plan.apply_mode.writes_flags();
    let any_calwt = row_uses_calwt(plan, chain, false);
    let corrected = take_reusable_2d(&mut scratch.corrected, [n_corr, n_chan], data_slice);
    let flags = if propagate_flags {
        let src = flag_slice
            .as_deref()
            .ok_or_else(|| missing_flag_error(row.row_index))?;
        take_reusable_2d(&mut scratch.flags, [n_corr, n_chan], src)
    } else {
        scratch.flags.take().unwrap_or_else(empty_flags)
    };
    let weight = if any_calwt {
        let src = weight_slice
            .as_deref()
            .ok_or_else(|| unsupported_shape("<measurement-set WEIGHT>", &[]))?;
        Some(take_reusable_1d(&mut scratch.weight, n_corr, src))
    } else {
        None
    };
    let weight_spectrum = if any_calwt && has_weight_spectrum {
        let src = ws_slice
            .as_deref()
            .ok_or_else(|| unsupported_shape("<measurement-set WEIGHT_SPECTRUM>", &[]))?;
        Some(take_reusable_2d(
            &mut scratch.weight_spectrum,
            [n_corr, n_chan],
            src,
        ))
    } else {
        None
    };
    let (result, unchanged_flags) = apply_row_all_channels_core(
        row,
        OwnedRowBuffers {
            corrected,
            flags,
            weight,
            weight_spectrum,
            had_flags: propagate_flags,
        },
        None,
        RowApplyFlags {
            correlation_types: corr_types,
            channel_grid: None,
            forward_model: false,
            skip_unavailable_terms: false,
            trial: false,
            parang_calwt: false,
            weight_factors_only: false,
            has_weight_spectrum,
            return_unchanged_flags: true,
        },
        plan,
        chain,
        geometry_cache,
        None,
        None,
        Some(scratch),
        chunk,
        step_meta,
        None,
    )?;
    let ArrayValue::Complex32(corrected) = result.corrected_data else {
        unreachable!()
    };
    if plan.apply_mode.writes_corrected_data() {
        data_slice.copy_from_slice(corrected.as_slice_memory_order().expect("fortran slice"));
    }
    scratch.corrected = Some(corrected);
    if let Some(ArrayValue::Bool(flags)) = result.updated_flags.or(unchanged_flags) {
        if propagate_flags
            && let Some(dst) = flag_slice
            && result.newly_flagged_samples > 0
        {
            dst.copy_from_slice(flags.as_slice_memory_order().expect("fortran slice"));
        }
        scratch.flags = Some(flags);
    }
    if let Some(ArrayValue::Float32(w)) = result.updated_weight {
        if let Some(dst) = weight_slice {
            dst.copy_from_slice(w.as_slice_memory_order().expect("weight slice"));
        }
        scratch.weight = Some(w);
    }
    if let Some(ArrayValue::Float32(ws)) = result.updated_weight_spectrum {
        if let Some(dst) = ws_slice {
            dst.copy_from_slice(ws.as_slice_memory_order().expect("fortran slice"));
        }
        scratch.weight_spectrum = Some(ws);
    }
    Ok((
        result.newly_flagged_samples,
        result.row_became_fully_flagged,
    ))
}

fn take_reusable_2d<T: Copy>(
    slot: &mut Option<ArrayD<T>>,
    shape: [usize; 2],
    src: &[T],
) -> ArrayD<T> {
    if let Some(mut existing) = slot.take()
        && fortran_2d_shape(&existing) == Some(shape)
        && let Some(dst) = existing.as_slice_memory_order_mut()
    {
        dst.copy_from_slice(src);
        return existing;
    }
    ArrayD::from_shape_vec(IxDyn(&shape).f(), src.to_vec()).expect("reusable 2d shape matches")
}

fn take_reusable_1d<T: Copy>(slot: &mut Option<ArrayD<T>>, len: usize, src: &[T]) -> ArrayD<T> {
    if let Some(mut existing) = slot.take()
        && existing.shape() == [len]
        && let Some(dst) = existing.as_slice_memory_order_mut()
    {
        dst.copy_from_slice(src);
        return existing;
    }
    ArrayD::from_shape_vec(IxDyn(&[len]).f(), src.to_vec()).expect("reusable 1d shape matches")
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_row_prefetched_owned(
    row: &ApplyRowPlan,
    correlation_types: &[i32],
    inputs: PrefetchedExecutionRowInputs,
    has_weight_spectrum: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    mut geometry_cache: Option<&mut RowGeometryCache>,
    compute_profile: Option<&mut ApplyRowComputeProfile>,
    activity: Option<&mut ToolApplyActivity>,
    mut scratch: Option<&mut RowScratch>,
    mut chunk: Option<&mut ChunkContext>,
    step_meta: Option<&[TableStepMeta]>,
) -> Result<(ExecutionRowResult, Option<ArrayValue>), ApplyExecutionError> {
    if inputs.trial || plan.channel_selections.contains_key(&row.data_spw_id) {
        let result = apply_row(
            row,
            ExecutionRowInputs {
                correlation_types,
                data: &inputs.data,
                original_flags: inputs.original_flags.as_ref(),
                original_weight: inputs.original_weight.as_ref(),
                original_weight_spectrum: inputs.original_weight_spectrum.as_ref(),
                has_weight_spectrum,
                preserved_corrected_data: inputs.preserved_corrected_data.as_ref(),
                preserved_weight_spectrum: inputs.preserved_weight_spectrum.as_ref(),
                channel_grid: None,
                forward_model: false,
                skip_unavailable_terms: false,
                trial: inputs.trial,
                parang_calwt: inputs.parang_calwt,
                weight_factors_only: false,
            },
            plan,
            chain,
            geometry_cache,
            compute_profile,
            activity,
        )?;
        return Ok((result, inputs.original_flags));
    }
    let setup_started_at = compute_profile.as_ref().map(|_| Instant::now());
    let ArrayValue::Complex32(data) = inputs.data else {
        return Err(unsupported_shape(
            "<measurement-set DATA>",
            inputs.data.shape(),
        ));
    };
    let flag_array = match inputs.original_flags {
        Some(ArrayValue::Bool(flag_array)) => Some(flag_array),
        Some(other) => return Err(unsupported_shape("<measurement-set FLAG>", other.shape())),
        None => None,
    };
    validate_row_shape(row, &data, flag_array.as_ref(), correlation_types)?;
    let propagate_flags = plan.apply_mode.writes_flags() || activity.is_some();
    let any_calwt = row_uses_calwt(plan, chain, inputs.parang_calwt);
    if chain.steps.is_empty() && !any_calwt && activity.is_none() {
        return Ok((
            passthrough_row_result(ArrayValue::Complex32(data)),
            flag_array.map(ArrayValue::Bool),
        ));
    }
    let flags = if propagate_flags {
        flag_array.ok_or_else(|| missing_flag_error(row.row_index))?
    } else {
        empty_flags()
    };
    let weight = match inputs.original_weight {
        Some(ArrayValue::Float32(weight)) => Some(weight),
        Some(other) => return Err(unsupported_shape("<measurement-set WEIGHT>", other.shape())),
        None => None,
    };
    let weight_spectrum = if any_calwt {
        prepare_calwt_weight_spectrum(
            &data,
            correlation_types.len(),
            weight.as_ref(),
            inputs.original_weight_spectrum.map(WsInput::Owned),
            has_weight_spectrum,
            false,
        )?
    } else {
        None
    };
    let mut data = data;
    let mut flags = flags;
    let mut weight = weight;
    let mut weight_spectrum = weight_spectrum;
    if !inputs.parang_calwt
        && activity.is_none()
        && compute_profile.is_none()
        && let (Some(cache), Some(scratch), Some(chunk), Some(step_meta)) = (
            geometry_cache.as_deref_mut(),
            scratch.as_deref_mut(),
            chunk.as_deref_mut(),
            step_meta,
        )
        && chain_eligible_for_packed(correlation_types.len(), chain, step_meta)
        && fortran_2d_shape(&data).is_some()
        && (!propagate_flags || fortran_2d_shape(&flags).is_some())
        && (!any_calwt
            || weight
                .as_ref()
                .is_some_and(|w| w.as_slice_memory_order().is_some()))
        && (!(any_calwt && has_weight_spectrum)
            || weight_spectrum
                .as_ref()
                .is_some_and(|ws| fortran_2d_shape(ws).is_some()))
    {
        let data_slice = data.as_slice_memory_order_mut().expect("fortran data");
        let flag_slice =
            propagate_flags.then(|| flags.as_slice_memory_order_mut().expect("fortran flags"));
        let weight_slice = weight
            .as_mut()
            .map(|w| w.as_slice_memory_order_mut().expect("weight slice"));
        let ws_slice = weight_spectrum
            .as_mut()
            .map(|ws| ws.as_slice_memory_order_mut().expect("fortran ws"));
        let (newly_flagged_samples, row_became_fully_flagged) = apply_packed_row_in_place(
            row,
            correlation_types,
            data_slice,
            flag_slice,
            weight_slice,
            ws_slice,
            has_weight_spectrum,
            true,
            plan,
            chain,
            step_meta,
            cache,
            scratch,
            chunk,
        )?;
        let flags_changed = newly_flagged_samples > 0;
        let (updated_flags, unchanged_flags) = if plan.apply_mode.writes_flags() && flags_changed {
            (Some(ArrayValue::Bool(flags)), None)
        } else if propagate_flags {
            (None, Some(ArrayValue::Bool(flags)))
        } else {
            (None, None)
        };
        return Ok((
            ExecutionRowResult {
                corrected_data: ArrayValue::Complex32(data),
                updated_flags,
                updated_weight: any_calwt
                    .then(|| ArrayValue::Float32(weight.expect("calwt weight"))),
                updated_weight_spectrum: weight_spectrum.map(ArrayValue::Float32),
                newly_flagged_samples,
                row_became_fully_flagged,
            },
            unchanged_flags,
        ));
    }
    apply_row_all_channels_core(
        row,
        OwnedRowBuffers {
            corrected: data,
            flags,
            weight,
            weight_spectrum,
            had_flags: propagate_flags,
        },
        None,
        RowApplyFlags {
            correlation_types,
            channel_grid: None,
            forward_model: false,
            skip_unavailable_terms: false,
            trial: false,
            parang_calwt: inputs.parang_calwt,
            weight_factors_only: false,
            has_weight_spectrum,
            return_unchanged_flags: true,
        },
        plan,
        chain,
        geometry_cache,
        compute_profile,
        activity,
        scratch,
        chunk,
        step_meta,
        setup_started_at,
    )
}

pub(super) fn split_mut_ranges<'a, T>(
    mut slice: &'a mut [T],
    ranges: &[std::ops::Range<usize>],
) -> Vec<&'a mut [T]> {
    let mut out = Vec::with_capacity(ranges.len());
    let mut cursor = 0;
    for range in ranges {
        let (_, rest) = slice.split_at_mut(range.start - cursor);
        let (chunk, tail) = rest.split_at_mut(range.end - range.start);
        out.push(chunk);
        slice = tail;
        cursor = range.end;
    }
    out
}

pub(super) fn build_balanced_chunk_ranges(
    rows: &[ApplyRowPlan],
    num_threads: usize,
) -> Vec<std::ops::Range<usize>> {
    build_balanced_chunk_ranges_impl(rows.len(), num_threads, |i| {
        let r = &rows[i];
        (r.time_seconds.to_bits(), r.data_spw_id, r.field_id)
    })
}

pub(super) fn build_balanced_chunk_ranges_refs(
    rows: &[&ApplyRowPlan],
    num_threads: usize,
) -> Vec<std::ops::Range<usize>> {
    build_balanced_chunk_ranges_impl(rows.len(), num_threads, |i| {
        let r = rows[i];
        (r.time_seconds.to_bits(), r.data_spw_id, r.field_id)
    })
}

pub(super) fn build_balanced_chunk_ranges_impl(
    len: usize,
    num_threads: usize,
    key_at: impl Fn(usize) -> (u64, i32, i32),
) -> Vec<std::ops::Range<usize>> {
    if len == 0 {
        return Vec::new();
    }
    let threads = num_threads.max(1);
    let coalesce_limit = len.div_ceil(threads * 3).clamp(384, 2048);
    let split_limit = coalesce_limit.max(512);
    let target = len.div_ceil(threads * 2).clamp(256, 1024);
    let mut ranges = Vec::new();
    let mut start = 0;
    while start < len {
        let key = key_at(start);
        let mut end = start + 1;
        while end < len && key_at(end) == key {
            end += 1;
        }
        if end - start > split_limit {
            let mut pos = start;
            while pos < end {
                let next = (pos + target).min(end);
                ranges.push(pos..next);
                pos = next;
            }
            start = end;
            continue;
        }
        while end < len {
            let next_key = key_at(end);
            let mut next_end = end + 1;
            while next_end < len && key_at(next_end) == next_key {
                next_end += 1;
            }
            if next_end - start > coalesce_limit {
                break;
            }
            end = next_end;
        }
        ranges.push(start..end);
        start = end;
    }
    ranges
}

pub(super) fn unpack_fortran_3d<T>(
    array: ArrayD<T>,
    expected_rows: usize,
) -> Option<([usize; 2], Vec<T>)> {
    let &[c, ch, r] = array.shape() else {
        return None;
    };
    if c == 0 || ch == 0 || r != expected_rows {
        return None;
    }
    let strides = array.strides();
    let f_order = (c == 1 || strides[0] == 1)
        && (ch == 1 || strides[1] == c as isize)
        && (r == 1 || strides[2] == (c * ch) as isize);
    if !f_order {
        return None;
    }
    let (vec, offset) = array.into_raw_vec_and_offset();
    (offset == Some(0) && vec.len() == c * ch * r).then_some(([c, ch], vec))
}

pub(super) fn unpack_data_to_complex32(
    value: ArrayValue,
    expected_rows: usize,
) -> Option<([usize; 2], Vec<Complex32>)> {
    match value {
        ArrayValue::Complex32(arr) => unpack_fortran_3d(arr, expected_rows),
        ArrayValue::Float32(arr) => {
            let (shape, vals) = unpack_fortran_3d(arr, expected_rows)?;
            Some((
                shape,
                vals.into_iter().map(|v| Complex32::new(v, 0.0)).collect(),
            ))
        }
        _ => None,
    }
}

pub(super) fn pack_sigma_1d_to_weights(
    cells: Vec<Option<ArrayValue>>,
    n_corr: usize,
) -> Option<Vec<f32>> {
    let mut out = Vec::with_capacity(cells.len() * n_corr);
    for cell in cells {
        let Some(ArrayValue::Float32(arr)) = cell else {
            return None;
        };
        if arr.shape() != [n_corr] {
            return None;
        }
        let slice = arr.as_slice_memory_order()?;
        for &sigma in slice {
            out.push(if sigma > 0.0 {
                1.0 / (sigma * sigma)
            } else {
                0.0
            });
        }
    }
    Some(out)
}

#[cfg(test)]
mod sd_tests;
#[cfg(test)]
mod tests;
