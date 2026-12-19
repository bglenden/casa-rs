// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn apply_row_all_channels(
    row: &ApplyRowPlan,
    inputs: ExecutionRowInputs<'_>,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    geometry_cache: Option<&mut RowGeometryCache>,
    compute_profile: Option<&mut ApplyRowComputeProfile>,
    activity: Option<&mut ToolApplyActivity>,
) -> Result<ExecutionRowResult, ApplyExecutionError> {
    let setup_started_at = compute_profile.as_ref().map(|_| Instant::now());
    let ArrayValue::Complex32(data) = inputs.data else {
        return Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set DATA>".to_string(),
            shape: inputs.data.shape().to_vec(),
        });
    };
    let flag_array = match inputs.original_flags {
        Some(ArrayValue::Bool(flag_array)) => Some(flag_array),
        Some(other) => {
            return Err(ApplyExecutionError::UnsupportedParameterShape {
                path: "<measurement-set FLAG>".to_string(),
                shape: other.shape().to_vec(),
            });
        }
        None => None,
    };
    validate_row_shape(row, data, flag_array, inputs.correlation_types)?;
    let propagate_flags = plan.apply_mode.writes_flags() || activity.is_some();
    let any_calwt = row_uses_calwt(plan, chain, inputs.parang_calwt);
    if chain.steps.is_empty() && !any_calwt && activity.is_none() {
        return Ok(ExecutionRowResult {
            corrected_data: ArrayValue::Complex32(data.clone()),
            updated_flags: None,
            updated_weight: None,
            updated_weight_spectrum: None,
            newly_flagged_samples: 0,
            row_became_fully_flagged: false,
        });
    }
    let flags = if propagate_flags {
        flag_array
            .ok_or_else(|| missing_flag_error(row.row_index))?
            .clone()
    } else {
        ArrayD::from_elem(IxDyn(&[0]).f(), false)
    };
    let weight = match inputs.original_weight {
        Some(ArrayValue::Float32(weight)) => Some(weight.clone()),
        Some(other) => {
            return Err(ApplyExecutionError::UnsupportedParameterShape {
                path: "<measurement-set WEIGHT>".to_string(),
                shape: other.shape().to_vec(),
            });
        }
        None => None,
    };
    let weight_spectrum = if any_calwt {
        prepare_calwt_weight_spectrum(
            data,
            inputs.correlation_types.len(),
            weight.as_ref(),
            inputs.original_weight_spectrum,
            inputs.has_weight_spectrum,
            inputs.weight_factors_only,
        )?
    } else {
        None
    };
    let trial_backup = (inputs.trial && plan.apply_mode.writes_corrected_data()).then_some(data);
    let (result, _) = apply_row_all_channels_core(
        row,
        OwnedRowBuffers {
            corrected: data.clone(),
            flags,
            weight,
            weight_spectrum,
            had_flags: propagate_flags,
        },
        trial_backup,
        RowApplyFlags {
            correlation_types: inputs.correlation_types,
            channel_grid: inputs.channel_grid,
            forward_model: inputs.forward_model,
            skip_unavailable_terms: inputs.skip_unavailable_terms,
            trial: inputs.trial,
            parang_calwt: inputs.parang_calwt,
            weight_factors_only: inputs.weight_factors_only,
            has_weight_spectrum: inputs.has_weight_spectrum,
            return_unchanged_flags: false,
        },
        plan,
        chain,
        geometry_cache,
        compute_profile,
        activity,
        setup_started_at,
    )?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn apply_row_all_channels_core(
    row: &ApplyRowPlan,
    buffers: OwnedRowBuffers,
    trial_backup: Option<&ArrayD<Complex32>>,
    flags_cfg: RowApplyFlags<'_>,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    geometry_cache: Option<&mut RowGeometryCache>,
    mut compute_profile: Option<&mut ApplyRowComputeProfile>,
    mut activity: Option<&mut ToolApplyActivity>,
    setup_started_at: Option<Instant>,
) -> Result<(ExecutionRowResult, Option<ArrayValue>), ApplyExecutionError> {
    let OwnedRowBuffers {
        mut corrected,
        mut flags,
        mut weight,
        mut weight_spectrum,
        had_flags,
    } = buffers;
    let any_calwt = row_uses_calwt(plan, chain, flags_cfg.parang_calwt);
    let mut implicit_weight_spectrum = if any_calwt && !flags_cfg.has_weight_spectrum {
        weights::ImplicitWeights::new_uniform(flags_cfg.correlation_types.len())
    } else {
        weights::ImplicitWeights::None
    };
    let data_spw = chain
        .data_spw_indices
        .get(&row.data_spw_id)
        .map(|&index| &plan.measurement_set_spectral_windows[index])
        .expect("planner guarantees selected MS spectral windows");
    let data_channels = flags_cfg
        .channel_grid
        .unwrap_or_else(|| DataChannelGrid::all(&data_spw.channel_frequencies_hz));
    let propagate_flags = plan.apply_mode.writes_flags() || activity.is_some();
    if let Some(profile) = compute_profile.as_deref_mut() {
        profile.rows += 1;
        ApplyRowComputeProfile::add_elapsed(&mut profile.setup_ns, setup_started_at);
    }
    let mut newly_flagged_samples = 0;
    let initial_flags = activity
        .as_ref()
        .map_or(0, |_| flags.iter().filter(|flag| **flag).count());
    if let Some(activity) = activity.as_deref_mut() {
        activity.begin_row(corrected.len());
    }
    let output = ApplyBuffer {
        data_desc_id: row.data_desc_id,
        correlation_types: flags_cfg.correlation_types,
        data_channels,
        corrected: &mut corrected,
        flags: &mut flags,
        propagate_flags,
        newly_flagged_samples: &mut newly_flagged_samples,
    };

    RowCalibration {
        row,
        plan,
        chain,
        data_spw,
        output,
        geometry_cache,
        compute_profile: compute_profile.as_deref_mut(),
        fast_gain_pairs: Vec::new(),
        weight_spectrum: &mut weight_spectrum,
        implicit_weight_spectrum: &mut implicit_weight_spectrum,
        forward_model: flags_cfg.forward_model,
        has_weight_spectrum: flags_cfg.has_weight_spectrum,
        trial: flags_cfg.trial,
    }
    .run(activity, initial_flags, flags_cfg.skip_unavailable_terms)?;
    if any_calwt && !flags_cfg.weight_factors_only {
        let weight_finalize_started_at = compute_profile.as_ref().map(|_| Instant::now());
        finalize_calwt_weights(
            weight
                .as_mut()
                .expect("validated WEIGHT availability when calwt is enabled"),
            weight_spectrum.as_ref(),
            &implicit_weight_spectrum,
        );
        if let Some(profile) = compute_profile {
            ApplyRowComputeProfile::add_elapsed(
                &mut profile.weight_finalize_ns,
                weight_finalize_started_at,
            );
        }
    }

    if let Some(data) = trial_backup {
        corrected.assign(data);
    }
    let flags_changed = newly_flagged_samples > 0;
    let row_became_fully_flagged = flags_changed && flags.iter().all(|flag| *flag);
    let (updated_flags, unchanged_flags) = if plan.apply_mode.writes_flags() && flags_changed {
        (Some(ArrayValue::Bool(flags)), None)
    } else if flags_cfg.return_unchanged_flags && had_flags {
        (None, Some(ArrayValue::Bool(flags)))
    } else {
        (None, None)
    };
    Ok((
        ExecutionRowResult {
            corrected_data: ArrayValue::Complex32(corrected),
            updated_flags,
            updated_weight: (any_calwt && !flags_cfg.weight_factors_only)
                .then(|| ArrayValue::Float32(weight.expect("calwt weight"))),
            updated_weight_spectrum: weight_spectrum.map(ArrayValue::Float32),
            newly_flagged_samples,
            row_became_fully_flagged,
        },
        unchanged_flags,
    ))
}

fn prepare_calwt_weight_spectrum(
    data: &ArrayD<Complex32>,
    corr_count: usize,
    weight: Option<&ArrayD<f32>>,
    original_weight_spectrum: Option<&ArrayValue>,
    has_weight_spectrum: bool,
    weight_factors_only: bool,
) -> Result<Option<ArrayD<f32>>, ApplyExecutionError> {
    if weight_factors_only && has_weight_spectrum {
        return Ok(Some(ArrayD::from_elem(data.raw_dim().f(), 1.0_f32)));
    }
    let Some(weight_values) = weight else {
        return Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set WEIGHT>".to_string(),
            shape: Vec::new(),
        });
    };
    if weight_values.ndim() != 1 || weight_values.shape()[0] != corr_count {
        return Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set WEIGHT>".to_string(),
            shape: weight_values.shape().to_vec(),
        });
    }
    if !has_weight_spectrum {
        return Ok(None);
    }
    match original_weight_spectrum {
        Some(ArrayValue::Float32(values)) if values.shape() == data.shape() => {
            Ok(Some(values.clone()))
        }
        None => Ok(Some(expand_weight_to_spectrum(
            weight_values,
            data.shape()[1],
        ))),
        Some(other) => Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set SIGMA_SPECTRUM>".into(),
            shape: other.shape().to_vec(),
        }),
    }
}

fn finalize_calwt_weights(
    weight_values: &mut ArrayD<f32>,
    weight_spectrum: Option<&ArrayD<f32>>,
    implicit_weight_spectrum: &weights::ImplicitWeights,
) {
    if let Some(weight_spectrum_values) = weight_spectrum {
        for corr_index in 0..weight_values.shape()[0] {
            let samples = (0..weight_spectrum_values.shape()[1])
                .map(|chan_index| weight_spectrum_values[[corr_index, chan_index]])
                .collect::<Vec<_>>();
            weight_values[[corr_index]] = weights::lower_median(samples);
        }
    } else {
        match implicit_weight_spectrum {
            weights::ImplicitWeights::None => {}
            weights::ImplicitWeights::Uniform(factors) => {
                for (corr_index, &factor) in factors.iter().enumerate() {
                    weight_values[[corr_index]] *= factor;
                }
            }
            weights::ImplicitWeights::Spectrum(implicit) => {
                for corr_index in 0..weight_values.shape()[0] {
                    let samples = (0..implicit.shape()[1])
                        .map(|chan_index| implicit[[corr_index, chan_index]])
                        .collect::<Vec<_>>();
                    weight_values[[corr_index]] *= weights::lower_median(samples);
                }
            }
        }
    }
}

/// Mutable row state shared by all calibration terms in execution order.
struct RowCalibration<'a, 'b> {
    row: &'a ApplyRowPlan,
    plan: &'a ApplyPlan,
    chain: &'a ApplyChain,
    data_spw: &'a crate::plan::SpectralWindowPlan,
    output: ApplyBuffer<'b>,
    geometry_cache: Option<&'a mut RowGeometryCache>,
    compute_profile: Option<&'a mut ApplyRowComputeProfile>,
    fast_gain_pairs: Vec<FastGainPair>,
    weight_spectrum: &'a mut Option<ArrayD<f32>>,
    implicit_weight_spectrum: &'a mut weights::ImplicitWeights,
    forward_model: bool,
    has_weight_spectrum: bool,
    trial: bool,
}

struct AntennaGains<'a> {
    grids: [Arc<CalibrationGrid>; 2],
    sampling: CalibrationSamplingContext<'a>,
    raw_jones: Option<[(Arc<CalibrationGrid>, bool); 2]>,
    bandpass_weights: Option<Vec<f32>>,
    first_receptor_only: bool,
    is_bandpass: bool,
    is_tsys: bool,
    ordered_tsys: bool,
    calibrate_weights: bool,
}

impl RowCalibration<'_, '_> {
    fn flush(&mut self) -> Result<(), ApplyExecutionError> {
        flush_fast_gain_pairs(
            &mut self.fast_gain_pairs,
            self.forward_model,
            &mut self.output,
            self.compute_profile.as_deref_mut(),
        )
    }

    fn run(
        &mut self,
        mut activity: Option<&mut ToolApplyActivity>,
        initial_flags: usize,
        skip_unavailable_terms: bool,
    ) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let plan = self.plan;
        let chain = self.chain;
        let mut pending_count = None;
        let mut parang_registration = 0;
        for &step in &chain.steps {
            if let Some((term, flags_in)) = pending_count.take() {
                // The fast gain kernel may defer this term's effect. Finish it
                // before measuring the flags that the next term receives.
                self.flush()?;
                activity.as_deref_mut().expect("tracked term").count_term(
                    term,
                    self.output.corrected.len(),
                    flags_in,
                    initial_flags + *self.output.newly_flagged_samples,
                );
            }
            let ApplyStep::Table(table_index) = step else {
                if let Some(activity) = activity.as_deref_mut() {
                    pending_count = Some((
                        activity.parallactic_term(parang_registration),
                        initial_flags + *self.output.newly_flagged_samples,
                    ));
                    parang_registration += 1;
                }
                self.flush()?;
                apply_parallactic_step(
                    row,
                    chain.parang.as_ref().expect("planned parallactic angle"),
                    &mut self.output,
                    self.forward_model,
                    self.geometry_cache.as_deref_mut(),
                    self.compute_profile.as_deref_mut(),
                )?;
                continue;
            };
            let table_plan = &plan.calibration_tables[table_index];

            let legacy_scan = chain
                .legacy_scans
                .get(&(table_index, row.row_index))
                .copied();
            let scan = legacy_scan.unwrap_or(row.scan_number);
            if !table_plan.applies_to_scan(row, scan)
                || ((self.forward_model || skip_unavailable_terms)
                    && !availability::table_available(row, table_plan))
            {
                continue;
            }
            if let Some(activity) = activity.as_deref_mut() {
                pending_count = Some((
                    activity.table_term(table_index),
                    initial_flags + *self.output.newly_flagged_samples,
                ));
            }

            self.apply_table(table_index, scan)?;
        }
        self.flush()?;
        if let Some((term, flags_in)) = pending_count {
            activity.expect("tracked term").count_term(
                term,
                self.output.corrected.len(),
                flags_in,
                initial_flags + *self.output.newly_flagged_samples,
            );
        }

        Ok(())
    }

    fn apply_table(&mut self, table_index: usize, scan: i32) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let plan = self.plan;
        let chain = self.chain;
        let table_plan = &plan.calibration_tables[table_index];
        let loaded_table = &chain.tables[table_index];
        let data_spw = self.data_spw;
        let data_channels = self.output.data_channels;
        let calibrate_weights = !self.trial
            && plan.apply_mode.writes_corrected_data()
            && table_plan.calwt
            && loaded_table.supports_calwt
            // TfOpac requests sigma reset and writeback with unity scaling.
            && table_plan.summary.table_subtype != "TfOpac";
        if let Some(profile) = self.compute_profile.as_deref_mut() {
            profile.table_applications += 1;
        }
        let lookup_started_at = self.compute_profile.as_ref().map(|_| Instant::now());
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
            .filter(|library| !library.field_map.is_empty())
        {
            field_id = usize::try_from(row.field_id)
                .ok()
                .and_then(|id| library.field_map.get(id))
                .copied()
                .unwrap_or(-1);
        }

        let subtype = table_plan.summary.table_subtype.as_str();
        let is_spline = subtype == "GSPLINE";
        let field_id = if is_spline { row.field_id } else { field_id };
        let is_tsys = subtype == "B TSYS";
        let is_sky = crate::sd_solver::is_sky_subtype(subtype);
        let position_angle = subtype == "PosAng Jones";
        let channelized_polarization = polarization::JonesMatrix::is_channelized(subtype)
            || matches!(subtype, "Xf Jones" | "Xfparang Jones" | "GlinXphf Jones")
            || position_angle;
        let bounded_frequency_cache = is_tsys
            || is_sky
            || channelized_polarization
            || is_spline
            || matches!(subtype, "Mf Mueller" | "TfOpac" | additive::SUBTYPE);
        let evaluation_frequency_hz = if is_spline {
            let frequencies = data_channels.frequencies_hz;
            frequencies.iter().sum::<f64>() / frequencies.len() as f64
        } else {
            cal_spw_reference_frequency_hz(cal_spw)
        };
        let lookup = |antenna, cache: Option<&mut RowGeometryCache>| {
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
        };
        if subtype == "X Mueller" {
            self.flush()?;
            let solution = lookup(0, self.geometry_cache.as_deref_mut())?;
            polarization::apply_x_mueller(
                solution.as_ref().map(|solution| solution.grid.as_ref()),
                &loaded_table.path,
                self.forward_model,
                &mut self.output,
            )?;
            return Ok(());
        }
        if loaded_table.baseline {
            self.flush()?;
            let antenna1 = fields::mapped_antenna(loaded_table, row.antenna1);
            let antenna2 = fields::mapped_antenna(loaded_table, row.antenna2);
            let solution = match baseline::index(antenna1, antenna2) {
                Some(index) => lookup(index, self.geometry_cache.as_deref_mut())?,
                None => None,
            };
            if let Some(profile) = self.compute_profile.as_deref_mut() {
                ApplyRowComputeProfile::add_elapsed(
                    &mut profile.table_lookup_ns,
                    lookup_started_at,
                );
            }

            return self.apply_baseline(
                table_index,
                solution,
                cal_spw,
                field_id,
                antenna1 > antenna2,
            );
        }
        let ant1 = lookup(row.antenna1, self.geometry_cache.as_deref_mut())?;
        let ant2 = if is_sky {
            ant1.clone()
        } else {
            lookup(row.antenna2, self.geometry_cache.as_deref_mut())?
        };
        if let Some(profile) = self.compute_profile.as_deref_mut() {
            ApplyRowComputeProfile::add_elapsed(&mut profile.table_lookup_ns, lookup_started_at);
        }

        let (Some(ant1), Some(ant2)) = (ant1, ant2) else {
            if self.output.propagate_flags {
                self.flush()?;
                for flag in self.output.flags.iter_mut() {
                    if !*flag {
                        *flag = true;
                        *self.output.newly_flagged_samples += 1;
                    }
                }
            }
            return Ok(());
        };

        self.apply_antennas(
            table_index,
            cal_spw,
            [ant1, ant2],
            calibrate_weights,
            bounded_frequency_cache,
            channelized_polarization,
        )
    }

    fn apply_baseline(
        &mut self,
        table_index: usize,
        solution: Option<fields::GridAtTime>,
        cal_spw: &crate::plan::SpectralWindowPlan,
        field_id: i32,
        reversed: bool,
    ) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let plan = self.plan;
        let chain = self.chain;
        let loaded_table = &chain.tables[table_index];
        let data_spw = self.data_spw;
        let subtype = plan.calibration_tables[table_index]
            .summary
            .table_subtype
            .as_str();
        let cal_spw_id = cal_spw.spw_id;
        if subtype == "A Mueller" && cal_spw.num_chan > 1 {
            if !self.forward_model && (self.trial || !plan.apply_mode.writes_corrected_data()) {
                return Err(ApplyExecutionError::UnsupportedCalibrationTable {
                    path: loaded_table.path.display().to_string(),
                    reason: "trial apply is unavailable for additive polynomial tables".into(),
                });
            }
            additive_polynomial::apply(
                solution.as_ref().map(|solution| solution.grid.as_ref()),
                cal_spw,
                &loaded_table.path,
                reversed,
                self.forward_model,
                chain.legacy_corruption,
                &mut self.output,
            )?;
            return Ok(());
        }
        let grid = baseline::prepare(
            solution,
            &cal_spw.channel_frequencies_hz,
            data_spw,
            self.geometry_cache.as_deref_mut(),
            loaded_table,
        )?;
        if subtype == additive::SUBTYPE {
            let add = chain.additive.as_ref().map_or(self.forward_model, |state| {
                state.direction(
                    (table_index, row.data_spw_id),
                    additive::Context::new(loaded_table, row, field_id, cal_spw_id),
                    loaded_table,
                    self.forward_model,
                    self.geometry_cache
                        .as_mut()
                        .map(|cache| &mut cache.additive_matrices),
                )
            });
            additive::apply(
                grid.as_deref(),
                &loaded_table.path,
                reversed,
                add,
                self.forward_model && chain.legacy_corruption,
                &mut self.output,
            )?;
        } else if subtype == baseline::NOISE_SUBTYPE {
            baseline::apply_noise(
                grid.as_deref(),
                &loaded_table.path,
                reversed,
                self.forward_model,
                &mut self.output,
            )?;
        } else {
            baseline::apply(
                grid.as_deref(),
                &loaded_table.path,
                reversed,
                self.forward_model,
                &mut self.output,
            )?;
        }

        Ok(())
    }

    fn apply_antennas(
        &mut self,
        table_index: usize,
        cal_spw: &crate::plan::SpectralWindowPlan,
        [ant1, ant2]: [fields::GridAtTime; 2],
        calibrate_weights: bool,
        bounded_frequency_cache: bool,
        channelized_polarization: bool,
    ) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let chain = self.chain;
        let table_plan = &self.plan.calibration_tables[table_index];
        let loaded_table = &chain.tables[table_index];
        let data_spw = self.data_spw;
        let data_channels = self.output.data_channels;
        let correlation_types = self.output.correlation_types;
        let cal_spw_id = cal_spw.spw_id;
        let subtype = table_plan.summary.table_subtype.as_str();
        let is_tsys = subtype == "B TSYS";
        let is_sky = crate::sd_solver::is_sky_subtype(subtype);
        let is_switched_power = subtype == "G EVLASWPOW";
        let position_angle = subtype == "PosAng Jones";
        // CASA samples BPOLY on its CAL_DESC window and then interpolates
        // the resulting B grid onto the data window.
        let is_bandpass = is_tsys || matches!(subtype, "B Jones" | "BPOLY");
        let resample_frequency =
            is_bandpass || is_sky || channelized_polarization || subtype == "TfOpac";
        let first_receptor_only = (is_bandpass
            || is_switched_power
            || polarization::is_cross_hand_phase(subtype)
            || matches!(subtype, "GSPLINE" | "GlinXph Jones" | "GlinXphf Jones")
            || (subtype == "G Jones"
                && table_plan.summary.keywords.casa_version.as_deref()
                    != Some(crate::constants::LEGACY_NATIVE_G_VERSION)))
            && correlation_types.len() == 1;
        let (ant1_transient, ant2_transient) = (
            bounded_frequency_cache && ant1.interpolated,
            bounded_frequency_cache && ant2.interpolated,
        );
        let ordered_tsys = is_tsys && chain.single_dish_solve;
        let ordered_gains = ordered_tsys
            || (!self.forward_model
                && table_plan.spec.callibrary.is_some()
                && matches!(subtype, "B Jones" | "G Jones" | "T Jones"));
        let raw_jones = ordered_gains.then(|| {
            [
                (Arc::clone(&ant1.grid), !ant1.interpolated),
                (Arc::clone(&ant2.grid), !ant2.interpolated),
            ]
        });
        let (ant1, ant2) = (ant1.grid, ant2.grid);
        let bandpass_weights = if is_bandpass && !is_tsys && calibrate_weights {
            let mut scratch = bandpass::PowerCache::default();
            self.geometry_cache
                .as_deref_mut()
                .map_or(&mut scratch, |cache| &mut cache.bandpass_power)
                .factors(
                    table_index,
                    (row.antenna1, &ant1),
                    (row.antenna2, &ant2),
                    correlation_types,
                )
        } else {
            None
        };
        let (ant1, ant2) = if resample_frequency {
            let ant1 = bandpass::prepare(
                ant1,
                &cal_spw.channel_frequencies_hz,
                data_spw,
                self.geometry_cache.as_deref_mut(),
                loaded_table,
                ant1_transient,
                ordered_gains,
            )?;
            let ant2 = bandpass::prepare(
                ant2,
                &cal_spw.channel_frequencies_hz,
                data_spw,
                self.geometry_cache.as_deref_mut(),
                loaded_table,
                ant2_transient,
                ordered_gains,
            )?;
            (ant1, ant2)
        } else {
            (ant1, ant2)
        };
        let bandpass_weights = if is_tsys && calibrate_weights && !self.has_weight_spectrum {
            bandpass::temperature_weight_factors(
                &ant1,
                &ant2,
                correlation_types,
                data_channels,
                ordered_tsys,
            )
        } else {
            bandpass_weights
        };
        let sampling_context = CalibrationSamplingContext {
            data_channels,
            cal_frequencies_hz: if resample_frequency {
                &data_spw.channel_frequencies_hz
            } else {
                &cal_spw.channel_frequencies_hz
            },
            cal_ref_frequency_hz: delay_reference_frequency(cal_spw, table_plan, loaded_table),
            // Prepared solutions already occupy the full MS grid. Temporal
            // interpolation happened at lookup; sample original bins directly.
            interp: if resample_frequency {
                ApplyInterpolationMode::Nearest
            } else {
                table_plan.interp
            },
            path: &loaded_table.path,
            engine: loaded_table.engine.as_deref(),
            antpos_tropo: loaded_table.antpos_tropo.as_ref(),
        };

        if is_sky {
            self.flush()?;
            let skip_incompatible_cross_corr = (row.antenna1 != row.antenna2
                || row.feed1 != row.feed2)
                && matches!(
                    ant1.as_ref(),
                    CalibrationGrid::Complex(grid)
                        if grid.receptor_count < self.output.correlation_types.len()
                );
            if skip_incompatible_cross_corr {
                return Ok(());
            }
            sky::apply_grid(
                &ant1,
                &loaded_table.path,
                &mut self.output,
                self.forward_model,
            )?;
            if calibrate_weights && let Some(exposures) = &loaded_table.sky_exposures {
                let factor = exposures.weight_factor(row, cal_spw_id, loaded_table.interp);
                if let Some(spectrum) = self.weight_spectrum.as_mut() {
                    *spectrum *= factor;
                }
                self.implicit_weight_spectrum.mul_scalar(factor);
            }
            return Ok(());
        }
        if let Some(matrix) = polarization::JonesMatrix::from_subtype(subtype) {
            self.flush()?;
            matrix.apply(
                row,
                [&ant1, &ant2],
                &sampling_context,
                &mut self.output,
                self.forward_model,
            )?;
            return Ok(());
        }
        if position_angle {
            self.flush()?;
            polarization::apply_position_angle(
                row,
                [&ant1, &ant2],
                &sampling_context,
                &mut self.output,
                self.forward_model,
            )?;
            return Ok(());
        }
        if let Some(ionosphere) = &loaded_table.ionosphere {
            self.flush()?;
            ionosphere.apply(
                row,
                [&ant1, &ant2],
                &sampling_context,
                &mut self.output,
                self.forward_model,
                self.geometry_cache.as_deref_mut(),
            )?;
            return Ok(());
        }

        self.apply_gains(
            table_index,
            AntennaGains {
                grids: [ant1, ant2],
                sampling: sampling_context,
                raw_jones,
                bandpass_weights,
                first_receptor_only,
                is_bandpass,
                is_tsys,
                ordered_tsys,
                calibrate_weights,
            },
        )
    }

    fn apply_gains(
        &mut self,
        table_index: usize,
        gains: AntennaGains<'_>,
    ) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let table_plan = &self.plan.calibration_tables[table_index];
        let loaded_table = &self.chain.tables[table_index];
        let data_spw = self.data_spw;
        let correlation_types = self.output.correlation_types;
        let AntennaGains {
            grids: [ant1, ant2],
            mut sampling,
            raw_jones,
            bandpass_weights,
            first_receptor_only,
            is_bandpass,
            is_tsys,
            ordered_tsys,
            calibrate_weights,
        } = gains;
        let ordered_gains = raw_jones.is_some();
        let materialize_started_at = self.compute_profile.as_ref().map(|_| Instant::now());
        let is_unit_modulus = matches!(
            (ant1.as_ref(), ant2.as_ref()),
            (CalibrationGrid::Delay(_), CalibrationGrid::Delay(_))
                | (CalibrationGrid::Antpos(_), CalibrationGrid::Antpos(_))
        );
        let fast_pair_eligible = !self.forward_model && !ordered_gains && !first_receptor_only;
        if fast_pair_eligible
            && let Some(pair) = build_fast_gain_pair(
                &ant1,
                &ant2,
                row.field_id,
                row.antenna1,
                row.antenna2,
                row.time_seconds,
                loaded_table,
                reborrow_geometry_cache(&mut self.geometry_cache),
            )?
            && (!calibrate_weights || !matches!(pair, FastGainPair::Complex(_, _)))
        {
            if calibrate_weights {
                let (s1, s2) = match (ant1.as_ref(), ant2.as_ref()) {
                    (CalibrationGrid::SwitchedPower(a), CalibrationGrid::SwitchedPower(b)) => {
                        (Some(a), Some(b))
                    }
                    _ => (None, None),
                };
                weights::apply_fast_pair_weights(
                    &pair,
                    s1,
                    s2,
                    correlation_types,
                    row.data_desc_id,
                    self.weight_spectrum.as_mut(),
                    self.implicit_weight_spectrum,
                )?;
            }
            if let Some(profile) = self.compute_profile.as_deref_mut() {
                ApplyRowComputeProfile::add_elapsed(
                    &mut profile.row_dependent_grid_ns,
                    materialize_started_at,
                );
                profile.row_dependent_fast_pairs += 1;
            }
            self.fast_gain_pairs.push(pair);
            return Ok(());
        }
        // A K grid materializes onto the data window's channels, so it is
        // sampled there with nearest interpolation (one value per channel).
        let materialized_freq_grid = matches!(ant1.as_ref(), CalibrationGrid::Delay(_))
            || matches!(ant2.as_ref(), CalibrationGrid::Delay(_));
        let ant1 = materialize_row_dependent_grid(
            ant1,
            row.field_id,
            row.antenna1,
            row.time_seconds,
            sampling.cal_ref_frequency_hz,
            data_spw,
            loaded_table,
            self.geometry_cache.as_deref_mut(),
        )?;
        let ant2 = materialize_row_dependent_grid(
            ant2,
            row.field_id,
            row.antenna2,
            row.time_seconds,
            sampling.cal_ref_frequency_hz,
            data_spw,
            loaded_table,
            self.geometry_cache.as_deref_mut(),
        )?;
        if materialized_freq_grid {
            sampling.cal_frequencies_hz = &data_spw.channel_frequencies_hz;
            sampling.interp = ApplyInterpolationMode::Nearest;
        }
        if let Some(profile) = self.compute_profile.as_deref_mut() {
            ApplyRowComputeProfile::add_elapsed(
                &mut profile.row_dependent_grid_ns,
                materialize_started_at,
            );
            profile.row_dependent_materialized_pairs += 1;
        }

        if let Some([ref raw_first, ref raw_second]) = raw_jones
            && matches!(ant1.as_ref(), CalibrationGrid::Complex(_))
            && matches!(ant2.as_ref(), CalibrationGrid::Complex(_))
        {
            self.flush()?;
            let mut scratch = ordered_gain::Cache::default();
            let cache = self
                .geometry_cache
                .as_deref_mut()
                .map_or(&mut scratch, |cache| &mut cache.ordered_gains);
            let form = |reconstruct| match (ordered_tsys, reconstruct) {
                (true, _) => ordered_gain::JonesForm::Correction,
                (false, true) => ordered_gain::JonesForm::ReconstructPolar,
                (false, false) => ordered_gain::JonesForm::Divisor,
            };
            let antennas = [
                ordered_gain::Antenna {
                    id: row.antenna1,
                    grid: &ant1,
                    form: form(raw_first.1 && Arc::ptr_eq(&raw_first.0, &ant1)),
                },
                ordered_gain::Antenna {
                    id: row.antenna2,
                    grid: &ant2,
                    form: form(raw_second.1 && Arc::ptr_eq(&raw_second.0, &ant2)),
                },
            ];
            if ordered_gain::apply(
                cache,
                antennas,
                ordered_gain::Options {
                    table: table_index,
                    calibrate_weights,
                    bandpass_weights: bandpass_weights.as_deref(),
                    first_receptor_only,
                    zero_flagged_weights: ordered_tsys && self.has_weight_spectrum,
                },
                &mut self.output,
                self.weight_spectrum.as_mut(),
                self.implicit_weight_spectrum,
            )? {
                return Ok(());
            }
        }

        if !first_receptor_only
            && !is_tsys
            && let (CalibrationGrid::Complex(first), CalibrationGrid::Complex(second)) =
                (ant1.as_ref(), ant2.as_ref())
        {
            let scalar_weights =
                !is_bandpass && first.channel_count == 1 && second.channel_count == 1;
            let has_bandpass_weights = bandpass_weights.is_some();
            if !calibrate_weights
                || is_unit_modulus
                || (!self.forward_model && (scalar_weights || has_bandpass_weights))
            {
                if calibrate_weights && !is_unit_modulus {
                    if let Some(factors) = bandpass_weights.as_deref() {
                        weights::apply_corr_factors(
                            factors,
                            self.weight_spectrum.as_mut(),
                            self.implicit_weight_spectrum,
                        );
                    } else {
                        weights::apply_scalar_pair(
                            first,
                            second,
                            correlation_types,
                            row.data_desc_id,
                            table_plan.summary.table_subtype == "EPowerCurve",
                            self.weight_spectrum.as_mut(),
                            self.implicit_weight_spectrum,
                        )?;
                    }
                }
                self.fast_gain_pairs.push(FastGainPair::Complex(ant1, ant2));
                return Ok(());
            }
        }

        self.flush()?;

        self.sample_gains(
            [&ant1, &ant2],
            &sampling,
            first_receptor_only,
            calibrate_weights,
            is_tsys,
            bandpass_weights.as_deref(),
        )
    }

    fn sample_gains(
        &mut self,
        [ant1, ant2]: [&CalibrationGrid; 2],
        sampling_context: &CalibrationSamplingContext<'_>,
        first_receptor_only: bool,
        calibrate_weights: bool,
        is_tsys: bool,
        bandpass_weights: Option<&[f32]>,
    ) -> Result<(), ApplyExecutionError> {
        let row = self.row;
        let correlation_types = self.output.correlation_types;
        let generic_apply_started_at = self.compute_profile.as_ref().map(|_| Instant::now());
        for corr_index in 0..self.output.corrected.shape()[0] {
            let receptors = if first_receptor_only {
                bandpass::receptors(correlation_types, corr_index)
            } else {
                correlation_receptors(correlation_types[corr_index])
            }
            .ok_or_else(|| ApplyExecutionError::UnsupportedCorrelationLayout {
                data_desc_id: row.data_desc_id,
                correlation_types: correlation_types
                    .iter()
                    .map(|code| stokes_name(*code).to_string())
                    .collect(),
            })?;
            let switched_power_weight = match (ant1, ant2) {
                (CalibrationGrid::SwitchedPower(left), CalibrationGrid::SwitchedPower(right)) => {
                    Some(left.weight_scale(receptors.0) * right.weight_scale(receptors.1))
                }
                _ => None,
            };

            for chan_index in 0..self.output.corrected.shape()[1] {
                let gain1 = ant1.sample(
                    receptors.0,
                    chan_index,
                    row.field_id,
                    row.antenna1,
                    row.time_seconds,
                    sampling_context,
                )?;
                let gain2 = ant2.sample(
                    receptors.1,
                    chan_index,
                    row.field_id,
                    row.antenna2,
                    row.time_seconds,
                    sampling_context,
                )?;

                let gain = if self.forward_model {
                    gain_validity::forward_gain
                } else {
                    correcting_gain
                };
                let (value1, flag1) = gain(gain1.value, gain1.flagged);
                let (value2, flag2) = gain(gain2.value, gain2.flagged);
                if (flag1 || flag2)
                    && self.output.propagate_flags
                    && !self.output.flags[[corr_index, chan_index]]
                {
                    self.output.flags[[corr_index, chan_index]] = true;
                    *self.output.newly_flagged_samples += 1;
                }

                let factor = value1 * value2.conj();
                if self.forward_model {
                    self.output.corrected[[corr_index, chan_index]] *= factor;
                } else {
                    self.output.corrected[[corr_index, chan_index]] /= factor;
                }
                if calibrate_weights {
                    let factor = if is_tsys && self.has_weight_spectrum && (flag1 || flag2) {
                        0.0
                    } else {
                        switched_power_weight
                            .or_else(|| bandpass_weights.map(|factors| factors[corr_index]))
                            .unwrap_or_else(|| value1.norm_sqr() * value2.norm_sqr())
                    };
                    if let Some(spectrum) = self.weight_spectrum.as_mut() {
                        spectrum[[corr_index, chan_index]] *= factor;
                    }
                    if let Some(spectrum) = self
                        .implicit_weight_spectrum
                        .as_spectrum_mut(self.output.corrected.shape())
                    {
                        spectrum[[corr_index, chan_index]] *= factor;
                    }
                }
            }
        }
        if let Some(profile) = self.compute_profile.as_deref_mut() {
            ApplyRowComputeProfile::add_elapsed(
                &mut profile.generic_sample_apply_ns,
                generic_apply_started_at,
            );
        }

        Ok(())
    }
}

pub(super) fn flush_fast_gain_pairs(
    pairs: &mut Vec<FastGainPair>,
    forward_model: bool,
    output: &mut ApplyBuffer<'_>,
    profile: Option<&mut ApplyRowComputeProfile>,
) -> Result<(), ApplyExecutionError> {
    if !pairs.is_empty() {
        let started = profile.as_ref().map(|_| Instant::now());
        apply_complex_gain_pairs_fast(pairs, forward_model, output)?;
        if let Some(profile) = profile {
            ApplyRowComputeProfile::add_elapsed(&mut profile.fast_gain_apply_ns, started);
        }
        pairs.clear();
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_row_prefetched_owned(
    row: &ApplyRowPlan,
    correlation_types: &[i32],
    inputs: PrefetchedExecutionRowInputs,
    has_weight_spectrum: bool,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    geometry_cache: Option<&mut RowGeometryCache>,
    compute_profile: Option<&mut ApplyRowComputeProfile>,
    activity: Option<&mut ToolApplyActivity>,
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
        return Err(ApplyExecutionError::UnsupportedParameterShape {
            path: "<measurement-set DATA>".to_string(),
            shape: inputs.data.shape().to_vec(),
        });
    };
    let flag_array = match inputs.original_flags {
        Some(ArrayValue::Bool(flag_array)) => Some(flag_array),
        Some(other) => {
            return Err(ApplyExecutionError::UnsupportedParameterShape {
                path: "<measurement-set FLAG>".to_string(),
                shape: other.shape().to_vec(),
            });
        }
        None => None,
    };
    validate_row_shape(row, &data, flag_array.as_ref(), correlation_types)?;
    let propagate_flags = plan.apply_mode.writes_flags() || activity.is_some();
    let any_calwt = row_uses_calwt(plan, chain, inputs.parang_calwt);
    if chain.steps.is_empty() && !any_calwt && activity.is_none() {
        return Ok((
            ExecutionRowResult {
                corrected_data: ArrayValue::Complex32(data),
                updated_flags: None,
                updated_weight: None,
                updated_weight_spectrum: None,
                newly_flagged_samples: 0,
                row_became_fully_flagged: false,
            },
            flag_array.map(ArrayValue::Bool),
        ));
    }
    let flags = if propagate_flags {
        flag_array.ok_or_else(|| missing_flag_error(row.row_index))?
    } else {
        ArrayD::from_elem(IxDyn(&[0]).f(), false)
    };
    let weight = match inputs.original_weight {
        Some(ArrayValue::Float32(weight)) => Some(weight),
        Some(other) => {
            return Err(ApplyExecutionError::UnsupportedParameterShape {
                path: "<measurement-set WEIGHT>".to_string(),
                shape: other.shape().to_vec(),
            });
        }
        None => None,
    };
    let weight_spectrum = if any_calwt {
        prepare_calwt_weight_spectrum(
            &data,
            correlation_types.len(),
            weight.as_ref(),
            inputs.original_weight_spectrum.as_ref(),
            has_weight_spectrum,
            false,
        )?
    } else {
        None
    };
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
        setup_started_at,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn materialize_row_dependent_grid(
    grid: Arc<CalibrationGrid>,
    field_id: i32,
    antenna_id: i32,
    time_seconds: f64,
    cal_ref_frequency_hz: f64,
    data_spw: &crate::plan::SpectralWindowPlan,
    table: &LoadedCalibrationTable,
    geometry_cache: Option<&mut RowGeometryCache>,
) -> Result<Arc<CalibrationGrid>, ApplyExecutionError> {
    let engine = table.engine.as_deref();
    let path = &table.path;
    let mut geometry_cache = geometry_cache;
    let transient = matches!(grid.as_ref(), CalibrationGrid::SpectralOpacity(_));
    let cache_key = materialized_grid_key(
        &grid,
        field_id,
        antenna_id,
        time_seconds,
        data_spw.spw_id,
        cal_ref_frequency_hz,
    );
    if let (Some(cache), Some(key)) = (&geometry_cache, cache_key)
        && let Some(grid) = cache.materialized_grid(key, &grid, transient)
    {
        return Ok(grid);
    }
    let result = match grid.as_ref() {
        CalibrationGrid::Delay(grid) => {
            let channel_count = data_spw.channel_frequencies_hz.len();
            let rc = grid.receptor_count;
            let mut values = Vec::with_capacity(rc * channel_count);
            let mut flags = Vec::with_capacity(rc * channel_count);
            let delays_ns: Vec<f64> = (0..rc).map(|r| f64::from(grid.value_at(r, 0))).collect();
            let rec_flags: Vec<bool> = (0..rc).map(|r| grid.flag_at(r, 0)).collect();
            for &freq_hz in &data_spw.channel_frequencies_hz {
                let df_ghz = (freq_hz - cal_ref_frequency_hz) / 1.0e9_f64;
                for r in 0..rc {
                    let phase_rad = 2.0_f64 * std::f64::consts::PI * delays_ns[r] * df_ghz;
                    let (sin, cos) = phase_rad.sin_cos();
                    values.push(Complex32::new(cos as f32, sin as f32));
                    flags.push(rec_flags[r]);
                }
            }
            Ok(Arc::new(CalibrationGrid::Complex(GainGrid {
                receptor_count: rc,
                channel_count,
                values: ArrayD::from_shape_vec(IxDyn(&[rc, channel_count]).f(), values)
                    .expect("delay materialized grid shape is valid"),
                flags: ArrayD::from_shape_vec(IxDyn(&[rc, channel_count]).f(), flags)
                    .expect("delay materialized flag shape is valid"),
            })))
        }
        CalibrationGrid::Antpos(grid) => {
            let Some(engine) = engine else {
                return Err(ApplyExecutionError::UnsupportedCalibrationTable {
                    path: path.display().to_string(),
                    reason: "KAntPos Jones apply requires MeasurementSet geometry".to_string(),
                });
            };
            let delay_ns = antpos_delay_ns(
                engine,
                field_id,
                antenna_id,
                time_seconds,
                grid.offsets_m.map(f64::from),
                path,
                table.antpos_tropo.as_ref(),
                geometry_cache.as_deref_mut(),
            )?;
            let values = data_spw
                .channel_frequencies_hz
                .iter()
                .map(|frequency_hz| {
                    let phase_rad = 2.0 * std::f64::consts::PI * delay_ns * (*frequency_hz / 1.0e9);
                    Complex32::new(phase_rad.cos() as f32, phase_rad.sin() as f32)
                })
                .collect::<Vec<_>>();
            let channel_count = values.len();
            Ok(Arc::new(CalibrationGrid::Complex(GainGrid {
                receptor_count: 1,
                channel_count,
                values: ArrayD::from_shape_vec(IxDyn(&[1, channel_count]).f(), values)
                    .expect("antpos materialized grid shape is valid"),
                flags: ArrayD::from_elem(IxDyn(&[1, channel_count]).f(), grid.flagged),
            })))
        }
        CalibrationGrid::GainCurve(grid) => {
            let Some(engine) = engine else {
                return Err(ApplyExecutionError::UnsupportedCalibrationTable {
                    path: path.display().to_string(),
                    reason: "EGainCurve apply requires MeasurementSet geometry".to_string(),
                });
            };
            let elevation = if let Some(cache) = geometry_cache.as_deref_mut() {
                cache.elevation(engine, time_seconds, field_id, antenna_id)
            } else {
                engine
                    .azel(
                        time_seconds,
                        usize::try_from(field_id).unwrap_or(usize::MAX),
                        usize::try_from(antenna_id).unwrap_or(usize::MAX),
                    )
                    .map(|(_az, elevation)| elevation)
            }
            .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
                path: path.display().to_string(),
                source,
            })?;
            let za_degrees = (std::f64::consts::FRAC_PI_2 - elevation).to_degrees();
            let mut values = Vec::with_capacity(grid.receptor_count);
            let mut flags = Vec::with_capacity(grid.receptor_count);
            for receptor in 0..grid.receptor_count {
                let (gain, flagged) = grid.evaluate(receptor, za_degrees);
                values.push(Complex32::new(gain, 0.0));
                flags.push(flagged);
            }
            Ok(Arc::new(CalibrationGrid::Complex(GainGrid {
                receptor_count: grid.receptor_count,
                channel_count: 1,
                values: ArrayD::from_shape_vec(IxDyn(&[grid.receptor_count]).f(), values)
                    .expect("gaincurve materialized grid shape is valid"),
                flags: ArrayD::from_shape_vec(IxDyn(&[grid.receptor_count]).f(), flags)
                    .expect("gaincurve materialized flag shape is valid"),
            })))
        }
        CalibrationGrid::Opacity(grid) => {
            let gain = fast_opacity_gain(
                grid,
                engine,
                field_id,
                antenna_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?;
            Ok(Arc::new(CalibrationGrid::Complex(GainGrid {
                receptor_count: 1,
                channel_count: 1,
                values: ArrayD::from_shape_vec(IxDyn(&[1]).f(), vec![Complex32::new(gain, 0.0)])
                    .expect("opacity materialized grid shape is valid"),
                flags: ArrayD::from_shape_vec(IxDyn(&[1]).f(), vec![grid.flagged])
                    .expect("opacity materialized flag shape is valid"),
            })))
        }
        CalibrationGrid::SpectralOpacity(tau) => {
            let elevation = opacity_elevation(
                engine,
                field_id,
                antenna_id,
                time_seconds,
                path,
                reborrow_geometry_cache(&mut geometry_cache),
            )?;
            let mut gain = tau.clone();
            gain.values
                .mapv_inplace(|value| Complex32::new(opacity_gain(value.re, elevation), 0.));
            Ok(Arc::new(CalibrationGrid::Complex(gain)))
        }
        _ => Ok(Arc::clone(&grid)),
    };
    if let (Some(cache), Some(key), Ok(materialized)) =
        (&mut geometry_cache, cache_key, result.as_ref())
    {
        cache.insert_materialized_grid(key, Arc::clone(&grid), Arc::clone(materialized), transient);
    }
    result
}
