// SPDX-License-Identifier: LGPL-3.0-or-later
//! Convert measured line-of-sight TEC into dispersive phase and Faraday rotation.

use std::sync::Mutex;

use casa_core::measures::calculate_igrf_at_shell_offset;
use casa_core::measures::epoch::{EpochRef, MEpoch};

use super::*;
use crate::gencal::tecim::{DEFAULT_HEIGHT_KM, HEIGHT_KEYWORD};

pub(super) struct Ionosphere {
    height_m: f64,
    field_cache: Mutex<HashMap<(u64, i32, i32), f64>>,
}

impl Ionosphere {
    #[cfg(test)]
    pub(super) fn for_test(height_m: f64) -> Self {
        Self {
            height_m,
            field_cache: Mutex::default(),
        }
    }

    pub(super) fn for_plan(
        table: &Table,
        plan: &ApplyCalibrationTablePlan,
    ) -> Result<Option<Self>, ApplyExecutionError> {
        if plan.summary.table_subtype != "F Jones" {
            return Ok(None);
        }
        let path = &plan.spec.path;
        // FJones::setApply reads the keyword. CLPatchPanel setup calls the
        // base setCallib path and keeps the default magnetic shell height.
        let keyword = if plan.spec.callibrary.is_none() {
            table.keywords().get(HEIGHT_KEYWORD)
        } else {
            None
        };
        let height = match keyword {
            Some(Value::Scalar(ScalarValue::Float64(height))) => *height,
            Some(Value::Scalar(ScalarValue::Float32(height))) => f64::from(*height),
            None => DEFAULT_HEIGHT_KM,
            _ => {
                return Err(invalid(
                    path,
                    "F Jones ionosphere height is not a real scalar",
                ));
            }
        };
        if !height.is_finite() {
            return Err(invalid(path, "F Jones ionosphere height must be finite"));
        }
        Ok(Some(Self {
            height_m: 1000. * height,
            field_cache: Mutex::default(),
        }))
    }

    fn magnetic_field(
        &self,
        row: &ApplyRowPlan,
        antenna: i32,
        context: &CalibrationSamplingContext<'_>,
        geometry_cache: Option<&mut RowGeometryCache>,
    ) -> Result<f64, ApplyExecutionError> {
        let time_bits = row.time_seconds.to_bits();
        let compute_shared = || {
            let key = (time_bits, row.field_id, antenna);
            let cache = || {
                self.field_cache
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
            };
            if let Some(value) = cache().get(&key) {
                return Ok(*value);
            }
            let engine = context.engine.ok_or_else(|| {
                invalid(
                    context.path,
                    "F Jones apply requires MeasurementSet geometry",
                )
            })?;
            let failed = |source| ApplyExecutionError::MutateMeasurementSet {
                path: context.path.display().to_string(),
                source,
            };
            let direction = engine
                .reference_phase_direction(row.field_id as usize, row.time_seconds)
                .map_err(failed)?;
            let frame = engine
                .antenna_frame(row.time_seconds, antenna as usize)
                .map_err(failed)?
                .with_epoch(MEpoch::from_mjd_seconds(row.time_seconds, EpochRef::UTC));
            let sample = calculate_igrf_at_shell_offset(self.height_m, &direction, &frame)
                .map_err(|error| failed(error.into()))?;
            let field_gauss = sample.los_field_nt * 1e-5;
            let mut cache = cache();
            if cache.len() >= 65_536 {
                cache.clear();
            }
            cache.insert(key, field_gauss);
            Ok(field_gauss)
        };
        if let Some(cache) = geometry_cache {
            let key = (time_bits, row.field_id, antenna, self.height_m.to_bits());
            cache.ionosphere_field(key, compute_shared)
        } else {
            compute_shared()
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_slice(
        &self,
        row: &ApplyRowPlan,
        grids: [&CalibrationGrid; 2],
        context: &CalibrationSamplingContext<'_>,
        correlation_types: &[i32],
        data_slice: &mut [Complex32],
        flag_slice: Option<&mut [bool]>,
        newly_flagged_samples: &mut usize,
        forward: bool,
        mut geometry_cache: Option<&mut RowGeometryCache>,
    ) -> Result<(), ApplyExecutionError> {
        let (left, left_flag) = electrons(grids[0], context.path)?;
        let (right, right_flag) = electrons(grids[1], context.path)?;
        let values = [left, right];
        let missing = [left_flag, right_flag];
        let any_missing = missing[0] || missing[1];
        let mut rotation = [0.; 2];
        for (side, antenna) in [row.antenna1, row.antenna2].into_iter().enumerate() {
            if !missing[side] {
                rotation[side] = 2.3649
                    * values[side]
                    * self.magnetic_field(row, antenna, context, geometry_cache.as_deref_mut())?;
            }
        }
        let circular = correlation_types.iter().all(|code| matches!(code, 5..=8));
        let linear_order = (!circular)
            .then(|| polarization::coherency_order(row.data_desc_id, correlation_types))
            .transpose()?;
        let sign = if forward { 1. } else { -1. };
        let ncorr = correlation_types.len();
        let nchan = context
            .data_channels
            .frequencies_hz
            .len()
            .min(data_slice.len() / ncorr.max(1));
        let mut build_spec =
            |side: usize| -> Result<Arc<IonosphereAntennaSpectrum>, ApplyExecutionError> {
                let antenna = [row.antenna1, row.antenna2][side];
                let tec = values[side];
                let rot = rotation[side];
                let is_missing = missing[side];
                let compute = || {
                    if circular {
                        let mut receptor_cs = Vec::with_capacity(nchan);
                        for &freq in context.data_channels.frequencies_hz.iter().take(nchan) {
                            if is_missing {
                                receptor_cs.push([(1.0_f32, 0.0_f32), (1.0_f32, 0.0_f32)]);
                            } else {
                                let inv_freq = freq.recip();
                                let delay = -8.4483e-7 * tec * inv_freq;
                                let angle = rot * inv_freq * inv_freq;
                                let (sr, cr) = (sign * (delay + angle)).sin_cos();
                                let (sl, cl) = (sign * (delay - angle)).sin_cos();
                                receptor_cs.push([(cr as f32, sr as f32), (cl as f32, sl as f32)]);
                            }
                        }
                        Ok(IonosphereAntennaSpectrum::Circular { receptor_cs })
                    } else {
                        let mut delay_cs = Vec::with_capacity(nchan);
                        let mut rot_sc = Vec::with_capacity(nchan);
                        for &freq in context.data_channels.frequencies_hz.iter().take(nchan) {
                            if is_missing {
                                delay_cs.push((1.0_f32, 0.0_f32));
                                rot_sc.push((0.0_f32, 1.0_f32));
                            } else {
                                let inv_freq = freq.recip();
                                let (s, c) = (sign * -8.4483e-7 * tec * inv_freq).sin_cos();
                                delay_cs.push((c as f32, s as f32));
                                rot_sc.push(((sign * rot * inv_freq * inv_freq) as f32).sin_cos());
                            }
                        }
                        Ok(IonosphereAntennaSpectrum::Linear { delay_cs, rot_sc })
                    }
                };
                if let Some(cache) = geometry_cache.as_deref_mut() {
                    let mode_bits = u8::from(forward) | (u8::from(circular) << 1);
                    let key = (
                        self as *const _ as usize,
                        row.data_spw_id,
                        row.field_id,
                        antenna,
                        row.time_seconds.to_bits(),
                        mode_bits,
                        tec.to_bits(),
                        self.height_m.to_bits(),
                    );
                    cache.ionosphere_spectrum(key, compute)
                } else {
                    compute().map(Arc::new)
                }
            };
        let s0 = build_spec(0)?;
        let s1 = build_spec(1)?;
        if let Some(order) = linear_order {
            apply_linear_slice(
                s0.as_ref(),
                s1.as_ref(),
                order,
                ncorr,
                nchan,
                any_missing,
                data_slice,
                flag_slice,
                newly_flagged_samples,
            );
            return Ok(());
        }
        apply_circular_slice(
            s0.as_ref(),
            s1.as_ref(),
            correlation_types,
            ncorr,
            nchan,
            any_missing,
            data_slice,
            flag_slice,
            newly_flagged_samples,
        );
        Ok(())
    }

    pub(super) fn apply(
        &self,
        row: &ApplyRowPlan,
        grids: [&CalibrationGrid; 2],
        context: &CalibrationSamplingContext<'_>,
        output: &mut ApplyBuffer<'_>,
        forward: bool,
        mut geometry_cache: Option<&mut RowGeometryCache>,
    ) -> Result<(), ApplyExecutionError> {
        let write_flags = output.propagate_flags;
        let is_fortran = output.corrected.ndim() == 2
            && output.corrected.strides()[0] == 1
            && output.corrected.as_slice_memory_order().is_some()
            && (!write_flags
                || (output.flags.ndim() == 2
                    && output.flags.strides()[0] == 1
                    && output.flags.as_slice_memory_order().is_some()));
        if is_fortran {
            let data_slice = output
                .corrected
                .as_slice_memory_order_mut()
                .expect("checked fortran DATA");
            let flag_slice = write_flags
                .then(|| output.flags.as_slice_memory_order_mut())
                .flatten();
            return self.apply_slice(
                row,
                grids,
                context,
                output.correlation_types,
                data_slice,
                flag_slice,
                output.newly_flagged_samples,
                forward,
                geometry_cache,
            );
        }
        let (left, left_flag) = electrons(grids[0], context.path)?;
        let (right, right_flag) = electrons(grids[1], context.path)?;
        let values = [left, right];
        let missing = [left_flag, right_flag];
        let mut rotation = [0.; 2];
        for (side, antenna) in [row.antenna1, row.antenna2].into_iter().enumerate() {
            if !missing[side] {
                rotation[side] = 2.3649
                    * values[side]
                    * self.magnetic_field(row, antenna, context, geometry_cache.as_deref_mut())?;
            }
        }
        let circular = output
            .correlation_types
            .iter()
            .all(|code| matches!(code, 5..=8));
        let linear_order = (!circular)
            .then(|| polarization::coherency_order(row.data_desc_id, output.correlation_types))
            .transpose()?;
        let sign = if forward { 1. } else { -1. };
        let nchan = context
            .data_channels
            .frequencies_hz
            .len()
            .min(output.corrected.shape()[1]);
        let ncorr = output.correlation_types.len();
        let mut build_spec =
            |side: usize| -> Result<Arc<IonosphereAntennaSpectrum>, ApplyExecutionError> {
                let antenna = [row.antenna1, row.antenna2][side];
                let tec = values[side];
                let rot = rotation[side];
                let is_missing = missing[side];
                let compute = || {
                    if circular {
                        let mut receptor_cs = Vec::with_capacity(nchan);
                        for &freq in context.data_channels.frequencies_hz.iter().take(nchan) {
                            if is_missing {
                                receptor_cs.push([(1.0_f32, 0.0_f32), (1.0_f32, 0.0_f32)]);
                            } else {
                                let inv_freq = freq.recip();
                                let delay = -8.4483e-7 * tec * inv_freq;
                                let angle = rot * inv_freq * inv_freq;
                                let (sr, cr) = (sign * (delay + angle)).sin_cos();
                                let (sl, cl) = (sign * (delay - angle)).sin_cos();
                                receptor_cs.push([(cr as f32, sr as f32), (cl as f32, sl as f32)]);
                            }
                        }
                        Ok(IonosphereAntennaSpectrum::Circular { receptor_cs })
                    } else {
                        let mut delay_cs = Vec::with_capacity(nchan);
                        let mut rot_sc = Vec::with_capacity(nchan);
                        for &freq in context.data_channels.frequencies_hz.iter().take(nchan) {
                            if is_missing {
                                delay_cs.push((1.0_f32, 0.0_f32));
                                rot_sc.push((0.0_f32, 1.0_f32));
                            } else {
                                let inv_freq = freq.recip();
                                let (s, c) = (sign * -8.4483e-7 * tec * inv_freq).sin_cos();
                                delay_cs.push((c as f32, s as f32));
                                rot_sc.push(((sign * rot * inv_freq * inv_freq) as f32).sin_cos());
                            }
                        }
                        Ok(IonosphereAntennaSpectrum::Linear { delay_cs, rot_sc })
                    }
                };
                if let Some(cache) = geometry_cache.as_deref_mut() {
                    let mode_bits = u8::from(forward) | (u8::from(circular) << 1);
                    let key = (
                        self as *const _ as usize,
                        row.data_spw_id,
                        row.field_id,
                        antenna,
                        row.time_seconds.to_bits(),
                        mode_bits,
                        tec.to_bits(),
                        self.height_m.to_bits(),
                    );
                    cache.ionosphere_spectrum(key, compute)
                } else {
                    compute().map(Arc::new)
                }
            };
        let s0 = build_spec(0)?;
        let s1 = build_spec(1)?;
        for channel in 0..nchan {
            let mut invalid = missing.into_iter().any(|flag| flag);
            if let Some(order) = linear_order {
                let (
                    IonosphereAntennaSpectrum::Linear {
                        delay_cs: d0,
                        rot_sc: r0,
                    },
                    IonosphereAntennaSpectrum::Linear {
                        delay_cs: d1,
                        rot_sc: r1,
                    },
                ) = (s0.as_ref(), s1.as_ref())
                else {
                    unreachable!("linear mode caches linear spectra");
                };
                let (c0, s0_d) = d0[channel];
                let (c1, s1_d) = d1[channel];
                let dispersion = Complex32::new(c0 * c1 + s0_d * s1_d, s0_d * c1 - c0 * s1_d);
                let rotations = [r0[channel], r1[channel]];
                let samples = order.map(|index| output.corrected[[index, channel]]);
                for (index, value) in order
                    .into_iter()
                    .zip(parang::rotate_linear(samples, rotations))
                {
                    invalid |= write_flags && output.flags[[index, channel]];
                    output.corrected[[index, channel]] = dispersion * value;
                }
            } else {
                let (
                    IonosphereAntennaSpectrum::Circular { receptor_cs: rc0 },
                    IonosphereAntennaSpectrum::Circular { receptor_cs: rc1 },
                ) = (s0.as_ref(), s1.as_ref())
                else {
                    unreachable!("circular mode caches circular spectra");
                };
                let p0 = rc0[channel];
                let p1 = rc1[channel];
                for (index, &code) in output.correlation_types.iter().enumerate() {
                    let (a, b) = correlation_receptors(code).expect("circular correlation");
                    let (c0, s0_p) = p0[a];
                    let (c1, s1_p) = p1[b];
                    output.corrected[[index, channel]] *=
                        Complex32::new(c0 * c1 + s0_p * s1_p, s0_p * c1 - c0 * s1_p);
                }
            }
            if invalid && write_flags {
                for index in 0..ncorr {
                    if !output.flags[[index, channel]] {
                        output.flags[[index, channel]] = true;
                        *output.newly_flagged_samples += 1;
                    }
                }
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_linear_slice(
    s0: &IonosphereAntennaSpectrum,
    s1: &IonosphereAntennaSpectrum,
    order: [usize; 4],
    ncorr: usize,
    nchan: usize,
    any_missing: bool,
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    let (
        IonosphereAntennaSpectrum::Linear {
            delay_cs: d0,
            rot_sc: r0,
        },
        IonosphereAntennaSpectrum::Linear {
            delay_cs: d1,
            rot_sc: r1,
        },
    ) = (s0, s1)
    else {
        unreachable!("linear mode caches linear spectra");
    };
    if ncorr == 4 && order == [0, 1, 2, 3] {
        for (channel, chunk) in data_slice.as_chunks_mut::<4>().0[..nchan]
            .iter_mut()
            .enumerate()
        {
            let (c0, s0_d) = d0[channel];
            let (c1, s1_d) = d1[channel];
            let dispersion = Complex32::new(c0 * c1 + s0_d * s1_d, s0_d * c1 - c0 * s1_d);
            let rotated = parang::rotate_linear(*chunk, [r0[channel], r1[channel]]);
            chunk[0] = dispersion * rotated[0];
            chunk[1] = dispersion * rotated[1];
            chunk[2] = dispersion * rotated[2];
            chunk[3] = dispersion * rotated[3];
        }
        if let Some(flags) = flag_slice.as_deref_mut() {
            if any_missing {
                for flag in &mut flags[..nchan * 4] {
                    if !*flag {
                        *flag = true;
                        *newly_flagged_samples += 1;
                    }
                }
            } else {
                for flag_chunk in &mut flags.as_chunks_mut::<4>().0[..nchan] {
                    if flag_chunk[0] || flag_chunk[1] || flag_chunk[2] || flag_chunk[3] {
                        for flag in flag_chunk.iter_mut() {
                            if !*flag {
                                *flag = true;
                                *newly_flagged_samples += 1;
                            }
                        }
                    }
                }
            }
        }
        return;
    }
    for channel in 0..nchan {
        let base = channel * ncorr;
        let (c0, s0_d) = d0[channel];
        let (c1, s1_d) = d1[channel];
        let dispersion = Complex32::new(c0 * c1 + s0_d * s1_d, s0_d * c1 - c0 * s1_d);
        let rotations = [r0[channel], r1[channel]];
        let samples = order.map(|index| data_slice[base + index]);
        let mut invalid = any_missing;
        for (index, value) in order
            .into_iter()
            .zip(parang::rotate_linear(samples, rotations))
        {
            if let Some(flags) = flag_slice.as_deref() {
                invalid |= flags[base + index];
            }
            data_slice[base + index] = dispersion * value;
        }
        if invalid && let Some(flags) = flag_slice.as_deref_mut() {
            for flag in &mut flags[base..base + ncorr] {
                if !*flag {
                    *flag = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_circular_slice(
    s0: &IonosphereAntennaSpectrum,
    s1: &IonosphereAntennaSpectrum,
    correlation_types: &[i32],
    ncorr: usize,
    nchan: usize,
    any_missing: bool,
    data_slice: &mut [Complex32],
    mut flag_slice: Option<&mut [bool]>,
    newly_flagged_samples: &mut usize,
) {
    let (
        IonosphereAntennaSpectrum::Circular { receptor_cs: rc0 },
        IonosphereAntennaSpectrum::Circular { receptor_cs: rc1 },
    ) = (s0, s1)
    else {
        unreachable!("circular mode caches circular spectra");
    };
    let mut stack_receptors = [(0usize, 0usize); FAST_GAIN_RECEPTOR_LIMIT];
    let heap_receptors;
    let receptors: &[(usize, usize)] = if ncorr <= FAST_GAIN_RECEPTOR_LIMIT {
        for (dst, &code) in stack_receptors[..ncorr].iter_mut().zip(correlation_types) {
            *dst = correlation_receptors(code).expect("circular correlation");
        }
        &stack_receptors[..ncorr]
    } else {
        heap_receptors = correlation_types
            .iter()
            .map(|&code| correlation_receptors(code).expect("circular correlation"))
            .collect::<Vec<_>>();
        &heap_receptors
    };
    if ncorr == 4 && receptors == [(0, 0), (0, 1), (1, 0), (1, 1)] {
        for (channel, chunk) in data_slice.as_chunks_mut::<4>().0[..nchan]
            .iter_mut()
            .enumerate()
        {
            let [(c0a, s0a), (c0b, s0b)] = rc0[channel];
            let [(c1a, s1a), (c1b, s1b)] = rc1[channel];
            chunk[0] *= Complex32::new(c0a * c1a + s0a * s1a, s0a * c1a - c0a * s1a);
            chunk[1] *= Complex32::new(c0a * c1b + s0a * s1b, s0a * c1b - c0a * s1b);
            chunk[2] *= Complex32::new(c0b * c1a + s0b * s1a, s0b * c1a - c0b * s1a);
            chunk[3] *= Complex32::new(c0b * c1b + s0b * s1b, s0b * c1b - c0b * s1b);
        }
        if any_missing && let Some(flags) = flag_slice.as_deref_mut() {
            for flag in &mut flags[..nchan * 4] {
                if !*flag {
                    *flag = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
        return;
    }
    for channel in 0..nchan {
        let base = channel * ncorr;
        let p0 = rc0[channel];
        let p1 = rc1[channel];
        for (index, &(a, b)) in receptors.iter().enumerate() {
            let (c0, s0_p) = p0[a];
            let (c1, s1_p) = p1[b];
            data_slice[base + index] *=
                Complex32::new(c0 * c1 + s0_p * s1_p, s0_p * c1 - c0 * s1_p);
        }
        if any_missing && let Some(flags) = flag_slice.as_deref_mut() {
            for flag in &mut flags[base..base + ncorr] {
                if !*flag {
                    *flag = true;
                    *newly_flagged_samples += 1;
                }
            }
        }
    }
}

fn electrons(grid: &CalibrationGrid, path: &Path) -> Result<(f64, bool), ApplyExecutionError> {
    let CalibrationGrid::Complex(grid) = grid else {
        return Err(invalid(path, "F Jones requires scalar FPARAM rows"));
    };
    let Some(gain) = grid.values.first() else {
        return Err(invalid(
            path,
            "F Jones requires one line-of-sight TEC value",
        ));
    };
    let invalid = grid.flags.first().copied().unwrap_or(true) || !gain.re.is_finite();
    Ok((if invalid { 0. } else { f64::from(gain.re) }, invalid))
}

fn invalid(path: &Path, message: &str) -> ApplyExecutionError {
    ApplyExecutionError::UnsupportedCalibrationTable {
        path: path.display().to_string(),
        reason: message.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_fortran_ionosphere_matches_uncached_generic() {
        let freqs = [3.0e8, 3.3e8, 3.6e8, 3.9e8];
        let tec_grid = |tec: f32, flagged: bool| {
            CalibrationGrid::Complex(GainGrid {
                receptor_count: 1,
                channel_count: 1,
                values: ArrayD::from_shape_vec(IxDyn(&[1, 1]), vec![Complex32::new(tec, 0.0)])
                    .unwrap(),
                flags: ArrayD::from_elem(IxDyn(&[1, 1]), flagged),
            })
        };
        let row = ApplyRowPlan {
            row_index: 0,
            data_desc_id: 0,
            data_spw_id: 0,
            field_id: 0,
            observation_id: 0,
            calibration_observation_id: 0,
            scan_number: 1,
            polarization_id: 0,
            antenna1: 0,
            antenna2: 1,
            feed1: 0,
            feed2: 0,
            time_seconds: 100.0,
            interval_seconds: 1.0,
        };
        let sampling = CalibrationSamplingContext {
            data_channels: DataChannelGrid::all(&freqs),
            cal_frequencies_hz: &freqs,
            cal_ref_frequency_hz: freqs[0],
            interp: ApplyInterpolationMode::Nearest,
            path: Path::new("/tmp/tec.im"),
            engine: None,
            antpos_tropo: None,
        };
        let iono = Ionosphere {
            height_m: 350_000.0,
            field_cache: Mutex::default(),
        };
        // Pre-populate both shared and thread-local field cache so no MS engine is needed.
        let mut cache = RowGeometryCache::default();
        for ant in [0, 1] {
            let key = (
                row.time_seconds.to_bits(),
                row.field_id,
                ant,
                iono.height_m.to_bits(),
            );
            cache
                .ionosphere_field(key, || {
                    Ok::<_, ApplyExecutionError>(0.35 + ant as f64 * 0.1)
                })
                .unwrap();
        }
        let g0 = tec_grid(12.5, false);
        let g1 = tec_grid(8.25, false);
        let g1_flag = tec_grid(8.25, true);
        for (corrs, grids) in [
            (&[9, 10, 11, 12][..], [&g0, &g1]),
            (&[9, 10, 11, 12][..], [&g0, &g1_flag]),
            (&[5, 6, 7, 8][..], [&g0, &g1]),
        ] {
            let vals: Vec<Complex32> = (0..16)
                .map(|i| Complex32::new(1.0 + i as f32 * 0.2, -0.3 + i as f32 * 0.1))
                .collect();
            let mut df = ArrayD::from_shape_vec(IxDyn(&[4, 4]).f(), vals).unwrap();
            let mut dc = ArrayD::from_elem(IxDyn(&[4, 4]), Complex32::default());
            dc.assign(&df);
            let mut ff = ArrayD::from_elem(IxDyn(&[4, 4]).f(), false);
            let mut fc = ArrayD::from_elem(IxDyn(&[4, 4]), false);
            ff[[2, 1]] = true;
            fc[[2, 1]] = true;
            let (mut nf, mut nc) = (0, 0);
            // Warm cache and compare against generic non-Fortran layout.
            for (d, f, n) in [(&mut df, &mut ff, &mut nf), (&mut dc, &mut fc, &mut nc)] {
                iono.apply(
                    &row,
                    grids,
                    &sampling,
                    &mut ApplyBuffer {
                        data_desc_id: 0,
                        correlation_types: corrs,
                        data_channels: DataChannelGrid::all(&freqs),
                        corrected: d,
                        flags: f,
                        propagate_flags: true,
                        newly_flagged_samples: n,
                    },
                    false,
                    Some(&mut cache),
                )
                .unwrap();
            }
            for (a, b) in df.iter().zip(dc.iter()) {
                assert!((*a - *b).norm() < 1e-6, "got {a:?} vs {b:?}");
            }
            assert_eq!(ff, fc);
            assert_eq!(nf, nc);
        }
    }
}
