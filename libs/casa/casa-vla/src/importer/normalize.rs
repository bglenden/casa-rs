// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[cfg(test)]
pub(super) fn normalize_record(
    record: &LogicalRecord,
    options: &ImportVlaOptions,
    selection: &ArchiveSelection,
    measures: &dyn MeasuresProvider,
    frequency_tolerance: &mut f64,
) -> Result<Option<NormalizedRecord>, VlaError> {
    normalize_record_with_observatory(
        record,
        options,
        selection,
        measures,
        None,
        frequency_tolerance,
    )
}

pub(super) fn normalize_record_with_observatory(
    record: &LogicalRecord,
    options: &ImportVlaOptions,
    selection: &ArchiveSelection,
    measures: &dyn MeasuresProvider,
    observatory: Option<&MPosition>,
    frequency_tolerance: &mut f64,
) -> Result<Option<NormalizedRecord>, VlaError> {
    if !record_is_selected_for_import(record, options, selection)? {
        return Ok(None);
    }

    let rca = record.rca();
    let sda = record
        .sda()
        .map_err(|error| VlaError::import(format!("decode SDA: {error}")))?;
    let project = sda
        .observation_id()
        .map_err(|error| VlaError::import(format!("decode observation id: {error}")))?;
    let source_name = sda
        .source_name()
        .map_err(|error| VlaError::import(format!("decode source name: {error}")))?;

    let direction_epoch = sda
        .direction_epoch()
        .map_err(|error| VlaError::import(format!("decode direction epoch: {error}")))?;
    let raw_direction = sda
        .source_direction_radians()
        .map_err(|error| VlaError::import(format!("decode source direction: {error}")))?;
    if !raw_direction[0].is_finite() || !raw_direction[1].is_finite() {
        return Err(VlaError::import(format!(
            "non-finite source direction: {:?}",
            raw_direction
        )));
    }
    let source_direction = [
        normalize_longitude_radians(raw_direction[0]),
        raw_direction[1],
    ];
    let time_seconds = time_from_archive(
        rca.obs_day()
            .map_err(|error| VlaError::import(format!("decode obs day: {error}")))?,
        sda.observation_time_seconds()
            .map_err(|error| VlaError::import(format!("decode observation time: {error}")))?,
    );
    let integration_seconds = sda
        .integration_time_seconds()
        .map_err(|error| VlaError::import(format!("decode integration time: {error}")))?;
    if !integration_seconds.is_finite() {
        return Err(VlaError::import(format!(
            "non-finite integration time: {integration_seconds}"
        )));
    }
    let subarray_id = sda
        .subarray_id()
        .map_err(|error| VlaError::import(format!("decode subarray id: {error}")))?;
    if subarray_id == 0 {
        return Err(VlaError::import("invalid subarray id: 0"));
    }

    let antennas =
        normalize_antennas_with_observatory(record, options.antnamescheme, measures, observatory)?;
    let groups = normalize_groups(
        record,
        options,
        antennas.len(),
        integration_seconds,
        frequency_tolerance,
    )?;
    if groups.is_empty() {
        return Ok(None);
    }

    Ok(Some(NormalizedRecord {
        project,
        source_name,
        calibration_code: sda
            .calibration_code()
            .map_err(|error| VlaError::import(format!("decode calibration code: {error}")))?,
        source_num_lines: count_valid_source_lines(record)?,
        source_direction,
        array_id: i32::from(subarray_id) - 1,
        time_seconds,
        integration_seconds,
        direction_epoch,
        antennas,
        groups,
    }))
}

pub(super) fn record_is_selected_for_import(
    record: &LogicalRecord,
    options: &ImportVlaOptions,
    selection: &ArchiveSelection,
) -> Result<bool, VlaError> {
    if record
        .rca()
        .length_bytes()
        .map_err(|error| VlaError::import(format!("decode RCA length: {error}")))?
        == 0
    {
        return Ok(false);
    }
    let sda = record
        .sda()
        .map_err(|error| VlaError::import(format!("decode SDA: {error}")))?;
    let project = sda
        .observation_id()
        .map_err(|error| VlaError::import(format!("decode observation id: {error}")))?;
    if !selection.matches_project(&project) {
        return Ok(false);
    }
    let observation_mode = sda
        .observation_mode_code()
        .map_err(|error| VlaError::import(format!("decode observation mode: {error}")))?;
    if !is_supported_observation_mode(&observation_mode) {
        return Ok(false);
    }
    let source_name = sda
        .source_name()
        .map_err(|error| VlaError::import(format!("decode source name: {error}")))?;
    if source_name.is_empty() && !options.keepblanks {
        return Ok(false);
    }
    selection.matches_time_and_band(record)
}

pub(super) fn is_supported_observation_mode(code: &str) -> bool {
    matches!(
        code,
        "  " | "H " | "S " | "SP" | "VA" | "VB" | "VL" | "VR" | "VX"
    )
}

fn normalize_antennas_with_observatory(
    record: &LogicalRecord,
    naming: AntennaNameScheme,
    measures: &dyn MeasuresProvider,
    cached_observatory: Option<&MPosition>,
) -> Result<Vec<NormalizedAntenna>, VlaError> {
    let n_antennas = usize::from(
        record
            .rca()
            .n_antennas()
            .map_err(|error| VlaError::import(format!("decode antenna count: {error}")))?,
    );
    let owned_observatory;
    let observatory = match cached_observatory {
        Some(position) => position,
        None => {
            owned_observatory = resolve_vla_observatory(measures)?;
            &owned_observatory
        }
    };
    let [obs_x, obs_y, obs_z] = observatory.as_itrf();
    let longitude = observatory.longitude_rad();
    let (sin_lon, cos_lon) = longitude.sin_cos();

    let mut antennas = Vec::with_capacity(n_antennas);
    for archive_index in 0..n_antennas {
        let ada = record
            .ada(archive_index)
            .map_err(|error| VlaError::import(format!("decode ADA {archive_index}: {error}")))?;
        let bx = ada
            .bx_meters()
            .map_err(|error| VlaError::import(format!("decode ADA bx: {error}")))?;
        let by = ada
            .by_meters()
            .map_err(|error| VlaError::import(format!("decode ADA by: {error}")))?;
        let bz = ada
            .bz_meters()
            .map_err(|error| VlaError::import(format!("decode ADA bz: {error}")))?;
        if !bx.is_finite() || !by.is_finite() || !bz.is_finite() {
            return Err(VlaError::import(format!(
                "non-finite antenna {archive_index} position: [{bx}, {by}, {bz}]"
            )));
        }
        let dx = cos_lon * bx - sin_lon * by;
        let dy = sin_lon * bx + cos_lon * by;
        let dz = bz;
        let name = ada
            .antenna_name(matches!(naming, AntennaNameScheme::New))
            .map_err(|error| VlaError::import(format!("decode antenna name: {error}")))?;
        antennas.push(NormalizedAntenna {
            antenna_id: ada
                .antenna_id()
                .map_err(|error| VlaError::import(format!("decode antenna id: {error}")))?,
            station: ada
                .pad_name()
                .map_err(|error| VlaError::import(format!("decode antenna pad name: {error}")))?,
            name,
            position_itrf_m: [obs_x + dx, obs_y + dy, obs_z + dz],
        });
    }
    Ok(antennas)
}

pub(super) fn count_valid_source_lines(record: &LogicalRecord) -> Result<i32, VlaError> {
    let mut count = 0_i32;
    let rca = record.rca();
    for cda_id in [CdaId::Cda0, CdaId::Cda1, CdaId::Cda2, CdaId::Cda3] {
        if rca
            .cda_offset_bytes(cda_id.index())
            .map_err(|error| VlaError::import(format!("decode CDA offset {:?}: {error}", cda_id)))?
            == 0
        {
            continue;
        }
        let cda = record
            .cda(cda_id)
            .map_err(|error| VlaError::import(format!("decode CDA {:?}: {error}", cda_id)))?;
        if cda.is_valid() {
            count += 1;
        }
    }
    Ok(count)
}

fn decode_antenna_uvw(
    record: &LogicalRecord,
    n_antennas: usize,
) -> Result<Vec<[f64; 3]>, VlaError> {
    let mut antenna_uvw = Vec::with_capacity(n_antennas);
    for ant in 0..n_antennas {
        let ada = record
            .ada(ant)
            .map_err(|error| VlaError::import(format!("decode ADA {ant} for UVW: {error}")))?;
        let u = ada
            .u_meters()
            .map_err(|error| VlaError::import(format!("decode u: {error}")))?;
        let v = ada
            .v_meters()
            .map_err(|error| VlaError::import(format!("decode v: {error}")))?;
        let w = ada
            .w_meters()
            .map_err(|error| VlaError::import(format!("decode w: {error}")))?;
        if !u.is_finite() || !v.is_finite() || !w.is_finite() {
            return Err(VlaError::import(format!(
                "non-finite antenna {ant} UVW coordinates: [{u}, {v}, {w}]"
            )));
        }
        antenna_uvw.push([u, v, w]);
    }
    Ok(antenna_uvw)
}

pub(super) fn normalize_groups(
    record: &LogicalRecord,
    options: &ImportVlaOptions,
    n_antennas: usize,
    integration_seconds: f64,
    frequency_tolerance: &mut f64,
) -> Result<Vec<NormalizedGroup>, VlaError> {
    if n_antennas == 0 || (n_antennas == 1 && !options.autocorr) {
        return Ok(Vec::new());
    }
    let revision = record
        .rca()
        .revision()
        .map_err(|error| VlaError::import(format!("decode revision: {error}")))?;
    let cda_groups = collect_cda_groups(record, frequency_tolerance)?;
    if cda_groups.is_empty() {
        return Ok(Vec::new());
    }
    let antenna_uvw = decode_antenna_uvw(record, n_antennas)?;
    let shadowed = compute_shadowed_antennas(&antenna_uvw);

    let mut groups = Vec::with_capacity(cda_groups.len());
    for (descriptor, cda_ids) in cda_groups {
        let corr_types = correlation_types_for_group(record, &cda_ids)?;
        if corr_types.is_empty() || descriptor.num_chan == 0 {
            continue;
        }
        let mut baselines = Vec::new();
        let mut cross_index = 0_usize;
        for ant1 in 0..n_antennas {
            for ant2 in ant1..n_antennas {
                let is_cross = ant1 != ant2;
                if !is_cross && !options.autocorr {
                    continue;
                }
                let uvw_m = if is_cross {
                    [
                        antenna_uvw[ant1][0] - antenna_uvw[ant2][0],
                        antenna_uvw[ant1][1] - antenna_uvw[ant2][1],
                        antenna_uvw[ant1][2] - antenna_uvw[ant2][2],
                    ]
                } else {
                    [0.0, 0.0, 0.0]
                };
                baselines.push(normalize_baseline_row(
                    record,
                    &descriptor,
                    &cda_ids,
                    &corr_types,
                    ant1,
                    ant2,
                    is_cross,
                    cross_index,
                    revision,
                    integration_seconds,
                    options.applytsys,
                    uvw_m,
                    &shadowed,
                )?);
                if is_cross {
                    cross_index += 1;
                }
            }
        }
        if !baselines.is_empty() {
            groups.push(NormalizedGroup {
                descriptor,
                cda_ids,
                baselines,
            });
        }
    }

    Ok(groups)
}

fn validate_spectral_descriptor(
    cda_id: CdaId,
    descriptor: &SpectralDescriptor,
) -> Result<(), VlaError> {
    if !descriptor.edge_frequency_hz.is_finite()
        || !descriptor.observed_frequency_hz.is_finite()
        || !descriptor.channel_width_hz.is_finite()
        || descriptor.channel_width_hz <= 0.0
    {
        return Err(VlaError::import(format!(
            "invalid spectral metadata for {cda_id:?}: edge={} observed={} width={}",
            descriptor.edge_frequency_hz,
            descriptor.observed_frequency_hz,
            descriptor.channel_width_hz
        )));
    }
    if descriptor.doppler_tracking
        && (!descriptor.rest_frequency_hz.is_finite()
            || !descriptor.doppler_velocity_mps.is_finite())
    {
        return Err(VlaError::import(format!(
            "non-finite Doppler metadata for {cda_id:?}: rest={} vel={}",
            descriptor.rest_frequency_hz, descriptor.doppler_velocity_mps
        )));
    }
    Ok(())
}

pub(super) fn collect_cda_groups(
    record: &LogicalRecord,
    frequency_tolerance: &mut f64,
) -> Result<Vec<(SpectralDescriptor, Vec<CdaId>)>, VlaError> {
    let rca = record.rca();
    let sda = record
        .sda()
        .map_err(|error| VlaError::import(format!("decode SDA: {error}")))?;
    let mut cda_groups: Vec<(SpectralDescriptor, Vec<CdaId>)> = Vec::new();
    for cda_id in [CdaId::Cda0, CdaId::Cda1, CdaId::Cda2, CdaId::Cda3] {
        if rca
            .cda_offset_bytes(cda_id.index())
            .map_err(|error| VlaError::import(format!("decode CDA offset {:?}: {error}", cda_id)))?
            == 0
        {
            continue;
        }
        let cda = record
            .cda(cda_id)
            .map_err(|error| VlaError::import(format!("decode CDA {:?}: {error}", cda_id)))?;
        if !cda.is_valid() {
            continue;
        }
        if sda
            .n_polarizations(cda_id)
            .map_err(|error| VlaError::import(format!("decode CDA polarization count: {error}")))?
            == 0
        {
            continue;
        }
        let descriptor = SpectralDescriptor {
            edge_frequency_hz: sda.edge_frequency_hz(cda_id).map_err(|error| {
                VlaError::import(format!("decode edge frequency for {:?}: {error}", cda_id))
            })?,
            observed_frequency_hz: sda.observed_frequency_hz(cda_id).map_err(|error| {
                VlaError::import(format!(
                    "decode observed frequency for {:?}: {error}",
                    cda_id
                ))
            })?,
            channel_width_hz: sda.channel_width_hz(cda_id).map_err(|error| {
                VlaError::import(format!("decode channel width for {:?}: {error}", cda_id))
            })?,
            num_chan: usize::try_from(sda.n_channels(cda_id).map_err(|error| {
                VlaError::import(format!("decode channel count for {:?}: {error}", cda_id))
            })?)
            .map_err(|_| VlaError::import("channel count does not fit in usize"))?,
            if_conv_chain: i32::try_from(sda.electronic_path(cda_id).map_err(|error| {
                VlaError::import(format!("decode IF chain for {:?}: {error}", cda_id))
            })?)
            .map_err(|_| VlaError::import("IF conversion chain does not fit in i32"))?,
            rest_frequency_hz: sda.rest_frequency_hz(cda_id).map_err(|error| {
                VlaError::import(format!("decode rest frequency for {:?}: {error}", cda_id))
            })?,
            rest_frame: sda.rest_frame(cda_id).map_err(|error| {
                VlaError::import(format!("decode rest frame for {:?}: {error}", cda_id))
            })?,
            doppler_definition: sda.doppler_definition(cda_id).map_err(|error| {
                VlaError::import(format!(
                    "decode doppler definition for {:?}: {error}",
                    cda_id
                ))
            })?,
            doppler_velocity_mps: sda.radial_velocity_mps(cda_id).map_err(|error| {
                VlaError::import(format!("decode radial velocity for {:?}: {error}", cda_id))
            })?,
            doppler_tracking: sda.doppler_tracking(cda_id).map_err(|error| {
                VlaError::import(format!("decode doppler tracking for {:?}: {error}", cda_id))
            })?,
        };
        validate_spectral_descriptor(cda_id, &descriptor)?;
        if *frequency_tolerance == 0.0 {
            *frequency_tolerance = descriptor.channel_width_hz;
        }
        if let Some((_, cdas)) = cda_groups.iter_mut().find(|(existing, _)| {
            same_spectral_descriptor(existing, &descriptor, *frequency_tolerance)
        }) {
            cdas.push(cda_id);
        } else {
            cda_groups.push((descriptor, vec![cda_id]));
        }
    }
    Ok(cda_groups)
}

fn scale_visibility(
    mut value: Complex32,
    bl_sensitivity: f32,
    apply_tsys: bool,
    is_scaled_by_nominal_sensitivity: bool,
) -> Complex32 {
    if !bl_sensitivity.is_finite() {
        return value;
    }
    if apply_tsys {
        if !is_scaled_by_nominal_sensitivity && bl_sensitivity > 0.0 {
            value *= bl_sensitivity.sqrt();
        }
    } else if is_scaled_by_nominal_sensitivity && bl_sensitivity > 1.0e-10 {
        value /= bl_sensitivity.sqrt();
    }
    value
}

fn write_flag_categories(
    flag_levels: &mut [bool],
    product_categories: [bool; DEFAULT_FLAG_CATEGORIES],
    corr_index: usize,
    chan_index: usize,
    n_corr: usize,
    n_chan: usize,
) {
    for (category_index, flagged) in product_categories.iter().copied().enumerate() {
        flag_levels[flag_category_index(corr_index, chan_index, category_index, n_corr, n_chan)] =
            flagged;
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn normalize_baseline_row(
    record: &LogicalRecord,
    descriptor: &SpectralDescriptor,
    cda_ids: &[CdaId],
    corr_types: &[i32],
    ant1: usize,
    ant2: usize,
    is_cross: bool,
    cross_index: usize,
    revision: u16,
    integration_seconds: f64,
    apply_tsys: bool,
    uvw_m: [f64; 3],
    shadowed: &[bool],
) -> Result<NormalizedBaselineRow, VlaError> {
    let sda = record
        .sda()
        .map_err(|error| VlaError::import(format!("decode SDA: {error}")))?;
    let n_corr = corr_types.len();
    let n_chan = descriptor.num_chan;
    let cell_len = n_corr
        .checked_mul(n_chan)
        .ok_or_else(|| VlaError::import("baseline visibility array size overflow"))?;
    let flag_cat_len = cell_len
        .checked_mul(DEFAULT_FLAG_CATEGORIES)
        .ok_or_else(|| VlaError::import("baseline flag-category array size overflow"))?;
    let mut values = vec![Complex32::new(0.0, 0.0); cell_len];
    let model_values = build_model_data(corr_types, n_chan);
    let mut flags = vec![false; cell_len];
    let mut flag_levels = vec![false; flag_cat_len];
    let mut weights = vec![0.0_f32; n_corr];
    let mut sigmas = vec![0.0_f32; n_corr];

    let a1 = record.ada(ant1).map_err(|error| {
        VlaError::import(format!("decode ADA {ant1} nominal sensitivity: {error}"))
    })?;
    let a2 = record.ada(ant2).map_err(|error| {
        VlaError::import(format!("decode ADA {ant2} nominal sensitivity: {error}"))
    })?;
    let mut is_scaled_by_nominal_sensitivity = false;
    for &cda_id in cda_ids {
        for usage in sda.if_usage(cda_id).map_err(|error| {
            VlaError::import(format!("decode IF usage for {:?}: {error}", cda_id))
        })? {
            is_scaled_by_nominal_sensitivity |= a1
                .nominal_sensitivity_applied(usage.ant1, revision)
                .map_err(|error| {
                    VlaError::import(format!(
                        "decode nominal sensitivity state for antenna {ant1}: {error}"
                    ))
                })?;
            is_scaled_by_nominal_sensitivity |= a2
                .nominal_sensitivity_applied(usage.ant2, revision)
                .map_err(|error| {
                    VlaError::import(format!(
                        "decode nominal sensitivity state for antenna {ant2}: {error}"
                    ))
                })?;
        }
    }

    for &cda_id in cda_ids {
        let cda = record
            .cda(cda_id)
            .map_err(|error| VlaError::import(format!("decode CDA {:?}: {error}", cda_id)))?;
        let baseline = if is_cross {
            cda.cross_corr(cross_index)
        } else {
            cda.auto_corr(ant1)
        }
        .map_err(|error| VlaError::import(format!("decode baseline: {error}")))?;
        let baseline_data = baseline
            .data()
            .map_err(|error| VlaError::import(format!("decode baseline data: {error}")))?;
        let stokes = record.stokes_products(cda_id, 0, 0).map_err(|error| {
            VlaError::import(format!("derive Stokes products for {:?}: {error}", cda_id))
        })?;
        let if_usage = sda
            .if_usage(cda_id)
            .map_err(|error| VlaError::import(format!("decode IF usage: {error}")))?;

        if baseline_data.len() == stokes.len() && n_chan == 1 {
            for (product_index, (stokes_product, usage)) in
                stokes.iter().zip(if_usage.iter()).enumerate()
            {
                let corr_index = corr_types
                    .iter()
                    .position(|code| *code == stokes_code(*stokes_product))
                    .ok_or_else(|| {
                        VlaError::import("correlation type not found in continuum row")
                    })?;
                let bl_sensitivity =
                    baseline_sensitivity(record, ant1, ant2, *usage).unwrap_or(1.0);
                let (weight, sigma) = visibility_weight_sigma(
                    descriptor.channel_width_hz,
                    integration_seconds,
                    bl_sensitivity,
                    apply_tsys,
                    is_scaled_by_nominal_sensitivity,
                );
                let (product_flag, product_categories) =
                    product_flagging(record, ant1, ant2, *usage, shadowed)?;
                values[corr_index] = scale_visibility(
                    baseline_data[product_index],
                    bl_sensitivity,
                    apply_tsys,
                    is_scaled_by_nominal_sensitivity,
                );
                weights[corr_index] = weight;
                sigmas[corr_index] = sigma;
                flags[corr_index] = product_flag;
                write_flag_categories(
                    &mut flag_levels,
                    product_categories,
                    corr_index,
                    0,
                    n_corr,
                    n_chan,
                );
            }
        } else if stokes.len() == 1 && baseline_data.len() == n_chan {
            let corr_index = corr_types
                .iter()
                .position(|code| *code == stokes_code(stokes[0]))
                .ok_or_else(|| VlaError::import("correlation type not found in spectral row"))?;
            let bl_sensitivity =
                baseline_sensitivity(record, ant1, ant2, if_usage[0]).unwrap_or(1.0);
            let (weight, sigma) = visibility_weight_sigma(
                descriptor.channel_width_hz,
                integration_seconds,
                bl_sensitivity,
                apply_tsys,
                is_scaled_by_nominal_sensitivity,
            );
            let (product_flag, product_categories) =
                product_flagging(record, ant1, ant2, if_usage[0], shadowed)?;
            for (chan_index, &raw_value) in baseline_data.iter().enumerate() {
                values[corr_index + chan_index * n_corr] = scale_visibility(
                    raw_value,
                    bl_sensitivity,
                    apply_tsys,
                    is_scaled_by_nominal_sensitivity,
                );
                flags[corr_index + chan_index * n_corr] = product_flag;
                write_flag_categories(
                    &mut flag_levels,
                    product_categories,
                    corr_index,
                    chan_index,
                    n_corr,
                    n_chan,
                );
            }
            weights[corr_index] = weight;
            sigmas[corr_index] = sigma;
        } else {
            return Err(VlaError::import(format!(
                "unsupported CDA/data layout for {:?}: data={} stokes={} nchan={n_chan}",
                cda_id,
                baseline_data.len(),
                stokes.len()
            )));
        }
    }

    let data = ArrayValue::Complex32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), values)
            .map_err(|error| VlaError::import(format!("shape data array: {error}")))?,
    );
    let corrected_data = data.clone();
    let model_data = ArrayValue::Complex32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), model_values)
            .map_err(|error| VlaError::import(format!("shape model-data array: {error}")))?,
    );
    let flag = ArrayValue::Bool(
        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), flags)
            .map_err(|error| VlaError::import(format!("shape flag array: {error}")))?,
    );
    let flag_category = ArrayValue::Bool(
        ArrayD::from_shape_vec(
            IxDyn(&[n_corr, n_chan, DEFAULT_FLAG_CATEGORIES]).f(),
            flag_levels,
        )
        .map_err(|error| VlaError::import(format!("shape flag-category array: {error}")))?,
    );
    let weight = ArrayValue::Float32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr]).f(), weights)
            .map_err(|error| VlaError::import(format!("shape weight array: {error}")))?,
    );
    let sigma = ArrayValue::Float32(
        ArrayD::from_shape_vec(IxDyn(&[n_corr]).f(), sigmas)
            .map_err(|error| VlaError::import(format!("shape sigma array: {error}")))?,
    );
    Ok(NormalizedBaselineRow {
        antenna1_archive: ant1,
        antenna2_archive: ant2,
        corr_types: corr_types.to_vec(),
        uvw_m,
        data,
        corrected_data,
        model_data,
        flag,
        flag_category,
        weight,
        sigma,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PHYSICAL_RECORD_SIZE;

    fn encode_modcomp_f64(value: f64) -> [u8; 8] {
        if value == 0.0 {
            return [0; 8];
        }
        let neg = value < 0.0;
        let abs = value.abs();
        let bits = abs.to_bits();
        let ieee_exp = ((bits >> 52) & 0x7ff) as i32 - 1023;
        let ieee_mant = (bits & ((1_u64 << 52) - 1)) | (1_u64 << 52);
        // abs = (ieee_mant / 2^53) * 2^(ieee_exp + 1), with 0.5 <= m < 1.0
        let modcomp_exp = (ieee_exp + 1 + 256) as u64;
        let modcomp_mant = ieee_mant << 1; // 54-bit fraction with MSB at bit 53
        let mut word = ((modcomp_exp & 0x1ff) << 54) | (modcomp_mant & ((1_u64 << 54) - 1));
        if neg {
            word = word.wrapping_neg();
        }
        word.to_be_bytes()
    }

    fn build_continuum_logical_record(
        n_antennas: u16,
        subarray_id: i16,
        bw_code: u8,
    ) -> LogicalRecord {
        let sda_word: u32 = 36;
        let sda_words: u32 = 180;
        let ada_word: u32 = sda_word + sda_words;
        let ada_words: u16 = 72;
        let cda_word: u32 = ada_word + u32::from(n_antennas) * u32::from(ada_words);
        let bl_words: u16 = 14;
        let n_baselines = u32::from(n_antennas)
            + u32::from(n_antennas) * u32::from(n_antennas.saturating_sub(1)) / 2;
        let total_words: u32 = cda_word + n_baselines.max(1) * u32::from(bl_words);
        let mut bytes = vec![0_u8; (total_words as usize) * 2];

        // RCA
        bytes[0..4].copy_from_slice(&(total_words as i32).to_be_bytes());
        bytes[2 * 3..2 * 3 + 2].copy_from_slice(&25_u16.to_be_bytes());
        bytes[2 * 4..2 * 4 + 4].copy_from_slice(&53_000_u32.to_be_bytes());
        bytes[2 * 12..2 * 12 + 4].copy_from_slice(&sda_word.to_be_bytes());
        bytes[2 * 14..2 * 14 + 4].copy_from_slice(&ada_word.to_be_bytes());
        bytes[2 * 16..2 * 16 + 2].copy_from_slice(&ada_words.to_be_bytes());
        bytes[2 * 17..2 * 17 + 2].copy_from_slice(&n_antennas.to_be_bytes());
        bytes[2 * 18..2 * 18 + 4].copy_from_slice(&cda_word.to_be_bytes());
        bytes[2 * 20..2 * 20 + 2].copy_from_slice(&2_u16.to_be_bytes());
        bytes[2 * 21..2 * 21 + 2].copy_from_slice(&bl_words.to_be_bytes());

        // SDA
        let s = (sda_word as usize) * 2;
        bytes[s..s + 2].copy_from_slice(&subarray_id.to_be_bytes());
        bytes[s + 2..s + 18].copy_from_slice(b"3C286           ");
        bytes[s + 2 * 10..s + 2 * 10 + 2].copy_from_slice(b"A ");
        bytes[s + 2 * 11..s + 2 * 11 + 6].copy_from_slice(b"AG189 ");
        bytes[s + 2 * 15..s + 2 * 15 + 2].copy_from_slice(b"  ");
        bytes[s + 2 * 16] = b' ';
        bytes[s + 2 * 19..s + 2 * 19 + 2].copy_from_slice(&192_i16.to_be_bytes());
        bytes[s + 2 * 24..s + 2 * 24 + 8].copy_from_slice(&encode_modcomp_f64(1.0));
        bytes[s + 2 * 28..s + 2 * 28 + 8].copy_from_slice(&encode_modcomp_f64(0.5));
        bytes[s + 2 * 40..s + 2 * 40 + 8].copy_from_slice(&encode_modcomp_f64(4.86));
        bytes[s + 2 * 56..s + 2 * 56 + 8].copy_from_slice(&encode_modcomp_f64(4.885));
        bytes[s + 2 * 72..s + 2 * 72 + 8].copy_from_slice(&encode_modcomp_f64(1.0));
        bytes[s + 2 * 100] = (bw_code & 0x0f) << 4;
        bytes[s + 2 * 153] = b'T';
        bytes[s + 2 * 153 + 1] = b'F';
        bytes[s + 2 * 157..s + 2 * 157 + 4].copy_from_slice(b"    ");
        bytes[s + 2 * 161..s + 2 * 161 + 2].copy_from_slice(&2000_i16.to_be_bytes());

        // ADAs
        for ant in 0..usize::from(n_antennas) {
            let a = (ada_word as usize + ant * usize::from(ada_words)) * 2;
            bytes[a] = (ant + 1) as u8;
            for if_idx in 0..4 {
                bytes[a + 2 * (64 + if_idx)..a + 2 * (64 + if_idx) + 2]
                    .copy_from_slice(&0x2000_u16.to_be_bytes());
            }
        }

        let mut physical = vec![0_u8; PHYSICAL_RECORD_SIZE];
        physical[0..2].copy_from_slice(&1_u16.to_be_bytes());
        physical[2..4].copy_from_slice(&1_u16.to_be_bytes());
        physical[4..4 + bytes.len()].copy_from_slice(&bytes);
        let mut reader = VlaDiskReader::new("synthetic.exp", physical.as_slice());
        reader.next_record().unwrap().unwrap()
    }

    #[test]
    fn zero_baseline_records_skip_cleanly_in_normalize_and_pass1() {
        let measures = casa_measures::MeasuresRuntime::open_discovered(Default::default()).unwrap();
        let tempdir = tempfile::tempdir().unwrap();
        let archive = tempdir.path().join("single-ant.exp");
        let rec1 = build_continuum_logical_record(1, 1, 0);
        let rec2 = build_continuum_logical_record(2, 1, 0);

        let mut options = ImportVlaOptions {
            archivefiles: vec![archive.clone()],
            autocorr: false,
            ..ImportVlaOptions::default()
        };
        let selection = ArchiveSelection::new(&options).unwrap();
        let mut tol = options.frequencytol_hz;
        assert!(
            normalize_record(&rec1, &options, &selection, &measures, &mut tol)
                .unwrap()
                .is_none()
        );
        let rec0 = build_continuum_logical_record(0, 1, 0);
        assert!(
            normalize_record(&rec0, &options, &selection, &measures, &mut tol)
                .unwrap()
                .is_none()
        );

        // With autocorr=true, the 1-antenna record yields 1 autocorrelation baseline.
        options.autocorr = true;
        let normalized = normalize_record(&rec1, &options, &selection, &measures, &mut tol)
            .unwrap()
            .expect("1-antenna record with autocorr=true");
        assert_eq!(normalized.groups[0].baselines.len(), 1);

        // End-to-end MSv2 import of [1-ant record, 2-ant record] with autocorr=false succeeds.
        let mut stream = Vec::new();
        for rec in [&rec1, &rec2] {
            let mut block = vec![0_u8; PHYSICAL_RECORD_SIZE];
            block[0..2].copy_from_slice(&1_u16.to_be_bytes());
            block[2..4].copy_from_slice(&1_u16.to_be_bytes());
            block[4..4 + rec.bytes().len()].copy_from_slice(rec.bytes());
            stream.extend_from_slice(&block);
        }
        std::fs::write(&archive, stream).unwrap();
        let vis = tempdir.path().join("mixed.ms");
        let report = import_archive_files_to_measurement_set_from_options(&ImportVlaOptions {
            archivefiles: vec![archive.clone()],
            vis: Some(vis.clone()),
            autocorr: false,
            ..ImportVlaOptions::default()
        })
        .unwrap();
        assert_eq!(report.logical_records_seen, 2);
        assert_eq!(report.logical_records_imported, 1);
        assert_eq!(report.logical_records_skipped, 1);
        assert_eq!(report.main_rows_written, 1);

        // End-to-end MSv4 import with trailing slash and a 1-antenna record skips cleanly and publishes.
        let msv4_vis = tempdir.path().join("mixed.ps.zarr");
        let msv4_with_slash = PathBuf::from(format!("{}/", msv4_vis.display()));
        let msv4_report = import_archive_files_to_measurement_set_from_options(&ImportVlaOptions {
            archivefiles: vec![archive],
            vis: Some(msv4_with_slash),
            outformat: ImportVlaFormat::Msv4,
            autocorr: false,
            ..ImportVlaOptions::default()
        })
        .unwrap();
        assert_eq!(msv4_report.vis, msv4_vis);
        assert_eq!(msv4_report.logical_records_seen, 2);
        assert_eq!(msv4_report.logical_records_imported, 1);
        assert_eq!(msv4_report.logical_records_skipped, 1);
        assert_eq!(msv4_report.main_rows_written, 1);
        assert!(msv4_vis.join("zarr.json").is_file());
        assert!(
            !msv4_report
                .losses
                .iter()
                .any(|loss| loss.contains("OBSERVATION.RELEASE_DATE")),
            "{:?}",
            msv4_report.losses
        );
        let ds_meta: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(msv4_vis.join("mixed_0/zarr.json")).unwrap(),
        )
        .unwrap();
        let release_date = ds_meta["attributes"]["observation_info"]["release_date"]
            .as_str()
            .expect("MSv4 observation_info.release_date");
        assert!(
            release_date.starts_with("2005-06-27T"),
            "unexpected UTC release_date: {release_date}"
        );
    }

    #[test]
    fn rejects_subarray_zero_and_infinite_continuum_bandwidth() {
        let measures = casa_measures::MeasuresRuntime::open_discovered(Default::default()).unwrap();
        let options = ImportVlaOptions {
            archivefiles: vec![PathBuf::from("synthetic.exp")],
            ..ImportVlaOptions::default()
        };
        let selection = ArchiveSelection::new(&options).unwrap();
        let mut tol = options.frequencytol_hz;

        let bad_subarray = build_continuum_logical_record(2, 0, 0);
        let err =
            normalize_record(&bad_subarray, &options, &selection, &measures, &mut tol).unwrap_err();
        assert!(err.to_string().contains("invalid subarray id: 0"), "{err}");

        let inf_bw = build_continuum_logical_record(2, 1, 9);
        let err = normalize_record(&inf_bw, &options, &selection, &measures, &mut tol).unwrap_err();
        assert!(
            err.to_string().contains("invalid spectral metadata"),
            "{err}"
        );
    }
}
