// SPDX-License-Identifier: LGPL-3.0-or-later
//! Native PlotMS acquisition order and selected raw element flags.

use casa_observation::{AntennaId, AntennaPointing};
use casa_tables::{
    RequiredScalarColumnDestination as Scalar, RequiredScalarColumnValuesMut as Column,
    SelectedArray2DCellsMut,
};

use super::{Acquisition, PointingPlot, grant, single_track};
use crate::observation_io::{ObservationError, update::storage};
use crate::selection::{MsSelection, resolve_casa_row_indices};
use crate::subtables::direction_radians;
use crate::{
    MeasurementSet, PointingDirectionColumn, PointingReadPlan, SelectedPointingQueryDomain,
};

pub(super) fn read(
    ms: &MeasurementSet,
    selection: &MsSelection,
    name: &str,
    budget: usize,
) -> Result<Option<PointingPlot>, ObservationError> {
    let dd = ms.data_description().map_err(storage)?;
    if dd.row_count() != 1 {
        return Ok(None);
    }
    let rows = resolve_casa_row_indices(ms, selection).map_err(storage)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let Some((antenna, antenna_label)) = named_antenna(ms, name)? else {
        return Ok(None);
    };
    // The native iterator orders by observation, array, scan, state, field,
    // DD and finally TIME. This projection admits only one used DD/session.
    let mut description = Vec::new();
    let mut times = Vec::new();
    let mut key_columns: [Vec<i32>; 5] = Default::default();
    let per_row = 6 * size_of::<i32>()
        + 2 * size_of::<f64>()
        + 2 * size_of::<usize>()
        + size_of::<Acquisition>();
    let retained = rows
        .len()
        .saturating_mul(per_row)
        .saturating_add(antenna_label.capacity());
    grant(retained, budget)?;
    let [observation, array, scan, state, field] = &mut key_columns;
    let main = ms.main_table();
    main.required_scalar_columns_for_rows_into(
        &rows,
        &mut [
            Scalar::new("OBSERVATION_ID", Column::Int32(observation)),
            Scalar::new("ARRAY_ID", Column::Int32(array)),
            Scalar::new("SCAN_NUMBER", Column::Int32(scan)),
            Scalar::new("STATE_ID", Column::Int32(state)),
            Scalar::new("FIELD_ID", Column::Int32(field)),
            Scalar::new("DATA_DESC_ID", Column::Int32(&mut description)),
            Scalar::new("TIME", Column::Float64(&mut times)),
        ],
    )
    .map_err(storage)?;
    let Some(description) = one_id(&description) else {
        return Ok(None);
    };
    let Some(observation) = one_id(&key_columns[0]) else {
        return Ok(None);
    };
    let window = dd.spectral_window_id(description).map_err(storage)?;
    let pol = dd.polarization_id(description).map_err(storage)?;
    let (Ok(window), Ok(pol)) = (u32::try_from(window), usize::try_from(pol)) else {
        return Ok(None);
    };
    let frequencies = ms
        .spectral_window()
        .and_then(|table| table.chan_freq(window as usize))
        .map_err(storage)?;
    let correlations = ms
        .polarization()
        .and_then(|table| table.corr_type(pol))
        .map_err(storage)?;
    let (Some(&frequency_hz), Some(&correlation)) = (frequencies.first(), correlations.first())
    else {
        return Ok(None);
    };
    let retained = retained
        .saturating_add(frequencies.capacity().saturating_mul(size_of::<f64>()))
        .saturating_add(correlations.capacity().saturating_mul(size_of::<i32>()));
    let Some((pointing, pointing_bytes)) = track(ms, antenna, budget.saturating_sub(retained))?
    else {
        return Ok(None);
    };
    let retained = retained.saturating_add(pointing_bytes);
    let Some(usable) = display_rows(
        main,
        &rows,
        [correlations.len(), frequencies.len()],
        retained,
        budget,
    )?
    else {
        return Ok(None);
    };
    let mut order = (0..rows.len()).collect::<Vec<_>>();
    let key = |slot| key_columns.each_ref().map(|column| column[slot]);
    order.sort_unstable_by(|&left, &right| {
        key(left)
            .cmp(&key(right))
            .then_with(|| times[left].total_cmp(&times[right]))
    });
    if times.iter().any(|time| !time.is_finite())
        || order
            .windows(2)
            .any(|pair| key(pair[0]) == key(pair[1]) && times[pair[0]] == times[pair[1]])
    {
        return Ok(None);
    }
    let acquisitions = order
        .into_iter()
        .filter(|&slot| usable[slot])
        .map(|slot| Acquisition {
            time_s: times[slot],
            scan: key_columns[2][slot],
            field: key_columns[4][slot],
        })
        .collect();
    Ok(Some(PointingPlot {
        antenna: antenna.0,
        antenna_label,
        window,
        frequency_hz,
        correlation,
        observation: observation as u32,
        time_origin_mjd_s: 0.0,
        pointing,
        acquisitions,
    }))
}

fn named_antenna(
    ms: &MeasurementSet,
    name: &str,
) -> Result<Option<(AntennaId, String)>, ObservationError> {
    let antennas = ms.antenna().map_err(storage)?;
    let mut found = None;
    for id in 0..antennas.row_count() {
        let candidate = antennas.name(id).map_err(storage)?;
        if candidate == name {
            if found.is_some() {
                return Ok(None);
            }
            let station = antennas.station(id).map_err(storage)?;
            found = Some((AntennaId(id as u32), format!("{candidate}@{station}")));
        }
    }
    Ok(found)
}

fn one_id(values: &[i32]) -> Option<usize> {
    let first = *values.first()?;
    values
        .iter()
        .all(|&value| value == first)
        .then(|| usize::try_from(first).ok())
        .flatten()
}

fn track(
    ms: &MeasurementSet,
    antenna: AntennaId,
    budget: usize,
) -> Result<Option<(AntennaPointing, usize)>, ObservationError> {
    let observation = ms.observation().map_err(storage)?;
    if observation.row_count() == 0 {
        return Ok(None);
    }
    for row in 0..observation.row_count() {
        let name = observation.string(row, "TELESCOPE_NAME").map_err(storage)?;
        if !matches!(name.as_str(), "ALMA" | "ASTE" | "NRO") {
            return Ok(None);
        }
    }
    let Ok(scales) = ms
        .pointing()
        .and_then(|pointing| direction_radians(pointing.table(), "DIRECTION"))
    else {
        return Ok(None);
    };
    let mut domain = SelectedPointingQueryDomain::builder();
    for time in [-f64::MAX, f64::MAX] {
        domain
            .observe_row(antenna.0 as i32, antenna.0 as i32, time)
            .map_err(storage)?;
    }
    let domain = domain
        .finish()
        .map_err(storage)?
        .expect("the selected antenna");
    let (bound, scan_bytes) = ms
        .selected_pointing_catalog_requirements(&domain, 1)
        .map_err(storage)?;
    if bound.source_rows_scanned() == 0 {
        return Ok(None);
    }
    let rows = bound.source_rows_scanned().min(1 << 16);
    let plan = PointingReadPlan::new(rows, 1, budget.max(1)).map_err(storage)?;
    grant(
        bound
            .construction_peak_bytes()
            .saturating_add(bound.retained_bytes())
            .saturating_add(rows.saturating_mul(scan_bytes)),
        budget,
    )?;
    let catalogue = match ms.prepare_selected_pointing_catalog(
        PointingDirectionColumn::Direction,
        &domain,
        plan,
    ) {
        Ok(catalogue) => catalogue,
        // Broader native frame, direction, or polynomial cases still use the
        // normal PlotMS iterator and keep its own diagnostics.
        Err(_) => return Ok(None),
    };
    let Ok(mut series) = catalogue.series(false, scales) else {
        return Ok(None);
    };
    series.store_has_pointing = true;
    Ok(single_track(series, antenna))
}

fn display_rows(
    main: &casa_tables::Table,
    rows: &[usize],
    [correlations, channels]: [usize; 2],
    retained: usize,
    budget: usize,
) -> Result<Option<Vec<bool>>, ObservationError> {
    let column = main.column_accessor("FLAG").map_err(storage)?;
    let cell = correlations.saturating_mul(channels);
    let footprint = main.selected_cell_read_footprint("FLAG");
    let fixed = retained
        .saturating_add(column.array_cell_read_buffer_bytes().map_err(storage)?)
        .saturating_add(footprint.staging_fixed_bytes(cell).unwrap_or(usize::MAX));
    let per_row = cell
        .saturating_add(footprint.staging_bytes_per_row(cell).unwrap_or(usize::MAX))
        .saturating_add(size_of::<[usize; 8]>());
    grant(fixed.saturating_add(per_row), budget)?;
    let block =
        ((budget - fixed).min(crate::TARGET_BATCH_BYTES.max(per_row)) / per_row).min(rows.len());
    let mut flags = Vec::new();
    let mut usable = Vec::with_capacity(rows.len());
    for rows in rows.chunks(block) {
        let shapes = column.array_shapes_uncached(rows).map_err(storage)?;
        if shapes.len() != rows.len()
            || shapes
                .iter()
                .any(|shape| shape.as_deref() != Some(&[correlations, channels]))
        {
            return Ok(None);
        }
        flags.clear();
        let shape = column
            .fill_array_cells_2d_channel_range_typed_uncached(
                rows,
                0,
                channels,
                SelectedArray2DCellsMut::RowChannelBool(&mut flags),
            )
            .map_err(storage)?;
        if shape.is_none_or(|shape| {
            shape.axis0_count != correlations
                || shape.channel_count != channels
                || shape.row_count != rows.len()
        }) {
            return Ok(None);
        }
        // PlotMS tests the raw element mask for this geometry. A separate
        // MAIN FLAG_ROW does not hide the point.
        usable.extend(
            flags
                .chunks_exact(cell)
                .map(|cell| cell.iter().any(|flag| !flag)),
        );
    }
    Ok(Some(usable))
}
