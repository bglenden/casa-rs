// SPDX-License-Identifier: LGPL-3.0-or-later
//! Select compatible spectral axes and admit the grid before forming it.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::spectral::{ResolvedSpectralAxis, StokesSelection, WindowAxis};
use super::{
    MovingSource, TotalPowerError, TotalPowerRequest, coordinates::rest_frequency, failure,
};
use crate::RunContext;
use casa_coordinates::{Coordinate, CoordinateSystem, DirectionCoordinate, StokesCoordinate};
use casa_core::measures::MeasuresProvider;
use casa_core::measures::epoch::MEpoch;
use casa_imaging_runtime::{Demand, Reservation, admit};
use casa_imaging_singledish::{FlagMerge, GridFunction, GridShape, KernelTable, TotalPowerGrid};
use casa_numerics::PrimaryBeam;
use casa_observation::{Catalogue, FieldId, Observation, PartitionId, ScanId, WindowId};

pub(crate) fn selected_partitions(
    catalogue: &Catalogue,
    intent: &str,
    windows: &[WindowId],
    fields: &[FieldId],
    scans: &[ScanId],
) -> Result<Vec<PartitionId>, TotalPowerError> {
    let mut partitions = if intent.is_empty() {
        catalogue.partition_ids()
    } else {
        catalogue.partitions_with_intent(intent).map_err(failure)?
    };
    partitions.retain(|id| {
        let entry = catalogue.partition(*id);
        (windows.is_empty() || windows.contains(&entry.window))
            && (fields.is_empty() || entry.fields.iter().any(|field| fields.contains(field)))
            && (scans.is_empty()
                || entry.scans.is_empty()
                || entry.scans.iter().any(|scan| scans.contains(scan)))
    });
    if partitions.is_empty() {
        return Err(failure(
            "No match found for the requested intent, field, and spectral windows",
        ));
    }
    Ok(partitions)
}

pub(super) fn validate_partitions(
    catalogue: &Catalogue,
    partitions: &[PartitionId],
    selected_fields: &[FieldId],
    moving_source: Option<MovingSource>,
    stokes: &StokesSelection,
) -> Result<(), TotalPowerError> {
    for &id in partitions {
        let current = catalogue.partition(id);
        if moving_source == Some(MovingSource::TrackField)
            && current
                .fields
                .iter()
                .filter(|field| selected_fields.is_empty() || selected_fields.contains(field))
                .any(|field| catalogue.fields[field.0 as usize].ephemeris.is_none())
        {
            return Err(failure(
                "TRACKFIELD requires every selected field to carry an ephemeris",
            ));
        }
        stokes.correlation_map(&current.correlations)?;
    }
    Ok(())
}

pub(super) fn collect_window_axes(
    catalogue: &Catalogue,
    partitions: &[PartitionId],
    window_channels: &BTreeMap<WindowId, Vec<usize>>,
) -> (Vec<WindowAxis>, bool) {
    let first = catalogue.partition(partitions[0]);
    let mut all_identical = true;
    let mut seen_windows: Vec<WindowId> = Vec::new();
    let mut axes: Vec<WindowAxis> = Vec::new();
    for &id in partitions {
        let entry = catalogue.partition(id);
        if entry.frequency_frame != first.frequency_frame
            || entry.frequencies_hz != first.frequencies_hz
        {
            all_identical = false;
        }
        if seen_windows.contains(&entry.window) {
            continue;
        }
        seen_windows.push(entry.window);
        if let Some(selected) = window_channels.get(&entry.window)
            && !selected.is_empty()
        {
            let freqs = selected
                .iter()
                .filter_map(|&c| entry.frequencies_hz.get(c).copied())
                .collect();
            let widths = selected
                .iter()
                .filter_map(|&c| entry.channel_widths_hz.get(c).copied())
                .collect();
            axes.push(WindowAxis {
                frequencies_hz: freqs,
                widths_hz: widths,
            });
        } else {
            axes.push(WindowAxis {
                frequencies_hz: entry.frequencies_hz.clone(),
                widths_hz: entry.channel_widths_hz.clone(),
            });
        }
    }
    (axes, all_identical)
}

pub(super) fn validate_grid_shape(
    shape: GridShape,
    direction: &DirectionCoordinate,
) -> Result<(), TotalPowerError> {
    if shape.nx == 0
        || shape.ny == 0
        || shape.planes == 0
        || shape.channels == 0
        || shape.nx.checked_mul(shape.ny).is_none_or(|n| {
            n > u32::MAX as usize
                || n.checked_mul(shape.planes)
                    .and_then(|np| np.checked_mul(shape.channels))
                    .is_none()
        })
    {
        return Err(failure("image dimensions are zero or too large"));
    }
    if direction
        .increment()
        .iter()
        .any(|v| !v.is_finite() || *v == 0.)
    {
        return Err(failure("image cells must be finite and nonzero"));
    }
    Ok(())
}

pub(super) fn allocate_grid(
    shape: GridShape,
    direction: &DirectionCoordinate,
    kernel: GridFunction,
    flag_merge: FlagMerge,
    telescope: &str,
    ref_frequency_hz: f64,
    context: &RunContext,
) -> Result<(TotalPowerGrid, Reservation), TotalPowerError> {
    let primary = if kernel == GridFunction::PrimaryBeam {
        Some(
            PrimaryBeam::for_telescope(telescope, ref_frequency_hz)
                .ok_or_else(|| failure("unsupported telescope primary beam"))?,
        )
    } else {
        None
    };
    let pixels = primary.as_ref().map_or(0, |beam| {
        beam.pattern()
            .support_pixels(direction.increment()[0], ref_frequency_hz)
    });
    if kernel.support().unwrap_or(pixels) > (i32::MAX as usize / 300) {
        return Err(failure("kernel support exceeds CASA's index range"));
    }
    let mut forming = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power kernel",
            memory: kernel.forming_bytes(pixels),
        },
    )
    .map_err(failure)?;
    let table = if let Some(primary) = primary {
        KernelTable::primary_beam(
            &primary.pattern(),
            direction.increment()[0],
            ref_frequency_hz,
        )
    } else {
        KernelTable::new(kernel).map_err(failure)?
    };
    forming.retain(table.bytes());
    let grid_memory = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power grid",
            memory: TotalPowerGrid::bytes(shape, &table, shape.channels),
        },
    )
    .map_err(failure)?;
    let grid = TotalPowerGrid::new(shape, table, flag_merge, grid_memory).map_err(failure)?;
    // The grid's reservation includes its kernel; no allocation escapes admission.
    forming.retain(0);
    Ok((grid, forming))
}

pub(super) struct Plan {
    pub partitions: Vec<PartitionId>,
    pub shape: GridShape,
    pub coordinates: CoordinateSystem,
    pub axis: ResolvedSpectralAxis,
}

impl Plan {
    pub fn new(
        observation: &dyn Observation,
        request: &TotalPowerRequest,
        anchor_epoch: Option<&MEpoch>,
        measures: &Arc<dyn MeasuresProvider>,
    ) -> Result<Self, TotalPowerError> {
        let catalogue = observation.catalogue();
        let partitions = selected_partitions(
            catalogue,
            &request.intent,
            &request.windows,
            &request.fields,
            &request.scans,
        )?;
        validate_partitions(
            catalogue,
            &partitions,
            &request.fields,
            request.moving_source,
            &request.stokes,
        )?;
        let first = partitions[0];
        let entry = catalogue.partition(first);
        let rest_hz = rest_frequency(
            catalogue,
            first,
            request.rest_frequency_hz,
            !request.windows.is_empty(),
        )?;
        let axis = if let Some(spec) = &request.spectral {
            let (windows, all_identical) =
                collect_window_axes(catalogue, &partitions, &request.window_channels);
            let anchor_field = entry
                .fields
                .iter()
                .copied()
                .find(|f| request.fields.is_empty() || request.fields.contains(f))
                .or_else(|| entry.fields.first().copied())
                .unwrap_or(FieldId(0));
            ResolvedSpectralAxis::build(
                spec,
                catalogue,
                &windows,
                entry.frequency_frame,
                anchor_epoch,
                anchor_field,
                &request.direction,
                rest_hz,
                all_identical,
                !request.window_channels.is_empty(),
                measures,
            )?
        } else {
            ResolvedSpectralAxis::from_native_channels(
                catalogue,
                &partitions,
                request.channels.clone(),
                rest_hz,
            )?
        };
        let shape = GridShape {
            nx: request.size[0],
            ny: request.size[1],
            planes: request.stokes.planes.len(),
            channels: axis.nchan(),
        };
        validate_grid_shape(shape, &request.direction)?;
        let mut coordinates = CoordinateSystem::new();
        coordinates.add_coordinate(request.direction.clone());
        coordinates.add_coordinate(StokesCoordinate::new(request.stokes.planes.clone()));
        coordinates.add_coordinate(axis.coordinate.clone());
        Ok(Self {
            partitions,
            shape,
            coordinates,
            axis,
        })
    }

    pub fn grid(
        &self,
        observation: &dyn Observation,
        request: &TotalPowerRequest,
        context: &RunContext,
    ) -> Result<(TotalPowerGrid, Reservation), TotalPowerError> {
        let catalogue = observation.catalogue();
        let entry = catalogue.partition(self.partitions[0]);
        let telescope = &catalogue.observation(entry.observation).telescope;
        allocate_grid(
            self.shape,
            &request.direction,
            request.kernel,
            request.stokes.flag_merge,
            telescope,
            self.axis.reference_frequency_hz(),
            context,
        )
    }
}
