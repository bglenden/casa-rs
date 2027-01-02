// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stored baseline geometry for simulation validation and plots.

use std::ops::ControlFlow;
use std::path::Path;

use casa_imaging_runtime::{Demand, Reservation, admit, free_memory};
use casa_ms::observation_io::{ObservationError, visit_stored_uvw_until};

use super::SimobserveError;
use crate::{SessionResources, SimulatorError};

/// CASA uses the largest signed u or v, including flag-covered rows.
pub(super) fn largest_signed_uv(
    path: &Path,
    resources: &SessionResources,
) -> Result<Option<f64>, SimobserveError> {
    let mut largest = None;
    visit_simulation_uvw(path, resources, &mut |[u, v, _]| {
        if !u.is_finite() || !v.is_finite() {
            return Err(SimobserveError::Table {
                table: path.to_path_buf(),
                reason: "UVW: nonfinite UVW".into(),
            });
        }
        largest = Some(largest.unwrap_or(f64::NEG_INFINITY).max(u).max(v));
        Ok(())
    })?;
    Ok(largest)
}

/// A continuation recognises interferometric data by its actual UVW.
pub(super) fn has_nonzero_uvw(
    path: &Path,
    resources: &SessionResources,
) -> Result<bool, SimobserveError> {
    let mut nonzero = false;
    visit_simulation_uvw_until(path, resources, &mut |uvw| {
        if uvw.into_iter().all(f64::is_finite) && uvw.into_iter().any(|value| value != 0.0) {
            nonzero = true;
            return Ok(ControlFlow::Break(()));
        }
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(nonzero)
}

/// Visit the stored UVW in metres under the simulation's resource policy.
/// The adapter keeps the source held and admits one bounded reading batch.
/// The visitor observes native store order, including flagged acquisitions.
///
/// # Errors
/// The store or its geometry cannot be read, the resource policy refuses a
/// batch, or the visitor returns an error.
pub fn visit_simulation_uvw(
    path: &Path,
    resources: &SessionResources,
    visit: &mut dyn FnMut([f64; 3]) -> Result<(), SimobserveError>,
) -> Result<(), SimobserveError> {
    visit_simulation_uvw_until(path, resources, &mut |uvw| {
        visit(uvw)?;
        Ok(ControlFlow::Continue(()))
    })
}

fn visit_simulation_uvw_until(
    path: &Path,
    resources: &SessionResources,
    visit: &mut dyn FnMut([f64; 3]) -> Result<ControlFlow<()>, SimobserveError>,
) -> Result<(), SimobserveError> {
    let (host, policy) = (resources.host(), resources.policy());
    let budget = usize::try_from(free_memory(host, policy)).unwrap_or(usize::MAX);
    let mut reservation = Reservation::none();
    let mut refusal = None;
    let mut visitor_error = None;
    let result = visit_stored_uvw_until(
        path,
        budget,
        &mut |wanted| {
            let wanted_bytes = wanted as u64;
            if wanted_bytes <= reservation.memory() {
                reservation.retain(wanted_bytes);
                return Ok(());
            }
            let demand = Demand {
                phase: "simobserve's stored UVW survey",
                memory: wanted_bytes - reservation.memory(),
            };
            match admit(host, policy, &demand) {
                Ok(admitted) => {
                    reservation.join(admitted);
                    Ok(())
                }
                Err(admission) => {
                    refusal = Some(admission);
                    Err(ObservationError::OverBudget {
                        what: "simobserve's stored UVW survey",
                        required: wanted,
                        budget: usize::try_from(reservation.memory()).unwrap_or(usize::MAX),
                    })
                }
            }
        },
        &mut |uvw| match visit(uvw) {
            Ok(flow) => flow,
            Err(error) => {
                visitor_error = Some(error);
                ControlFlow::Break(())
            }
        },
    );
    if let Some(error) = visitor_error {
        return Err(error);
    }
    result.map_err(|error| {
        refusal.map_or_else(
            || SimobserveError::Table {
                table: path.to_path_buf(),
                reason: format!("UVW: {error}"),
            },
            |admission| SimulatorError::admission(admission).into(),
        )
    })
}
