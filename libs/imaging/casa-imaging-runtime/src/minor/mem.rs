// SPDX-License-Identifier: LGPL-3.0-or-later
//! Dense MEM minor-cycle execution and its retained model reservation.

use casa_imaging_deconvolution::{
    CycleControls, DenseModelPlane, MinorCycleView, PlaneStatistics, peak_magnitude,
};

use super::{
    Inputs, MinorCycleRunError, PlaneData, PlaneKey, Solved, coefficient, dense_plane_bytes,
    plane_pixels,
};
use crate::{Demand, HostResources, ResourcePolicy, admit};

pub(super) fn solve_mem(
    inputs: &Inputs<'_>,
    (host, policy): (&HostResources, &ResourcePolicy),
    key: PlaneKey,
    plane: &PlaneData<'_>,
    view: &MinorCycleView<'_>,
    statistics: &PlaneStatistics,
    controls: &CycleControls,
) -> Result<Solved, MinorCycleRunError> {
    let mut charge = admit(
        host,
        policy,
        &Demand {
            phase: "minor-cycle dense results",
            memory: dense_plane_bytes(plane.shape),
        },
    )?;
    let (mut outcome, mut model, mem_alpha) =
        casa_imaging_deconvolution::run_mem_plane(view, controls, statistics)?;
    let end_residual = std::mem::take(&mut outcome.end_residual);
    let peak_no_mask = match end_residual.first() {
        Some(residual) if inputs.setup.residual_pixel_mask => {
            let pixels = plane_pixels(inputs, key, plane)?;
            peak_magnitude(residual, pixels.residual_mask(true))
        }
        Some(residual) => peak_magnitude(residual, &plane.valid),
        None => statistics.peak_no_mask,
    };
    let (end_residuals, retained_residual_bytes) =
        super::retain_end_residuals(inputs.setup, key, end_residual, None);
    let retained_charge = admit(
        host,
        policy,
        &Demand {
            phase: "minor-cycle residual",
            memory: retained_residual_bytes,
        },
    )?;
    charge.join(retained_charge);
    let dense = if model.is_empty() {
        Vec::new()
    } else {
        let physical = plane.physical()?;
        for (index, value) in model.iter_mut().enumerate() {
            *value = physical.apply(*value, index)?;
        }
        vec![DenseModelPlane::new(
            key.domain,
            coefficient(inputs, key, 0),
            key.polarization,
            model,
        )]
    };
    Ok(Solved {
        outcome,
        peak_no_mask,
        terms: Vec::new(),
        dense,
        end_residuals,
        mem_alpha,
        trace: Vec::new(),
        charge,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_imaging_deconvolution::PlaneShape;

    #[test]
    fn dense_plane_bytes_matches_mem_plane_header_and_pixels() {
        assert_eq!(
            dense_plane_bytes(PlaneShape::new(4, 3)),
            12 * size_of::<f64>() as u64 + 2 * size_of::<DenseModelPlane>() as u64
        );
    }
}
