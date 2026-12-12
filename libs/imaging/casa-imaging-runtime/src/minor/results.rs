// SPDX-License-Identifier: LGPL-3.0-or-later
//! Model update encoding and traced-component extraction for one solved plane.

use casa_imaging_deconvolution::{Delta, DenseModelPlane, ModelLifecycleError, PlaneShape};
use casa_imaging_model::{ModelCell, ModelDeltaTerm, ModelValue, ReconstructionAlgorithm};

use super::{
    Inputs, MinorCycleRunError, Physical, PlaneData, PlaneKey, RESULT_TERM_BYTES,
    RESULT_TRACE_BYTES, TracedComponent, dense_plane_bytes,
};

/// The model coefficient a plane's term `term` goes to: the Taylor term, or
/// the channel of a cube plane.
pub(super) const fn coefficient(inputs: &Inputs<'_>, key: PlaneKey, term: usize) -> usize {
    if inputs.taylor { term } else { key.channel }
}

/// Decide per term whether `delta` is emitted sparsely or as a `DenseModelPlane`,
/// returning `(use_dense, sparse_entries, dense_count, total_admitted_bytes)`.
pub(super) fn plan_delta_updates(
    delta: &Delta,
    shape: PlaneShape,
) -> (Vec<bool>, usize, usize, u64) {
    let dense_cost = dense_plane_bytes(shape);
    let mut use_dense = Vec::with_capacity(delta.term_count());
    let mut sparse_entries = 0_usize;
    let mut dense_count = 0_usize;
    for term in 0..delta.term_count() {
        let count = delta.non_zero_count(term);
        let dense = (count as u64).saturating_mul(RESULT_TERM_BYTES) > dense_cost;
        if dense {
            dense_count += 1;
        } else {
            sparse_entries += count;
        }
        use_dense.push(dense);
    }
    let memory = RESULT_TRACE_BYTES
        .saturating_add((sparse_entries as u64).saturating_mul(RESULT_TERM_BYTES))
        .saturating_add((dense_count as u64).saturating_mul(dense_cost));
    (use_dense, sparse_entries, dense_count, memory)
}

/// Materialize one `delta` term into either `dense` (reusing an already promoted
/// `Vec<f64>` in place) or canonical `terms`.
#[allow(clippy::too_many_arguments)]
pub(super) fn encode_delta_term(
    delta: &mut Delta,
    term: usize,
    (key, coeff): (PlaneKey, usize),
    shape: PlaneShape,
    physical: &Physical<'_>,
    inputs: &Inputs<'_>,
    use_dense: bool,
    (terms, dense): (&mut Vec<(usize, ModelDeltaTerm)>, &mut Vec<DenseModelPlane>),
) -> Result<(), MinorCycleRunError> {
    if use_dense {
        let values = if let Some(mut values) = delta.take_dense(term) {
            for (index, flux) in values.iter_mut().enumerate() {
                if *flux != 0.0 {
                    *flux = physical.apply(*flux, index)?;
                }
            }
            values
        } else {
            let mut values = vec![0.0; shape.len()];
            for (index, flux) in delta.term(term) {
                values[index] = physical.apply(flux, index)?;
            }
            values
        };
        dense.push(DenseModelPlane::new(
            key.domain,
            coeff,
            key.polarization,
            values,
        ));
    } else {
        for (index, flux) in delta.term(term) {
            let value = physical.apply(flux, index)?;
            if value == 0.0 {
                continue;
            }
            let cell = ModelCell::new(key.domain, coeff, key.polarization, shape.pixel(index));
            let flat = inputs
                .base
                .shape()
                .flat_index(cell)
                .ok_or(ModelLifecycleError::CellOutsideShape)?;
            terms.push((
                flat,
                ModelDeltaTerm::new(
                    cell,
                    ModelValue::new(value).map_err(ModelLifecycleError::Contract)?,
                ),
            ));
        }
    }
    Ok(())
}

pub(super) fn trace(
    components: &[casa_imaging_deconvolution::Component],
    plane: &PlaneData<'_>,
    inputs: &Inputs<'_>,
    key: PlaneKey,
) -> Vec<TracedComponent> {
    let scales = match &inputs.setup.algorithm {
        ReconstructionAlgorithm::Multiscale { scales_px, .. }
        | ReconstructionAlgorithm::Mtmfs { scales_px, .. } => scales_px.as_slice(),
        _ => &[],
    };
    components
        .iter()
        .map(|component| TracedComponent {
            cell: ModelCell::new(
                key.domain,
                coefficient(inputs, key, component.term),
                key.polarization,
                plane.shape.pixel(component.index),
            ),
            flux: component.flux,
            scale_px: scales.get(component.scale).copied().unwrap_or(0.0),
        })
        .collect()
}
