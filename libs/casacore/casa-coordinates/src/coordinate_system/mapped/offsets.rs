// SPDX-License-Identifier: LGPL-3.0-or-later

use super::{CoordinateError, CoordinateModel, CoordinateSystem};

fn convert_local_world_offsets(
    model: &CoordinateModel,
    values: &mut [f64],
    absolute: bool,
) -> Result<(), CoordinateError> {
    match model {
        CoordinateModel::Stokes(_) | CoordinateModel::Quality(_) => Ok(()),
        CoordinateModel::Direction(direction) => direction.convert_world_offset(values, absolute),
        CoordinateModel::System(system) => system.convert_world_offsets(values, absolute),
        _ => {
            for (value, reference) in values.iter_mut().zip(model.reference_value()) {
                if absolute {
                    *value += reference;
                } else {
                    *value -= reference;
                }
            }
            Ok(())
        }
    }
}

impl CoordinateSystem {
    /// Convert between absolute worlds and offsets from the reference
    /// coordinate, using each model's units (radians for directions).
    ///
    /// # Errors
    /// Returns an error if the vector has the wrong rank or a direction
    /// cannot be converted.
    pub fn convert_world_offsets(
        &self,
        world: &mut [f64],
        absolute: bool,
    ) -> Result<(), CoordinateError> {
        self.world_offset_converter(absolute)(world)
    }

    /// Convert successive world vectors in place, as in [`Self::convert_world_offsets`].
    /// The converter borrows this layout and reuses local storage and converted
    /// hidden values until it is dropped. Each call checks the public world rank.
    pub fn world_offset_converter(
        &self,
        absolute: bool,
    ) -> impl FnMut(&mut [f64]) -> Result<(), CoordinateError> + '_ {
        let rank = self.n_world_axes();
        let mut hidden = Vec::new();
        let mut local = Vec::new();
        move |world| {
            if world.len() != rank {
                return Err(CoordinateError::DimensionMismatch {
                    expected: rank,
                    got: world.len(),
                });
            }
            if let Some(maps) = self.nonconsecutive_maps() {
                for (i, (model, placement)) in
                    self.coordinates.iter().zip(&maps.placements).enumerate()
                {
                    // Prepare in first-use order so earlier conversion errors still win.
                    if i == hidden.len() {
                        hidden.push(placement.coordinate_world_replacements(model)?);
                    }
                    placement.world.gather_into(world, &hidden[i], &mut local);
                    convert_local_world_offsets(model, &mut local, absolute)?;
                    placement.world.scatter(&local, world);
                }
            } else {
                let mut rest = world;
                for model in &self.coordinates {
                    let (values, next) = rest.split_at_mut(model.n_world_axes());
                    convert_local_world_offsets(model, values, absolute)?;
                    rest = next;
                }
            }
            Ok(())
        }
    }
}
