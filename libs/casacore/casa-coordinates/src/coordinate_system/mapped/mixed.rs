// SPDX-License-Identifier: LGPL-3.0-or-later

use crate::{CoordinateError, CoordinateModel, CoordinateSystem};

impl CoordinateSystem {
    /// Clear the transient mixed-coordinate search intervals, as on record restore.
    pub fn reset_direction_mix_ranges(&mut self) {
        for model in &mut self.coordinates {
            match model {
                CoordinateModel::Direction(direction) => direction.reset_mix_ranges(),
                CoordinateModel::System(system) => system.reset_direction_mix_ranges(),
                _ => {}
            }
        }
    }

    /// Transfer the transient search intervals after an in-place edit that
    /// preserved the coordinates and their creation order.
    pub fn retain_direction_mix_ranges(&mut self, previous: &Self) {
        for (model, old) in self.coordinates.iter_mut().zip(&previous.coordinates) {
            match (model, old) {
                (CoordinateModel::Direction(direction), CoordinateModel::Direction(old)) => {
                    direction.retain_mix_ranges(old);
                }
                (CoordinateModel::System(system), CoordinateModel::System(old)) => {
                    system.retain_direction_mix_ranges(old);
                }
                _ => {}
            }
        }
    }

    /// Update the sky intervals used by transforms with mixed pixel and
    /// world inputs. Directions with an unknown or removed axis use the
    /// corresponding reference pixel to determine the search interval.
    ///
    /// # Errors
    /// The image shape must have one length per public pixel axis. A
    /// direction projection can reject the image centre. Existing ranges are
    /// preserved if any coordinate fails.
    pub fn set_direction_mix_shape(&mut self, shape: &[i64]) -> Result<(), CoordinateError> {
        let count = self.n_pixel_axes();
        if shape.len() != count {
            return Err(CoordinateError::DimensionMismatch {
                expected: count,
                got: shape.len(),
            });
        }
        if !self.coordinates.iter().any(|model| {
            matches!(
                model,
                CoordinateModel::Direction(_) | CoordinateModel::System(_)
            )
        }) {
            return Ok(());
        }
        let maps = self.maps.as_deref().filter(|maps| !maps.concatenated);
        let mut updated = self.coordinates.clone();
        let mut start = 0;
        for (index, model) in updated.iter_mut().enumerate() {
            let end = start + model.n_pixel_axes();
            match model {
                CoordinateModel::Direction(direction) => {
                    let mut fixed = [None; 2];
                    let local = if let Some(maps) = maps {
                        let placement = &maps.placements[index];
                        [0, 1].map(|axis| {
                            if let Some(&pixel) = placement.pixel.indices.get(axis) {
                                if let Ok(public) = usize::try_from(pixel) {
                                    return shape[public];
                                }
                                if placement.world.indices[axis] >= 0 {
                                    fixed[axis] = Some(placement.pixel.replacements[axis]);
                                }
                            }
                            -1
                        })
                    } else if let Some(removed) = direction.removed_axis() {
                        let mut local = [-1; 2];
                        local[1 - removed.index] = shape[start];
                        local
                    } else {
                        [shape[start], shape[start + 1]]
                    };
                    direction.set_mix_shape(local, fixed)?;
                }
                CoordinateModel::System(system) => {
                    if let Some(maps) = maps {
                        let local = maps.placements[index]
                            .pixel
                            .indices
                            .iter()
                            .map(|&pixel| usize::try_from(pixel).map_or(-1, |public| shape[public]))
                            .collect::<Vec<_>>();
                        system.set_direction_mix_shape(&local)?;
                    } else {
                        system.set_direction_mix_shape(&shape[start..end])?;
                    }
                }
                _ => {}
            }
            start = end;
        }
        self.coordinates = updated;
        Ok(())
    }

    /// Find the absolute pixel vector from a mix of absolute world and pixel
    /// values. A true entry in `world_axes` supplies the world value at the
    /// corresponding public axis index. A false entry supplies its pixel.
    /// Direction world values use radians.
    ///
    /// # Errors
    /// Requires equal pixel and world ranks and one input slot per axis. An
    /// input combination with no solution also returns an error.
    pub fn pixels_from_mixed(
        &self,
        world: &[f64],
        pixel: &[f64],
        world_axes: &[bool],
    ) -> Result<Vec<f64>, CoordinateError> {
        let count = self.n_world_axes();
        if self.n_pixel_axes() != count {
            return Err(CoordinateError::InvalidRecord(
                "Number of pixel and world axes differs".into(),
            ));
        }
        for length in [world.len(), pixel.len(), world_axes.len()] {
            if length != count {
                return Err(CoordinateError::DimensionMismatch {
                    expected: count,
                    got: length,
                });
            }
        }
        if world_axes.iter().all(|known| *known) {
            return self.to_pixel(world);
        }
        if world_axes.iter().all(|known| !*known) {
            self.to_world(pixel)?;
            return Ok(pixel.to_vec());
        }
        let mut result = vec![0.0; count];
        if let Some(maps) = self.nonconsecutive_maps() {
            for (model, placement) in self.coordinates.iter().zip(&maps.placements) {
                let has_visible_world = placement.world.indices.iter().any(|&index| index >= 0);
                let hidden_world_is_world =
                    !matches!(model, CoordinateModel::Direction(_))
                        || !has_visible_world
                        || placement.world.indices.iter().any(|&index| {
                            usize::try_from(index).is_ok_and(|axis| world_axes[axis])
                        });
                let local_world_axes = placement
                    .world
                    .indices
                    .iter()
                    .map(|&index| {
                        usize::try_from(index)
                            .map_or(hidden_world_is_world, |axis| world_axes[axis])
                    })
                    .collect::<Vec<_>>();
                let hidden = placement.coordinate_world_replacements(model)?;
                let local_world = placement.world.gather(world, &hidden);
                let local_pixel = placement.pixel.gather(pixel, &placement.pixel.replacements);
                let converted = if placement.pixel.indices.len() != local_world_axes.len() {
                    let all_pixel_free = placement.pixel.indices.iter().all(|&index| {
                        index < 0 || usize::try_from(index).is_ok_and(|axis| world_axes[axis])
                    });
                    let all_pixel_known = placement.pixel.indices.iter().all(|&index| {
                        index < 0 || usize::try_from(index).is_ok_and(|axis| !world_axes[axis])
                    });
                    unequal_rank_pixels(
                        model,
                        &local_world,
                        &local_pixel,
                        &local_world_axes,
                        all_pixel_free,
                        all_pixel_known,
                    )?
                } else {
                    // Only independently mapped axes can supply both inputs or
                    // neither. A hidden pixel always complements its world flag.
                    for (&index, &known_world) in
                        placement.pixel.indices.iter().zip(&local_world_axes)
                    {
                        if let Ok(axis) = usize::try_from(index)
                            && world_axes[axis] != known_world
                        {
                            return Err(axis_conflict(model, known_world));
                        }
                    }
                    local_pixels(model, &local_world, &local_pixel, &local_world_axes)?
                };
                placement.pixel.scatter(&converted, &mut result);
            }
        } else {
            let mut pixel_start = 0;
            let mut world_start = 0;
            for model in &self.coordinates {
                let pixel_end = pixel_start + model.n_pixel_axes();
                let world_end = world_start + model.n_world_axes();
                let local_world = &world[world_start..world_end];
                let local_pixel = &pixel[pixel_start..pixel_end];
                let local_world_axes = &world_axes[world_start..world_end];
                let values =
                    if pixel_start != world_start || model.n_pixel_axes() != model.n_world_axes() {
                        let local_pixel_flags = &world_axes[pixel_start..pixel_end];
                        unequal_rank_pixels(
                            model,
                            local_world,
                            local_pixel,
                            local_world_axes,
                            local_pixel_flags.iter().all(|&known| known),
                            local_pixel_flags.iter().all(|&known| !known),
                        )?
                    } else {
                        local_pixels(model, local_world, local_pixel, local_world_axes)?
                    };
                result[pixel_start..pixel_end].copy_from_slice(&values);
                pixel_start = pixel_end;
                world_start = world_end;
            }
        }
        Ok(result)
    }
}

fn unequal_rank_pixels(
    model: &CoordinateModel,
    world: &[f64],
    pixel: &[f64],
    world_axes: &[bool],
    all_pixel_free: bool,
    all_pixel_known: bool,
) -> Result<Vec<f64>, CoordinateError> {
    if world_axes.iter().all(|&known| known) && all_pixel_free {
        model.to_pixel(world)
    } else if world_axes.iter().all(|&known| !known) && all_pixel_known {
        model.to_world(pixel)?;
        Ok(pixel.to_vec())
    } else {
        Err(CoordinateError::InvalidRecord(
            "Number of pixel and world axes differs".into(),
        ))
    }
}

fn axis_conflict(model: &CoordinateModel, duplicate: bool) -> CoordinateError {
    let direction = matches!(model, CoordinateModel::Direction(_));
    let origin = if direction {
        "DirectionCoordinate::toMix"
    } else {
        "Coordinate::toMix"
    };
    let reason = if duplicate {
        "duplicate pixel/world axes"
    } else if direction {
        "each coordinate must be either pixel or world"
    } else {
        "each axis must be either pixel or world"
    };
    CoordinateError::ConversionFailed(format!("{origin} - {reason}"))
}

fn local_pixels(
    model: &CoordinateModel,
    world: &[f64],
    pixel: &[f64],
    world_axes: &[bool],
) -> Result<Vec<f64>, CoordinateError> {
    if world_axes.iter().all(|known| *known) {
        return model.to_pixel(world);
    }
    if world_axes.iter().all(|known| !*known) {
        model.to_world(pixel)?;
        return Ok(pixel.to_vec());
    }
    if let CoordinateModel::System(system) = model {
        return system.pixels_from_mixed(world, pixel, world_axes);
    }
    if let CoordinateModel::Direction(direction) = model {
        let fixed_pixel = usize::from(world_axes[0]);
        let world = world.try_into().expect("two direction world axes");
        let pixel = pixel.try_into().expect("two direction pixel axes");
        return Ok(direction
            .pixels_from_mixed(world, pixel, fixed_pixel)?
            .to_vec());
    }
    // Casacore's default coordinate mixer converts from the supplied world
    // axes and reference values, then overlays the supplied pixel axes.
    let mut reference_world = model.reference_value();
    for (index, &known) in world_axes.iter().enumerate() {
        if known {
            reference_world[index] = world[index];
        }
    }
    let mut converted = model.to_pixel(&reference_world)?;
    let mut reference_pixel = model.reference_pixel();
    for (index, (&known_world, &value)) in world_axes.iter().zip(pixel).enumerate() {
        if !known_world {
            converted[index] = value;
            reference_pixel[index] = value;
        }
    }
    model.to_world(&reference_pixel)?;
    Ok(converted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coordinate, DirectionCoordinate, LinearCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_core::{ArrayValue, Value};

    fn make_unequal_child(hide_world: bool) -> CoordinateSystem {
        let mut child = CoordinateSystem::new();
        child.add_coordinate(
            LinearCoordinate::new(2, Vec::new(), Vec::new())
                .with_reference_value(vec![10.0, 20.0])
                .with_increment(vec![2.0, 4.0]),
        );
        let mut rec = child.to_record();
        if hide_world {
            rec.upsert(
                "worldmap0",
                Value::Array(ArrayValue::from_i32_vec(vec![0, -2])),
            );
            rec.upsert(
                "worldreplace0",
                Value::Array(ArrayValue::from_f64_vec(vec![0.0, 28.0])),
            );
        } else {
            rec.upsert(
                "pixelmap0",
                Value::Array(ArrayValue::from_i32_vec(vec![0, -2])),
            );
            rec.upsert(
                "pixelreplace0",
                Value::Array(ArrayValue::from_f64_vec(vec![0.0, 3.0])),
            );
        }
        CoordinateSystem::from_mapped_record(&rec).unwrap()
    }

    #[test]
    fn unequal_rank_nested_systems_do_not_panic_or_drop_flags() {
        let mut outer = CoordinateSystem::new();
        outer.add_coordinate(make_unequal_child(true)); // 2 pixel, 1 world
        outer.add_coordinate(make_unequal_child(false)); // 1 pixel, 2 world
        assert_eq!((outer.n_pixel_axes(), outer.n_world_axes()), (3, 3));

        // Previously panicked with index OOB in local_pixels.
        assert!(matches!(
            outer.pixels_from_mixed(&[12.0, 14.0, 28.0], &[1.0, 2.0, 3.0], &[false, true, false]),
            Err(CoordinateError::InvalidRecord(_))
        ));

        // Mapped layout with unequal-rank child also rejects mixed flags without zip truncation.
        let mut mapped = outer.clone();
        mapped.transpose_axes(&[2, 1, 0], &[2, 1, 0]).unwrap();
        assert!(matches!(
            mapped.pixels_from_mixed(&[28.0, 14.0, 12.0], &[3.0, 2.0, 1.0], &[true, false, false]),
            Err(CoordinateError::InvalidRecord(_))
        ));

        // All-world children beside an all-pixel sibling succeed cleanly.
        outer.add_coordinate(LinearCoordinate::new(1, Vec::new(), Vec::new()));
        let solved = outer
            .pixels_from_mixed(
                &[12.0, 14.0, 28.0, 0.0],
                &[0.0, 0.0, 0.0, 9.0],
                &[true, true, true, false],
            )
            .unwrap();
        assert_eq!(solved, [1.0, 2.0, 2.0, 9.0]);
    }

    #[test]
    fn doubly_hidden_direction_world_axes_use_worldreplace_in_mixed() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::TAN),
            [0.2, 0.3],
            [-0.01, 0.01],
            [5.0, 6.0],
        ));
        cs.add_coordinate(LinearCoordinate::new(2, Vec::new(), Vec::new()));
        cs.add_coordinate(LinearCoordinate::new(1, Vec::new(), Vec::new()));
        let mut rec = cs.to_record();
        rec.upsert(
            "worldmap0",
            Value::Array(ArrayValue::from_i32_vec(vec![-1, -2])),
        );
        rec.upsert(
            "pixelmap0",
            Value::Array(ArrayValue::from_i32_vec(vec![0, 1])),
        );
        rec.upsert(
            "worldreplace0",
            Value::Array(ArrayValue::from_f64_vec(vec![0.2, 0.3])),
        );
        rec.upsert(
            "worldmap1",
            Value::Array(ArrayValue::from_i32_vec(vec![0, 1])),
        );
        rec.upsert(
            "pixelmap1",
            Value::Array(ArrayValue::from_i32_vec(vec![-1, -2])),
        );
        rec.upsert("worldmap2", Value::Array(ArrayValue::from_i32_vec(vec![2])));
        rec.upsert("pixelmap2", Value::Array(ArrayValue::from_i32_vec(vec![2])));
        let mapped = CoordinateSystem::from_mapped_record(&rec).unwrap();
        let solved = mapped
            .pixels_from_mixed(&[10.0, 20.0, 0.0], &[0.0, 0.0, 7.0], &[true, true, false])
            .unwrap();
        assert!((solved[0] - 5.0).abs() < 1e-10);
        assert!((solved[1] - 6.0).abs() < 1e-10);
        assert_eq!(solved[2], 7.0);
    }

    #[test]
    fn nested_system_direction_mix_ranges_and_atomic_shape_failure() {
        let mut child = CoordinateSystem::new();
        child.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [25_f64.to_radians(), 17_f64.to_radians()],
            [-0.13_f64.to_radians(), 0.1_f64.to_radians()],
            [4.0, 5.0],
        ));
        let mut outer = CoordinateSystem::new();
        outer.add_coordinate(child);
        let target = [4.3, 5.4];
        let world = outer.to_world(&target).unwrap();
        // Default full-sky range fails on SIN, shape narrows range inside nested System.
        assert!(
            outer
                .pixels_from_mixed(&world, &target, &[true, false])
                .is_err()
        );
        outer.set_direction_mix_shape(&[30, 40]).unwrap();
        let solved = outer
            .pixels_from_mixed(&world, &target, &[true, false])
            .unwrap();
        assert!((solved[0] - target[0]).abs() < 1e-8 && (solved[1] - target[1]).abs() < 1e-8);
        let mut fresh = CoordinateSystem::from_record(&outer.to_record()).unwrap();
        fresh.retain_direction_mix_ranges(&outer);
        assert!(
            fresh
                .pixels_from_mixed(&world, &target, &[true, false])
                .is_ok()
        );
        fresh.reset_direction_mix_ranges();
        assert!(
            fresh
                .pixels_from_mixed(&world, &target, &[true, false])
                .is_err()
        );

        // Two directions: failure on the second leaves the first direction's ranges unchanged.
        let mut two = CoordinateSystem::new();
        two.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [25_f64.to_radians(), 17_f64.to_radians()],
            [-0.13_f64.to_radians(), 0.1_f64.to_radians()],
            [4.0, 5.0],
        ));
        two.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-10_f64.to_radians(), 10_f64.to_radians()],
            [0.0, 0.0],
        ));
        // Second direction's midpoint (100, 100) is far outside SIN horizon -> fails.
        assert!(two.set_direction_mix_shape(&[30, 40, 200, 200]).is_err());
        // First direction must still have default (un-narrowed) ranges, not [30, 40].
        assert!(
            two.pixels_from_mixed(
                &[world[0], world[1], 0.0, 0.0],
                &[target[0], target[1], 0.0, 0.0],
                &[true, false, false, false],
            )
            .is_err()
        );
    }

    fn rename_to_modern(
        record: &mut casa_core::RecordValue,
        old_key: &str,
        new_key: &str,
        kind: &str,
    ) {
        let Some(Value::Record(mut inner)) = record.remove(old_key) else {
            panic!("missing {old_key}");
        };
        inner.upsert(
            "coordinate_type",
            Value::Scalar(casa_core::ScalarValue::String(kind.into())),
        );
        record.upsert(new_key, Value::Record(inner));
    }

    #[test]
    fn modern_coordinate_n_records_support_all_editors_and_preserve_stokes_metadata() {
        use crate::{SpectralCoordinate, StokesCoordinate, StokesType, TabularCoordinate};
        use casa_core::ScalarValue;
        use casa_core::measures::frequency::FrequencyRef;

        // Tabular under coordinate0: unit rescale, scalar edit, and rename all work.
        let mut tab_cs = CoordinateSystem::new();
        tab_cs.add_coordinate(TabularCoordinate::new(
            vec![0., 1.],
            vec![1000., 2000.],
            "orig",
            "Hz",
        ));
        let mut tab_rec = tab_cs.to_record();
        rename_to_modern(&mut tab_rec, "tabular0", "coordinate0", "Tabular");
        let Some(Value::Record(inner)) = tab_rec.get_mut("coordinate0") else {
            unreachable!()
        };
        inner.upsert("name", Value::Scalar(ScalarValue::String("orig".into())));
        inner.upsert("unit", Value::Scalar(ScalarValue::String("Hz".into())));
        let (updated, old_unit) =
            CoordinateSystem::set_axis_unit_in_record(&mut tab_rec, 0, "kHz").unwrap();
        assert_eq!(old_unit, "Hz");
        assert_eq!(updated.to_world(&[0.0]).unwrap(), [1.0]);
        let (updated, _) =
            CoordinateSystem::set_reference_pixel_in_record(&mut tab_rec, 0, 2.0).unwrap();
        assert_eq!(updated.to_world(&[2.0]).unwrap(), [1.0]);
        let (updated, old_name) =
            CoordinateSystem::set_axis_name_in_record(&mut tab_rec, 0, "renamed").unwrap();
        assert_eq!(old_name, "orig");
        assert_eq!(updated.coordinate(0).axis_names(), ["renamed"]);

        // Stokes under coordinate0 preserves custom axis name and coordinate_type.
        let mut st_cs = CoordinateSystem::new();
        st_cs.add_coordinate(StokesCoordinate::new(vec![StokesType::I, StokesType::Q]));
        let mut st_rec = st_cs.to_record();
        CoordinateSystem::set_axis_name_in_record(&mut st_rec, 0, "Pol").unwrap();
        rename_to_modern(&mut st_rec, "stokes0", "coordinate0", "Stokes");
        let (updated, old) =
            CoordinateSystem::set_stokes_types_in_record(&mut st_rec, 0, &["U".into(), "V".into()])
                .unwrap();
        assert_eq!(old, ["I", "Q"]);
        assert_eq!(updated.coordinate(0).axis_names(), ["Pol"]);

        // Spectral + SFL Direction under coordinate0/coordinate1: edits + multi-dir guard.
        let mut mixed = CoordinateSystem::new();
        mixed.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1e6,
            0.0,
            1.42e9,
        ));
        mixed.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SFL),
            [0.0, 0.2],
            [-0.01, 0.01],
            [0.0, 0.0],
        ));
        let mut rec = mixed.to_record();
        rename_to_modern(&mut rec, "spectral0", "coordinate0", "Spectral");
        rename_to_modern(&mut rec, "direction1", "coordinate1", "Direction");
        let (updated, _) = CoordinateSystem::set_axis_unit_in_record(&mut rec, 0, "GHz").unwrap();
        assert!((updated.coordinate(0).reference_value()[0] - 1.4).abs() < 1e-12);
        let (updated, _) = CoordinateSystem::set_axis_name_in_record(&mut rec, 0, "Freq").unwrap();
        assert_eq!(updated.coordinate(0).axis_names(), ["Freq"]);
        let (updated, _) =
            CoordinateSystem::set_reference_value_in_record(&mut rec, 0, 1.5).unwrap();
        assert!((updated.coordinate(0).reference_value()[0] - 1.5).abs() < 1e-12);
        assert_eq!(updated.coordinate(1).reference_value()[1], 0.0);

        let mut two_dirs = CoordinateSystem::new();
        for _ in 0..2 {
            two_dirs.add_coordinate(DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [0.0, 0.0],
                [-0.01, 0.01],
                [0.0, 0.0],
            ));
        }
        let mut two_rec = two_dirs.to_record();
        rename_to_modern(&mut two_rec, "direction0", "coordinate0", "Direction");
        rename_to_modern(&mut two_rec, "direction1", "coordinate1", "Direction");
        assert!(CoordinateSystem::set_direction_reference_in_record(&mut two_rec, "GAL").is_err());
        assert!(CoordinateSystem::set_direction_projection_in_record(&mut two_rec, "TAN").is_err());

        // Two Stokes coordinates under coordinate0/coordinate1 hit the multi-stokes guard.
        let mut two_stokes = CoordinateSystem::new();
        two_stokes.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        two_stokes.add_coordinate(StokesCoordinate::new(vec![StokesType::Q]));
        let mut two_st_rec = two_stokes.to_record();
        rename_to_modern(&mut two_st_rec, "stokes0", "coordinate0", "Stokes");
        rename_to_modern(&mut two_st_rec, "stokes1", "coordinate1", "Stokes");
        assert!(
            CoordinateSystem::set_stokes_types_in_record(&mut two_st_rec, 0, &["U".into()])
                .is_err()
        );

        // edit_live_spectral_reference_in_record rebuilds SFL Direction under coordinate1.
        let mut live_cs = CoordinateSystem::new();
        live_cs.add_coordinate(
            SpectralCoordinate::from_tabular(
                FrequencyRef::LSRK,
                vec![0.0, 1.0],
                vec![1.4e9, 1.41e9],
                1.4e9,
                1e7,
                0.0,
                1.42e9,
            )
            .unwrap(),
        );
        live_cs.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SFL),
            [0.0, 0.2],
            [-0.01, 0.01],
            [0.0, 0.0],
        ));
        let mut live_rec = live_cs.to_record();
        rename_to_modern(&mut live_rec, "spectral0", "coordinate0", "Spectral");
        rename_to_modern(&mut live_rec, "direction1", "coordinate1", "Direction");
        let parsed = CoordinateSystem::from_record(&live_rec).unwrap();
        parsed
            .edit_live_spectral_reference_in_record(
                &mut live_rec,
                0,
                crate::TabularEdit::ReferenceValue(1.5e9),
            )
            .unwrap();
        let rebuilt = CoordinateSystem::from_record(&live_rec).unwrap();
        assert_eq!(rebuilt.coordinate(1).reference_value()[1], 0.0);
    }

    #[test]
    fn linear_tabular_spectral_and_edit_edge_cases() {
        use crate::TabularCoordinate;
        use casa_core::{RecordValue, ScalarValue};

        // Linear tabular spectral record (empty pixelvalues/worldvalues).
        let mut tab = RecordValue::default();
        tab.upsert(
            "crval",
            Value::Array(ArrayValue::from_f64_vec(vec![1.15e11])),
        );
        tab.upsert("cdelt", Value::Array(ArrayValue::from_f64_vec(vec![5e6])));
        tab.upsert("crpix", Value::Array(ArrayValue::from_f64_vec(vec![0.0])));
        tab.upsert(
            "pixelvalues",
            Value::Array(ArrayValue::from_f64_vec(vec![])),
        );
        tab.upsert(
            "worldvalues",
            Value::Array(ArrayValue::from_f64_vec(vec![])),
        );
        tab.upsert(
            "units",
            Value::Array(ArrayValue::from_string_vec(vec!["Hz".into()])),
        );
        let mut spec = RecordValue::default();
        spec.upsert("system", Value::Scalar(ScalarValue::String("LSRK".into())));
        spec.upsert("restfreq", Value::Scalar(ScalarValue::Float64(1.15e11)));
        spec.upsert("unit", Value::Scalar(ScalarValue::String("Hz".into())));
        spec.upsert(
            "name",
            Value::Scalar(ScalarValue::String("Frequency".into())),
        );
        spec.upsert("tabular", Value::Record(tab));
        let mut conv = RecordValue::default();
        conv.upsert("system", Value::Scalar(ScalarValue::String("BARY".into())));
        spec.upsert("conversion", Value::Record(conv));
        let mut rec = RecordValue::default();
        rec.upsert("spectral0", Value::Record(spec));
        rec.upsert("pixelmap0", Value::Array(ArrayValue::from_i32_vec(vec![0])));
        rec.upsert("worldmap0", Value::Array(ArrayValue::from_i32_vec(vec![0])));

        // Absent worldvalues on linear tabular spectral also succeeds.
        let mut absent_rec = rec.clone();
        if let Some(Value::Record(s)) = absent_rec.get_mut("spectral0")
            && let Some(Value::Record(t)) = s.get_mut("tabular")
        {
            t.remove("worldvalues");
        }
        let (absent_sys, _) =
            CoordinateSystem::set_axis_unit_in_record(&mut absent_rec, 0, "GHz").unwrap();
        assert!((absent_sys.coordinate(0).reference_value()[0] - 115.0).abs() < 1e-12);

        // F3: unit edit + crval/cdelt/crpix edits on linear tabular spectral.
        let (sys, old_u) = CoordinateSystem::set_axis_unit_in_record(&mut rec, 0, "GHz").unwrap();
        assert_eq!(old_u, "Hz");
        assert!((sys.coordinate(0).reference_value()[0] - 115.0).abs() < 1e-12);
        let (sys, old_v) =
            CoordinateSystem::set_reference_value_in_record(&mut rec, 0, 116.0).unwrap();
        assert!((old_v - 115.0).abs() < 1e-9);
        assert!((sys.coordinate(0).reference_value()[0] - 116.0).abs() < 1e-12);
        let (sys, old_d) = CoordinateSystem::set_increment_in_record(&mut rec, 0, 0.01).unwrap();
        assert!((old_d - 0.005).abs() < 1e-12);
        assert!((sys.coordinate(0).increment()[0] - 0.01).abs() < 1e-12);
        let (sys, old_p) =
            CoordinateSystem::set_reference_pixel_in_record(&mut rec, 0, 2.0).unwrap();
        assert_eq!(old_p, 0.0);
        assert_eq!(sys.coordinate(0).reference_pixel(), [2.0]);

        // F10: same-frame set_spectral_reference_in_record resets differing conversion.system.
        let (_, changed) =
            CoordinateSystem::set_spectral_reference_in_record(&mut rec, "LSRK").unwrap();
        assert!(changed.is_none());
        let Some(Value::Record(s)) = rec.get("spectral0") else {
            unreachable!()
        };
        let Some(Value::Record(c)) = s.get("conversion") else {
            unreachable!()
        };
        assert_eq!(
            c.get("system"),
            Some(&Value::Scalar(ScalarValue::String("LSRK".into())))
        );

        // F10: scalar-unit Tabular without "units" array.
        let mut scalar_tab = CoordinateSystem::new();
        scalar_tab.add_coordinate(TabularCoordinate::linear(1000., 10., 0., "t", "m"));
        let mut trec = scalar_tab.to_record();
        let Some(Value::Record(t)) = trec.get_mut("tabular0") else {
            unreachable!()
        };
        t.remove("units");
        t.upsert("unit", Value::Scalar(ScalarValue::String("m".into())));
        let (sys, old_u) = CoordinateSystem::set_axis_unit_in_record(&mut trec, 0, "km").unwrap();
        assert_eq!(old_u, "m");
        assert!((sys.coordinate(0).reference_value()[0] - 1.0).abs() < 1e-12);

        // F10: hypot PC normalization (both 1e200 and 1e-200) + CYP/HPX defaults + nested crval SFL rebuild.
        let mut dir_cs = CoordinateSystem::new();
        dir_cs.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::with_parameters(ProjectionType::AIR, vec![90.0]),
            [0.0, 0.0],
            [-1e-205, 1e-5],
            [0.0, 0.0],
        ));
        let mut drec = dir_cs.to_record();
        let Some(Value::Record(d)) = drec.get_mut("direction0") else {
            unreachable!()
        };
        d.upsert(
            "pc",
            Value::Array(ArrayValue::Float64(
                ndarray::array![[1e200, 0.0], [0.0, 1.0]].into_dyn(),
            )),
        );
        let (sys, _) =
            CoordinateSystem::set_direction_projection_in_record(&mut drec, "CYP").unwrap();
        let crate::CoordinateModel::Direction(dir) = sys.coordinate(0) else {
            unreachable!()
        };
        assert_eq!(dir.projection().parameters(), &[1.0, 1.0]);
        assert!((dir.increment()[0] + 1e-5).abs() < 1e-15);

        let mut tiny_pc_cs = CoordinateSystem::new();
        tiny_pc_cs.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::with_parameters(ProjectionType::AIR, vec![90.0]),
            [0.0, 0.0],
            [-1e195, 1e-5],
            [0.0, 0.0],
        ));
        let mut trec2 = tiny_pc_cs.to_record();
        let Some(Value::Record(d2)) = trec2.get_mut("direction0") else {
            unreachable!()
        };
        d2.upsert(
            "pc",
            Value::Array(ArrayValue::Float64(
                ndarray::array![[1e-200, 0.0], [0.0, 1.0]].into_dyn(),
            )),
        );
        let (sys, _) =
            CoordinateSystem::set_direction_projection_in_record(&mut trec2, "HPX").unwrap();
        let crate::CoordinateModel::Direction(dir2) = sys.coordinate(0) else {
            unreachable!()
        };
        assert_eq!(dir2.projection().parameters(), &[4.0, 3.0]);
        assert!((dir2.increment()[0] + 1e-5).abs() < 1e-15);

        let mut nested_outer = CoordinateSystem::new();
        nested_outer.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SFL),
            [0.0, 0.2],
            [-0.01, 0.01],
            [0.0, 0.0],
        ));
        let mut inner = CoordinateSystem::new();
        inner.add_coordinate(LinearCoordinate::new(1, vec!["x".into()], vec!["m".into()]));
        nested_outer.add_coordinate(inner);
        let mut nrec = nested_outer.to_record();
        let (sys, _) =
            CoordinateSystem::set_world_reference_value_in_record(&mut nrec, 2, 5.0).unwrap();
        assert_eq!(sys.coordinate(0).reference_value()[1], 0.0);
    }
}
