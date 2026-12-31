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
                if !value.is_finite() || !reference.is_finite() {
                    return Err(CoordinateError::ConversionFailed(
                        "world offset coordinates must be finite".into(),
                    ));
                }
                let updated = if absolute {
                    *value + reference
                } else {
                    *value - reference
                };
                if !updated.is_finite() {
                    return Err(CoordinateError::ConversionFailed(
                        "world offset produced non-finite coordinate".into(),
                    ));
                }
                *value = updated;
            }
            Ok(())
        }
    }
}

#[derive(Default)]
struct OffsetBuffers {
    hidden: Vec<Vec<f64>>,
    local: Vec<f64>,
    staged: Vec<f64>,
}

impl CoordinateSystem {
    /// Convert between absolute worlds and offsets from the reference
    /// coordinate, using each model's units (radians for directions).
    ///
    /// # Errors
    /// Returns an error if the vector has the wrong rank or a coordinate
    /// cannot be converted. The input slice is unchanged on error.
    pub fn convert_world_offsets(
        &self,
        world: &mut [f64],
        absolute: bool,
    ) -> Result<(), CoordinateError> {
        self.apply_world_offsets(world, absolute, self.n_world_axes(), None)
    }

    /// Convert successive world vectors in place, as in [`Self::convert_world_offsets`].
    /// The converter borrows this layout and reuses local storage and converted
    /// hidden values until it is dropped. Each call checks the public world rank.
    pub fn world_offset_converter(
        &self,
        absolute: bool,
    ) -> impl FnMut(&mut [f64]) -> Result<(), CoordinateError> + '_ {
        let rank = self.n_world_axes();
        let mut buffers = OffsetBuffers::default();
        move |world| self.apply_world_offsets(world, absolute, rank, Some(&mut buffers))
    }

    #[inline]
    fn apply_world_offsets(
        &self,
        world: &mut [f64],
        absolute: bool,
        rank: usize,
        buffers: Option<&mut OffsetBuffers>,
    ) -> Result<(), CoordinateError> {
        if world.len() != rank {
            return Err(CoordinateError::DimensionMismatch {
                expected: rank,
                got: world.len(),
            });
        }
        let mut single_staged;
        let (staged, mut batch) = if let Some(buffers) = buffers {
            buffers.staged.clear();
            buffers.staged.extend_from_slice(world);
            (
                buffers.staged.as_mut_slice(),
                Some((&mut buffers.hidden, &mut buffers.local)),
            )
        } else {
            single_staged = world.to_vec();
            (single_staged.as_mut_slice(), None)
        };
        if let Some(maps) = self.nonconsecutive_maps() {
            for (i, (model, placement)) in self.coordinates.iter().zip(&maps.placements).enumerate()
            {
                let mut single;
                let values = if let Some((hidden, local)) = &mut batch {
                    // Prepare in first-use order so earlier conversion errors still win.
                    if i == hidden.len() {
                        hidden.push(placement.coordinate_world_replacements(model)?);
                    }
                    local.clear();
                    local.extend(placement.world.gather_iter(world, &hidden[i]));
                    local
                } else {
                    let hidden = placement.coordinate_world_replacements(model)?;
                    single = placement.world.gather(world, &hidden);
                    &mut single
                };
                convert_local_world_offsets(model, values, absolute)?;
                placement.world.scatter(values, staged);
            }
        } else {
            let mut rest = &mut *staged;
            for model in &self.coordinates {
                let (values, next) = rest.split_at_mut(model.n_world_axes());
                convert_local_world_offsets(model, values, absolute)?;
                rest = next;
            }
        }
        world.copy_from_slice(staged);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record_utils::get_required_vec_f64;
    use crate::{
        DirectionCoordinate, LinearCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::{ArrayValue, ScalarValue, Value};
    use ndarray::{ArrayView2, array};

    #[test]
    fn direction_world_replacement_uses_declared_degrees() {
        let mut coords = CoordinateSystem::new();
        let longitude_reference = 10_f64.to_radians();
        let latitude_reference = 30_f64.to_radians();
        coords.add_coordinate(
            DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [longitude_reference, latitude_reference],
                [-0.01, 0.01],
                [5.0, 10.0],
            )
            .with_world_units(["deg", "deg"])
            .unwrap(),
        );
        let mut record = coords.to_record();
        for key in ["pixelmap0", "worldmap0"] {
            record.upsert(key, Value::Array(ArrayValue::from_i32_vec(vec![-1, 0])));
        }
        record.upsert(
            "pixelreplace0",
            Value::Array(ArrayValue::from_f64_vec(vec![5.0, 0.0])),
        );
        record.upsert(
            "worldreplace0",
            Value::Array(ArrayValue::from_f64_vec(vec![35.0, 0.0])),
        );
        let mapped = CoordinateSystem::from_mapped_record(&record).unwrap();
        let latitude = 38_f64.to_radians();
        let delta = 35_f64.to_radians() - longitude_reference;
        let m = latitude.sin() * latitude_reference.cos()
            - latitude.cos() * latitude_reference.sin() * delta.cos();
        let mut relative = mapped.world_offset_converter(false);
        let mut first = [latitude_reference];
        relative(&mut first).unwrap();
        assert!(relative(&mut []).is_err());
        let mut second = [latitude];
        relative(&mut second).unwrap();
        assert!((second[0] - m.asin()).abs() < 1e-12);

        let expected = 10.0 + m / 0.01;
        let actual = mapped.to_pixel(&[latitude]).unwrap()[0];
        assert!((actual - expected).abs() < 1e-10);
        assert!((mapped.to_world(&[10.0]).unwrap()[0] - latitude_reference).abs() < 1e-12);
        assert_eq!(
            mapped.to_record().get("worldreplace0"),
            record.get("worldreplace0")
        );
    }

    #[test]
    fn world_offsets_reject_non_finite_and_preserve_slice_on_error() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            LinearCoordinate::new(1, vec!["x".into()], vec!["m".into()])
                .with_reference_value(vec![1e308]),
        );
        cs.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.1, 0.2],
            [-0.01, 0.01],
            [0.0, 0.0],
        ));
        for mapped in [false, true] {
            let mut system = cs.clone();
            if mapped {
                system.transpose_axes(&[1, 2, 0], &[1, 2, 0]).unwrap();
            }
            let bad_overflow = if mapped {
                [0.1, 0.2, 1e308]
            } else {
                [1e308, 0.1, 0.2]
            };
            let mut input = bad_overflow;
            assert!(system.convert_world_offsets(&mut input, true).is_err());
            assert_eq!(input, bad_overflow);

            let bad_nan = if mapped {
                [0.1, f64::NAN, 5.0]
            } else {
                [5.0, 0.1, f64::NAN]
            };
            let mut input = bad_nan;
            assert!(system.convert_world_offsets(&mut input, false).is_err());
            assert_eq!(input[0].to_bits(), bad_nan[0].to_bits());
            assert_eq!(input[1].to_bits(), bad_nan[1].to_bits());
            assert_eq!(input[2].to_bits(), bad_nan[2].to_bits());

            let mut converter = system.world_offset_converter(false);
            let mut input = bad_nan;
            assert!(converter(&mut input).is_err());
            assert_eq!(input[0].to_bits(), bad_nan[0].to_bits());
            assert_eq!(input[2].to_bits(), bad_nan[2].to_bits());
        }
    }

    #[test]
    fn consecutive_linear_to_world_rejects_non_finite_inputs_and_overflow() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            LinearCoordinate::new(1, vec!["x".into()], vec!["m".into()]).with_increment(vec![10.0]),
        );
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e308] {
            assert!(matches!(
                cs.to_world(&[bad]),
                Err(CoordinateError::ConversionFailed(_))
            ));
            assert!(matches!(
                cs.to_world_columns(array![[bad]].view()),
                Err(CoordinateError::ConversionFailed(_))
            ));
        }
    }

    #[test]
    fn unmapped_direction_to_record_writes_worldreplace_in_declared_units() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::TAN),
                [10_f64.to_radians(), 20_f64.to_radians()],
                [-0.1_f64.to_radians(), 0.1_f64.to_radians()],
                [0.0, 0.0],
            )
            .with_world_units(["deg", "deg"])
            .unwrap(),
        );
        let unmapped_rec = cs.to_record();
        let wr = get_required_vec_f64(&unmapped_rec, "worldreplace0").unwrap();
        assert!((wr[0] - 10.0).abs() < 1e-12 && (wr[1] - 20.0).abs() < 1e-12);

        let mut mapped_cs = cs.clone();
        mapped_cs.transpose_axes(&[0, 1], &[0, 1]).unwrap();
        let mapped_wr = get_required_vec_f64(&mapped_cs.to_record(), "worldreplace0").unwrap();
        assert_eq!(wr, mapped_wr);
    }

    #[test]
    fn record_parsing_rejects_duplicate_indices_noncanonical_suffixes_and_bad_metadata() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(LinearCoordinate::new(1, vec!["x".into()], vec!["m".into()]));
        let base = cs.to_record();

        // Duplicate coordinate index (linear0 + spectral0) must be rejected, not silently dropped.
        let mut dup = base.clone();
        dup.upsert(
            "spectral0",
            Value::Record(
                SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1e6, 0.0, 1.42e9).to_record(),
            ),
        );
        assert!(CoordinateSystem::from_record(&dup).is_err());
        assert!(CoordinateSystem::from_mapped_record(&dup).is_err());
        assert!(CoordinateSystem::record_coordinates(&dup).is_err());
        assert!(CoordinateSystem::first_spectral_in_record(&dup).is_err());

        // Non-canonical suffixes (+0, 00) are not parsed as coordinate 0.
        let mut plus = base.clone();
        plus.rename_field("linear0", "linear+0");
        assert_eq!(
            CoordinateSystem::from_record(&plus)
                .unwrap()
                .n_coordinates(),
            0
        );
        let mut leading_zero = base.clone();
        leading_zero.rename_field("linear0", "linear00");
        assert_eq!(
            CoordinateSystem::from_record(&leading_zero)
                .unwrap()
                .n_coordinates(),
            0
        );

        // Non-string coordinate_type and non-record obsinfo are rejected.
        let mut bad_type = base.clone();
        let Some(Value::Record(inner)) = bad_type.get_mut("linear0") else {
            panic!("linear0")
        };
        inner.upsert("coordinate_type", Value::Scalar(ScalarValue::Int32(7)));
        assert!(CoordinateSystem::from_record(&bad_type).is_err());

        let mut bad_obs = base.clone();
        bad_obs.upsert("obsinfo", Value::Scalar(ScalarValue::Int32(42)));
        assert!(CoordinateSystem::from_record(&bad_obs).is_err());
        assert!(CoordinateSystem::from_mapped_record(&bad_obs).is_err());

        // coordinates_in_record validates count (compact) and gaps (mapped).
        let mut extra = cs.clone();
        extra.add_coordinate(LinearCoordinate::new(1, vec!["y".into()], vec!["m".into()]));
        assert!(cs.coordinates_in_record(&extra.to_record()).is_err());
        let mut mapped_two = extra.clone();
        mapped_two.transpose_axes(&[1, 0], &[1, 0]).unwrap();
        let mut gapped = extra.to_record();
        gapped.rename_field("linear1", "linear2");
        assert!(mapped_two.coordinates_in_record(&gapped).is_err());
    }

    #[test]
    fn nested_system_axis_correspondence_and_isolated_world_removal() {
        let mut inner = CoordinateSystem::new();
        inner.add_coordinate(
            LinearCoordinate::new(2, vec!["x".into(), "y".into()], vec!["m".into(); 2])
                .with_reference_value(vec![10.0, 20.0])
                .with_increment(vec![2.0, 5.0]),
        );
        inner.remove_pixel_axis(0, 3.0).unwrap();
        let mut outer = CoordinateSystem::new();
        outer.add_coordinate(inner);
        assert_eq!(outer.pixel_axis_to_world_axis(0), Some(1));
        assert_eq!(outer.world_axis_to_pixel_axis(0), None);
        assert_eq!(outer.world_axis_to_pixel_axis(1), Some(0));

        // Removing world axis 0 (which has no pixel axis) must leave pixel axis 0 intact.
        let mut removed_w0 = outer.clone();
        removed_w0.remove_world_axis(0, 14.0).unwrap();
        assert_eq!(
            (removed_w0.n_pixel_axes(), removed_w0.n_world_axes()),
            (1, 1)
        );
        assert_eq!(removed_w0.to_world(&[2.0]).unwrap(), [30.0]);

        // Removing world axis 1 removes pixel axis 0 at pixel (35 - 20)/5 = 3.0.
        let mut removed_w1 = outer;
        removed_w1.remove_world_axis(1, 35.0).unwrap();
        assert_eq!(
            (removed_w1.n_pixel_axes(), removed_w1.n_world_axes()),
            (0, 1)
        );

        // Unrelated singular sibling must not block remove_world_axis on a valid coordinate.
        let mut with_singular = CoordinateSystem::new();
        with_singular.add_coordinate(
            LinearCoordinate::new(1, vec!["ok".into()], vec!["m".into()]).with_increment(vec![2.0]),
        );
        with_singular.add_coordinate(
            LinearCoordinate::new(1, vec!["bad".into()], vec!["m".into()])
                .with_pc_matrix(array![[0.0]]),
        );
        with_singular.remove_world_axis(0, 8.0).unwrap();
        assert_eq!(
            get_required_vec_f64(&with_singular.to_record(), "pixelreplace0").unwrap(),
            [4.0]
        );
    }

    #[test]
    fn replace_coordinate_preserves_conformant_hidden_axis_across_visible_unit_change() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            LinearCoordinate::new(2, Vec::new(), vec!["MHz".into(), "m".into()])
                .with_reference_value(vec![10.0, 20.0]),
        );
        cs.remove_world_axis(0, 42.0).unwrap();
        cs.replace_coordinate(
            0,
            LinearCoordinate::new(2, Vec::new(), vec!["kHz".into(), "s".into()])
                .with_reference_value(vec![10.0, 20.0]),
        );
        let wr = get_required_vec_f64(&cs.to_record(), "worldreplace0").unwrap();
        assert!((wr[0] - 42_000.0).abs() < 1e-9 && wr[1] == 0.0);
    }

    #[test]
    fn column_projection_overflow_replacement_overflow_and_concatenated_pixel_replacements() {
        // Zero-row input with isize::MAX columns must error cleanly, not panic.
        let mut only_pixel = CoordinateSystem::new();
        only_pixel.add_coordinate(LinearCoordinate::new(2, Vec::new(), Vec::new()));
        let mut rec = only_pixel.to_record();
        rec.upsert(
            "worldmap0",
            Value::Array(ArrayValue::from_i32_vec(vec![-1, -2])),
        );
        let mapped = CoordinateSystem::from_mapped_record(&rec).unwrap();
        let empty: [f64; 0] = [];
        let huge = ArrayView2::from_shape((0, isize::MAX as usize), &empty).unwrap();
        assert!(matches!(
            mapped.to_pixel_columns(huge),
            Err(CoordinateError::ConversionFailed(_))
        ));

        // Unit conversion overflow of hidden world replacement fails cleanly.
        let mut dir = CoordinateSystem::new();
        dir.add_coordinate(
            DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::TAN),
                [0.0, 0.0],
                [-0.01, 0.01],
                [0.0, 0.0],
            )
            .with_world_units(["krad", "rad"])
            .unwrap(),
        );
        let mut dir_rec = dir.to_record();
        for key in ["pixelmap0", "worldmap0"] {
            dir_rec.upsert(key, Value::Array(ArrayValue::from_i32_vec(vec![-1, 0])));
        }
        dir_rec.upsert(
            "worldreplace0",
            Value::Array(ArrayValue::from_f64_vec(vec![1e308, 0.0])),
        );
        let mapped_dir = CoordinateSystem::from_mapped_record(&dir_rec).unwrap();
        assert!(matches!(
            mapped_dir.to_pixel(&[0.0]),
            Err(CoordinateError::ConversionFailed(_))
        ));

        // Concatenated mapped system retains local_pixel_replacements.
        let mut concat = CoordinateSystem::new();
        concat.add_coordinate(LinearCoordinate::new(1, Vec::new(), Vec::new()));
        let mut concat_rec = concat.to_record();
        concat_rec.upsert(
            "pixelreplace0",
            Value::Array(ArrayValue::from_f64_vec(vec![7.5])),
        );
        let explicit = CoordinateSystem::from_mapped_record(&concat_rec).unwrap();
        assert_eq!(explicit.local_pixel_replacements(0), Some([7.5].as_slice()));
    }
}
