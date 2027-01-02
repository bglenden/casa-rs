// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl<T: ImageExprValue> CompiledMaskExprNode<T> {
    pub(super) fn is_shape_polymorphic(&self) -> bool {
        match self {
            Self::IndexIn { .. } => true,
            Self::Not { child } | Self::BooleanValidity { child } => child.is_shape_polymorphic(),
            Self::Logical { lhs, rhs, .. } => {
                lhs.is_shape_polymorphic() || rhs.is_shape_polymorphic()
            }
            _ => false,
        }
    }

    pub(super) fn may_be_partially_invalid(&self, arena: &CompiledImageArena<T>) -> bool {
        match self {
            Self::CompareScalar { expr, .. } | Self::IsNan { child: expr } => {
                expr.may_have_mask(arena)
            }
            Self::CompareExpr { lhs, rhs, .. } => {
                lhs.may_have_mask(arena) || rhs.may_have_mask(arena)
            }
            Self::Logical { lhs, rhs, .. } => {
                lhs.may_be_partially_invalid(arena) || rhs.may_be_partially_invalid(arena)
            }
            Self::Not { child } => child.may_be_partially_invalid(arena),
            Self::ConstantMask { .. }
            | Self::Validity { .. }
            | Self::BooleanValidity { .. }
            | Self::AllReduce { .. }
            | Self::AnyReduce { .. }
            | Self::IndexIn { .. } => false,
        }
    }

    pub(super) fn eval_validity_slice(
        &self,
        arena: &CompiledImageArena<T>,
        ctx: &mut CompiledEvalContext<T>,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, LatticeError> {
        if !self.may_be_partially_invalid(arena) {
            return Ok(None);
        }
        match self {
            Self::CompareScalar { expr, .. } | Self::IsNan { child: expr } => {
                expr.eval_mask_slice(arena, ctx, start, shape, stride)
            }
            Self::CompareExpr {
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
                ..
            } => {
                let lhs_mask = eval_child_mask_slice_broadcast(
                    lhs, lhs_shape, arena, ctx, start, shape, stride,
                )?;
                let rhs_mask = eval_child_mask_slice_broadcast(
                    rhs, rhs_shape, arena, ctx, start, shape, stride,
                )?;
                Ok(combine_slice_masks(lhs_mask, rhs_mask))
            }
            Self::Logical {
                op,
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
            } => {
                let lhs_valid =
                    eval_bool_validity_broadcast(lhs, lhs_shape, arena, ctx, start, shape, stride)?
                        .filter(|mask| !mask_chunk_all(mask));
                let rhs_valid =
                    eval_bool_validity_broadcast(rhs, rhs_shape, arena, ctx, start, shape, stride)?
                        .filter(|mask| !mask_chunk_all(mask));
                if lhs_valid.is_none() && rhs_valid.is_none() {
                    return Ok(None);
                }
                let lhs_values = rhs_valid
                    .as_ref()
                    .map(|_| {
                        eval_bool_slice_broadcast(lhs, lhs_shape, arena, ctx, start, shape, stride)
                    })
                    .transpose()?;
                let rhs_values = lhs_valid
                    .as_ref()
                    .map(|_| {
                        eval_bool_slice_broadcast(rhs, rhs_shape, arena, ctx, start, shape, stride)
                    })
                    .transpose()?;
                let decisive = matches!(op, MaskLogicalOp::Or);
                let non_decisive = !decisive;
                let mut valid = ArrayD::from_elem(IxDyn(shape), true);
                let all_true = ndarray::aview0(&true);
                let all_true = all_true
                    .broadcast(IxDyn(shape))
                    .expect("scalar validity broadcasts");
                let absent_val = ndarray::aview0(&non_decisive);
                let absent_val = absent_val
                    .broadcast(IxDyn(shape))
                    .expect("scalar sentinel broadcasts");
                let [lk_view, rk_view] = [&lhs_valid, &rhs_valid]
                    .map(|mask| mask.as_ref().map_or_else(|| all_true.view(), |m| m.view()));
                let [lv_view, rv_view] = [&lhs_values, &rhs_values].map(|vals| {
                    vals.as_ref()
                        .map_or_else(|| absent_val.view(), |v| v.view())
                });
                Zip::from(&mut valid)
                    .and(lk_view)
                    .and(rk_view)
                    .and(lv_view)
                    .and(rv_view)
                    .for_each(|dst, &lhs_known, &rhs_known, &lhs_val, &rhs_val| {
                        *dst = (lhs_known && rhs_known)
                            || (lhs_known && lhs_val == decisive)
                            || (rhs_known && rhs_val == decisive);
                    });
                Ok((!mask_chunk_all(&valid)).then_some(valid))
            }
            Self::Not { child } => child.eval_validity_slice(arena, ctx, start, shape, stride),
            Self::ConstantMask { .. }
            | Self::Validity { .. }
            | Self::BooleanValidity { .. }
            | Self::AllReduce { .. }
            | Self::AnyReduce { .. }
            | Self::IndexIn { .. } => Ok(None),
        }
    }

    pub(super) fn preferred_cursor_shape(
        &self,
        full_shape: &[usize],
        arena: &CompiledImageArena<T>,
        worker_limit: usize,
    ) -> Result<Vec<usize>, ImageError> {
        Ok(match self {
            Self::CompareScalar { expr, .. }
            | Self::IsNan { child: expr }
            | Self::Validity { child: expr } => {
                return expr.preferred_cursor_shape(full_shape, arena, worker_limit);
            }
            Self::CompareExpr {
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
                ..
            } => {
                if choose_rhs_meta(lhs_shape, rhs_shape, full_shape) {
                    return rhs.preferred_cursor_shape(full_shape, arena, worker_limit);
                }
                return lhs.preferred_cursor_shape(full_shape, arena, worker_limit);
            }
            Self::Logical {
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
                ..
            } => {
                if choose_rhs_meta(lhs_shape, rhs_shape, full_shape) {
                    return rhs.preferred_cursor_shape(full_shape, arena, worker_limit);
                }
                return lhs.preferred_cursor_shape(full_shape, arena, worker_limit);
            }
            Self::Not { child } | Self::BooleanValidity { child } => {
                return child.preferred_cursor_shape(full_shape, arena, worker_limit);
            }
            Self::ConstantMask { .. }
            | Self::AllReduce { .. }
            | Self::AnyReduce { .. }
            | Self::IndexIn { .. } => work_balanced_cursor_shape(full_shape, worker_limit)?,
        })
    }

    pub(super) fn eval_slice(
        &self,
        arena: &CompiledImageArena<T>,
        ctx: &mut CompiledEvalContext<T>,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<bool>, LatticeError> {
        match self {
            Self::CompareScalar { op, expr, scalar } => {
                let data = expr.eval_slice(arena, ctx, start, shape, stride)?;
                Ok(data.mapv(|value| value.expr_compare(*scalar, *op)))
            }
            Self::CompareExpr {
                op,
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
            } => {
                let lhs_data =
                    eval_child_slice_broadcast(lhs, lhs_shape, arena, ctx, start, shape, stride)?;
                let rhs_data =
                    eval_child_slice_broadcast(rhs, rhs_shape, arena, ctx, start, shape, stride)?;
                Ok(Zip::from(&lhs_data)
                    .and(&rhs_data)
                    .map_collect(|&lhs, &rhs| lhs.expr_compare(rhs, *op)))
            }
            Self::Logical {
                op,
                lhs,
                lhs_shape,
                rhs,
                rhs_shape,
            } => {
                let lhs_mask =
                    eval_bool_slice_broadcast(lhs, lhs_shape, arena, ctx, start, shape, stride)?;
                match op {
                    MaskLogicalOp::And => {
                        if mask_chunk_none(&lhs_mask) {
                            return Ok(lhs_mask);
                        }
                        if mask_chunk_all(&lhs_mask) {
                            return eval_bool_slice_broadcast(
                                rhs, rhs_shape, arena, ctx, start, shape, stride,
                            );
                        }
                    }
                    MaskLogicalOp::Or => {
                        if mask_chunk_all(&lhs_mask) {
                            return Ok(lhs_mask);
                        }
                        if mask_chunk_none(&lhs_mask) {
                            return eval_bool_slice_broadcast(
                                rhs, rhs_shape, arena, ctx, start, shape, stride,
                            );
                        }
                    }
                }
                let rhs_mask =
                    eval_bool_slice_broadcast(rhs, rhs_shape, arena, ctx, start, shape, stride)?;
                let mut out = lhs_mask;
                Zip::from(out.view_mut())
                    .and(&rhs_mask)
                    .for_each(|out, &rhs| match op {
                        MaskLogicalOp::And => *out = *out && rhs,
                        MaskLogicalOp::Or => *out = *out || rhs,
                    });
                Ok(out)
            }
            Self::Not { child } => {
                let mut out = child.eval_slice(arena, ctx, start, shape, stride)?;
                out.mapv_inplace(|value| !value);
                Ok(out)
            }
            Self::IsNan { child } => {
                let data = child.eval_slice(arena, ctx, start, shape, stride)?;
                Ok(data.mapv(|value| value.expr_isnan()))
            }
            Self::Validity { child } => Ok(child
                .eval_mask_slice(arena, ctx, start, shape, stride)?
                .unwrap_or_else(|| ArrayD::from_elem(IxDyn(shape), true))),
            Self::BooleanValidity { child } => Ok(child
                .eval_validity_slice(arena, ctx, start, shape, stride)?
                .unwrap_or_else(|| ArrayD::from_elem(IxDyn(shape), true))),
            Self::ConstantMask { mask } => slice_array_owned(mask.as_ref(), start, shape, stride),
            Self::AllReduce { child, child_shape } => {
                let mut result = true;
                for_each_compiled_mask_chunk_inner(
                    child,
                    child_shape,
                    arena,
                    ctx.cancellation.as_ref(),
                    true,
                    |chunk, valid| {
                        let any_valid_false = match valid {
                            Some(mask) => chunk
                                .iter()
                                .zip(mask.iter())
                                .any(|(&value, &is_valid)| is_valid && !value),
                            None => chunk.iter().any(|&value| !value),
                        };
                        if any_valid_false {
                            result = false;
                            return Ok(false);
                        }
                        Ok(true)
                    },
                )?;
                Ok(ArrayD::from_elem(IxDyn(shape), result))
            }
            Self::AnyReduce { child, child_shape } => {
                let mut result = false;
                for_each_compiled_mask_chunk_inner(
                    child,
                    child_shape,
                    arena,
                    ctx.cancellation.as_ref(),
                    true,
                    |chunk, valid| {
                        let any_valid_true = match valid {
                            Some(mask) => chunk
                                .iter()
                                .zip(mask.iter())
                                .any(|(&value, &is_valid)| is_valid && value),
                            None => chunk.iter().any(|&value| value),
                        };
                        if any_valid_true {
                            result = true;
                            return Ok(false);
                        }
                        Ok(true)
                    },
                )?;
                Ok(ArrayD::from_elem(IxDyn(shape), result))
            }
            Self::IndexIn { axis, indices } => eval_indexin(*axis, indices, start, shape, stride),
        }
    }
}

pub(super) fn for_each_compiled_mask_chunk_inner<T: ImageExprValue>(
    node: &CompiledMaskExprNode<T>,
    full_shape: &[usize],
    arena: &CompiledImageArena<T>,
    cancellation: Option<&Cancellation>,
    include_validity: bool,
    mut f: impl FnMut(&ArrayD<bool>, Option<&ArrayD<bool>>) -> Result<bool, LatticeError>,
) -> Result<(), LatticeError> {
    if full_shape.contains(&0) {
        return check_cancellation(cancellation);
    }
    let check_valid = include_validity && node.may_be_partially_invalid(arena);
    if full_shape.is_empty() {
        let mut ctx = CompiledEvalContext::new(arena.sources.len(), cancellation);
        ctx.check()?;
        let vals = node.eval_slice(arena, &mut ctx, &[], &[], &[])?;
        let valid = if check_valid {
            node.eval_validity_slice(arena, &mut ctx, &[], &[], &[])?
        } else {
            None
        };
        let _ = f(&vals, valid.as_ref())?;
        return Ok(());
    }
    let cursor_shape = bounded_read_cursor(clamp_cursor_shape(
        &node
            .preferred_cursor_shape(full_shape, arena, thread_parallelism())
            .map_err(|error| LatticeError::InvalidTraversal(error.to_string()))?,
        full_shape,
    ))?;
    let mut ctx = CompiledEvalContext::new(arena.sources.len(), cancellation);
    for cursor in TraversalCursorIter::new(
        full_shape.to_vec(),
        cursor_shape.clone(),
        TraversalSpec::chunks(cursor_shape),
    ) {
        ctx.check()?;
        let cursor = cursor?;
        let stride = vec![1; cursor.position.len()];
        let chunk = node.eval_slice(arena, &mut ctx, &cursor.position, &cursor.shape, &stride)?;
        let valid = if check_valid {
            node.eval_validity_slice(arena, &mut ctx, &cursor.position, &cursor.shape, &stride)?
        } else {
            None
        };
        if !f(&chunk, valid.as_ref())? {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod w11_mask_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    fn masked_f32(shape: &[usize], values: Vec<f32>, mask: Option<Vec<bool>>) -> TempImage<f32> {
        let mut img = TempImage::<f32>::new(
            shape.to_vec(),
            CoordinateSystem::new(),
            casa_lattices::TempStoragePolicy::Memory,
        )
        .unwrap();
        img.put_slice(
            &ArrayD::from_shape_vec(IxDyn(shape), values).unwrap(),
            &vec![0; shape.len()],
        )
        .unwrap();
        if let Some(m) = mask {
            img.set_anonymous_mask(ArrayD::from_shape_vec(IxDyn(shape), m).unwrap())
                .unwrap();
        }
        img
    }

    #[test]
    fn all_and_any_reduce_skip_masked_pixels_and_short_circuit() {
        let m1 = masked_f32(&[2], vec![10.0, -5.0], Some(vec![true, false]));
        let m2 = masked_f32(&[2], vec![-1.0, 100.0], Some(vec![true, false]));
        let all_masked = masked_f32(&[2], vec![1.0, -1.0], Some(vec![false, false]));

        assert!(
            ImageExprBuilder::from_image(&m1)
                .unwrap()
                .gt_scalar(0.0)
                .all_reduce()
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap()
        );
        assert!(
            !ImageExprBuilder::from_image(&m2)
                .unwrap()
                .gt_scalar(0.0)
                .any_reduce()
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap()
        );
        assert!(
            ImageExprBuilder::from_image(&all_masked)
                .unwrap()
                .gt_scalar(0.0)
                .all_reduce()
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap()
        );
        assert!(
            !ImageExprBuilder::from_image(&all_masked)
                .unwrap()
                .gt_scalar(0.0)
                .any_reduce()
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap()
        );

        // Multi-chunk short-circuiting stops after chunk 0 when decisive pixel is found.
        let chunks_read = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&chunks_read);
        let mut meta = ImageExprBuilder::scalar(0.0f32).meta;
        meta.shape = vec![1025, 1025];
        let src = ImageExprBuilder::from_section_readers(
            meta,
            Arc::new(move |_, shape, _| {
                counter.fetch_add(1, Ordering::Relaxed);
                Ok(ArrayD::from_elem(IxDyn(shape), -1.0f32))
            }),
            None,
        );
        let all_false = src.gt_scalar(0.0).all_reduce().compile().unwrap();
        assert!(!all_false.get_at(&[]).unwrap());
        assert_eq!(chunks_read.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn scalar_boolean_validity_propagates_through_iif_and_logical_ops() {
        let z = masked_f32(&[2], vec![1.0, -1.0], Some(vec![false, false]));
        let x = masked_f32(&[2], vec![5.0, 6.0], None);
        let m = masked_f32(&[2], vec![5.0, 6.0], Some(vec![true, false]));

        let invalid_cond = ImageExprBuilder::from_image(&z)
            .unwrap()
            .mean_reduce()
            .gt_scalar(0.0);

        let iif_res = ImageExprBuilder::iif(
            invalid_cond.clone(),
            ImageExprBuilder::from_image(&x).unwrap(),
            ImageExprBuilder::from_image(&x).unwrap().negate(),
        )
        .unwrap()
        .compile()
        .unwrap();
        assert_eq!(
            iif_res.default_mask().unwrap(),
            Some(ArrayD::from_shape_vec(IxDyn(&[2]), vec![false, false]).unwrap())
        );

        let eval_validity = |mask_builder: MaskExprBuilder<'_, f32>| {
            mask_builder.validity().compile().unwrap().get().unwrap()
        };
        assert_eq!(
            eval_validity(
                invalid_cond
                    .clone()
                    .and(ImageExprBuilder::from_image(&m).unwrap().gt_scalar(0.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![false, false]).unwrap()
        );
        assert_eq!(
            eval_validity(
                invalid_cond
                    .clone()
                    .and(ImageExprBuilder::from_image(&m).unwrap().gt_scalar(10.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![true, false]).unwrap()
        );
        assert_eq!(
            eval_validity(
                invalid_cond
                    .clone()
                    .or(ImageExprBuilder::from_image(&m).unwrap().gt_scalar(0.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![true, false]).unwrap()
        );
        assert_eq!(
            eval_validity(
                invalid_cond
                    .clone()
                    .or(ImageExprBuilder::from_image(&m).unwrap().gt_scalar(10.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![false, false]).unwrap()
        );
        assert_eq!(
            eval_validity(
                invalid_cond
                    .clone()
                    .and(ImageExprBuilder::from_image(&x).unwrap().gt_scalar(0.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![false, false]).unwrap()
        );
        assert_eq!(
            eval_validity(
                invalid_cond
                    .and(ImageExprBuilder::from_image(&x).unwrap().gt_scalar(10.0))
                    .unwrap()
            ),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![true, true]).unwrap()
        );
    }

    #[test]
    fn compound_polymorphic_indexin_masks_and_0d_constant_mask_broadcast_correctly() {
        let img_4x1 = masked_f32(&[4, 1], vec![1.0, 2.0, -1.0, 3.0], None);
        let img_4x4 = masked_f32(&[4, 4], vec![10.0; 16], None);
        let compound = MaskExprBuilder::<f32>::index_in(1, vec![2])
            .and(
                ImageExprBuilder::from_image(&img_4x1)
                    .unwrap()
                    .gt_scalar(0.0),
            )
            .unwrap();
        let compiled_mask = compound.clone().compile().unwrap();
        assert!(compiled_mask.is_shape_polymorphic());

        let expected = ArrayD::from_shape_fn(IxDyn(&[4, 4]), |idx| idx[0] != 2 && idx[1] == 2);
        assert_eq!(compiled_mask.eval_for_shape(&[4, 4]).unwrap(), expected);
        assert_eq!(
            compiled_mask
                .eval_section_for_shape(&[0, 0], &[4, 4], &[1, 1], &[4, 4])
                .unwrap(),
            expected
        );
        let iif_expr = ImageExprBuilder::iif(
            compound,
            ImageExprBuilder::from_image(&img_4x4).unwrap(),
            ImageExprBuilder::scalar(0.0),
        )
        .unwrap()
        .compile()
        .unwrap();
        let expected_vals = ArrayD::from_shape_fn(IxDyn(&[4, 4]), |idx| {
            if idx[0] != 2 && idx[1] == 2 {
                10.0
            } else {
                0.0
            }
        });
        assert_eq!(iif_expr.get().unwrap(), expected_vals);

        let img_1d = masked_f32(&[4], vec![1.0, 2.0, -1.0, 3.0], None);
        let compound_1d = MaskExprBuilder::<f32>::index_in(1, vec![2])
            .and(
                ImageExprBuilder::from_image(&img_1d)
                    .unwrap()
                    .gt_scalar(0.0),
            )
            .unwrap()
            .compile()
            .unwrap();
        assert_eq!(compound_1d.eval_for_shape(&[4, 4]).unwrap(), expected);

        let scalar_const =
            MaskExprBuilder::<f32>::from_constant(ArrayD::from_elem(IxDyn(&[]), true))
                .compile()
                .unwrap();
        assert_eq!(
            scalar_const.eval_for_shape(&[3, 2]).unwrap(),
            ArrayD::from_elem(IxDyn(&[3, 2]), true)
        );
    }
}
