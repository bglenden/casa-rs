// SPDX-License-Identifier: LGPL-3.0-or-later

use std::any::TypeId;

use super::*;

type TransientKey = (usize, Option<TypeId>);
type SectionKey = (usize, Option<usize>, Vec<usize>);

pub(super) struct CompileCtx<T: ImageExprValue> {
    pub(super) sources: Vec<CompiledImageSource<T>>,
    pub(super) paged_source_ids: std::collections::HashMap<PathBuf, usize>,
    pub(super) transient_source_ids: std::collections::HashMap<TransientKey, usize>,
    pub(super) section_source_ids: std::collections::HashMap<SectionKey, usize>,
    pub(super) vector_source_ids: std::collections::HashMap<usize, usize>,
}

impl<T: ImageExprValue> Default for CompileCtx<T> {
    fn default() -> Self {
        Self {
            sources: Vec::new(),
            paged_source_ids: std::collections::HashMap::new(),
            transient_source_ids: std::collections::HashMap::new(),
            section_source_ids: std::collections::HashMap::new(),
            vector_source_ids: std::collections::HashMap::new(),
        }
    }
}

fn validate_mask_shape(
    data_shape: &[usize],
    mask: Option<&ArrayD<bool>>,
) -> Result<(), ImageError> {
    if let Some(mask) = mask
        && mask.shape() != data_shape
    {
        return Err(ImageError::ShapeMismatch {
            expected: data_shape.to_vec(),
            got: mask.shape().to_vec(),
        });
    }
    Ok(())
}

fn validate_fractile_fraction(fraction: f64) -> Result<(), ImageError> {
    if !(0.0..=1.0).contains(&fraction) {
        return Err(ImageError::InvalidMetadata(format!(
            "fractile fraction must be finite and within [0, 1], got {fraction}"
        )));
    }
    Ok(())
}

fn validate_fractile_range(fraction1: f64, fraction2: f64) -> Result<(), ImageError> {
    if !(0.0..=1.0).contains(&fraction1)
        || !(0.0..=1.0).contains(&fraction2)
        || fraction1 > fraction2
    {
        return Err(ImageError::InvalidMetadata(format!(
            "fractilerange fractions must satisfy 0 <= fraction1 <= fraction2 <= 1, got ({fraction1}, {fraction2})"
        )));
    }
    Ok(())
}

impl<T: ImageExprValue> CompileCtx<T> {
    fn register_snapshot_source(
        &mut self,
        data: ArrayD<T>,
        mask_snapshot: Option<Arc<ArrayD<bool>>>,
    ) -> usize {
        self.register_shared_snapshot_source(Arc::new(data), mask_snapshot)
    }

    fn register_shared_snapshot_source(
        &mut self,
        data: Arc<ArrayD<T>>,
        mask_snapshot: Option<Arc<ArrayD<bool>>>,
    ) -> usize {
        let source_id = self.sources.len();
        let shape = data.shape().to_vec();
        let has_mask = mask_snapshot.is_some();
        self.sources.push(CompiledImageSource {
            shape,
            has_mask,
            mask_snapshot,
            tile_shape: None,
            kind: CompiledImageSourceKind::Snapshot(data),
            reference_count: 1,
        });
        source_id
    }

    fn register_paged_source(
        &mut self,
        paged: &PagedImage<T>,
        path: &Path,
        source_key: TransientKey,
    ) -> Result<usize, ImageError> {
        paged.flush_pixels_for_reopen()?;
        #[cfg(unix)]
        let lock_reads = paged.has_lock(casa_tables::LockType::Read);
        #[cfg(not(unix))]
        let lock_reads = false;

        let on_disk = casa_tables::Table::open_metadata_only(casa_tables::TableOptions::new(path))?;
        let tiled_sequence = if paged.tiled_io_stats().is_some() {
            paged
                .table()
                .data_manager_info()
                .iter()
                .chain(on_disk.data_manager_info().iter())
                .find(|dm| dm.dm_type == "TiledCellStMan" && dm.columns == ["map"])
                .map(|dm| dm.seq_nr)
        } else {
            None
        };
        let has_mask = paged.has_pixel_mask();
        let mask_matches_disk = !has_mask
            || (paged.table().keywords().get("Image_defaultmask")
                == on_disk.keywords().get("Image_defaultmask")
                && paged.table().keywords().get("masks") == on_disk.keywords().get("masks"));

        let normalized = casa_tables::lexical_absolute(path);
        if mask_matches_disk {
            if let Some(&source_id) = self.paged_source_ids.get(&normalized) {
                let source = &mut self.sources[source_id];
                source.reference_count += 1;
                source.has_mask |= has_mask;
                if let CompiledImageSourceKind::Paged {
                    lock_reads: existing,
                    ..
                } = &mut source.kind
                {
                    *existing |= lock_reads;
                }
                return Ok(source_id);
            }
        } else if let Some(&source_id) = self.transient_source_ids.get(&source_key) {
            self.sources[source_id].reference_count += 1;
            return Ok(source_id);
        }

        let mask_snapshot = if has_mask && !mask_matches_disk {
            let mask = paged.default_mask()?;
            validate_mask_shape(paged.shape(), mask.as_ref())?;
            mask.map(Arc::new)
        } else {
            None
        };
        let cursor_shape = clamp_cursor_shape(&paged.nice_cursor_shape(), paged.shape());
        let source_id = self.sources.len();
        self.sources.push(CompiledImageSource {
            shape: paged.shape().to_vec(),
            has_mask,
            mask_snapshot,
            kind: CompiledImageSourceKind::Paged {
                path: Arc::new(path.to_path_buf()),
                cache_bytes: compiled_source_cache_bytes::<T>(&cursor_shape, paged.cache_bytes())?,
                lock_reads,
                tiled_sequence,
            },
            tile_shape: tiled_sequence.map(|_| paged.tile_shape().to_vec()),
            reference_count: 1,
        });
        if mask_matches_disk {
            self.paged_source_ids.insert(normalized, source_id);
        } else {
            self.transient_source_ids.insert(source_key, source_id);
        }
        Ok(source_id)
    }

    fn register_image_source(
        &mut self,
        image: &dyn ImageInterface<T>,
    ) -> Result<usize, ImageError> {
        let source_key: TransientKey = (
            image as *const dyn ImageInterface<T> as *const () as usize,
            image.as_any().map(Any::type_id),
        );
        if let Some(any) = image.as_any() {
            if let Some(expression) = any.downcast_ref::<ImageExpression<T>>()
                && expression.cancellation.is_none()
                && let CompiledNumericExprNode::Source(source_id) = expression.node
                && let CompiledImageSourceKind::Sections(sections) =
                    &expression.arena.sources[source_id].kind
            {
                if let Some(&source_id) = self.transient_source_ids.get(&source_key) {
                    self.sources[source_id].reference_count += 1;
                    return Ok(source_id);
                }
                let source_id = self.register_section_source(sections.clone());
                self.transient_source_ids.insert(source_key, source_id);
                return Ok(source_id);
            }
            if let Some(paged) = any.downcast_ref::<PagedImage<T>>()
                && let Some(path) = paged.name()
            {
                return self.register_paged_source(paged, path, source_key);
            }

            if let Some(mem) = any.downcast_ref::<MemorySnapshotImage<T>>() {
                validate_mask_shape(mem.data.shape(), mem.mask.as_deref())?;
                if let Some(&source_id) = self.transient_source_ids.get(&source_key) {
                    self.sources[source_id].reference_count += 1;
                    return Ok(source_id);
                }
                let source_id =
                    self.register_shared_snapshot_source(mem.data.clone(), mem.mask.clone());
                self.transient_source_ids.insert(source_key, source_id);
                return Ok(source_id);
            }

            if let Some(temp) = any.downcast_ref::<TempImage<T>>() {
                if let Some(&source_id) = self.transient_source_ids.get(&source_key) {
                    self.sources[source_id].reference_count += 1;
                    return Ok(source_id);
                }
                let data = temp.get()?;
                let mask = temp.default_mask()?;
                validate_mask_shape(data.shape(), mask.as_ref())?;
                let source_id = self.register_snapshot_source(data, mask.map(Arc::new));
                self.transient_source_ids.insert(source_key, source_id);
                return Ok(source_id);
            }
        }

        if let Some(&source_id) = self.transient_source_ids.get(&source_key) {
            self.sources[source_id].reference_count += 1;
            return Ok(source_id);
        }
        let data = image.get()?;
        let mask = image.default_mask()?;
        validate_mask_shape(data.shape(), mask.as_ref())?;
        let source_id = self.register_snapshot_source(data, mask.map(Arc::new));
        self.transient_source_ids.insert(source_key, source_id);
        Ok(source_id)
    }

    fn register_section_source(&mut self, source: SectionSource<T>) -> usize {
        let key: SectionKey = (
            Arc::as_ptr(&source.read) as *const () as usize,
            source
                .mask
                .as_ref()
                .map(|mask| Arc::as_ptr(mask) as *const () as usize),
            source.shape.clone(),
        );
        if let Some(&source_id) = self.section_source_ids.get(&key) {
            self.sources[source_id].reference_count += 1;
            return source_id;
        }
        let source_id = self.sources.len();
        self.sources.push(CompiledImageSource {
            shape: source.shape.clone(),
            has_mask: source.mask.is_some(),
            mask_snapshot: None,
            tile_shape: None,
            kind: CompiledImageSourceKind::Sections(source),
            reference_count: 1,
        });
        self.section_source_ids.insert(key, source_id);
        source_id
    }

    fn register_vector_source(&mut self, values: Arc<ArrayD<T>>) -> usize {
        let key = Arc::as_ptr(&values) as usize;
        if let Some(&source_id) = self.vector_source_ids.get(&key) {
            self.sources[source_id].reference_count += 1;
            return source_id;
        }
        let source_id = self.register_shared_snapshot_source(values, None);
        self.vector_source_ids.insert(key, source_id);
        source_id
    }

    fn compile_numeric(
        &mut self,
        node: &NumericExprNode<'_, T>,
        node_shape: &[usize],
    ) -> Result<CompiledNumericExprNode<T>, ImageError> {
        Ok(match node {
            NumericExprNode::Sections(source) => {
                CompiledNumericExprNode::Source(self.register_section_source(source.clone()))
            }
            NumericExprNode::Vector(values) => {
                CompiledNumericExprNode::Source(self.register_vector_source(values.clone()))
            }
            NumericExprNode::Source(image) => {
                CompiledNumericExprNode::Source(self.register_image_source(*image)?)
            }
            NumericExprNode::Scalar(value) => CompiledNumericExprNode::Scalar(*value),
            NumericExprNode::UnaryOp { op, child } => CompiledNumericExprNode::UnaryOp {
                op: *op,
                child: Box::new(self.compile_numeric(
                    child,
                    &child.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                )?),
            },
            NumericExprNode::BinaryOp { op, lhs, rhs } => {
                let lhs_shape = lhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let rhs_shape = rhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::BinaryOp {
                    op: *op,
                    lhs: Box::new(self.compile_numeric(lhs, &lhs_shape)?),
                    lhs_shape,
                    rhs: Box::new(self.compile_numeric(rhs, &rhs_shape)?),
                    rhs_shape,
                }
            }
            NumericExprNode::CustomUnary { child, func, .. } => {
                CompiledNumericExprNode::CustomUnary {
                    child: Box::new(self.compile_numeric(
                        child,
                        &child.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                    )?),
                    func: BinaryOrUnary::Unary(func.clone()),
                }
            }
            NumericExprNode::CustomBinary { lhs, rhs, func, .. } => {
                let lhs_shape = lhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let rhs_shape = rhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::CustomBinary {
                    lhs: Box::new(self.compile_numeric(lhs, &lhs_shape)?),
                    lhs_shape,
                    rhs: Box::new(self.compile_numeric(rhs, &rhs_shape)?),
                    rhs_shape,
                    func: BinaryOrUnary::Binary(func.clone()),
                }
            }
            NumericExprNode::Reduction {
                op,
                child,
                child_shape,
                empty_value,
            } => CompiledNumericExprNode::Reduction {
                op: *op,
                child: Box::new(self.compile_numeric(child, child_shape)?),
                child_shape: child_shape.clone(),
                empty_value: *empty_value,
            },
            NumericExprNode::Fractile {
                child,
                child_shape,
                fraction,
            } => {
                validate_fractile_fraction(*fraction)?;
                CompiledNumericExprNode::Fractile {
                    child: Box::new(self.compile_numeric(child, child_shape)?),
                    child_shape: child_shape.clone(),
                    fraction: *fraction,
                }
            }
            NumericExprNode::FractileRange {
                child,
                child_shape,
                fraction1,
                fraction2,
            } => {
                validate_fractile_range(*fraction1, *fraction2)?;
                CompiledNumericExprNode::FractileRange {
                    child: Box::new(self.compile_numeric(child, child_shape)?),
                    child_shape: child_shape.clone(),
                    fraction1: *fraction1,
                    fraction2: *fraction2,
                }
            }
            NumericExprNode::Conditional {
                condition,
                if_true,
                if_false,
            } => {
                let cond_shape = condition.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let true_shape = if_true.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let false_shape = if_false.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::Conditional {
                    condition: Box::new(self.compile_mask(condition, &cond_shape)?),
                    cond_shape,
                    if_true: Box::new(self.compile_numeric(if_true, &true_shape)?),
                    true_shape,
                    if_false: Box::new(self.compile_numeric(if_false, &false_shape)?),
                    false_shape,
                }
            }
            NumericExprNode::Masked { child, condition } => CompiledNumericExprNode::Masked {
                child: Box::new(self.compile_numeric(child, node_shape)?),
                condition: Box::new(self.compile_mask(condition, node_shape)?),
            },
            NumericExprNode::MaskCount {
                count_true,
                mask,
                mask_shape,
            } => CompiledNumericExprNode::MaskCount {
                count_true: *count_true,
                mask: Box::new(self.compile_mask(mask, mask_shape)?),
                mask_shape: mask_shape.clone(),
            },
            NumericExprNode::Replace {
                primary,
                replacement,
                mask,
            } => {
                let primary_shape = primary.try_shape().unwrap_or_else(|| node_shape.to_vec());
                validate_mask_shape(&primary_shape, mask.as_ref())?;
                let replacement_shape = replacement
                    .try_shape()
                    .unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::Replace {
                    primary: Box::new(self.compile_numeric(primary, &primary_shape)?),
                    primary_shape,
                    replacement: Box::new(self.compile_numeric(replacement, &replacement_shape)?),
                    replacement_shape,
                    mask: mask.clone().map(Arc::new),
                }
            }
            NumericExprNode::TypeBridge { eval_fn } => {
                let start = vec![0; node_shape.len()];
                let stride = vec![1; node_shape.len()];
                let data = eval_fn(&start, node_shape, &stride)?;
                let source_id = self.register_snapshot_source(data, None);
                CompiledNumericExprNode::Source(source_id)
            }
            NumericExprNode::StripMask { child } => CompiledNumericExprNode::StripMask {
                child: Box::new(self.compile_numeric(
                    child,
                    &child.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                )?),
            },
            NumericExprNode::SpectralIndex {
                lhs,
                rhs,
                spec_axis_a,
                freqs_a,
                spec_axis_b,
                freqs_b,
            } => {
                let lhs_shape = lhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let rhs_shape = rhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::SpectralIndex {
                    lhs: Box::new(self.compile_numeric(lhs, &lhs_shape)?),
                    lhs_shape,
                    rhs: Box::new(self.compile_numeric(rhs, &rhs_shape)?),
                    rhs_shape,
                    spec_axis_a: *spec_axis_a,
                    freqs_a: freqs_a.clone(),
                    spec_axis_b: *spec_axis_b,
                    freqs_b: freqs_b.clone(),
                }
            }
            NumericExprNode::Pa { u, q } => {
                let u_shape = u.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let q_shape = q.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledNumericExprNode::Pa {
                    u: Box::new(self.compile_numeric(u, &u_shape)?),
                    u_shape,
                    q: Box::new(self.compile_numeric(q, &q_shape)?),
                    q_shape,
                }
            }
            NumericExprNode::Rebin {
                child,
                in_shape,
                factors,
                ..
            } => CompiledNumericExprNode::Rebin {
                child: Box::new(self.compile_numeric(child, in_shape)?),
                in_shape: in_shape.clone(),
                factors: factors.clone(),
            },
        })
    }

    fn compile_mask(
        &mut self,
        node: &MaskExprNode<'_, T>,
        node_shape: &[usize],
    ) -> Result<CompiledMaskExprNode<T>, ImageError> {
        Ok(match node {
            MaskExprNode::CompareScalar { op, expr, scalar } => {
                CompiledMaskExprNode::CompareScalar {
                    op: *op,
                    expr: Box::new(self.compile_numeric(
                        expr,
                        &expr.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                    )?),
                    scalar: *scalar,
                }
            }
            MaskExprNode::CompareExpr { op, lhs, rhs } => {
                let lhs_shape = lhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let rhs_shape = rhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledMaskExprNode::CompareExpr {
                    op: *op,
                    lhs: Box::new(self.compile_numeric(lhs, &lhs_shape)?),
                    lhs_shape,
                    rhs: Box::new(self.compile_numeric(rhs, &rhs_shape)?),
                    rhs_shape,
                }
            }
            MaskExprNode::Logical { op, lhs, rhs } => {
                let lhs_shape = lhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                let rhs_shape = rhs.try_shape().unwrap_or_else(|| node_shape.to_vec());
                CompiledMaskExprNode::Logical {
                    op: *op,
                    lhs: Box::new(self.compile_mask(lhs, &lhs_shape)?),
                    lhs_shape,
                    rhs: Box::new(self.compile_mask(rhs, &rhs_shape)?),
                    rhs_shape,
                }
            }
            MaskExprNode::Not { child } => CompiledMaskExprNode::Not {
                child: Box::new(self.compile_mask(
                    child,
                    &child.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                )?),
            },
            MaskExprNode::IsNan { child } => CompiledMaskExprNode::IsNan {
                child: Box::new(self.compile_numeric(
                    child,
                    &child.try_shape().unwrap_or_else(|| node_shape.to_vec()),
                )?),
            },
            MaskExprNode::Validity { child } => CompiledMaskExprNode::Validity {
                child: Box::new(self.compile_numeric(child, node_shape)?),
            },
            MaskExprNode::BooleanValidity { child } => CompiledMaskExprNode::BooleanValidity {
                child: Box::new(self.compile_mask(child, node_shape)?),
            },
            MaskExprNode::ConstantMask { mask } => CompiledMaskExprNode::ConstantMask {
                mask: Arc::new(mask.clone()),
            },
            MaskExprNode::AllReduce { child, child_shape } => CompiledMaskExprNode::AllReduce {
                child: Box::new(self.compile_mask(child, child_shape)?),
                child_shape: child_shape.clone(),
            },
            MaskExprNode::AnyReduce { child, child_shape } => CompiledMaskExprNode::AnyReduce {
                child: Box::new(self.compile_mask(child, child_shape)?),
                child_shape: child_shape.clone(),
            },
            MaskExprNode::IndexIn { axis, indices } => CompiledMaskExprNode::IndexIn {
                axis: *axis,
                indices: indices.clone(),
            },
        })
    }
}

impl<'a, T: ImageExprValue> ImageExprBuilder<'a, T> {
    /// Compiles a borrowed lazy expression into an owned execution form.
    ///
    /// Compilation is Rust-specific functionality beyond C++ casacore's
    /// borrowed `ImageExprBuilder<T>` surface. Persistent paged sources remain lazy
    /// and reopenable; non-persistent or non-downcastable sources are
    /// snapshotted so the compiled expression can be evaluated on worker
    /// threads safely.
    ///
    /// # Example
    ///
    /// ```rust
    /// use casa_coordinates::CoordinateSystem;
    /// use casa_images::{ImageExprBuilder, TempImage};
    /// use casa_lattices::{ExecutionPolicy, LatticeMut};
    ///
    /// let mut image = TempImage::<f32>::new(vec![16, 16], CoordinateSystem::new(), casa_lattices::TempStoragePolicy::Memory).unwrap();
    /// image.set(2.0).unwrap();
    ///
    /// let mut compiled = ImageExprBuilder::from_image(&image)
    ///     .unwrap()
    ///     .multiply_scalar(2.0)
    ///     .compile()
    ///     .unwrap();
    /// compiled.set_execution_policy(ExecutionPolicy::Parallel {
    ///     workers: 2,
    ///     prefetch_depth: 4,
    /// });
    /// assert_eq!(compiled.get_at(&[0, 0]).unwrap(), 4.0);
    /// ```
    pub fn compile(&self) -> Result<ImageExpression<T>, ImageError> {
        let mut ctx = CompileCtx::default();
        let node = ctx.compile_numeric(&self.node, &self.meta.shape)?;
        Ok(ImageExpression {
            node,
            arena: Arc::new(CompiledImageArena {
                sources: ctx.sources,
            }),
            meta: self.meta.clone(),
            execution_policy: ExecutionPolicy::Auto,
            execution_resources: ExecutionResources::default(),
            expr_string: self.expr_string.as_deref().map(Arc::from),
            cancellation: None,
        })
    }
}

impl<'a, T: ImageExprValue> MaskExprBuilder<'a, T> {
    /// Compiles a borrowed lazy boolean mask into an owned execution form.
    pub fn compile(&self) -> Result<MaskExpression<T>, ImageError> {
        let mut ctx = CompileCtx::default();
        let node = ctx.compile_mask(&self.node, &self.shape)?;
        Ok(MaskExpression {
            node,
            arena: Arc::new(CompiledImageArena {
                sources: ctx.sources,
            }),
            shape: self.shape.clone(),
            execution_policy: ExecutionPolicy::Auto,
            execution_resources: ExecutionResources::default(),
            cancellation: None,
        })
    }
}

#[cfg(test)]
mod w11_compile_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use casa_core::{ArrayValue, PrimitiveType, RecordField, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};

    use super::*;

    fn temp_f32(shape: &[usize], values: Vec<f32>) -> TempImage<f32> {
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
        img
    }

    #[test]
    fn non_tiled_standard_stman_paged_image_reads_through_compiled_expr() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stdstman.image");
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "map",
            PrimitiveType::Float32,
            vec![2, 3],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let arr =
            ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0]).unwrap();
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "map",
                Value::Array(ArrayValue::Float32(arr)),
            )]))
            .unwrap();
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let paged = PagedImage::<f32>::open(&path).unwrap();
        assert!(paged.tiled_io_stats().is_none());
        let compiled = ImageExprBuilder::from_image(&paged)
            .unwrap()
            .multiply_scalar(2.0)
            .add_scalar(1.0)
            .compile()
            .unwrap();
        assert_eq!(
            compiled.get().unwrap(),
            ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![3.0, 5.0, 7.0, 9.0, 11.0, 13.0]).unwrap()
        );
        assert_eq!(compiled.get_at(&[1, 2]).unwrap(), 13.0);
        let out_path = dir.path().join("stdstman_out.image");
        let saved = compiled.save_as(&out_path).unwrap();
        assert_eq!(saved.get_at(&[0, 1]).unwrap(), 5.0);
    }

    #[test]
    fn unsaved_paged_mask_drift_is_preserved_when_compiled() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unsaved_mask.image");
        let mut paged =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &path).unwrap();
        paged
            .put_slice(
                &ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
                &[0, 0],
            )
            .unwrap();
        paged.save().unwrap();

        let mask = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![true, false, true, false]).unwrap();
        paged.put_mask("mask0", &mask).unwrap();
        paged.set_default_mask("mask0").unwrap();
        // Deliberately do not call paged.save() before compiling.
        let compiled = ImageExprBuilder::from_image(&paged)
            .unwrap()
            .add_scalar(10.0)
            .compile()
            .unwrap();
        assert_eq!(compiled.default_mask().unwrap().as_ref(), Some(&mask));
        assert_eq!(
            compiled.get_mask_slice(&[0, 0], &[2, 2]).unwrap().as_ref(),
            Some(&mask)
        );
    }

    struct OffsetZeroWrapper(TempImage<f32>);

    impl Lattice<f32> for OffsetZeroWrapper {
        fn shape(&self) -> &[usize] {
            self.0.shape()
        }
        fn is_writable(&self) -> bool {
            false
        }
        fn get_at(&self, position: &[usize]) -> Result<f32, LatticeError> {
            Ok(Lattice::get_at(&self.0, position)? + 100.0)
        }
        fn get_slice(
            &self,
            start: &[usize],
            shape: &[usize],
            stride: &[usize],
        ) -> Result<ArrayD<f32>, LatticeError> {
            Ok(Lattice::get_slice(&self.0, start, shape, stride)?.mapv(|v| v + 100.0))
        }
        fn get(&self) -> Result<ArrayD<f32>, LatticeError> {
            Ok(Lattice::get(&self.0)?.mapv(|v| v + 100.0))
        }
    }

    impl ImageInterface<f32> for OffsetZeroWrapper {
        fn as_any(&self) -> Option<&dyn Any> {
            Some(self)
        }
        fn coordinates(&self) -> &CoordinateSystem {
            self.0.coordinates()
        }
        fn units(&self) -> &str {
            self.0.units()
        }
        fn misc_info(&self) -> RecordValue {
            self.0.misc_info()
        }
        fn image_info(&self) -> Result<ImageInfo, ImageError> {
            self.0.image_info()
        }
        fn name(&self) -> Option<&Path> {
            None
        }
    }

    #[test]
    fn dedup_normalizes_paths_distinguishes_offset0_wrappers_and_reuses_sections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alias.image");
        let mut init =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &path).unwrap();
        init.put_slice(
            &ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
            &[0, 0],
        )
        .unwrap();
        init.save().unwrap();
        drop(init);

        let a = PagedImage::<f32>::open(&path).unwrap();
        let b = PagedImage::<f32>::open(dir.path().join(".").join("alias.image")).unwrap();
        let compiled = ImageExprBuilder::from_image(&a)
            .unwrap()
            .add_image(&b)
            .unwrap()
            .compile()
            .unwrap();
        assert_eq!(compiled.arena.sources.len(), 1);
        assert_eq!(compiled.arena.sources[0].reference_count, 2);

        let wrapped = OffsetZeroWrapper(temp_f32(&[2], vec![1.0, 2.0]));
        assert_eq!(
            (&wrapped as *const OffsetZeroWrapper as usize),
            (&wrapped.0 as *const TempImage<f32> as usize)
        );
        let sum = ImageExprBuilder::from_image(&wrapped)
            .unwrap()
            .add_image(&wrapped.0)
            .unwrap()
            .compile()
            .unwrap();
        assert_eq!(sum.arena.sources.len(), 2);
        assert_eq!(
            sum.get().unwrap(),
            ArrayD::from_shape_vec(IxDyn(&[2]), vec![102.0, 104.0]).unwrap()
        );

        let pixels_read = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&pixels_read);
        let mut meta = ImageExprBuilder::scalar(0.0f32).meta;
        meta.shape = vec![4];
        let sec = ImageExprBuilder::from_section_readers(
            meta,
            Arc::new(move |_, shape, _| {
                counter.fetch_add(shape.iter().product::<usize>(), Ordering::Relaxed);
                Ok(ArrayD::from_elem(IxDyn(shape), 3.0f32))
            }),
            None,
        );
        let mut doubled = sec.clone().add_expr(sec).unwrap().compile().unwrap();
        doubled.set_execution_policy(ExecutionPolicy::Serial);
        assert_eq!(doubled.arena.sources.len(), 1);
        assert_eq!(doubled.arena.sources[0].reference_count, 2);
        assert_eq!(doubled.get().unwrap(), ArrayD::from_elem(IxDyn(&[4]), 6.0));
        assert_eq!(pixels_read.load(Ordering::Relaxed), 4);

        // Cancelled section expression must not be unwrapped dropping its token.
        let token = Cancellation::new();
        token.cancel();
        let mut cancelled_src = ImageExprBuilder::from_section_readers(
            ImageExprBuilder::from_image(&wrapped.0).unwrap().meta,
            Arc::new(|_, shape, _| Ok(ArrayD::from_elem(IxDyn(shape), 1.0f32))),
            None,
        )
        .compile()
        .unwrap();
        cancelled_src.set_cancellation(Some(token));
        let err = ImageExprBuilder::from_image(&cancelled_src)
            .unwrap()
            .compile()
            .unwrap_err();
        assert!(matches!(err, ImageError::Interrupted), "{err:?}");
    }

    #[test]
    fn fractile_replace_and_snapshot_mask_validations_reject_invalid_inputs() {
        let img = temp_f32(&[4], vec![1.0, 2.0, 3.0, 4.0]);
        for bad in [-0.1, 1.5, f64::NAN, f64::INFINITY] {
            let err = ImageExprBuilder::from_image(&img)
                .unwrap()
                .fractile(bad)
                .compile()
                .unwrap_err();
            assert!(
                matches!(err, ImageError::InvalidMetadata(_)),
                "{bad}: {err:?}"
            );
        }
        for (f1, f2) in [(0.75, 0.25), (-0.1, 0.5), (0.5, 1.2), (f64::NAN, 0.5)] {
            let err = ImageExprBuilder::from_image(&img)
                .unwrap()
                .fractile_range(f1, f2)
                .compile()
                .unwrap_err();
            assert!(
                matches!(err, ImageError::InvalidMetadata(_)),
                "({f1}, {f2}): {err:?}"
            );
        }
        assert_eq!(
            ImageExprBuilder::from_image(&img)
                .unwrap()
                .fractile(0.0)
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap(),
            1.0
        );
        assert_eq!(
            ImageExprBuilder::from_image(&img)
                .unwrap()
                .fractile(1.0)
                .compile()
                .unwrap()
                .get_at(&[])
                .unwrap(),
            4.0
        );

        for bad_shape in [vec![2], vec![6], vec![2, 2]] {
            let err = ImageExprBuilder::from_image(&img)
                .unwrap()
                .replace(
                    ImageExprBuilder::scalar(0.0),
                    ArrayD::from_elem(IxDyn(&bad_shape), true),
                )
                .unwrap()
                .compile()
                .unwrap_err();
            assert!(
                matches!(err, ImageError::ShapeMismatch { .. }),
                "{bad_shape:?}: {err:?}"
            );
        }

        let bad_snap = MemorySnapshotImage {
            data: Arc::new(ArrayD::from_elem(IxDyn(&[2, 2]), 1.0f32)),
            mask: Some(Arc::new(ArrayD::from_elem(IxDyn(&[2, 3]), true))),
            coordinates: CoordinateSystem::new(),
            units: String::new(),
            image_info: ImageInfo::default(),
            misc_info: RecordValue::default(),
            legacy_coords: None,
        };
        assert!(matches!(
            ImageExprBuilder::from_image(&bad_snap).unwrap().compile(),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            bad_snap.default_mask(),
            Err(ImageError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            bad_snap.get_mask_slice(&[0, 0], &[2, 2], &[1, 1]),
            Err(ImageError::ShapeMismatch { .. })
        ));

        let unmasked_snap = MemorySnapshotImage {
            data: Arc::new(ArrayD::from_elem(IxDyn(&[2, 2]), 1.0f32)),
            mask: None,
            coordinates: CoordinateSystem::new(),
            units: String::new(),
            image_info: ImageInfo::default(),
            misc_info: RecordValue::default(),
            legacy_coords: None,
        };
        assert!(
            unmasked_snap
                .get_mask_slice(&[5, 0], &[1, 1], &[1, 1])
                .is_err()
        );
        assert!(
            unmasked_snap
                .get_mask_slice(&[0, 0], &[1, 1], &[0, 1])
                .is_err()
        );
    }
}
