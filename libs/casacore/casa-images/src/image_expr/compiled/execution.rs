// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl<T: ImageExprValue> std::fmt::Debug for ImageExpression<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageExpression")
            .field("shape", &self.meta.shape)
            .field("pixel_type", &T::PRIMITIVE_TYPE)
            .finish()
    }
}

impl<T: ImageExprValue> std::fmt::Debug for MaskExpression<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaskExpression")
            .field("shape", &self.shape)
            .finish()
    }
}

impl<T: ImageExprValue> ImageExpression<T> {
    /// Set the token observed at expression and reduction cursor boundaries.
    pub fn set_cancellation(&mut self, cancellation: Option<Cancellation>) {
        self.cancellation = cancellation;
    }

    /// Reports whether any branch can produce a non-trivial validity mask.
    pub fn may_have_mask(&self) -> bool {
        self.node.may_have_mask(&self.arena)
    }

    /// Converts pixels lazily while retaining the expression's geometry and validity.
    ///
    /// # Errors
    /// Returns an error if the conversion cannot be compiled.
    pub fn convert_pixels<U: ImageExprValue>(
        self,
        convert: impl Fn(T) -> U + Copy + Send + Sync + 'static,
    ) -> Result<ImageExpression<U>, ImageError> {
        self.mapped_sections(convert).compile()
    }

    pub(in crate::image_expr) fn mapped_sections<'a, U: ImageExprValue>(
        self,
        convert: impl Fn(T) -> U + Copy + Send + Sync + 'static,
    ) -> ImageExprBuilder<'a, U> {
        let meta = self.meta.clone();
        let compiled = Arc::new(self);
        let mask = compiled.may_have_mask().then(|| {
            let source = Arc::clone(&compiled);
            Arc::new(move |start: &[usize], shape: &[usize], stride: &[usize]| {
                ImageInterface::get_mask_slice(source.as_ref(), start, shape, stride)
            }) as super::super::OwnedMaskReader
        });
        ImageExprBuilder::from_section_readers(
            meta,
            Arc::new(move |start, shape, stride| {
                compiled
                    .get_slice_with_stride(start, shape, stride)
                    .map(|pixels| pixels.mapv(convert))
            }),
            mask,
        )
    }

    /// Visits an image in bounded sections, passing each zero-based start and owned pixel block to
    /// the callback. Stops on the first evaluation or callback error.
    pub fn visit_pixel_sections(
        &self,
        mut visit: impl FnMut(&[usize], ArrayD<T>) -> Result<(), ImageError>,
    ) -> Result<(), ImageError> {
        let shape = self.shape();
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        ctx.check()?;
        if shape.is_empty() {
            let pixels = self.node.eval_slice(&self.arena, &mut ctx, &[], &[], &[])?;
            return visit(&[], pixels);
        }
        if shape.contains(&0) {
            return Ok(());
        }
        let chunk = bounded_read_cursor(shape.to_vec())?;
        let stride = vec![1; shape.len()];
        for cursor in
            TraversalCursorIter::new(shape.to_vec(), chunk.clone(), TraversalSpec::chunks(chunk))
        {
            ctx.check()?;
            let cursor = cursor?;
            let pixels = self.node.eval_slice(
                &self.arena,
                &mut ctx,
                &cursor.position,
                &cursor.shape,
                &stride,
            )?;
            visit(&cursor.position, pixels)?;
        }
        Ok(())
    }

    /// Overrides the execution policy used by [`get`](Self::get),
    /// [`get_slice`](Self::get_slice), and [`save_as`](Self::save_as).
    ///
    /// Unlike C++ casacore, Rust exposes explicit performance policy control
    /// here. The policy changes *how* the compiled expression runs, not what
    /// values it produces.
    pub fn set_execution_policy(&mut self, policy: ExecutionPolicy) {
        self.execution_policy = policy;
    }

    /// Assigns the resource slice used by automatic and explicit planning.
    pub fn set_execution_resources(&mut self, resources: ExecutionResources) {
        self.execution_resources = resources;
    }

    /// Reads the full compiled expression.
    pub fn get(&self) -> Result<ArrayD<T>, ImageError> {
        self.get_slice(&vec![0; self.ndim()], self.shape())
    }

    /// Reads a single compiled pixel.
    pub fn get_at(&self, position: &[usize]) -> Result<T, ImageError> {
        let ones = vec![1; self.ndim()];
        validate_slice_request(self.shape(), position, &ones, &ones)?;
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        ctx.check()?;
        let one = self
            .node
            .eval_slice(&self.arena, &mut ctx, position, &ones, &ones)?;
        Ok(one[IxDyn(&vec![0; self.ndim()])])
    }

    /// Reads a unit-stride slice of the compiled expression.
    pub fn get_slice(&self, start: &[usize], shape: &[usize]) -> Result<ArrayD<T>, ImageError> {
        let unit_stride = vec![1; self.ndim()];
        validate_slice_request(self.shape(), start, shape, &unit_stride)?;
        check_cancellation(self.cancellation.as_ref())?;
        if shape.is_empty() {
            let mut ctx =
                CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
            ctx.check()?;
            return self
                .node
                .eval_slice(&self.arena, &mut ctx, start, shape, &[])
                .map_err(Into::into);
        }

        let cursor_shape = clamp_cursor_shape(
            &self.node.preferred_cursor_shape(
                shape,
                &self.arena,
                self.execution_resources.worker_limit,
            )?,
            shape,
        );
        let strategy = compiled_map_strategy::<T>(CompiledMapInputs {
            policy: self.execution_policy,
            full_shape: shape,
            cursor_shape: &cursor_shape,
            has_paged_sources: self.arena.has_paged_sources(),
            source_count: self.arena.sources.len(),
            repeated_source_count: self.arena.repeated_source_count(),
            output_element_bytes: std::mem::size_of::<T>(),
            resources: self.execution_resources,
        })?;
        let mut out = ArrayD::from_elem(IxDyn(shape), T::default());
        let base_start = start.to_vec();

        try_map_traversal_cursors_ordered_with_strategy(
            shape,
            &cursor_shape,
            TraversalSpec::chunks(cursor_shape.clone()),
            strategy,
            || CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref()),
            |ctx, cursor| {
                ctx.check()?;
                let absolute_start = add_positions(&base_start, &cursor.position)?;
                let stride = vec![1; cursor.position.len()];
                let data = self.node.eval_slice(
                    &self.arena,
                    ctx,
                    &absolute_start,
                    &cursor.shape,
                    &stride,
                )?;
                Ok(EvaluatedChunk {
                    position: cursor.position,
                    data,
                })
            },
            |chunk| write_chunk_into_array(&mut out, &chunk.position, &chunk.data),
        )?;

        Ok(out)
    }

    /// Reads a strided slice serially.
    ///
    /// Strided requests are usually much smaller than full materialization
    /// workloads, so the compiled runtime keeps this path simple and direct.
    pub fn get_slice_with_stride(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, ImageError> {
        validate_slice_request(self.shape(), start, shape, stride)?;
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        ctx.check()?;
        self.node
            .eval_slice(&self.arena, &mut ctx, start, shape, stride)
            .map_err(Into::into)
    }

    /// Persists the compiled expression as a new paged image.
    ///
    /// The output pixels are written chunk by chunk using the current
    /// [`ExecutionPolicy`]. When a propagated default mask is available, it is
    /// written to the output image as the default mask after pixel data has
    /// been committed.
    pub fn save_as(&self, path: impl AsRef<Path>) -> Result<PagedImage<T>, ImageError> {
        let (image, _) = self.save_as_with_metadata_inner(
            path.as_ref(),
            &self.meta.coords,
            &self.meta.units,
            &self.meta.image_info,
            &self.meta.misc_info,
            "compiled_mask",
            None,
        )?;
        Ok(image)
    }

    /// Writes a paged image using the supplied WCS, brightness units, beam metadata, and optional
    /// original coordinate record. Returns the open image and its valid-pixel count. Evaluation or
    /// persistence failures return an image error.
    pub fn save_as_with_full_metadata(
        &self,
        path: impl AsRef<Path>,
        coords: &CoordinateSystem,
        units: &str,
        image_info: &ImageInfo,
        misc_info: &RecordValue,
        legacy_coords: Option<RecordValue>,
    ) -> Result<(PagedImage<T>, usize), ImageError> {
        self.save_as_with_metadata_inner(
            path.as_ref(),
            coords,
            units,
            image_info,
            misc_info,
            "mask0",
            legacy_coords,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn save_as_with_metadata_inner(
        &self,
        path: &Path,
        coords: &CoordinateSystem,
        units: &str,
        image_info: &ImageInfo,
        misc_info: &RecordValue,
        mask_name: &str,
        legacy_coords: Option<RecordValue>,
    ) -> Result<(PagedImage<T>, usize), ImageError> {
        check_cancellation(self.cancellation.as_ref())?;
        ensure_output_does_not_alias_paged_sources(&self.arena, path)?;
        let full_shape = self.meta.shape.clone();
        let total_elems = checked_shape_product(&full_shape, "expression output size")?;
        let cursor_shape = bounded_read_cursor(clamp_cursor_shape(
            &self.node.preferred_cursor_shape(
                &full_shape,
                &self.arena,
                self.execution_resources.worker_limit,
            )?,
            &full_shape,
        ))?;
        let strategy = compiled_map_strategy::<T>(CompiledMapInputs {
            policy: self.execution_policy,
            full_shape: &full_shape,
            cursor_shape: &cursor_shape,
            has_paged_sources: self.arena.has_paged_sources(),
            source_count: self.arena.sources.len(),
            repeated_source_count: self.arena.repeated_source_count(),
            output_element_bytes: std::mem::size_of::<T>(),
            resources: self.execution_resources,
        })?;

        let mut image = PagedImage::create(full_shape.clone(), coords.clone(), path)?;
        let may_have_mask = self.node.may_have_mask(&self.arena);
        // Keep the short snapshot path for the bounded resident inputs used by immath.
        let use_snapshot_mask = self.cancellation.is_none() || total_elems <= 2_097_152;
        let snapshot_mask = if may_have_mask && use_snapshot_mask {
            self.node.single_snapshot_mask(&self.arena, &full_shape)
        } else {
            None
        };
        let stream_masks = may_have_mask && snapshot_mask.is_none();
        let mut mask_state = StreamingMaskState::new(
            full_shape.clone(),
            image.tile_shape().to_vec(),
            path.join(mask_name),
            image.cache_bytes(),
        );

        try_map_traversal_cursors_ordered_with_strategy(
            &full_shape,
            &cursor_shape,
            TraversalSpec::chunks(cursor_shape.clone()),
            strategy,
            || CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref()),
            |ctx, cursor| {
                ctx.check()?;
                let stride = vec![1; cursor.position.len()];
                let data = self.node.eval_slice(
                    &self.arena,
                    ctx,
                    &cursor.position,
                    &cursor.shape,
                    &stride,
                )?;
                let mask = if stream_masks {
                    self.node.eval_mask_slice(
                        &self.arena,
                        ctx,
                        &cursor.position,
                        &cursor.shape,
                        &stride,
                    )?
                } else {
                    None
                };
                #[cfg(feature = "image-expr-test-hooks")]
                crate::image_expr_test_hooks::observe(
                    crate::image_expr_test_hooks::Checkpoint::ExpressionTile,
                );
                Ok(EvaluatedSaveChunk {
                    position: cursor.position,
                    data,
                    mask,
                })
            },
            |chunk| {
                image
                    .put_slice(&chunk.data, &chunk.position)
                    .map_err(image_error_to_lattice)?;
                if stream_masks {
                    mask_state.record_chunk(
                        &chunk.position,
                        chunk.data.shape(),
                        chunk.mask,
                        self.cancellation.as_ref(),
                    )?;
                }
                Ok(())
            },
        )?;

        check_cancellation(self.cancellation.as_ref())?;
        image.set_units(units.to_string())?;
        image.set_misc_info(misc_info.clone())?;
        image.set_image_info(image_info)?;
        if let Some(lc) = legacy_coords {
            image.set_coords_record_keyword(lc);
        }
        let valid_pixels = if !may_have_mask {
            total_elems
        } else if let Some(arc) = snapshot_mask {
            let false_count = arc.iter().filter(|&&v| !v).count();
            if false_count > 0 {
                image.put_mask(mask_name, &arc)?;
                image.set_default_mask(mask_name)?;
            }
            total_elems - false_count
        } else {
            mask_state.finish(&mut image, mask_name)?
        };
        image.save()?;
        Ok((image, valid_pixels))
    }

    /// Returns the full output extents in pixel-axis order.
    pub fn shape(&self) -> &[usize] {
        &self.meta.shape
    }

    /// Returns the number of output lattice axes.
    pub fn ndim(&self) -> usize {
        self.meta.shape.len()
    }

    /// Returns the compiled coordinate system.
    pub fn coordinates(&self) -> &CoordinateSystem {
        &self.meta.coords
    }

    /// Returns the compiled brightness units string.
    pub fn units(&self) -> &str {
        &self.meta.units
    }

    /// Returns the compiled miscellaneous info record.
    pub fn misc_info_ref(&self) -> &RecordValue {
        &self.meta.misc_info
    }

    /// Replace the metadata exposed by an owned expression while retaining its graph.
    pub fn with_misc_info(mut self, misc_info: RecordValue) -> Self {
        self.meta.misc_info = misc_info;
        self
    }

    /// Returns the compiled image info metadata.
    pub fn image_info_ref(&self) -> &ImageInfo {
        &self.meta.image_info
    }

    /// Borrows the retained CASA coordinate keyword when the source exposed one.
    pub fn legacy_coords_ref(&self) -> Option<&RecordValue> {
        self.meta.legacy_coords.as_ref()
    }

    pub(in crate::image_expr) fn raw_image_info_ref(&self) -> Option<&RecordValue> {
        self.meta.raw_image_info.as_ref()
    }

    /// Clones raw CASA image-info metadata, including beam records, when available.
    pub fn raw_image_info(&self) -> Option<RecordValue> {
        self.raw_image_info_ref().cloned()
    }

    /// Returns the original coordinate record when it is available.
    pub fn coordinate_record(&self) -> RecordValue {
        self.meta
            .legacy_coords
            .clone()
            .unwrap_or_else(|| self.meta.coords.to_record())
    }

    /// Returns `true` if any expression branch can produce a non-trivial pixel mask.
    pub fn has_mask(&self) -> bool {
        self.node.may_have_mask(&self.arena)
    }

    /// Evaluates the entire source validity mask. Returns None when the expression has no stored mask
    /// or mask evaluation fails. Use get_mask_slice to retain errors.
    pub fn source_mask(&self) -> Option<ArrayD<bool>> {
        self.eval_full_mask()
            .ok()
            .flatten()
            .map(|arc| (*arc).clone())
    }

    /// Evaluates the pixel mask for an axis-aligned slice, returning `None` if all valid.
    pub fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        let stride = vec![1; self.ndim()];
        validate_slice_request(self.shape(), start, shape, &stride)?;
        check_cancellation(self.cancellation.as_ref())?;
        if !self.node.may_have_mask(&self.arena) {
            return Ok(None);
        }
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        self.node
            .eval_mask_slice(&self.arena, &mut ctx, start, shape, &stride)
            .map_err(Into::into)
    }

    pub(super) fn eval_full_mask(&self) -> Result<Option<Arc<ArrayD<bool>>>, ImageError> {
        check_cancellation(self.cancellation.as_ref())?;
        if !self.node.may_have_mask(&self.arena) {
            return Ok(None);
        }
        if let Some(arc) = self
            .node
            .single_snapshot_mask(&self.arena, &self.meta.shape)
        {
            return Ok(arc.iter().any(|&v| !v).then_some(arc));
        }
        let shape = &self.meta.shape;
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        let mask = if shape.is_empty() {
            self.node
                .eval_mask_slice(&self.arena, &mut ctx, &[], &[], &[])?
        } else {
            self.node.eval_mask_slice(
                &self.arena,
                &mut ctx,
                &vec![0; shape.len()],
                shape,
                &vec![1; shape.len()],
            )?
        };
        Ok(mask.filter(|m| m.iter().any(|&v| !v)).map(Arc::new))
    }

    /// Returns the original LEL text when this graph was produced by the
    /// parser or reopened from a persisted expression.
    pub fn expr_string(&self) -> Option<&str> {
        self.expr_string.as_deref()
    }

    /// Persists this expression graph as an `.imgexpr` descriptor.
    pub fn save_expr(&self, path: impl AsRef<Path>) -> Result<(), ImageError> {
        let expr_string = self.expr_string().ok_or_else(|| {
            ImageError::InvalidMetadata(
                "ImageExpression cannot be persisted: no expression string is set".into(),
            )
        })?;
        crate::expr_file::save(path, expr_string, T::PRIMITIVE_TYPE, &self.meta.misc_info)
    }

    pub(crate) fn set_persisted_metadata(&mut self, path: PathBuf, misc_info: RecordValue) {
        self.meta.name = Some(path);
        self.meta.misc_info = misc_info;
    }
}

impl<T: ImageExprValue> MaskExpression<T> {
    /// Set the token observed at Boolean expression and reduction cursor boundaries.
    pub fn set_cancellation(&mut self, cancellation: Option<Cancellation>) {
        self.cancellation = cancellation;
    }

    /// Reports whether the mask can be evaluated with a lattice shape supplied later.
    pub fn is_shape_polymorphic(&self) -> bool {
        self.node.is_shape_polymorphic()
    }

    /// Evaluates the entire mask in bounded read sections and assembles one Boolean array.
    pub fn get_in_sections(&self) -> Result<ArrayD<bool>, ImageError> {
        if self.shape.is_empty() {
            return self.get();
        }
        let cursor = bounded_read_cursor(self.shape.clone())?;
        self.get_slice_with_max_cursor_shape(&vec![0; self.ndim()], &self.shape, &cursor)
    }

    /// Overrides the execution policy used by [`get`](Self::get) and
    /// [`get_slice`](Self::get_slice).
    pub fn set_execution_policy(&mut self, policy: ExecutionPolicy) {
        self.execution_policy = policy;
    }

    /// Assigns the resource slice used by automatic and explicit planning.
    pub fn set_execution_resources(&mut self, resources: ExecutionResources) {
        self.execution_resources = resources;
    }

    /// Returns the entire Boolean mask, propagating source and evaluation failures.
    pub fn get(&self) -> Result<ArrayD<bool>, ImageError> {
        self.get_slice(&vec![0; self.ndim()], &self.shape)
    }

    /// Evaluates one Boolean element at a zero-based lattice position. Invalid positions and source
    /// errors propagate.
    pub fn get_at(&self, position: &[usize]) -> Result<bool, ImageError> {
        let ones = vec![1; self.ndim()];
        validate_slice_request(&self.shape, position, &ones, &ones)?;
        let mut ctx =
            CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
        ctx.check()?;
        let one = self
            .node
            .eval_slice(&self.arena, &mut ctx, position, &ones, &ones)?;
        Ok(one[IxDyn(&vec![0; self.ndim()])])
    }

    /// Evaluates a rectangular Boolean section at a zero-based start and unit stride. Invalid
    /// sections and source errors propagate.
    pub fn get_slice(&self, start: &[usize], shape: &[usize]) -> Result<ArrayD<bool>, ImageError> {
        self.get_slice_with_max_cursor_shape(start, shape, shape)
    }

    fn get_slice_with_max_cursor_shape(
        &self,
        start: &[usize],
        shape: &[usize],
        max_cursor_shape: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        let unit_stride = vec![1; self.ndim()];
        validate_slice_request(&self.shape, start, shape, &unit_stride)?;
        check_cancellation(self.cancellation.as_ref())?;
        if shape.is_empty() {
            let mut ctx =
                CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
            ctx.check()?;
            return self
                .node
                .eval_slice(&self.arena, &mut ctx, start, shape, &[])
                .map_err(Into::into);
        }

        let mut cursor_shape = clamp_cursor_shape(
            &self.node.preferred_cursor_shape(
                shape,
                &self.arena,
                self.execution_resources.worker_limit,
            )?,
            shape,
        );
        for (extent, &maximum) in cursor_shape.iter_mut().zip(max_cursor_shape) {
            *extent = (*extent).min(maximum);
        }
        let strategy = compiled_map_strategy::<T>(CompiledMapInputs {
            policy: self.execution_policy,
            full_shape: shape,
            cursor_shape: &cursor_shape,
            has_paged_sources: self.arena.has_paged_sources(),
            source_count: self.arena.sources.len(),
            repeated_source_count: self.arena.repeated_source_count(),
            output_element_bytes: std::mem::size_of::<bool>(),
            resources: self.execution_resources,
        })?;
        let mut out = ArrayD::from_elem(IxDyn(shape), false);
        let base_start = start.to_vec();

        try_map_traversal_cursors_ordered_with_strategy(
            shape,
            &cursor_shape,
            TraversalSpec::chunks(cursor_shape.clone()),
            strategy,
            || CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref()),
            |ctx, cursor| {
                ctx.check()?;
                let absolute_start = add_positions(&base_start, &cursor.position)?;
                let stride = vec![1; cursor.position.len()];
                let data = self.node.eval_slice(
                    &self.arena,
                    ctx,
                    &absolute_start,
                    &cursor.shape,
                    &stride,
                )?;
                Ok(EvaluatedChunk {
                    position: cursor.position,
                    data,
                })
            },
            |chunk| write_chunk_into_array(&mut out, &chunk.position, &chunk.data),
        )?;

        Ok(out)
    }

    /// Returns the mask extents in pixel-axis order before any target broadcasting.
    pub fn shape(&self) -> &[usize] {
        &self.shape
    }

    /// Returns the mask rank before any target broadcasting.
    pub fn ndim(&self) -> usize {
        self.shape.len()
    }

    /// Evaluates this boolean mask expression against an explicit `target_shape`,
    /// supporting shape-polymorphic masks such as `indexin(...)` as well as
    /// stretched lower-dimensional masks.
    pub fn eval_for_shape(&self, target_shape: &[usize]) -> Result<ArrayD<bool>, ImageError> {
        if self.shape.is_empty() && !self.node.is_shape_polymorphic() {
            return Ok(ArrayD::from_elem(IxDyn(target_shape), self.get_at(&[])?));
        }
        if self.shape == target_shape {
            return self.get();
        }
        if (self.shape.is_empty() || can_broadcast_to(&self.shape, target_shape))
            && self.node.is_shape_polymorphic()
        {
            let mut ctx =
                CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
            ctx.check()?;
            return self
                .node
                .eval_slice(
                    &self.arena,
                    &mut ctx,
                    &vec![0; target_shape.len()],
                    target_shape,
                    &vec![1; target_shape.len()],
                )
                .map_err(Into::into);
        }
        if can_broadcast_to(&self.shape, target_shape) {
            let mask = self.get()?;
            return broadcast_array(mask, target_shape);
        }
        Err(ImageError::ShapeMismatch {
            expected: target_shape.to_vec(),
            got: self.shape.clone(),
        })
    }

    /// Evaluates a unit-stride mask window in the target lattice. Scalars and compatible singleton
    /// axes broadcast to the requested window.
    pub fn eval_window_for_shape(
        &self,
        window_start: &[usize],
        window_shape: &[usize],
        full_shape: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        self.eval_section_for_shape(
            window_start,
            window_shape,
            &vec![1; window_shape.len()],
            full_shape,
        )
    }

    /// Evaluates a strided section relative to a target lattice shape.
    /// A compatible smaller mask is stretched by broadcasting its singleton
    /// axes. Only the requested section needs to be evaluated.
    pub fn eval_section_for_shape(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
        full_shape: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        validate_slice_request(full_shape, start, shape, stride)?;
        if self.shape.is_empty() && !self.node.is_shape_polymorphic() {
            return Ok(ArrayD::from_elem(IxDyn(shape), self.get_at(&[])?));
        }
        let eval_direct = |start: &[usize],
                           shape: &[usize],
                           strides: &[usize]|
         -> Result<ArrayD<bool>, ImageError> {
            let mut ctx =
                CompiledEvalContext::new(self.arena.sources.len(), self.cancellation.as_ref());
            ctx.check()?;
            self.node
                .eval_slice(&self.arena, &mut ctx, start, shape, strides)
                .map_err(Into::into)
        };
        if self.shape == full_shape {
            return if stride.iter().all(|&step| step == 1) {
                self.get_slice(start, shape)
            } else {
                eval_direct(start, shape, stride)
            };
        }
        if (self.shape.is_empty() || can_broadcast_to(&self.shape, full_shape))
            && self.node.is_shape_polymorphic()
        {
            return eval_direct(start, shape, stride);
        }
        if can_broadcast_to(&self.shape, full_shape) {
            let (source_start, source_shape, source_stride) =
                slice_for_broadcast_child(&self.shape, start, shape, stride);
            let child_mask = if source_stride.iter().all(|&step| step == 1) {
                self.get_slice(&source_start, &source_shape)?
            } else {
                eval_direct(&source_start, &source_shape, &source_stride)?
            };
            return broadcast_array(child_mask, shape);
        }
        Err(ImageError::ShapeMismatch {
            expected: full_shape.to_vec(),
            got: self.shape.clone(),
        })
    }
}

pub(super) struct CompiledMapInputs<'a> {
    pub(super) policy: ExecutionPolicy,
    pub(super) full_shape: &'a [usize],
    pub(super) cursor_shape: &'a [usize],
    pub(super) has_paged_sources: bool,
    pub(super) source_count: usize,
    pub(super) repeated_source_count: usize,
    pub(super) output_element_bytes: usize,
    pub(super) resources: ExecutionResources,
}

pub(super) fn compiled_map_strategy<T: ImageExprValue>(
    inputs: CompiledMapInputs<'_>,
) -> Result<OrderedCursorMapWriteExecutionStrategy, ImageError> {
    let task_count = TraversalCursorIter::new(
        inputs.full_shape.to_vec(),
        inputs.cursor_shape.to_vec(),
        TraversalSpec::chunks(inputs.cursor_shape.to_vec()),
    )
    .size_hint()
    .1
    .unwrap_or(0);
    let chunk_elements = inputs
        .cursor_shape
        .iter()
        .try_fold(1usize, |product, &extent| product.checked_mul(extent));
    let chunk_bytes = chunk_elements
        .and_then(|elements| elements.checked_mul(inputs.output_element_bytes.max(1)))
        .ok_or_else(|| ImageError::Lattice("compiled expression chunk byte overflow".into()))?;
    let context_slots = inputs
        .source_count
        .checked_mul(
            std::mem::size_of::<Option<PagedImage<T>>>()
                + std::mem::size_of::<Option<TiledArrayStorage>>()
                + std::mem::size_of::<Option<CachedSourceSlice<T>>>(),
        )
        .ok_or_else(|| ImageError::Lattice("compiled expression context overflow".into()))?;
    let cached_source_bytes = inputs
        .repeated_source_count
        .checked_mul(
            chunk_elements
                .and_then(|elements| elements.checked_mul(std::mem::size_of::<T>().max(1)))
                .ok_or_else(|| {
                    ImageError::Lattice("compiled expression source cache byte overflow".into())
                })?,
        )
        .ok_or_else(|| ImageError::Lattice("compiled expression source cache overflow".into()))?;
    let per_worker_state_bytes = context_slots
        .checked_add(cached_source_bytes)
        .ok_or_else(|| ImageError::Lattice("compiled expression worker state overflow".into()))?;
    let plan = plan_execution(
        inputs.policy,
        ExecutionInputs {
            task_count,
            chunk_bytes,
            per_worker_state_bytes,
            memory_budget_bytes: inputs.resources.memory_budget_bytes,
            available_workers: inputs.resources.worker_limit,
            requested_worker_limit: inputs.resources.worker_limit,
            source_residency: if inputs.has_paged_sources {
                SourceResidency::Persistent
            } else {
                SourceResidency::Resident
            },
            prefetch_capability: true,
            configured_prefetch_cap: inputs.resources.prefetch_cap,
        },
    )
    .map_err(|error| ImageError::Lattice(error.to_string()))?;
    Ok(match plan.mode {
        ExecutionMode::Serial => OrderedCursorMapWriteExecutionStrategy::Serial,
        ExecutionMode::Pipelined => {
            OrderedCursorMapWriteExecutionStrategy::Pipelined(CursorMapWriteConfig {
                prefetch_depth: plan.prefetch_depth,
            })
        }
        ExecutionMode::Parallel => {
            OrderedCursorMapWriteExecutionStrategy::Parallel(ParallelReadChunkConfig {
                workers: plan.workers,
                prefetch_depth: plan.prefetch_depth,
            })
        }
    })
}

/// Chooses a bounded read tile for this lattice, budgeting each element at complex double precision.
/// Invalid lattice shapes return a lattice error.
pub fn bounded_read_cursor(shape: Vec<usize>) -> Result<Vec<usize>, LatticeError> {
    let element_bytes = std::mem::size_of::<casa_core::Complex64>();
    Ok(TiledShape::new(shape, element_bytes)?.tile_shape().to_vec())
}

pub(super) fn for_each_compiled_numeric_and_mask_chunk<T: ImageExprValue>(
    node: &CompiledNumericExprNode<T>,
    full_shape: &[usize],
    arena: &CompiledImageArena<T>,
    cancellation: Option<&Cancellation>,
    mut f: impl FnMut(&ArrayD<T>, Option<&ArrayD<bool>>) -> Result<(), LatticeError>,
) -> Result<(), LatticeError> {
    if full_shape.contains(&0) {
        return check_cancellation(cancellation);
    }
    if full_shape.is_empty() {
        let mut ctx = CompiledEvalContext::new(arena.sources.len(), cancellation);
        ctx.check()?;
        let vals = node.eval_slice(arena, &mut ctx, &[], &[], &[])?;
        let mask = node.eval_mask_slice(arena, &mut ctx, &[], &[], &[])?;
        return f(&vals, mask.as_ref());
    }
    let cursor_shape = bounded_read_cursor(clamp_cursor_shape(
        &node
            .preferred_cursor_shape(full_shape, arena, thread_parallelism())
            .map_err(|error| LatticeError::InvalidTraversal(error.to_string()))?,
        full_shape,
    ))?;
    let mut ctx = CompiledEvalContext::new(arena.sources.len(), cancellation);
    let check_mask = node.may_have_mask(arena);
    for cursor in TraversalCursorIter::new(
        full_shape.to_vec(),
        cursor_shape.clone(),
        TraversalSpec::chunks(cursor_shape),
    ) {
        ctx.check()?;
        let cursor = cursor?;
        let stride = vec![1; cursor.position.len()];
        let chunk = node.eval_slice(arena, &mut ctx, &cursor.position, &cursor.shape, &stride)?;
        let mask = if check_mask {
            node.eval_mask_slice(arena, &mut ctx, &cursor.position, &cursor.shape, &stride)?
        } else {
            None
        };
        f(&chunk, mask.as_ref())?;
        #[cfg(feature = "image-expr-test-hooks")]
        crate::image_expr_test_hooks::observe(
            crate::image_expr_test_hooks::Checkpoint::ReductionTile,
        );
    }
    Ok(())
}

pub(super) fn reduce_numeric_child<T: ImageExprValue>(
    op: ReductionOp,
    child: &CompiledNumericExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    empty_value: Option<T>,
    cancellation: Option<&Cancellation>,
) -> Result<T, LatticeError> {
    if child_shape.is_empty() {
        let mut ctx = CompiledEvalContext::new(arena.sources.len(), cancellation);
        ctx.check()?;
        let valid = !child.may_have_mask(arena)
            || child
                .eval_mask_slice(arena, &mut ctx, &[], &[], &[])?
                .is_none_or(|mask| mask[IxDyn(&[])]);
        if !valid {
            return Ok(if matches!(op, ReductionOp::Sum) {
                T::default()
            } else {
                empty_value.unwrap_or_default()
            });
        }
        let scalar = child.eval_slice(arena, &mut ctx, &[], &[], &[])?;
        let value = scalar[IxDyn(&[])];
        return Ok(match op {
            ReductionOp::Variance | ReductionOp::Stddev | ReductionOp::Avdev => {
                if value.expr_isnan() {
                    T::from_f64_lossy(f64::NAN)
                } else {
                    T::default()
                }
            }
            _ => value,
        });
    }

    match op {
        ReductionOp::Sum | ReductionOp::Mean => {
            let mut sum = T::Sum::default();
            let mut count = 0usize;
            for_each_compiled_numeric_and_mask_chunk(
                child,
                child_shape,
                arena,
                cancellation,
                |chunk, mask| {
                    match mask {
                        Some(m) => {
                            for (&value, &valid) in chunk.iter().zip(m.iter()) {
                                if valid {
                                    value.add_to_sum(&mut sum);
                                    count += 1;
                                }
                            }
                        }
                        None => {
                            count += chunk.len();
                            for &value in chunk {
                                value.add_to_sum(&mut sum);
                            }
                        }
                    }
                    Ok(())
                },
            )?;
            Ok(if matches!(op, ReductionOp::Sum) {
                T::from_sum(sum)
            } else if count == 0 {
                empty_value.unwrap_or_default()
            } else {
                T::from_sum(sum / count as f64)
            })
        }
        ReductionOp::Min | ReductionOp::Max => {
            let mut result = None;
            let combine = if matches!(op, ReductionOp::Min) {
                T::expr_min
            } else {
                T::expr_max
            };
            for_each_compiled_numeric_and_mask_chunk(
                child,
                child_shape,
                arena,
                cancellation,
                |chunk, mask| {
                    let mut include = |value| {
                        result = Some(result.map_or(value, |previous| combine(previous, value)));
                    };
                    if let Some(mask) = mask {
                        for (&value, &valid) in chunk.iter().zip(mask) {
                            if valid {
                                include(value);
                            }
                        }
                    } else {
                        for &value in chunk {
                            include(value);
                        }
                    }
                    Ok(())
                },
            )?;
            Ok(result.or(empty_value).unwrap_or_default())
        }
        ReductionOp::Variance | ReductionOp::Stddev => {
            let acc = accumulate_welford(child, child_shape, arena, cancellation)?;
            if T::Sum::welford_count(&acc) == 0 {
                return Ok(empty_value.unwrap_or_default());
            }
            let val = if matches!(op, ReductionOp::Variance) {
                T::Sum::welford_variance(&acc)
            } else {
                T::Sum::welford_stddev(&acc)
            };
            Ok(T::from_sum(val))
        }
        ReductionOp::Avdev => {
            let acc = accumulate_welford(child, child_shape, arena, cancellation)?;
            let count = T::Sum::welford_count(&acc);
            if count == 0 {
                return Ok(empty_value.unwrap_or_default());
            }
            let mean = T::Sum::welford_mean(&acc);
            if count == 1 {
                return Ok(if mean.is_finite_sum() {
                    T::default()
                } else {
                    T::from_f64_lossy(f64::NAN)
                });
            }
            let mut abs_sum = 0.0f64;
            for_each_compiled_numeric_and_mask_chunk(
                child,
                child_shape,
                arena,
                cancellation,
                |chunk, mask| {
                    match mask {
                        Some(m) => {
                            for (&value, &valid) in chunk.iter().zip(m.iter()) {
                                if valid {
                                    abs_sum += pixel_to_sum(value).abs_deviation(mean);
                                }
                            }
                        }
                        None => {
                            for &value in chunk {
                                abs_sum += pixel_to_sum(value).abs_deviation(mean);
                            }
                        }
                    }
                    Ok(())
                },
            )?;
            Ok(T::from_f64_lossy(abs_sum / count as f64))
        }
        ReductionOp::Median => {
            let (mut values, size) =
                collect_numeric_child(child, child_shape, arena, cancellation)?;
            check_cancellation(cancellation)?;
            Ok(fractile_in_place(&mut values, 0.5, Some(size))
                .or(empty_value)
                .unwrap_or_default())
        }
    }
}

fn accumulate_welford<T: ImageExprValue>(
    child: &CompiledNumericExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    cancellation: Option<&Cancellation>,
) -> Result<<T::Sum as StatsSum>::Welford, LatticeError> {
    let mut acc = <T::Sum as StatsSum>::Welford::default();
    for_each_compiled_numeric_and_mask_chunk(
        child,
        child_shape,
        arena,
        cancellation,
        |chunk, mask| {
            match mask {
                Some(m) => {
                    for (&value, &valid) in chunk.iter().zip(m.iter()) {
                        if valid {
                            T::Sum::welford_update(&mut acc, pixel_to_sum(value));
                        }
                    }
                }
                None => {
                    for &value in chunk {
                        T::Sum::welford_update(&mut acc, pixel_to_sum(value));
                    }
                }
            }
            Ok(())
        },
    )?;
    Ok(acc)
}

pub(super) fn collect_numeric_child<T: ImageExprValue>(
    child: &CompiledNumericExprNode<T>,
    child_shape: &[usize],
    arena: &CompiledImageArena<T>,
    cancellation: Option<&Cancellation>,
) -> Result<(Vec<T>, usize), LatticeError> {
    let capacity = checked_shape_product(child_shape, "reduction capacity")?;
    let mut values = Vec::new();
    let initial = if child.may_have_mask(arena) {
        capacity.min(65_536)
    } else {
        capacity
    };
    values
        .try_reserve(initial)
        .map_err(|_| LatticeError::InvalidTraversal("reduction buffer allocation failed".into()))?;
    for_each_compiled_numeric_and_mask_chunk(
        child,
        child_shape,
        arena,
        cancellation,
        |chunk, mask| {
            match mask {
                Some(m) => {
                    let valid_count = m.iter().filter(|&&valid| valid).count();
                    values.try_reserve(valid_count).map_err(|_| {
                        LatticeError::InvalidTraversal("reduction buffer allocation failed".into())
                    })?;
                    for (&value, &valid) in chunk.iter().zip(m.iter()) {
                        if valid {
                            values.push(value);
                        }
                    }
                }
                None => {
                    values.try_reserve(chunk.len()).map_err(|_| {
                        LatticeError::InvalidTraversal("reduction buffer allocation failed".into())
                    })?;
                    values.extend(chunk.iter().copied());
                }
            }
            Ok(())
        },
    )?;
    Ok((values, capacity))
}

pub(super) fn for_each_compiled_mask_chunk<T: ImageExprValue>(
    node: &CompiledMaskExprNode<T>,
    full_shape: &[usize],
    arena: &CompiledImageArena<T>,
    cancellation: Option<&Cancellation>,
    mut f: impl FnMut(&ArrayD<bool>) -> Result<(), LatticeError>,
) -> Result<(), LatticeError> {
    mask::for_each_compiled_mask_chunk_inner(
        node,
        full_shape,
        arena,
        cancellation,
        false,
        |chunk, _| {
            f(chunk)?;
            Ok(true)
        },
    )
}

pub(super) fn add_positions(base: &[usize], offset: &[usize]) -> Result<Vec<usize>, LatticeError> {
    base.iter()
        .zip(offset.iter())
        .map(|(&base, &offset)| {
            base.checked_add(offset)
                .ok_or_else(|| LatticeError::InvalidTraversal("cursor position overflow".into()))
        })
        .collect()
}

pub(super) struct StreamingMaskState {
    full_shape: Vec<usize>,
    tile_shape: Vec<usize>,
    mask_path: PathBuf,
    cache_bytes: usize,
    writer: Option<PagedArray<bool>>,
    all_valid_chunks: Vec<(Vec<usize>, Vec<usize>)>,
    true_buf: Option<ArrayD<bool>>,
    valid_pixels: usize,
}

impl StreamingMaskState {
    fn new(
        full_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        mask_path: PathBuf,
        cache_bytes: usize,
    ) -> Self {
        Self {
            full_shape,
            tile_shape,
            mask_path,
            cache_bytes,
            writer: None,
            all_valid_chunks: Vec::new(),
            true_buf: None,
            valid_pixels: 0,
        }
    }

    fn all_true_buffer<'a>(buf: &'a mut Option<ArrayD<bool>>, shape: &[usize]) -> &'a ArrayD<bool> {
        if buf
            .as_ref()
            .is_none_or(|existing| existing.shape() != shape)
        {
            *buf = Some(ArrayD::from_elem(IxDyn(shape), true));
        }
        buf.as_ref().expect("all-true mask buffer initialized")
    }

    fn open_writer(&mut self, cancellation: Option<&Cancellation>) -> Result<(), LatticeError> {
        let tiled_shape =
            TiledShape::with_tile_shape(self.full_shape.clone(), self.tile_shape.clone())?;
        let mut writer = PagedArray::<bool>::create_with_cache(
            tiled_shape,
            &self.mask_path,
            self.cache_bytes.max(1),
        )?;
        for (pos, shp) in std::mem::take(&mut self.all_valid_chunks) {
            check_cancellation(cancellation)?;
            let trues = Self::all_true_buffer(&mut self.true_buf, &shp);
            writer.put_slice(trues, &pos)?;
        }
        self.writer = Some(writer);
        Ok(())
    }

    fn record_chunk(
        &mut self,
        position: &[usize],
        shape: &[usize],
        mask: Option<ArrayD<bool>>,
        cancellation: Option<&Cancellation>,
    ) -> Result<(), LatticeError> {
        if let Some(mask_data) = mask {
            let chunk_elems = mask_data.len();
            let chunk_valid = mask_data.iter().filter(|&&v| v).count();
            self.valid_pixels = self.valid_pixels.saturating_add(chunk_valid);
            if self.writer.is_some() || chunk_valid < chunk_elems {
                if self.writer.is_none() {
                    self.open_writer(cancellation)?;
                }
                self.writer
                    .as_mut()
                    .expect("opened streaming mask writer")
                    .put_slice(&mask_data, position)?;
            } else {
                self.all_valid_chunks
                    .push((position.to_vec(), shape.to_vec()));
            }
        } else {
            let chunk_elems = checked_shape_product(shape, "streaming mask chunk size")?;
            self.valid_pixels = self.valid_pixels.saturating_add(chunk_elems);
            if let Some(writer) = self.writer.as_mut() {
                let trues = Self::all_true_buffer(&mut self.true_buf, shape);
                writer.put_slice(trues, position)?;
            } else {
                self.all_valid_chunks
                    .push((position.to_vec(), shape.to_vec()));
            }
        }
        Ok(())
    }

    fn finish<T: ImagePixel>(
        self,
        image: &mut PagedImage<T>,
        mask_name: &str,
    ) -> Result<usize, ImageError> {
        if let Some(writer) = self.writer {
            writer.flush().map_err(ImageError::from)?;
            drop(writer);
            image.register_paged_mask(mask_name);
            image.set_default_mask(mask_name)?;
        }
        Ok(self.valid_pixels)
    }
}

/// An immutable image snapshot with shared in-memory pixels and validity.
pub struct MemorySnapshotImage<T: ImagePixel> {
    /// Shared immutable lattice pixels in image axis order.
    pub data: Arc<ArrayD<T>>,
    /// Optional shared validity lattice in the same shape as the pixels, with true for valid samples.
    pub mask: Option<Arc<ArrayD<bool>>>,
    /// Pixel-to-world transform, including coordinate frames and units.
    pub coordinates: CoordinateSystem,
    /// Brightness unit, such as Jy/beam.
    pub units: String,
    /// Typed image classification and restoring beam metadata.
    pub image_info: ImageInfo,
    /// Auxiliary image keywords.
    pub misc_info: RecordValue,
    /// Optional original CASA coordinate record, including metadata that the typed WCS may not
    /// represent.
    pub legacy_coords: Option<RecordValue>,
}

impl<T: ImagePixel> Lattice<T> for MemorySnapshotImage<T> {
    fn shape(&self) -> &[usize] {
        self.data.shape()
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        let shape = self.shape();
        if position.len() != shape.len() {
            return Err(LatticeError::InvalidTraversal(format!(
                "position rank {} does not match image rank {}",
                position.len(),
                shape.len()
            )));
        }
        for (&idx, &extent) in position.iter().zip(shape.iter()) {
            if idx >= extent {
                return Err(LatticeError::IndexOutOfBounds {
                    index: position.to_vec(),
                    shape: shape.to_vec(),
                });
            }
        }
        Ok(self.data[IxDyn(position)])
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        slice_array_owned(self.data.as_ref(), start, shape, stride)
    }

    fn get(&self) -> Result<ArrayD<T>, LatticeError> {
        Ok((*self.data).clone())
    }
}

impl<T: ImagePixel> ImageInterface<T> for MemorySnapshotImage<T> {
    fn as_any(&self) -> Option<&dyn Any> {
        Some(self)
    }

    fn coordinates(&self) -> &CoordinateSystem {
        &self.coordinates
    }

    fn units(&self) -> &str {
        &self.units
    }

    fn misc_info(&self) -> RecordValue {
        self.misc_info.clone()
    }

    fn image_info(&self) -> Result<ImageInfo, ImageError> {
        Ok(self.image_info.clone())
    }

    fn name(&self) -> Option<&Path> {
        None
    }

    fn default_mask(&self) -> Result<Option<ArrayD<bool>>, ImageError> {
        if let Some(mask) = &self.mask
            && mask.shape() != self.data.shape()
        {
            return Err(ImageError::ShapeMismatch {
                expected: self.data.shape().to_vec(),
                got: mask.shape().to_vec(),
            });
        }
        Ok(self.mask.as_deref().cloned())
    }

    fn default_mask_name(&self) -> Option<String> {
        self.mask.as_ref().map(|_| "mask0".to_string())
    }

    fn get_mask_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<Option<ArrayD<bool>>, ImageError> {
        validate_slice_request(self.shape(), start, shape, stride)?;
        let Some(mask) = &self.mask else {
            return Ok(None);
        };
        if mask.shape() != self.data.shape() {
            return Err(ImageError::ShapeMismatch {
                expected: self.data.shape().to_vec(),
                got: mask.shape().to_vec(),
            });
        }
        slice_array_owned(mask.as_ref(), start, shape, stride)
            .map(Some)
            .map_err(Into::into)
    }
}

pub(super) fn slice_array_owned<T: Clone>(
    array: &ArrayD<T>,
    start: &[usize],
    shape: &[usize],
    stride: &[usize],
) -> Result<ArrayD<T>, LatticeError> {
    validate_slice_request(array.shape(), start, shape, stride)?;
    let view = array.slice_each_axis(|axis| {
        let i = axis.axis.index();
        let count = shape[i];
        if count == 0 {
            return ndarray::Slice::from(..0);
        }
        // Stop just past the last validated sample. A singleton can have any stride.
        let end = start[i] + (count - 1) * stride[i] + 1;
        let step = if count == 1 { 1 } else { stride[i] as isize };
        ndarray::Slice::from(start[i]..end).step_by(step)
    });
    Ok(view.to_owned())
}
