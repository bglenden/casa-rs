// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::{ArrayD, ArrayValue, RecordValue, Value};
use casa_lattices::{TiledShape, TraversalCursorIter, TraversalSpec};
use ndarray::{Axis, IxDyn, ShapeBuilder};

use casa_images::{Image, ImageError, MutableImageInterface};

use super::super::collapse::collapsed_coordinate_record;
use super::models::{LineKind, ProfileModels};
use super::selection::Lane;
use super::sigma::Sigma;
use super::{FitLane, ImageProfileFit, ProfileOutputNames, invalid};

const FIELDS: [&str; 8] = [
    "amp",
    "ampErr",
    "center",
    "centerErr",
    "fwhm",
    "fwhmErr",
    "integral",
    "integralErr",
];

pub(super) struct Product {
    pub(super) name: String,
    kind: Kind,
}

#[derive(Clone, Copy)]
enum Kind {
    Model,
    Residual,
    Line {
        field: usize,
        group: Group,
        index: usize,
    },
    Coefficient {
        error: bool,
        index: usize,
    },
    Sigma,
}

#[derive(Clone, Copy)]
enum Group {
    Gaussian,
    Lorentzian,
    Multiplet(usize),
}

impl Group {
    fn key(self) -> String {
        match self {
            Self::Gaussian => "gs".into(),
            Self::Lorentzian => "ls".into(),
            Self::Multiplet(index) => format!("gm{index}"),
        }
    }
}

pub(super) fn bounded_tile_cursor(
    full_shape: &[usize],
    axis: usize,
    preferred: &[usize],
    stride: &[usize],
) -> Vec<usize> {
    let ndim = full_shape.len();
    let length = full_shape.get(axis).copied().unwrap_or(1).max(1);
    let mut budget = (1_048_576 / length).max(1);
    let mut cursor = vec![1; ndim];
    for ax in 0..ndim {
        if ax != axis {
            let step = preferred.get(ax).copied().unwrap_or(1).max(1);
            let s = stride.get(ax).copied().unwrap_or(1).max(1);
            let desired = step.div_ceil(s).max(1).min(full_shape[ax].max(1));
            let capped = desired.min(budget).max(1);
            cursor[ax] = capped;
            budget /= capped;
        }
    }
    cursor
}

pub(super) fn destinations(
    names: &ProfileOutputNames<'_>,
    models: &ProfileModels,
    automatic: usize,
    has_sigma: bool,
    multifit: bool,
) -> Vec<Product> {
    let mut outputs = Vec::new();
    for (name, kind) in names.spectra.into_iter().zip([Kind::Model, Kind::Residual]) {
        add(&mut outputs, name, kind);
    }
    if multifit {
        add_solution_fields(&mut outputs, names, models, automatic);
    }
    if has_sigma {
        add(&mut outputs, names.sigma, Kind::Sigma);
    }
    outputs
}

fn add_solution_fields(
    outputs: &mut Vec<Product>,
    names: &ProfileOutputNames<'_>,
    models: &ProfileModels,
    automatic: usize,
) {
    if let Some(spectral) = &models.spectral_polynomial {
        for (field, name) in names
            .coefficients
            .into_iter()
            .enumerate()
            .filter(|(_, name)| !name.is_empty())
        {
            for index in 0..spectral.values.len() {
                add(
                    outputs,
                    &format!("{name}_{index}"),
                    Kind::Coefficient {
                        error: field == 1,
                        index,
                    },
                );
            }
        }
    } else {
        let gaussian = models
            .singlets
            .iter()
            .filter(|line| matches!(line.kind, LineKind::Gaussian))
            .count();
        let mut groups = vec![
            (Group::Gaussian, String::new(), gaussian + automatic),
            (
                Group::Lorentzian,
                "_ls".into(),
                models.singlets.len() - gaussian,
            ),
        ];
        for (index, multiplet) in models.multiplets.iter().enumerate() {
            let suffix = if models.multiplets.len() == 1 {
                "_gm".into()
            } else {
                format!("_gm{index}")
            };
            groups.push((Group::Multiplet(index), suffix, multiplet.components.len()));
        }
        for (field, name) in names
            .lines
            .into_iter()
            .enumerate()
            .filter(|(_, name)| !name.is_empty())
        {
            for (group, suffix, len) in &groups {
                for index in 0..*len {
                    add(
                        outputs,
                        &format!("{name}{suffix}_{index}"),
                        Kind::Line {
                            field,
                            group: *group,
                            index,
                        },
                    );
                }
            }
        }
    }
}

fn add(outputs: &mut Vec<Product>, name: &str, kind: Kind) {
    if !name.is_empty() {
        outputs.push(Product {
            name: name.to_owned(),
            kind,
        });
    }
}

pub(super) struct ProfileProducts {
    model: Option<SpectrumProduct>,
    residual: Option<SpectrumProduct>,
    coordinates: RecordValue,
    shape: Vec<usize>,
}

impl ProfileProducts {
    pub(super) fn new(
        fit: &ImageProfileFit<'_>,
        staged: &[Option<&Path>],
        tile_cursor: &[usize],
    ) -> Result<Self, ImageError> {
        if fit.products.len() != staged.len() {
            return Err(invalid(
                "Number of staged profile products differs from the request",
            ));
        }
        let plan = &fit.selection.plan;
        let mut coordinates = plan
            .coordinate_record
            .clone()
            .unwrap_or_else(|| plan.coordinates.to_record());
        let mut shape = plan.shape.clone();
        if !fit.options.multifit {
            let reference = plan.coordinates.reference_pixel();
            for (axis, length) in shape.iter_mut().enumerate() {
                if axis != fit.selection.axis && *length > 1 {
                    let offset = (*length - 1) as f64 * 0.5;
                    CoordinateSystem::set_reference_pixel_in_record(
                        &mut coordinates,
                        axis,
                        reference[axis] - offset,
                    )?;
                    *length = 1;
                }
            }
        }
        let mut output = Self {
            model: None,
            residual: None,
            coordinates,
            shape,
        };
        for (product, path) in fit.products.iter().zip(staged) {
            let Some(path) = path else { continue };
            if matches!(product.kind, Kind::Model | Kind::Residual) {
                let mut image = create(output.shape.clone(), &output.coordinates, path)?;
                image.set_units(fit.source.units())?;
                image.set_misc_info(fit.source.misc_info())?;
                let mut info = plan.image_info.clone();
                if !fit.options.multifit
                    && info.beam_set.is_multi()
                    && [CoordinateType::Spectral, CoordinateType::Stokes]
                        .into_iter()
                        .filter_map(|kind| fit.source.find_axis(kind))
                        .any(|axis| axis != fit.selection.axis && plan.shape[axis] > 1)
                {
                    let beam = *info.beam_set.beam(0, 0);
                    info.beam_set.set_all(beam);
                }
                image.set_image_info(&info)?;
                let spectrum = Some(SpectrumProduct::new(
                    image,
                    output.shape.clone(),
                    fit.selection.axis,
                    tile_cursor,
                ));
                if matches!(product.kind, Kind::Model) {
                    output.model = spectrum;
                } else {
                    output.residual = spectrum;
                }
            }
        }
        Ok(output)
    }

    pub(super) fn write_spectrum(
        &mut self,
        position: &[usize],
        axis: usize,
        data: &Lane,
        outcome: Option<&FitLane>,
    ) -> Result<(), ImageError> {
        if self.model.is_none() && self.residual.is_none() {
            return Ok(());
        }
        if outcome.is_none() {
            for output in [&mut self.model, &mut self.residual].into_iter().flatten() {
                output.put_lane(position, axis, &data.values, &data.valid)?;
            }
            return Ok(());
        }
        let fit = outcome.filter(|outcome| outcome.valid);
        let values: Vec<f64> = fit
            .and_then(|fit| {
                fit.solution.as_ref().map(|(curve, solution)| {
                    fit.x
                        .iter()
                        .map(|&x| curve.fitted_value(&solution.values, x))
                        .collect::<Vec<_>>()
                })
            })
            .unwrap_or_else(|| vec![f64::NAN; data.values.len()]);
        let valid: Vec<bool> =
            fit.map_or_else(|| vec![false; data.values.len()], |fit| fit.mask.clone());
        if let Some(output) = &mut self.model {
            let mut model = Vec::with_capacity(values.len());
            let mut model_valid = Vec::with_capacity(values.len());
            for (&value, &keep) in values.iter().zip(&valid) {
                let sample = value as f32;
                model.push(sample);
                model_valid.push(keep && sample.is_finite());
            }
            output.put_lane(position, axis, &model, &model_valid)?;
        }
        if let Some(output) = &mut self.residual {
            let log = fit.is_some_and(|fit| fit.logarithmic);
            let mut residual = Vec::with_capacity(values.len());
            let mut residual_valid = Vec::with_capacity(values.len());
            for ((&datum, &prediction), &keep) in data.values.iter().zip(&values).zip(&valid) {
                let datum = f64::from(datum);
                let ordinate = if log { datum.ln() } else { datum };
                let diff = (ordinate - prediction) as f32;
                residual.push(diff);
                residual_valid.push(keep && diff.is_finite());
            }
            output.put_lane(position, axis, &residual, &residual_valid)?;
        }
        Ok(())
    }

    pub(super) fn finish(
        self,
        fit: &ImageProfileFit<'_>,
        staged: &[Option<&Path>],
        record: &RecordValue,
        converged: bool,
        sigma: Option<&Sigma<'_>>,
        axis_unit: &str,
    ) -> Result<(), ImageError> {
        for mut spectrum in [self.model, self.residual].into_iter().flatten() {
            spectrum.flush()?;
            spectrum.image.save()?;
        }
        let mut shape = self.shape;
        let axis = fit.selection.axis;
        let writes_solution = fit.products.iter().zip(staged).any(|(product, path)| {
            path.is_some() && matches!(product.kind, Kind::Line { .. } | Kind::Coefficient { .. })
        });
        let solution_coordinates = if converged && fit.options.multifit && writes_solution {
            collapsed_coordinate_record(
                &fit.selection.plan.coordinates,
                &shape,
                self.coordinates,
                &[axis],
            )?
        } else {
            self.coordinates
        };
        shape[axis] = 1;
        for (product, path) in fit.products.iter().zip(staged) {
            let Some(path) = path else { continue };
            match product.kind {
                Kind::Model | Kind::Residual => {}
                Kind::Sigma => {
                    if let Some(sigma) = sigma {
                        write_sigma(fit, path, sigma)?;
                    }
                }
                Kind::Line {
                    field,
                    group,
                    index,
                } if converged => {
                    let unit = match field {
                        0 | 1 => fit.source.units().into(),
                        2..=5 => axis_unit.to_owned(),
                        _ => {
                            let bunit = fit.source.units();
                            if axis_unit.is_empty() || bunit.is_empty() {
                                format!("{axis_unit}{bunit}")
                            } else {
                                format!("{axis_unit}.{bunit}")
                            }
                        }
                    };
                    let values = result_array(record, &group.key(), FIELDS[field])?;
                    write_field(
                        shape.clone(),
                        &solution_coordinates,
                        values,
                        index,
                        &unit,
                        path,
                    )?;
                }
                Kind::Coefficient { error, index } if converged => {
                    let group = if record.get("plp").is_some() {
                        "plp"
                    } else {
                        "ltp"
                    };
                    let field = if error { "error" } else { "solution" };
                    let values = result_array(record, group, field)?;
                    write_field(
                        shape.clone(),
                        &solution_coordinates,
                        values,
                        index,
                        "",
                        path,
                    )?;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

struct ProductBlock {
    origin: Vec<usize>,
    shape: Vec<usize>,
    values: ArrayD<f32>,
    mask: ArrayD<bool>,
    has_masked: bool,
}

struct SpectrumProduct {
    image: Image,
    mask: Option<String>,
    full_shape: Vec<usize>,
    geometry: Vec<usize>,
    block: Option<ProductBlock>,
}

impl SpectrumProduct {
    fn new(image: Image, full_shape: Vec<usize>, axis: usize, tile_cursor: &[usize]) -> Self {
        let mut geometry: Vec<usize> = tile_cursor.iter().map(|&size| size.max(1)).collect();
        geometry[axis] = full_shape[axis];
        Self {
            image,
            mask: None,
            full_shape,
            geometry,
            block: None,
        }
    }

    fn put_lane(
        &mut self,
        position: &[usize],
        axis: usize,
        values: &[f32],
        valid: &[bool],
    ) -> Result<(), ImageError> {
        let needs_new = self.block.as_ref().is_none_or(|b| {
            position
                .iter()
                .zip(&b.origin)
                .zip(&b.shape)
                .enumerate()
                .any(|(dim, ((&p, &o), &s))| dim != axis && (p < o || p - o >= s))
        });
        if needs_new {
            self.flush()?;
            let origin: Vec<usize> = position
                .iter()
                .zip(&self.geometry)
                .enumerate()
                .map(|(dim, (&p, &g))| if dim == axis { 0 } else { p / g * g })
                .collect();
            let shape: Vec<usize> = self
                .full_shape
                .iter()
                .zip(&origin)
                .zip(&self.geometry)
                .map(|((&full, &start), &g)| g.min(full - start))
                .collect();
            let dims = IxDyn(&shape).f();
            self.block = Some(ProductBlock {
                origin,
                shape,
                values: ArrayD::zeros(dims.clone()),
                mask: ArrayD::from_elem(dims, true),
                has_masked: false,
            });
        }
        let block = self.block.as_mut().expect("block allocated");
        let mut base = 0usize;
        let mut stride = 1usize;
        let mut axis_stride = 1usize;
        for (dim, (&p, &o)) in position.iter().zip(&block.origin).enumerate() {
            let dim_len = block.shape[dim];
            if dim == axis {
                axis_stride = stride;
            } else {
                base += (p - o) * stride;
            }
            stride *= dim_len;
        }
        let val_slice = block
            .values
            .as_slice_memory_order_mut()
            .expect("f-order block values");
        let mask_slice = block
            .mask
            .as_slice_memory_order_mut()
            .expect("f-order block mask");
        for (c, (&v, &m)) in values.iter().zip(valid).enumerate() {
            let idx = base + c * axis_stride;
            val_slice[idx] = v;
            mask_slice[idx] = m;
            if !m {
                block.has_masked = true;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), ImageError> {
        let Some(block) = self.block.take() else {
            return Ok(());
        };
        self.image.put_slice(&block.values, &block.origin)?;
        if block.has_masked {
            if self.mask.is_none() {
                self.mask = Some(self.image.create_filled_pixel_mask(true)?);
            }
            if let Some(name) = self.mask.as_deref() {
                self.image
                    .put_mask_slice(name, &block.mask, &block.origin)?;
            }
        }
        Ok(())
    }
}

fn create(shape: Vec<usize>, coordinates: &RecordValue, path: &Path) -> Result<Image, ImageError> {
    let tile = TiledShape::new(shape.clone(), std::mem::size_of::<f32>())?;
    let mut image = Image::create_with_tile_shape_and_cache(
        shape,
        tile.tile_shape().to_vec(),
        CoordinateSystem::from_record(coordinates)?,
        path,
        16 * 1024 * 1024,
    )?;
    image.set_coordinate_record(coordinates.clone())?;
    Ok(image)
}

fn write_field(
    shape: Vec<usize>,
    coordinates: &RecordValue,
    values: &ArrayD<f64>,
    index: usize,
    unit: &str,
    path: &Path,
) -> Result<(), ImageError> {
    let mut image = create(shape, coordinates, path)?;
    let values = values
        .index_axis(Axis(values.ndim() - 1), index)
        .mapv(|value| value as f32);
    let mask = values.mapv(f32::is_finite);
    image.put_slice(&values, &vec![0; values.ndim()])?;
    if mask.iter().any(|&value| !value) {
        image.put_mask("mask0", &mask)?;
        image.set_default_mask("mask0")?;
    }
    image.set_units(unit)?;
    image.save()
}

fn write_sigma(
    fit: &ImageProfileFit<'_>,
    path: &Path,
    sigma: &Sigma<'_>,
) -> Result<(), ImageError> {
    let shape = fit.source.shape().to_vec();
    let rank = shape.len();
    let axis = fit.selection.axis;
    let mut row = shape.clone();
    row[axis] = 1;
    row.iter()
        .try_fold(1_usize, |size, &len| size.checked_mul(len))
        .ok_or_else(|| invalid("Sigma image geometry exceeds supported size"))?;
    let ones = vec![1; rank];
    let nice = fit.source.nice_cursor_shape();
    let tile_cursor = bounded_tile_cursor(&shape, axis, &nice, &ones);
    let mut output = SpectrumProduct::new(
        create(shape.clone(), &fit.original_coordinates, path)?,
        shape.clone(),
        axis,
        &tile_cursor,
    );
    if let Some(image) = sigma.full_size_image() {
        output.image.set_units(image.units())?;
        output.image.set_misc_info(image.misc_info())?;
        output.image.set_image_info(&image.image_info()?)?;
        if let Some(path) = image.name() {
            output
                .image
                .append_history_entries(&casa_images::image_history_rows(path)?)?;
        } else {
            output
                .image
                .append_history_at("::ImageProfileFitter::fit", &image.history()?)?;
        }
    }
    for tile in TraversalCursorIter::new(row, tile_cursor, TraversalSpec::tiles()) {
        let tile = tile?;
        let tile_lanes: usize = tile.shape.iter().product();
        for inner_lane in 0..tile_lanes {
            let mut rem = inner_lane;
            let mut position = vec![0; rank];
            for (ax, coordinate) in position.iter_mut().enumerate() {
                let len = tile.shape[ax];
                *coordinate = tile.position[ax] + rem % len;
                rem /= len;
            }
            let values = sigma.read(&position, axis, shape[axis], 1)?;
            output.put_lane(&position, axis, &values.values, &values.valid)?;
        }
    }
    output.flush()?;
    output.image.save()
}

fn result_array<'a>(
    record: &'a RecordValue,
    group: &str,
    field: &str,
) -> Result<&'a ArrayD<f64>, ImageError> {
    if let Some(Value::Record(subrecord)) = record.get(group)
        && let Some(Value::Array(ArrayValue::Float64(values))) = subrecord.get(field)
    {
        return Ok(values);
    }
    Err(invalid(format!(
        "Fit result does not contain {group}.{field}"
    )))
}

#[cfg(test)]
mod tests {
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;

    use super::*;

    #[test]
    fn spectrum_product_aligned_with_bounded_tile_cursor_preserves_all_tiles_and_masks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tiles.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [0.0, 0.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.4e9,
            1e6,
            0.0,
            1.420405751786e9,
        ));
        let full_shape = vec![7, 5, 11];
        let axis = 2;
        let tile_cursor = bounded_tile_cursor(&full_shape, axis, &[3, 2, 11], &[1, 1, 1]);
        assert_eq!(tile_cursor, vec![3, 2, 1]);

        let img = create(full_shape.clone(), &coords.to_record(), &path).unwrap();
        let mut product = SpectrumProduct::new(img, full_shape.clone(), axis, &tile_cursor);
        let row = vec![7, 5, 1];
        for tile in TraversalCursorIter::new(row, tile_cursor, TraversalSpec::tiles()) {
            let tile = tile.unwrap();
            let lanes: usize = tile.shape.iter().product();
            for inner in 0..lanes {
                let mut rem = inner;
                let mut pos = vec![0; 3];
                for (ax, coord) in pos.iter_mut().enumerate() {
                    let len = tile.shape[ax];
                    *coord = tile.position[ax] + rem % len;
                    rem /= len;
                }
                let base = (pos[0] * 100 + pos[1] * 10 + 1) as f32;
                let vals: Vec<f32> = (0..11).map(|c| base + c as f32).collect();
                let valid: Vec<bool> = (0..11)
                    .map(|c| !(pos[0] == 1 && pos[1] == 0 && c == 4))
                    .collect();
                product.put_lane(&pos, axis, &vals, &valid).unwrap();
            }
        }
        product.flush().unwrap();
        product.image.save().unwrap();
        drop(product);

        let reopened = Image::open(&path).unwrap();
        let pixels = reopened.get().unwrap();
        let mask = reopened.get_mask().unwrap().expect("pixel mask created");
        for x in 0..7 {
            for y in 0..5 {
                let base = (x * 100 + y * 10 + 1) as f32;
                for c in 0..11 {
                    assert_eq!(pixels[[x, y, c]], base + c as f32, "at [{x},{y},{c}]");
                    assert_eq!(
                        mask[[x, y, c]],
                        !(x == 1 && y == 0 && c == 4),
                        "mask at [{x},{y},{c}]"
                    );
                }
            }
        }
    }
}
