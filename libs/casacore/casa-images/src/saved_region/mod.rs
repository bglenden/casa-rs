// SPDX-License-Identifier: LGPL-3.0-or-later
//! World-coordinate polygon regions saved with an image.
//!
//! casacore keeps named regions in an image's `regions` table keyword
//! (C++ `ImageInterface::defineRegion` and `getRegion`, through
//! `RegionHandler`). This module reads and writes the world-coordinate
//! polygon classes stored there, a single `WCPolygon` or a `WCUnion` whose
//! members are all `WCPolygon`s, and turns a region into a pixel mask or into
//! statistics over the pixels it selects.
//!
//! | Rust                                   | C++ casacore                                   |
//! |----------------------------------------|------------------------------------------------|
//! | [`PolygonRegion`]                      | `WCPolygon`, `WCUnion` of `WCPolygon`          |
//! | [`PagedImage::get_polygon_region`]     | `ImageInterface::getRegion`                    |
//! | [`PagedImage::put_polygon_region`]     | `ImageInterface::defineRegion` (`Regions`)     |
//! | [`PolygonRegion::mask`]                | `WCRegion::toLCRegion` then `LCRegion::getMask` |
//! | [`PagedImage::region_statistics`]      | statistics of `SubImage(image, region)`        |
//!
//! As in casacore's `WCRegion::toLCRegion`, a polygon drawn on two pixel axes
//! covers the full extent of every other image axis. Its vertices are
//! converted to pixel coordinates plane by plane, at the centre of the
//! polygon axes and the plane's position on the others. A pixel belongs to a
//! polygon when its centre lies inside it or on its boundary.
//!
//! Other casacore region classes (`WCBox`, `WCEllipsoid`, the `LC*` pixel
//! regions and compounds other than a union of polygons) are reported by
//! class name and not converted. Removing a saved region is
//! [`PagedImage::remove_region`].
//!
//! # Example
//!
//! ```rust
//! use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
//! use casa_images::{PagedImage, PolygonRegion};
//! use casa_core::measures::direction::DirectionRef;
//!
//! let mut coords = CoordinateSystem::new();
//! coords.add_coordinate(DirectionCoordinate::new(
//!     DirectionRef::J2000,
//!     Projection::new(ProjectionType::SIN),
//!     [0.0, 0.5],
//!     [-1e-4, 1e-4],
//!     [2.0, 2.0],
//! ));
//! let dir = tempfile::tempdir().unwrap();
//! let mut image = PagedImage::<f32>::create(vec![5, 5], coords.clone(), dir.path().join("a.image")).unwrap();
//!
//! let mut region = PolygonRegion::new(&coords, [0, 1]).unwrap();
//! let corners = [[1.0, 1.0], [3.0, 1.0], [3.0, 3.0], [1.0, 3.0]];
//! region
//!     .add_polygon(corners.iter().map(|&[x, y]| {
//!         let world = coords.to_world(&[x, y]).unwrap();
//!         [world[0], world[1]]
//!     }).collect())
//!     .unwrap();
//! image.put_polygon_region("box", &region).unwrap();
//! image.save().unwrap();
//!
//! let mask = region.mask(&coords, image.shape()).unwrap();
//! assert_eq!(mask.iter().filter(|&&inside| inside).count(), 9);
//! assert_eq!(image.get_polygon_region("box").unwrap().polygons.len(), 1);
//! ```

mod geometry;
mod record;

pub use record::{
    compound_children, map_world_region_axes, native_region_kind, parse_quantum_vector_field,
};

use casa_coordinates::CoordinateSystem;
use casa_core::RecordValue;
use casa_lattices::StatsElement;
use ndarray::{Array2, ArrayD, Dimension, IxDyn, Slice};

use self::geometry::{AxisIndexIter, polygon_contains_pixel, validate_polygon};
use crate::error::ImageError;
use crate::image::{ImagePixel, PagedImage};

/// A region made of world-coordinate polygons on two pixel axes.
///
/// One polygon is saved as a casacore `WCPolygon`; several are saved as a
/// `WCUnion` of `WCPolygon`s, and the region is their union. Each vertex is
/// `[x, y]` in world coordinates on [`pixel_axes`](Self::pixel_axes),
/// expressed in [`units`](Self::units). The last vertex joins the first.
/// A saved polygon may also repeat its first vertex at the end.
#[derive(Debug, Clone, PartialEq)]
pub struct PolygonRegion {
    /// The two zero-based image pixel axes the polygons are drawn on.
    pub pixel_axes: [usize; 2],
    /// World units of the vertex coordinates on each axis, such as `"rad"`.
    pub units: [String; 2],
    /// The polygons, each a list of `[x, y]` world-coordinate vertices.
    pub polygons: Vec<Vec<[f64; 2]>>,
}

/// Statistics of the pixels a region selects.
///
/// A pixel counts when it lies inside the region, the image's default mask
/// (if any) selects it, and its value is finite. This is the data C++
/// casacore returns from a `SubImage` of the image over the region, with
/// non-finite values dropped.
#[derive(Debug, Clone, PartialEq)]
pub struct RegionStatistics {
    /// Number of pixels used.
    pub pixel_count: usize,
    /// Sum of the values.
    pub sum: f64,
    /// Mean value.
    pub mean: f64,
    /// Median value; the mean of the two middle values for an even count.
    pub median: f64,
    /// Root mean square of the values.
    pub rms: f64,
    /// Population standard deviation about the mean (divides by the count).
    pub sigma: f64,
    /// Smallest value.
    pub min: f64,
    /// Largest value.
    pub max: f64,
    /// The image brightness unit, such as `"Jy/beam"`.
    pub unit: String,
}

/// Polygons as lists of `[x, y]` pixel coordinates on the region axes.
type PixelPolygons = Vec<Vec<[f64; 2]>>;

/// The pixels a region selects in one plane: the bounding box of its
/// polygons in that plane, and which pixels of the box are inside.
struct PlaneSelection {
    start: Vec<usize>,
    extent: Vec<usize>,
    inside: Array2<bool>,
}

/// Bounding section of the pixels selected by a polygon region, in image-axis order.
pub struct PolygonBounds {
    /// Zero-based start along each image axis.
    pub start: Vec<usize>,
    /// Extent along each image axis.
    pub shape: Vec<usize>,
}

impl PolygonRegion {
    /// Creates an empty region on `pixel_axes`, taking the vertex units from
    /// the world axes of `coords`.
    pub fn new(coords: &CoordinateSystem, pixel_axes: [usize; 2]) -> Result<Self, ImageError> {
        check_pixel_axes(pixel_axes, coords.n_pixel_axes())?;
        let [x, y] = pixel_axes;
        Ok(Self {
            pixel_axes,
            units: [pixel_axis_unit(coords, x)?, pixel_axis_unit(coords, y)?],
            polygons: Vec::new(),
        })
    }

    /// Adds a polygon given by its `[x, y]` world-coordinate vertices.
    ///
    /// The polygon needs at least three vertices and must not cross itself.
    pub fn add_polygon(&mut self, vertices: Vec<[f64; 2]>) -> Result<(), ImageError> {
        validate_polygon(&vertices)?;
        self.polygons.push(vertices);
        Ok(())
    }

    /// Encodes the region as a casacore region record.
    ///
    /// One polygon becomes a `WCPolygon` record and several a `WCUnion`. The
    /// record embeds `coords`, the coordinate system of the image the region
    /// is saved with, as casacore does.
    pub fn to_record(&self, coords: &CoordinateSystem) -> Result<RecordValue, ImageError> {
        record::encode(self, coords)
    }

    /// Decodes the casacore region record saved as `name` with an image whose
    /// coordinate system is `coords`.
    ///
    /// Accepts a `WCPolygon` with absolute coordinates, or a `WCUnion` whose
    /// members are such polygons on the same pixel axes. Vertex values are
    /// converted to the units of the image's world axes. Any other class is
    /// an error that names the region and the class.
    pub fn from_record(
        name: &str,
        record: &RecordValue,
        coords: &CoordinateSystem,
    ) -> Result<Self, ImageError> {
        record::decode(name, record, coords)
    }

    /// Returns a mask of an image of `shape` with coordinate system `coords`
    /// that is `true` for every pixel inside the region.
    ///
    /// The polygons cover the full extent of every axis other than the
    /// region's pixel axes.
    pub fn mask(
        &self,
        coords: &CoordinateSystem,
        shape: &[usize],
    ) -> Result<ArrayD<bool>, ImageError> {
        self.validate_for_shape(coords, shape)?;
        let mut mask = ArrayD::from_elem(IxDyn(shape), false);
        self.visit_planes(coords, shape, |plane| {
            let [x_axis, y_axis] = self.pixel_axes;
            let mut view = mask.slice_each_axis_mut(|axis| {
                let start = plane.start[axis.axis.index()];
                Slice::from(start..start + plane.extent[axis.axis.index()])
            });
            for (index, value) in view.indexed_iter_mut() {
                *value = plane.inside[[index[x_axis], index[y_axis]]];
            }
            Ok(())
        })?;
        Ok(mask)
    }

    /// The bounds of selected pixels, computed one spatial plane at a time.
    pub fn bounds(
        &self,
        coords: &CoordinateSystem,
        shape: &[usize],
    ) -> Result<Option<PolygonBounds>, ImageError> {
        let [x_axis, y_axis] = self.pixel_axes;
        let mut lower = shape.to_vec();
        let mut upper = vec![0; shape.len()];
        self.visit_planes(coords, shape, |plane| {
            for ((x, y), &selected) in plane.inside.indexed_iter() {
                if selected {
                    for (axis, offset) in [(x_axis, x), (y_axis, y)] {
                        let position = plane.start[axis] + offset;
                        lower[axis] = lower[axis].min(position);
                        upper[axis] = upper[axis].max(position + 1);
                    }
                }
            }
            for axis in (0..shape.len()).filter(|&axis| axis != x_axis && axis != y_axis) {
                lower[axis] = lower[axis].min(plane.start[axis]);
                upper[axis] = upper[axis].max(plane.start[axis] + 1);
            }
            Ok(())
        })?;
        if upper[x_axis] == 0 {
            return Ok(None);
        }
        let count = upper
            .iter()
            .zip(&lower)
            .map(|(end, start)| end - start)
            .collect();
        Ok(Some(PolygonBounds {
            start: lower,
            shape: count,
        }))
    }

    fn check_axes(&self, coords: &CoordinateSystem) -> Result<(), ImageError> {
        check_pixel_axes(self.pixel_axes, coords.n_pixel_axes())
    }

    fn validate_for_shape(
        &self,
        coords: &CoordinateSystem,
        shape: &[usize],
    ) -> Result<(), ImageError> {
        if coords.n_pixel_axes() != shape.len() {
            return Err(ImageError::InvalidMetadata(format!(
                "polygon regions need a coordinate system for every image axis; the image has {} axes and its coordinate system {}",
                shape.len(),
                coords.n_pixel_axes()
            )));
        }
        self.check_axes(coords)?;
        for polygon in &self.polygons {
            validate_polygon(polygon)?;
        }
        Ok(())
    }

    /// Calls `visit` for every plane in which the region selects at least
    /// one pixel.
    fn visit_planes(
        &self,
        coords: &CoordinateSystem,
        shape: &[usize],
        mut visit: impl FnMut(&PlaneSelection) -> Result<(), ImageError>,
    ) -> Result<(), ImageError> {
        self.validate_for_shape(coords, shape)?;
        if self.polygons.is_empty() || shape.contains(&0) {
            return Ok(());
        }
        let [x_axis, y_axis] = self.pixel_axes;
        let other_axes = (0..shape.len())
            .filter(|&axis| axis != x_axis && axis != y_axis)
            .collect::<Vec<_>>();
        let lengths = other_axes
            .iter()
            .map(|&axis| shape[axis])
            .collect::<Vec<_>>();
        let mut base_pixel = shape
            .iter()
            .map(|&len| (len.saturating_sub(1) / 2) as f64)
            .collect::<Vec<_>>();
        let mut previous: Option<(PixelPolygons, Option<PlaneSelection>)> = None;
        let mut contexts = AxisIndexIter::new(&lengths);
        while let Some(context) = contexts.next_into() {
            for (&axis, &index) in other_axes.iter().zip(context) {
                base_pixel[axis] = index as f64;
            }
            let polygons = self.plane_pixel_polygons(coords, &base_pixel)?;
            let reuse = previous
                .as_ref()
                .is_some_and(|(previous_polygons, _)| *previous_polygons == polygons);
            if !reuse {
                let selection = select_plane(&polygons, shape, self.pixel_axes);
                previous = Some((polygons, selection));
            }
            if let Some((_, Some(selection))) = previous.as_mut() {
                for (&axis, &index) in other_axes.iter().zip(context) {
                    selection.start[axis] = index;
                }
                visit(selection)?;
            }
            contexts.advance();
        }
        Ok(())
    }

    /// Converts the polygons to pixel coordinates on the region axes in the
    /// plane through `base_pixel`.
    fn plane_pixel_polygons(
        &self,
        coords: &CoordinateSystem,
        base_pixel: &[f64],
    ) -> Result<PixelPolygons, ImageError> {
        let base_world = coords.to_world(base_pixel)?;
        self.pixel_polygons_at_world(coords, &base_world)
    }

    fn pixel_polygons_at_world(
        &self,
        coords: &CoordinateSystem,
        base_world: &[f64],
    ) -> Result<PixelPolygons, ImageError> {
        let [x_axis, y_axis] = self.pixel_axes;
        let x_world = world_axis_for_pixel(coords, x_axis)?;
        let y_world = world_axis_for_pixel(coords, y_axis)?;
        let target_units = [
            pixel_axis_unit(coords, x_axis)?,
            pixel_axis_unit(coords, y_axis)?,
        ];
        let convert_axis = |polygon: &[[f64; 2]],
                            axis: usize,
                            field: &str|
         -> Result<Option<Vec<f64>>, ImageError> {
            if self.units[axis] == target_units[axis] {
                return Ok(None);
            }
            let raw: Vec<f64> = polygon.iter().map(|v| v[axis]).collect();
            record::convert_region_coordinate_values(
                &raw,
                &self.units[axis],
                &target_units[axis],
                "polygon",
                field,
            )
            .map(Some)
        };
        let mut world = base_world.to_vec();
        self.polygons
            .iter()
            .map(|polygon| {
                let x_vals = convert_axis(polygon, 0, "x")?;
                let y_vals = convert_axis(polygon, 1, "y")?;
                polygon
                    .iter()
                    .enumerate()
                    .map(|(idx, vertex)| {
                        world.copy_from_slice(base_world);
                        world[x_world] = x_vals.as_ref().map_or(vertex[0], |xs| xs[idx]);
                        world[y_world] = y_vals.as_ref().map_or(vertex[1], |ys| ys[idx]);
                        let pixel = coords.to_pixel(&world)?;
                        let pixel = [pixel[x_axis], pixel[y_axis]];
                        if pixel.iter().all(|value| value.is_finite()) {
                            Ok(pixel)
                        } else {
                            Err(ImageError::InvalidMetadata(format!(
                                "polygon vertex {vertex:?} has no pixel position in this image"
                            )))
                        }
                    })
                    .collect()
            })
            .collect()
    }

    /// Projects the region at the coordinate system's reference world position. Returns None if no
    /// pixel centers are selected, or an error if region axes or the transform are invalid.
    pub fn lattice_plane(
        &self,
        coords: &CoordinateSystem,
        shape: &[usize],
    ) -> Result<Option<PolygonPixelPlane>, ImageError> {
        self.validate_for_shape(coords, shape)?;
        if self.polygons.is_empty() || shape.contains(&0) {
            return Ok(None);
        }
        // WCPolygon creates one LCPolygon at the reference world position.
        // Unspecified axes extend that plane without multiplying its storage.
        let vertices = self.pixel_polygons_at_world(coords, &coords.reference_value())?;
        Ok(polygon_pixel_plane(&vertices, shape, self.pixel_axes))
    }
}

impl<T: ImagePixel> PagedImage<T> {
    /// Reads the saved region `name` as a polygon region.
    ///
    /// Mirrors C++ `ImageInterface::getRegion` for the `WCPolygon` class and
    /// a `WCUnion` of `WCPolygon`s; any other class is an error that names
    /// it. See [`PolygonRegion::from_record`].
    pub fn get_polygon_region(&self, name: &str) -> Result<PolygonRegion, ImageError> {
        let record = self.get_region_record(name)?;
        PolygonRegion::from_record(name, &record, self.coordinates())
    }

    /// Saves `region` as the image region `name`, replacing any region of
    /// that name.
    ///
    /// Mirrors C++ `ImageInterface::defineRegion` with
    /// `RegionHandler::Regions`. Like other metadata changes, it reaches disk
    /// when the image is [saved](Self::save).
    pub fn put_polygon_region(
        &mut self,
        name: &str,
        region: &PolygonRegion,
    ) -> Result<(), ImageError> {
        let record = region.to_record(self.coordinates())?;
        self.put_region_record(name, &record)
    }

    /// Writes `region` as the mask `mask_name`, `true` inside the region,
    /// and optionally makes it the default mask.
    ///
    /// The mask pixels are written at once, as [`put_mask`](Self::put_mask)
    /// does; the default-mask choice reaches disk when the image is
    /// [saved](Self::save).
    pub fn put_region_mask(
        &mut self,
        mask_name: &str,
        region: &PolygonRegion,
        make_default: bool,
    ) -> Result<(), ImageError> {
        let mask = region.mask(self.coordinates(), self.shape())?;
        self.put_mask(mask_name, &mask)?;
        if make_default {
            self.set_default_mask(mask_name)?;
        }
        Ok(())
    }
}

impl<T: ImagePixel + StatsElement> PagedImage<T> {
    /// Computes statistics of the pixels `region` selects.
    ///
    /// Returns `None` when the region selects no finite pixel that the
    /// default mask allows. See [`RegionStatistics`] for which pixels count.
    /// The image is read one plane's bounding box at a time.
    pub fn region_statistics(
        &self,
        region: &PolygonRegion,
    ) -> Result<Option<RegionStatistics>, ImageError> {
        let [x_axis, y_axis] = region.pixel_axes;
        let mut values = Vec::new();
        region.visit_planes(self.coordinates(), self.shape(), |plane| {
            let data = self.get_slice(&plane.start, &plane.extent)?;
            let stride = vec![1; plane.extent.len()];
            let mask = self.get_mask_slice(&plane.start, &plane.extent, &stride)?;
            for (index, pixel) in data.indexed_iter() {
                if !plane.inside[[index[x_axis], index[y_axis]]] {
                    continue;
                }
                if mask.as_ref().is_some_and(|mask| !mask[index.slice()]) {
                    continue;
                }
                let value = pixel.to_f64_stats();
                if value.is_finite() {
                    values.push(value);
                }
            }
            Ok(())
        })?;
        Ok(statistics_of(values, self.units()))
    }
}

fn statistics_of(mut values: Vec<f64>, unit: &str) -> Option<RegionStatistics> {
    if values.is_empty() {
        return None;
    }
    let pixel_count = values.len();
    let count = pixel_count as f64;
    values.sort_by(f64::total_cmp);
    let min = values[0];
    let max = values[pixel_count - 1];
    let lo = values[(pixel_count - 1) / 2];
    let hi = values[pixel_count / 2];
    let diff = hi - lo;
    let median = if diff.is_finite() {
        lo + diff / 2.0
    } else {
        0.5 * lo + 0.5 * hi
    };
    let sum = values.iter().sum::<f64>();
    let max_abs = min.abs().max(max.abs());
    let (mean, rms, sigma) = if max_abs > 1e150 {
        let inv = 1.0 / max_abs;
        let scaled_mean = values.iter().map(|&value| value * inv).sum::<f64>() / count;
        let mean = if sum.is_finite() {
            sum / count
        } else {
            max_abs * scaled_mean
        };
        let scaled_sum_sq = values
            .iter()
            .map(|&value| {
                let s = value * inv;
                s * s
            })
            .sum::<f64>();
        let scaled_var = values
            .iter()
            .map(|&value| {
                let delta = value * inv - scaled_mean;
                delta * delta
            })
            .sum::<f64>()
            / count;
        (
            mean,
            max_abs * (scaled_sum_sq / count).sqrt(),
            max_abs * scaled_var.sqrt(),
        )
    } else {
        let mean = sum / count;
        let sum_sq = values.iter().map(|value| value * value).sum::<f64>();
        let variance = values
            .iter()
            .map(|value| {
                let delta = value - mean;
                delta * delta
            })
            .sum::<f64>()
            / count;
        (mean, (sum_sq / count).sqrt(), variance.sqrt())
    };
    Some(RegionStatistics {
        pixel_count,
        sum,
        mean,
        median,
        rms,
        sigma,
        min,
        max,
        unit: unit.to_string(),
    })
}

/// Finds the pixels inside `polygons` (pixel coordinates on the region axes)
/// within their bounding box, or `None` when the box misses the image.
pub struct PolygonPixelPlane {
    pub(crate) start: [usize; 2],
    extent: [usize; 2],
    polygons: Vec<Vec<[f64; 2]>>,
}

impl PolygonPixelPlane {
    /// Expands the polygon's tight pixel bounds into a full-rank image section. Axes outside the
    /// polygon plane span their full extents.
    pub fn section(&self, shape: &[usize], [x, y]: [usize; 2]) -> (Vec<usize>, Vec<usize>) {
        let mut start = vec![0; shape.len()];
        start[x] = self.start[0];
        start[y] = self.start[1];
        let mut shape = shape.to_vec();
        shape[x] = self.extent[0];
        shape[y] = self.extent[1];
        (start, shape)
    }

    /// Tests whether the center of a zero-based pixel in the polygon plane lies in any member
    /// polygon.
    pub fn contains(&self, x: usize, y: usize) -> bool {
        let point = [x as f64, y as f64];
        self.polygons
            .iter()
            .any(|polygon| polygon_contains_pixel(polygon, point))
    }
}

/// Builds a plane for the union of pixel-coordinate polygons, clipped to the two specified image
/// axes. Returns None when no pixel center is selected.
pub fn polygon_pixel_plane(
    polygons: &[Vec<[f64; 2]>],
    shape: &[usize],
    [x, y]: [usize; 2],
) -> Option<PolygonPixelPlane> {
    if x == y || x >= shape.len() || y >= shape.len() {
        return None;
    }
    let (x0, x1) = pixel_range(polygons, 0, shape[x])?;
    let (y0, y1) = pixel_range(polygons, 1, shape[y])?;
    let mut low = [x1, y1];
    let mut high = [x0, y0];
    let mut any = false;
    for x in x0..=x1 {
        for y in y0..=y1 {
            let point = [x as f64, y as f64];
            if polygons
                .iter()
                .any(|polygon| polygon_contains_pixel(polygon, point))
            {
                low[0] = low[0].min(x);
                low[1] = low[1].min(y);
                high[0] = high[0].max(x);
                high[1] = high[1].max(y);
                any = true;
            }
        }
    }
    any.then(|| PolygonPixelPlane {
        start: low,
        extent: [high[0] - low[0] + 1, high[1] - low[1] + 1],
        polygons: polygons.to_vec(),
    })
}

fn select_plane(
    polygons: &[Vec<[f64; 2]>],
    shape: &[usize],
    [x_axis, y_axis]: [usize; 2],
) -> Option<PlaneSelection> {
    let (x_range, y_range) = (
        pixel_range(polygons, 0, shape[x_axis])?,
        pixel_range(polygons, 1, shape[y_axis])?,
    );
    let inside = Array2::from_shape_fn(
        (x_range.1 - x_range.0 + 1, y_range.1 - y_range.0 + 1),
        |(x, y)| {
            let centre = [(x_range.0 + x) as f64, (y_range.0 + y) as f64];
            polygons
                .iter()
                .any(|polygon| polygon_contains_pixel(polygon, centre))
        },
    );
    if !inside.iter().any(|&selected| selected) {
        return None;
    }
    let mut start = vec![0; shape.len()];
    let mut extent = vec![1; shape.len()];
    start[x_axis] = x_range.0;
    start[y_axis] = y_range.0;
    extent[x_axis] = inside.nrows();
    extent[y_axis] = inside.ncols();
    Some(PlaneSelection {
        start,
        extent,
        inside,
    })
}

/// The inclusive range of pixel indices on one region axis that the polygons
/// can touch, clipped to an axis of `len` pixels.
fn pixel_range(
    polygons: &[Vec<[f64; 2]>],
    coordinate: usize,
    len: usize,
) -> Option<(usize, usize)> {
    if len == 0 {
        return None;
    }
    let mut low = f64::INFINITY;
    let mut high = f64::NEG_INFINITY;
    for polygon in polygons {
        if polygon.len() < 3 {
            continue;
        }
        for vertex in polygon {
            if !vertex[0].is_finite() || !vertex[1].is_finite() {
                return None;
            }
            let value = vertex[coordinate];
            low = low.min(value);
            high = high.max(value);
        }
    }
    let low = low.floor();
    let high = high.ceil();
    if high < 0.0 || low > (len - 1) as f64 {
        return None;
    }
    Some((low.max(0.0) as usize, high.min((len - 1) as f64) as usize))
}

fn check_pixel_axes(pixel_axes: [usize; 2], n_axes: usize) -> Result<(), ImageError> {
    if pixel_axes[0] == pixel_axes[1] || pixel_axes.iter().any(|&axis| axis >= n_axes) {
        return Err(ImageError::InvalidMetadata(format!(
            "polygon region axes {pixel_axes:?} must be two different axes of a {n_axes}-axis coordinate system"
        )));
    }
    Ok(())
}

pub(super) fn world_axis_for_pixel(
    coords: &CoordinateSystem,
    pixel: usize,
) -> Result<usize, ImageError> {
    coords.pixel_axis_to_world_axis(pixel).ok_or_else(|| {
        ImageError::InvalidMetadata(format!(
            "polygon region pixel axis {pixel} has no world axis"
        ))
    })
}

fn pixel_axis_unit(coords: &CoordinateSystem, pixel: usize) -> Result<String, ImageError> {
    let world = world_axis_for_pixel(coords, pixel)?;
    let (index, local) = coords.world_axis_owner(world).expect("public world axis");
    let units = coords.coordinate(index).axis_units();
    Ok(units.get(local).cloned().unwrap_or_default())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod review_tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;

    fn direction_coords() -> CoordinateSystem {
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, std::f64::consts::FRAC_PI_4],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        coords
    }

    #[test]
    fn polygon_region_honors_explicit_degree_units_in_mask_bounds_and_lattice_plane() {
        let coords = direction_coords();
        let corners_px = [[1.0, 1.0], [3.0, 1.0], [3.0, 3.0], [1.0, 3.0]];
        let rad_vertices: Vec<[f64; 2]> = corners_px
            .iter()
            .map(|&[x, y]| {
                let w = coords.to_world(&[x, y]).unwrap();
                [w[0], w[1]]
            })
            .collect();
        let deg_vertices: Vec<[f64; 2]> = rad_vertices
            .iter()
            .map(|&[x, y]| [x.to_degrees(), y.to_degrees()])
            .collect();

        let mut rad_region = PolygonRegion::new(&coords, [0, 1]).unwrap();
        rad_region.add_polygon(rad_vertices).unwrap();

        let deg_region = PolygonRegion {
            pixel_axes: [0, 1],
            units: ["deg".into(), "deg".into()],
            polygons: vec![deg_vertices],
        };

        assert_eq!(
            deg_region.mask(&coords, &[5, 5]).unwrap(),
            rad_region.mask(&coords, &[5, 5]).unwrap()
        );
        let deg_bounds = deg_region.bounds(&coords, &[5, 5]).unwrap().unwrap();
        assert_eq!(deg_bounds.start, [1, 1]);
        assert_eq!(deg_bounds.shape, [3, 3]);

        let plane = deg_region.lattice_plane(&coords, &[5, 5]).unwrap().unwrap();
        assert_eq!(plane.start, [1, 1]);
        assert_eq!(plane.extent, [3, 3]);
    }

    #[test]
    fn lattice_plane_validates_shape_rank_and_polygons_without_panicking() {
        let mut coords = direction_coords();
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1.0e6,
            0.0,
            1.42e9,
        ));
        let mut region = PolygonRegion::new(&coords, [0, 2]).unwrap();
        region
            .add_polygon(vec![[0.0, 1.42e9], [1e-4, 1.42e9], [0.0, 1.421e9]])
            .unwrap();
        // Shape has fewer axes than coords: must return Err, not panic on shape[2].
        assert!(region.lattice_plane(&coords, &[5, 5]).is_err());

        // Public-field NaN vertex must be rejected by lattice_plane.
        let bad = PolygonRegion {
            pixel_axes: [0, 1],
            units: ["rad".into(), "rad".into()],
            polygons: vec![vec![[f64::NAN, 0.0], [1e-4, 0.0], [0.0, 1e-4]]],
        };
        assert!(bad.lattice_plane(&coords, &[5, 5, 2]).is_err());

        // Zero-length axis yields None cleanly.
        let empty = region.lattice_plane(&coords, &[5, 0, 2]).unwrap();
        assert!(empty.is_none());
    }

    #[test]
    fn polygon_pixel_plane_rejects_invalid_axes_and_non_finite_vertices() {
        let tri = vec![vec![[1.0, 1.0], [3.0, 1.0], [1.0, 3.0]]];
        assert!(polygon_pixel_plane(&tri, &[5, 5], [0, 5]).is_none());
        assert!(polygon_pixel_plane(&tri, &[5, 5], [1, 1]).is_none());

        let nan_tri = vec![vec![[f64::NAN, 1.0], [3.0, 1.0], [1.0, 3.0]]];
        assert!(polygon_pixel_plane(&nan_tri, &[5, 5], [0, 1]).is_none());

        let inf_tri = vec![vec![
            [f64::NEG_INFINITY, 1.0],
            [f64::INFINITY, 1.0],
            [1.0, 3.0],
        ]];
        assert!(polygon_pixel_plane(&inf_tri, &[5, 5], [0, 1]).is_none());
    }

    #[test]
    fn statistics_of_handles_large_finite_values_without_overflow() {
        let big = 1.0e308;
        let stats = statistics_of(vec![big, big], "Jy").unwrap();
        assert!(stats.median.is_finite());
        assert!((stats.median - big).abs() <= big * 1e-12);
        assert!(stats.mean.is_finite());
        assert!((stats.mean - big).abs() <= big * 1e-12);
        assert!(stats.rms.is_finite());
        assert!((stats.rms - big).abs() <= big * 1e-12);
        assert_eq!(stats.sigma, 0.0);
        assert_eq!(stats.min, big);
        assert_eq!(stats.max, big);

        let symmetric = statistics_of(vec![-big, big], "Jy").unwrap();
        assert_eq!(symmetric.median, 0.0);
        assert_eq!(symmetric.mean, 0.0);
        assert!((symmetric.rms - big).abs() <= big * 1e-12);
        assert!((symmetric.sigma - big).abs() <= big * 1e-12);
    }
}
