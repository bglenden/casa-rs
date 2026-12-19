// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ops::RangeInclusive;

use super::imsubimage::region::{
    SpatialShape, parse_crtf_shape, shape_candidate_bounds, shape_contains,
};
use super::*;

#[derive(Debug, Clone)]
pub(crate) struct Selection {
    pub(super) start: Vec<usize>,
    pub(super) shape: Vec<usize>,
    /// The spectral axis its named channels belong to.
    pub(super) channel_axis: Option<usize>,
    pub(super) channel_indices: Option<Vec<usize>>,
    /// The Stokes axis its named planes belong to.
    pub(super) stokes_axis: Option<usize>,
    /// The image's Stokes-axis indices the selection holds, when a Stokes
    /// selection named them.
    pub(super) stokes_indices: Option<Vec<usize>>,
    /// The image axes a box or polygon's x and y run along: the direction
    /// plane's.
    pub(super) plane: [usize; 2],
}

impl Selection {
    pub(super) fn new<T: ImagePixel>(
        image: &impl ImageInterface<T>,
        region: Option<&PixelRegion>,
        chans: Option<&str>,
        stokes: Option<&str>,
    ) -> Result<Self, ImageError> {
        let mut start = vec![0; image.ndim()];
        let mut shape = image.shape().to_vec();
        let plane = region.map_or(Ok([0, 1]), |_| direction_plane_axes(image))?;
        if let Some(region) = region {
            let [x0, y0, x1, y1] = region.bounding_box();
            let [x, y] = plane;
            if image.ndim() < 2 || x1 >= shape[x] || y1 >= shape[y] {
                return Err(ImageError::ShapeMismatch {
                    expected: image.shape().to_vec(),
                    got: vec![x0, y0, x1, y1],
                });
            }
            start[x] = x0;
            start[y] = y0;
            shape[x] = x1 - x0 + 1;
            shape[y] = y1 - y0 + 1;
        }
        let (channel_axis, channel_indices) =
            if let Some(chans) = chans.filter(|text| !text.trim().is_empty()) {
                let spectral_axis = image.find_axis(CoordinateType::Spectral).ok_or_else(|| {
                    ImageError::InvalidMetadata(
                        "channel selection requires a spectral axis".to_string(),
                    )
                })?;
                let indices = parse_image_channel_selection(chans, image.shape()[spectral_axis])?;
                start[spectral_axis] = indices[0];
                shape[spectral_axis] = indices[indices.len() - 1] - indices[0] + 1;
                (Some(spectral_axis), Some(indices))
            } else {
                (None, None)
            };
        let (stokes_axis, stokes_indices) =
            if let Some(text) = stokes.filter(|text| !text.trim().is_empty()) {
                let indices = parse_stokes_selection(image, text)?;
                let axis = image
                    .find_axis(CoordinateType::Stokes)
                    .expect("parse_stokes_selection found the axis");
                start[axis] = indices[0];
                shape[axis] = indices[indices.len() - 1] - indices[0] + 1;
                (Some(axis), Some(indices))
            } else {
                (None, None)
            };
        Ok(Self {
            start,
            shape,
            channel_axis,
            channel_indices,
            stokes_axis,
            stokes_indices,
            plane,
        })
    }

    /// The image-axis indices this selection holds along `axis`, in
    /// order: a named set's, or the bounding rectangle's span.
    pub(super) fn axis_positions(&self, axis: usize) -> Vec<usize> {
        if Some(axis) == self.channel_axis
            && let Some(indices) = &self.channel_indices
        {
            return indices.clone();
        }
        if Some(axis) == self.stokes_axis
            && let Some(indices) = &self.stokes_indices
        {
            return indices.clone();
        }
        (self.start[axis]..self.start[axis] + self.shape[axis]).collect()
    }

    /// Whether the named Stokes set is not a contiguous span, which the
    /// streaming classical path cannot express.
    pub(super) fn stokes_has_gaps(&self) -> bool {
        Self::named_set_has_gaps(self.stokes_axis, &self.stokes_indices)
    }

    /// Whether the named channel set is not a contiguous span, which the
    /// streaming classical path cannot express.
    pub(super) fn channels_have_gaps(&self) -> bool {
        Self::named_set_has_gaps(self.channel_axis, &self.channel_indices)
    }

    /// Whether a named selection set skips indices between its first and
    /// last.
    fn named_set_has_gaps(axis: Option<usize>, indices: &Option<Vec<usize>>) -> bool {
        match (axis, indices) {
            (Some(_), Some(indices)) => {
                indices.len() > 1 && indices[indices.len() - 1] - indices[0] + 1 != indices.len()
            }
            _ => false,
        }
    }
}

/// Parse CASA's `stokes` selection: comma-separated Stokes plane names,
/// concatenated as in `QU` or `IQUV`. Numeric forms are not names.
pub(crate) fn parse_stokes_selection<T: ImagePixel>(
    image: &(impl ImageInterface<T> + ?Sized),
    text: &str,
) -> Result<Vec<usize>, ImageError> {
    let axis = image.find_axis(CoordinateType::Stokes).ok_or_else(|| {
        ImageError::InvalidMetadata("Stokes selection requires a Stokes axis".to_string())
    })?;
    parse_stokes_names(image.coordinates(), axis, text)
}

pub(crate) fn parse_stokes_names(
    coordinates: &CoordinateSystem,
    axis: usize,
    text: &str,
) -> Result<Vec<usize>, ImageError> {
    let Some(CoordinateModel::Stokes(stokes)) = coordinate_for_axis(coordinates, axis) else {
        return Err(ImageError::InvalidMetadata(
            "Stokes selection requires a Stokes coordinate".to_string(),
        ));
    };
    let mut indices = Vec::new();
    for part in text.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let mut rest = part;
        while !rest.is_empty() {
            let name = if rest.len() >= 2 && StokesType::from_name(&rest[..2]).is_some() {
                rest[..2].to_string()
            } else if let Some(kind) = rest
                .chars()
                .next()
                .and_then(|first| StokesType::from_name(&first.to_string()))
            {
                let _ = kind;
                rest[..1].to_string()
            } else {
                return Err(ImageError::CasaSelection(format!(
                    "(Sub)String {part} in stokes specification part {part} does not match a known polarization"
                )));
            };
            let kind =
                StokesType::from_name(&name).expect("the name was matched against the table");
            let Some(index) = stokes.stokes().iter().position(|known| *known == kind) else {
                return Err(ImageError::CasaSelection(format!(
                    "Stokes {name} is not one of this image's Stokes planes"
                )));
            };
            indices.push(index);
            rest = &rest[name.len()..];
        }
    }
    if indices.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "the Stokes selection names no plane".to_string(),
        ));
    }
    indices.sort_unstable();
    indices.dedup();
    Ok(indices)
}

/// The `axes` selection: all axes, or the named axes to collapse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AxisSelection {
    /// Every axis: the statistics of the whole selection.
    All,
    /// Collapse these pixel axes; the statistics vary along the rest.
    Collapsed(Vec<usize>),
}

/// Parse CASA's `axes` argument: a pixel-axis list, `-1` for all of them,
/// or an empty list for the default. A negative axis other than a lone
/// `-1` is invalid, with CASA's wording.
pub(super) fn parse_axes(axes: Option<&[i64]>, n_dim: usize) -> Result<AxisSelection, String> {
    let Some(axes) = axes else {
        return Ok(AxisSelection::All);
    };
    if axes.is_empty() {
        return Ok(AxisSelection::All);
    }
    if axes == [-1] {
        return Ok(AxisSelection::All);
    }
    let mut named = Vec::with_capacity(axes.len());
    for &axis in axes {
        if !(0..n_dim as i64).contains(&axis) {
            return Err(format!("Invalid cursor axes: {axes:?}."));
        }
        if named.contains(&(axis as usize)) {
            return Err(format!(
                "Invalid cursor axes: {axes:?}: an axis is named twice; CASA 6.7.6.14 aborts on it"
            ));
        }
        named.push(axis as usize);
    }
    named.sort_unstable();
    Ok(AxisSelection::Collapsed(named))
}

#[derive(Clone)]
pub(crate) enum PixelRegion {
    /// One or more rectangular boxes: CASA's task `box` parameter takes
    /// comma-separated quadruplets, and CRTF strings name one box.
    Boxes(Vec<[usize; 4]>),
    Circle {
        bounds: [usize; 4],
        shape: SpatialShape,
    },
    Polygon {
        bounds: [usize; 4],
        vertices: Vec<[f64; 2]>,
    },
}

impl PixelRegion {
    pub(super) fn contains(&self, x: usize, y: usize) -> bool {
        match self {
            Self::Boxes(boxes) => boxes
                .iter()
                .any(|&[a, b, c, d]| (a..=c).contains(&x) && (b..=d).contains(&y)),
            Self::Polygon { vertices, .. } => crtf_polygon_contains(vertices, x, y),
            Self::Circle { shape, .. } => shape_contains(shape, x, y),
        }
    }

    pub(super) fn bounding_box(&self) -> [usize; 4] {
        match self {
            Self::Boxes(boxes) => {
                let min_x = boxes.iter().map(|b| b[0]).min().unwrap_or(0);
                let min_y = boxes.iter().map(|b| b[1]).min().unwrap_or(0);
                let max_x = boxes.iter().map(|b| b[2]).max().unwrap_or(min_x);
                let max_y = boxes.iter().map(|b| b[3]).max().unwrap_or(min_y);
                [min_x, min_y, max_x, max_y]
            }
            Self::Polygon { bounds, .. } | Self::Circle { bounds, .. } => *bounds,
        }
    }
}

pub(crate) fn region_pixels<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    region: Option<&str>,
) -> Result<Option<PixelRegion>, ImageError> {
    let Some(region) = region.map(str::trim).filter(|text| !text.is_empty()) else {
        return Ok(None);
    };
    if let Some(parsed) = crtf_box_pixels(image, region)? {
        return Ok(Some(PixelRegion::Boxes(vec![parse_box(&parsed)?])));
    }
    if let Some(shape) = crtf_shape_region(image, region)? {
        return Ok(Some(shape));
    }
    if let Some(box_text) = region.strip_prefix("box:") {
        let parsed = parse_box(box_text.trim())?;
        return Ok(Some(PixelRegion::Boxes(vec![parsed])));
    }
    if let Some(contents) = region
        .strip_prefix("pixelbox(")
        .and_then(|text| text.strip_suffix(')'))
    {
        let parsed = parse_box(contents.trim())?;
        return Ok(Some(PixelRegion::Boxes(vec![parsed])));
    }
    if looks_like_box(region) {
        let parsed = parse_box(region)?;
        return Ok(Some(PixelRegion::Boxes(vec![parsed])));
    }

    let region_path = Path::new(region);
    let contents = fs::read_to_string(region_path).map_err(|error| {
        ImageError::Io(format!(
            "read region file {}: {error}",
            region_path.display()
        ))
    })?;
    if let Some(box_pixels) = crtf_box_pixels(image, &contents)? {
        return Ok(Some(PixelRegion::Boxes(vec![parse_box(&box_pixels)?])));
    }
    if let Some(shape) = crtf_shape_region(image, &contents)? {
        return Ok(Some(shape));
    }
    let format = if contents.trim_start().starts_with('{') {
        "casa-rs JSON region files are not a persistent interchange format; use CASA CRTF"
    } else {
        "expected CASA CRTF box, circle or polygon, for example box[[100pix,100pix],[150pix,150pix]] or poly [[100pix,100pix],...]"
    };
    Err(ImageError::InvalidMetadata(format!(
        "unsupported region file {}: {format}",
        region_path.display()
    )))
}

pub(crate) fn region_pixel_mask(
    region: &PixelRegion,
    selection: &Selection,
) -> Result<ArrayD<bool>, ImageError> {
    if matches!(region, PixelRegion::Boxes(boxes) if boxes.len() == 1) {
        return Ok(ArrayD::from_elem(IxDyn(&selection.shape).f(), true));
    }
    let [x_axis, y_axis] = selection.plane;
    let mask = ArrayD::from_shape_fn(IxDyn(&selection.shape).f(), |idx| {
        let x = selection.start[x_axis] + idx[x_axis];
        let y = selection.start[y_axis] + idx[y_axis];
        region.contains(x, y)
    });
    Ok(mask)
}

pub(super) fn crtf_box_pixels<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    text: &str,
) -> Result<Option<String>, ImageError> {
    let Some(parts) = crtf_box_parts(text)? else {
        return Ok(None);
    };
    let pixels = parts
        .iter()
        .map(|part| parse_crtf_pixel_quantity(part))
        .collect::<Result<Vec<_>, ImageError>>()?;
    if pixels.iter().all(Option::is_some) {
        let values = pixels.into_iter().flatten().collect::<Vec<_>>();
        return Ok(Some(format!(
            "{},{},{},{}",
            values[0], values[1], values[2], values[3]
        )));
    }
    if pixels.iter().any(Option::is_some) {
        return Err(ImageError::InvalidMetadata(
            "cannot mix pix and non-pix coordinates in a CRTF box region".to_string(),
        ));
    }

    let world = parts
        .iter()
        .map(|part| parse_crtf_world_quantity(part))
        .collect::<Result<Vec<_>, ImageError>>()?;
    Ok(Some(crtf_world_box_pixels(
        image,
        [world[0], world[1], world[2], world[3]],
    )?))
}

fn crtf_shape_region<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    text: &str,
) -> Result<Option<PixelRegion>, ImageError> {
    let mut lines = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'));
    if let Some(stmt) = lines.next()
        && stmt
            .split_once('[')
            .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case("circle"))
    {
        if lines.next().is_some() {
            return Err(ImageError::InvalidMetadata(
                "expected a single CRTF circle".into(),
            ));
        }
        let plane = direction_plane_axes(image)?;
        let shape = parse_crtf_shape(image.coordinates(), stmt, plane, true)?;
        let [nx, ny] = plane.map(|axis| image.shape()[axis]);
        let (x0, y0, x1, y1) = shape_candidate_bounds(&shape, nx, ny);
        let empty = || {
            ImageError::InvalidMetadata("CRTF circle contains no pixel centres in the image".into())
        };
        let [a, c] = occupied_axis(x0..=x1, &(y0..=y1), |x, y| shape_contains(&shape, x, y))
            .ok_or_else(empty)?;
        let [b, d] = occupied_axis(y0..=y1, &(a..=c), |y, x| shape_contains(&shape, x, y))
            .ok_or_else(empty)?;
        return Ok(Some(PixelRegion::Circle {
            bounds: [a, b, c, d],
            shape,
        }));
    }
    let Some(pairs) = crtf_polygon_parts(text)? else {
        return Ok(None);
    };
    if pairs.len() < 3 {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid CASA CRTF polygon region {text:?}: expected at least three vertices"
        )));
    }
    // Evaluate the original fractional vertices at integer pixel centres,
    // and report the bounds of the pixels the polygon actually selects.
    let vertices = crtf_coordinate_pairs_to_pixels(image, &pairs)?;
    let bounds = crtf_polygon_bounds(image, &vertices)?;
    Ok(Some(PixelRegion::Polygon { bounds, vertices }))
}

fn crtf_polygon_bounds<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    vertices: &[[f64; 2]],
) -> Result<[usize; 4], ImageError> {
    let ranges = vertices.iter().fold(
        [
            f64::INFINITY,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NEG_INFINITY,
        ],
        |[min_x, min_y, max_x, max_y], &[x, y]| {
            [min_x.min(x), min_y.min(y), max_x.max(x), max_y.max(y)]
        },
    );
    let shape = image.shape();
    let [x, y] = direction_plane_axes(image)?;
    let [width, height] = match [x, y].map(|axis| shape.get(axis).copied()) {
        [Some(width), Some(height)] if x != y && width > 0 && height > 0 => [width, height],
        _ => {
            return Err(ImageError::ShapeMismatch {
                expected: shape.to_vec(),
                got: ranges.map(|value| value.round() as usize).to_vec(),
            });
        }
    };
    let [min_x, min_y, max_x, max_y] = ranges;
    let xs = min_x.floor() as usize..=(max_x.ceil() as usize).min(width - 1);
    let ys = min_y.floor() as usize..=(max_y.ceil() as usize).min(height - 1);
    let no_centres = || {
        ImageError::InvalidMetadata("CRTF polygon contains no pixel centres in the image".into())
    };
    let [x0, x1] = occupied_axis(xs.clone(), &ys, |x, y| {
        crtf_polygon_contains(vertices, x, y)
    })
    .ok_or_else(no_centres)?;
    let [y0, y1] = occupied_axis(ys, &(x0..=x1), |y, x| crtf_polygon_contains(vertices, x, y))
        .ok_or_else(no_centres)?;
    Ok([x0, y0, x1, y1])
}

/// Inspect only as far into each end of an axis as needed to find an
/// occupied row or column. Interior pixels are evaluated when masking.
fn occupied_axis(
    axis: RangeInclusive<usize>,
    cross_axis: &RangeInclusive<usize>,
    contains: impl Fn(usize, usize) -> bool,
) -> Option<[usize; 2]> {
    let mut occupied = axis.filter(|&index| cross_axis.clone().any(|cross| contains(index, cross)));
    let first = occupied.next()?;
    Some([first, occupied.next_back().unwrap_or(first)])
}

pub(super) fn crtf_polygon_contains(vertices: &[[f64; 2]], x: usize, y: usize) -> bool {
    // Allow projection roundoff in pixel units. The width of the boundary
    // stays fixed even when an edge spans thousands of pixels.
    const EDGE_TOLERANCE_PIXELS: f64 = 1.0e-6;
    let (x, y) = (x as f64, y as f64);
    let mut inside = false;
    let mut previous = vertices[vertices.len() - 1];
    for &[x1, y1] in vertices {
        let [x0, y0] = previous;
        if (x0.min(x1) - EDGE_TOLERANCE_PIXELS..=x0.max(x1) + EDGE_TOLERANCE_PIXELS).contains(&x)
            && (y0.min(y1) - EDGE_TOLERANCE_PIXELS..=y0.max(y1) + EDGE_TOLERANCE_PIXELS)
                .contains(&y)
        {
            let dx = x1 - x0;
            let dy = y1 - y0;
            let cross = (x - x0) * dy - (y - y0) * dx;
            if cross.abs() <= EDGE_TOLERANCE_PIXELS * dx.hypot(dy) {
                return true;
            }
        }
        if (y0 > y) != (y1 > y) && x <= (x1 - x0) * (y - y0) / (y1 - y0) + x0 {
            inside = !inside;
        }
        previous = [x1, y1];
    }
    inside
}

pub(super) fn crtf_polygon_parts(text: &str) -> Result<Option<Vec<[String; 2]>>, ImageError> {
    let normalized = text.trim();
    let Some(after) = find_crtf_body(normalized, "poly", "[") else {
        return Ok(None);
    };
    let end = after.rfind(']').ok_or_else(|| {
        ImageError::InvalidMetadata(format!(
            "invalid CASA CRTF polygon region {text:?}: missing closing ]"
        ))
    })?;
    let body = &after[..=end];
    let body = body
        .strip_prefix('[')
        .and_then(|body| body.strip_suffix(']'))
        .unwrap_or(body);
    let mut pairs = Vec::new();
    let mut cursor = 0usize;
    while let Some(relative_start) = body[cursor..].find('[') {
        let pair_start = cursor + relative_start + 1;
        let pair_end = body[pair_start..].find(']').ok_or_else(|| {
            ImageError::InvalidMetadata(format!(
                "invalid CASA CRTF polygon region {text:?}: missing vertex closing ]"
            ))
        })? + pair_start;
        let pair = body[pair_start..pair_end]
            .split(',')
            .map(|part| part.trim().to_string())
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>();
        if pair.len() == 2 {
            pairs.push([pair[0].clone(), pair[1].clone()]);
        }
        cursor = pair_end + 1;
    }
    if pairs.is_empty() {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid CASA CRTF polygon region {text:?}: expected poly [[x0,y0],...]"
        )));
    }
    Ok(Some(pairs))
}

fn crtf_coordinate_pairs_to_pixels<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    pairs: &[[String; 2]],
) -> Result<Vec<[f64; 2]>, ImageError> {
    let pixel_pairs = pairs
        .iter()
        .map(|pair| {
            Ok([
                parse_crtf_pixel_coordinate(&pair[0])?,
                parse_crtf_pixel_coordinate(&pair[1])?,
            ])
        })
        .collect::<Result<Vec<_>, ImageError>>()?;
    if pixel_pairs
        .iter()
        .all(|pair| pair[0].is_some() && pair[1].is_some())
    {
        return Ok(pixel_pairs
            .into_iter()
            .map(|pair| [pair[0].unwrap(), pair[1].unwrap()])
            .collect());
    }
    if pixel_pairs
        .iter()
        .any(|pair| pair[0].is_some() || pair[1].is_some())
    {
        return Err(ImageError::InvalidMetadata(
            "cannot mix pix and non-pix coordinates in a CRTF polygon region".to_string(),
        ));
    }

    let coordinates = image.coordinates();
    if coordinates.n_pixel_axes() < 2 || coordinates.n_world_axes() < 2 {
        return Err(ImageError::InvalidMetadata(
            "world-coordinate CRTF polygon regions require an image coordinate system with at least two axes"
                .to_string(),
        ));
    }
    let [x, y] = direction_plane_axes(image)?;
    let [longitude, latitude] = world_axes_for_plane(coordinates, [x, y])?;
    let base_pixel = vec![0.0; coordinates.n_pixel_axes()];
    let base_world = coordinates.to_world(&base_pixel)?;
    pairs
        .iter()
        .map(|pair| {
            let mut world = base_world.clone();
            world[longitude] = parse_crtf_world_quantity(&pair[0])?;
            world[latitude] = parse_crtf_world_quantity(&pair[1])?;
            let pixel = coordinates.to_pixel(&world)?;
            Ok([
                nonnegative_pixel_value(pixel[x], "CRTF polygon world x")?,
                nonnegative_pixel_value(pixel[y], "CRTF polygon world y")?,
            ])
        })
        .collect()
}

pub(super) fn crtf_box_parts(text: &str) -> Result<Option<[String; 4]>, ImageError> {
    let normalized = text.trim();
    let Some(after) = find_crtf_body(normalized, "box", "[[").and_then(|s| s.strip_prefix("[["))
    else {
        return Ok(None);
    };
    let end = after.find("]]").ok_or_else(|| {
        ImageError::InvalidMetadata(format!(
            "invalid CASA CRTF box region {text:?}: missing closing ]]"
        ))
    })?;
    let body = &after[..end];
    let body = body
        .replace("], [", ",")
        .replace("],[", ",")
        .replace(['[', ']'], "");
    let parts = body
        .split(',')
        .map(|part| part.trim().to_string())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>();
    if parts.len() != 4 {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid CASA CRTF box region {text:?}: expected four coordinates"
        )));
    }
    Ok(Some([
        parts[0].clone(),
        parts[1].clone(),
        parts[2].clone(),
        parts[3].clone(),
    ]))
}

pub(super) fn find_crtf_body<'a>(text: &'a str, keyword: &str, open: &str) -> Option<&'a str> {
    let mut offset = 0usize;
    while let Some(rel) = text[offset..].find(keyword) {
        let pos = offset + rel;
        let boundary = pos == 0
            || text[..pos]
                .chars()
                .next_back()
                .is_none_or(|ch| !ch.is_ascii_alphanumeric() && ch != '_');
        let rest = &text[pos + keyword.len()..];
        if boundary {
            let trimmed = rest.trim_start();
            if trimmed.starts_with(open) {
                return Some(trimmed);
            }
        }
        offset = pos + keyword.len();
    }
    None
}

fn parse_crtf_pixel_quantity(text: &str) -> Result<Option<usize>, ImageError> {
    Ok(parse_crtf_pixel_coordinate(text)?.map(|pixel| pixel.round() as usize))
}

fn parse_crtf_pixel_coordinate(text: &str) -> Result<Option<f64>, ImageError> {
    let text = text.trim();
    let lowercase = text.to_ascii_lowercase();
    let Some(value) = lowercase.strip_suffix("pix") else {
        return Ok(None);
    };
    let value = value.trim().parse::<f64>().map_err(|error| {
        ImageError::InvalidMetadata(format!("invalid CRTF pixel coordinate {text:?}: {error}"))
    })?;
    nonnegative_pixel_value(value, text).map(Some)
}

pub(super) fn parse_crtf_world_quantity(text: &str) -> Result<f64, ImageError> {
    let text = text.trim();
    let lowercase = text.to_ascii_lowercase();
    let (value, scale) = if let Some(value) = lowercase.strip_suffix("arcsec") {
        (value, std::f64::consts::PI / 180.0 / 3600.0)
    } else if let Some(value) = lowercase.strip_suffix("arcmin") {
        (value, std::f64::consts::PI / 180.0 / 60.0)
    } else if let Some(value) = lowercase.strip_suffix("deg") {
        (value, std::f64::consts::PI / 180.0)
    } else if let Some(value) = lowercase.strip_suffix("rad") {
        (value, 1.0)
    } else {
        (lowercase.as_str(), 1.0)
    };
    let parsed = value.trim().parse::<f64>().map_err(|error| {
        ImageError::InvalidMetadata(format!("invalid CRTF world coordinate {text:?}: {error}"))
    })?;
    if !parsed.is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid CRTF world coordinate {text:?}: value is not finite"
        )));
    }
    Ok(parsed * scale)
}

pub(super) fn crtf_world_box_pixels<T: ImagePixel>(
    image: &impl ImageInterface<T>,
    world_box: [f64; 4],
) -> Result<String, ImageError> {
    let coordinates = image.coordinates();
    if coordinates.n_pixel_axes() < 2 || coordinates.n_world_axes() < 2 {
        return Err(ImageError::InvalidMetadata(
            "world-coordinate CRTF box regions require an image coordinate system with at least two axes"
                .to_string(),
        ));
    }
    let [x, y] = direction_plane_axes(image)?;
    let base_pixel = vec![0.0; coordinates.n_pixel_axes()];
    let mut first_world = coordinates.to_world(&base_pixel)?;
    let [longitude, latitude] = world_axes_for_plane(coordinates, [x, y])?;
    let mut second_world = first_world.clone();
    first_world[longitude] = world_box[0];
    first_world[latitude] = world_box[1];
    second_world[longitude] = world_box[2];
    second_world[latitude] = world_box[3];
    let first_pixel = coordinates.to_pixel(&first_world)?;
    let second_pixel = coordinates.to_pixel(&second_world)?;
    let x0 = rounded_nonnegative_pixel_value(first_pixel[x], "first CRTF world x")?;
    let y0 = rounded_nonnegative_pixel_value(first_pixel[y], "first CRTF world y")?;
    let x1 = rounded_nonnegative_pixel_value(second_pixel[x], "second CRTF world x")?;
    let y1 = rounded_nonnegative_pixel_value(second_pixel[y], "second CRTF world y")?;
    Ok(format!(
        "{},{},{},{}",
        x0.min(x1),
        y0.min(y1),
        x0.max(x1),
        y0.max(y1)
    ))
}

pub(super) fn rounded_nonnegative_pixel_value(
    value: f64,
    label: &str,
) -> Result<usize, ImageError> {
    Ok(nonnegative_pixel_value(value, label)?.round() as usize)
}

fn nonnegative_pixel_value(value: f64, label: &str) -> Result<f64, ImageError> {
    if !value.is_finite() || value < -1.0e-6 {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid CRTF pixel coordinate {label:?}: value is not a non-negative finite number"
        )));
    }
    Ok(value.max(0.0))
}

pub(super) fn looks_like_box(text: &str) -> bool {
    let mut count = 0usize;
    for part in text.split(',') {
        let part = part.trim();
        if part.is_empty() || part.parse::<usize>().is_err() {
            return false;
        }
        count += 1;
    }
    count == 4
}

pub(super) fn parse_box(text: &str) -> Result<[usize; 4], ImageError> {
    let values = text
        .split(',')
        .map(|part| {
            part.trim().parse::<usize>().map_err(|error| {
                ImageError::InvalidMetadata(format!("invalid box {text:?}: {error}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.len() != 4 || values[2] < values[0] || values[3] < values[1] {
        return Err(ImageError::InvalidMetadata(format!(
            "box must be x0,y0,x1,y1 with inclusive upper bounds: {text:?}"
        )));
    }
    Ok([values[0], values[1], values[2], values[3]])
}

/// Parse CASA's task `box` parameter: comma-separated quadruplets of
/// inclusive pixel corners, one box per quadruplet. CASA's
/// `CasacRegionManager` refuses any other count with the same wording.
pub(super) fn parse_boxes(text: &str) -> Result<Vec<[usize; 4]>, ImageError> {
    let values = text
        .split(',')
        .map(|part| {
            part.trim().parse::<usize>().map_err(|error| {
                ImageError::InvalidMetadata(format!("invalid box {text:?}: {error}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if values.is_empty() || values.len() % 4 != 0 {
        return Err(ImageError::CasaSelection(
            "box not specified correctly.".to_string(),
        ));
    }
    Ok(values
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| [b[0], b[1], b[2], b[3]])
        .collect())
}

/// A task `box` parameter as a pixel region, validated as CASA's
/// `CasacRegionManager::fromBCS` validates it: each quadruplet's trc
/// inside the direction plane, and each box's blc no greater than its
/// trc, with CASA's own refusals. A box's x and y run along the
/// direction plane's axes wherever they are.
pub(crate) fn parse_box_region(
    text: &str,
    image_shape: &[usize],
    plane: [usize; 2],
) -> Result<PixelRegion, ImageError> {
    let boxes = parse_boxes(text)?;
    let [x, y] = plane;
    for [x0, y0, x1, y1] in &boxes {
        if image_shape.len() < 2 || *x1 >= image_shape[x] || *y1 >= image_shape[y] {
            return Err(ImageError::CasaSelection(
                "trc in box spec is greater than or equal to number of direction \
                 coordinate pixels in the image"
                    .to_string(),
            ));
        }
        if x1 < x0 || y1 < y0 {
            let mut blc = vec![0; image_shape.len()];
            blc[x] = *x0;
            blc[y] = *y0;
            let mut trc: Vec<usize> = image_shape.iter().map(|axis| axis - 1).collect();
            trc[x] = *x1;
            trc[y] = *y1;
            return Err(ImageError::CasaSelection(format!(
                "LCBox::LCBox - blc {blc:?} must be <= trc {trc:?}"
            )));
        }
    }
    Ok(PixelRegion::Boxes(boxes))
}

/// Resolve a plane in the original image, including the offsets of
/// selections and the absolute positions of non-contiguous channels.
pub(super) fn image_flux<T: ImagePixel>(
    image: &PagedImage<T>,
    sum: f64,
    selection: &Selection,
    beams: Option<&ImageBeamSet>,
    display_axes: &[usize],
    display_positions: &[Vec<usize>],
    mut plane: usize,
) -> Option<f64> {
    let spectral = image.find_axis(CoordinateType::Spectral);
    let integrated =
        spectral.filter(|axis| !display_axes.contains(axis) && selection.shape[*axis] > 1);
    let channels = integrated.map(|axis| [selection.start[axis], selection.start[axis] + 1]);
    let beam = if let Some(beams) = beams.filter(|set| set.is_multi()) {
        let stokes = image.find_axis(CoordinateType::Stokes);
        if integrated.is_some()
            || stokes.is_some_and(|axis| !display_axes.contains(&axis) && selection.shape[axis] > 1)
        {
            // A single scale cannot represent a sum across different beams.
            return None;
        }
        let mut channel = spectral.map_or(0, |axis| selection.start[axis]);
        let mut pol = stokes.map_or(0, |axis| selection.start[axis]);
        for (&axis, positions) in display_axes.iter().zip(display_positions) {
            let position = positions[plane % positions.len()];
            plane /= positions.len();
            if Some(axis) == spectral {
                channel = position;
            } else if Some(axis) == stokes {
                pol = position;
            }
        }
        if (beams.n_channels() > 1 && channel >= beams.n_channels())
            || (beams.n_stokes() > 1 && pol >= beams.n_stokes())
        {
            return None;
        }
        Some(*beams.beam(channel, pol))
    } else {
        beams.and_then(ImageBeamSet::single_beam)
    };
    statistics_flux_scale(image.coordinates(), image.units(), beam, channels)
        .map(|factor| sum * factor)
}
