// SPDX-License-Identifier: LGPL-3.0-or-later
//! Planar polygon geometry for saved regions.

use crate::error::ImageError;

/// Checks that a polygon has at least three finite vertices and does not cross itself.
pub(super) fn validate_polygon(vertices: &[[f64; 2]]) -> Result<(), ImageError> {
    if vertices.len() < 3 {
        return Err(ImageError::InvalidMetadata(
            "polygon regions require at least 3 vertices".into(),
        ));
    }
    if vertices
        .iter()
        .any(|vertex| !vertex[0].is_finite() || !vertex[1].is_finite())
    {
        return Err(ImageError::InvalidMetadata(
            "polygon vertices must be finite".into(),
        ));
    }
    // CASA encodes a one-pixel CRTF box with coincident polygon vertices.
    if !vertices.iter().all(|vertex| *vertex == vertices[0]) && polygon_self_intersects(vertices) {
        return Err(ImageError::InvalidMetadata(
            "self-intersecting polygons are not supported".into(),
        ));
    }
    Ok(())
}

fn segment_distance_and_length(point: [f64; 2], left: [f64; 2], right: [f64; 2]) -> (f64, f64) {
    let dx = right[0] - left[0];
    let dy = right[1] - left[1];
    let length = dx.hypot(dy);
    if length == 0.0 {
        return ((point[0] - left[0]).hypot(point[1] - left[1]), 0.0);
    }
    let ux = dx / length;
    let uy = dy / length;
    let t = (((point[0] - left[0]) * ux + (point[1] - left[1]) * uy) / length).clamp(0.0, 1.0);
    let projected = [left[0] + t * dx, left[1] + t * dy];
    (
        (point[0] - projected[0]).hypot(point[1] - projected[1]),
        length,
    )
}

fn point_on_pixel_segment(point: [f64; 2], left: [f64; 2], right: [f64; 2]) -> bool {
    let (distance, length) = segment_distance_and_length(point, left, right);
    distance <= (length * 1e-12).max(1e-6)
}

/// Returns `true` when `point` lies inside `polygon` or on its boundary.
///
/// Callers pass pixel centres, so a pixel belongs to the polygon when its
/// centre does.
pub(super) fn polygon_contains_pixel(polygon: &[[f64; 2]], point: [f64; 2]) -> bool {
    if polygon.len() < 3 {
        return false;
    }
    if polygon.iter().all(|vertex| *vertex == polygon[0]) {
        // Projection of the saved world point can round slightly off the
        // integer pixel center.
        return (point[0] - polygon[0][0]).hypot(point[1] - polygon[0][1]) <= 1e-6;
    }
    for index in 0..polygon.len() {
        let left = polygon[index];
        let right = polygon[(index + 1) % polygon.len()];
        if point_on_pixel_segment(point, left, right) {
            return true;
        }
    }
    let mut inside = false;
    for index in 0..polygon.len() {
        let left = polygon[index];
        let right = polygon[(index + 1) % polygon.len()];
        let intersects = ((left[1] > point[1]) != (right[1] > point[1]))
            && (point[0]
                < (right[0] - left[0]) * (point[1] - left[1]) / (right[1] - left[1]) + left[0]);
        if intersects {
            inside = !inside;
        }
    }
    inside
}

/// Streams every index combination for axes of the given lengths, the last
/// axis varying fastest, without materializing all combinations up front.
/// No axes yields one empty combination; any zero-length axis yields none.
pub(super) struct AxisIndexIter<'a> {
    lengths: &'a [usize],
    current: Vec<usize>,
    done: bool,
}

impl<'a> AxisIndexIter<'a> {
    pub(super) fn new(lengths: &'a [usize]) -> Self {
        Self {
            lengths,
            current: vec![0; lengths.len()],
            done: lengths.contains(&0),
        }
    }

    pub(super) fn next_into(&mut self) -> Option<&[usize]> {
        if self.done {
            return None;
        }
        Some(&self.current)
    }

    pub(super) fn advance(&mut self) {
        if self.done {
            return;
        }
        let mut axis = self.lengths.len();
        while axis > 0 {
            axis -= 1;
            self.current[axis] += 1;
            if self.current[axis] < self.lengths[axis] {
                return;
            }
            self.current[axis] = 0;
        }
        self.done = true;
    }
}

fn boxes_overlap(a0: [f64; 2], a1: [f64; 2], b0: [f64; 2], b1: [f64; 2]) -> bool {
    a0[0].min(a1[0]) <= b0[0].max(b1[0])
        && b0[0].min(b1[0]) <= a0[0].max(a1[0])
        && a0[1].min(a1[1]) <= b0[1].max(b1[1])
        && b0[1].min(b1[1]) <= a0[1].max(a1[1])
}

fn point_on_world_segment(point: [f64; 2], left: [f64; 2], right: [f64; 2]) -> bool {
    let (distance, length) = segment_distance_and_length(point, left, right);
    if length == 0.0 {
        return point == left;
    }
    distance <= length * 1e-12
}

fn segments_intersect(a0: [f64; 2], a1: [f64; 2], b0: [f64; 2], b1: [f64; 2]) -> bool {
    if !boxes_overlap(a0, a1, b0, b1) {
        return false;
    }
    fn orientation(a: [f64; 2], b: [f64; 2], c: [f64; 2]) -> f64 {
        (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])
    }
    let o1 = orientation(a0, a1, b0);
    let o2 = orientation(a0, a1, b1);
    let o3 = orientation(b0, b1, a0);
    let o4 = orientation(b0, b1, a1);
    let opposite = |u: f64, v: f64| (u > 0.0 && v < 0.0) || (u < 0.0 && v > 0.0);
    if opposite(o1, o2) && opposite(o3, o4) {
        return true;
    }
    point_on_world_segment(b0, a0, a1)
        || point_on_world_segment(b1, a0, a1)
        || point_on_world_segment(a0, b0, b1)
        || point_on_world_segment(a1, b0, b1)
}

fn polygon_self_intersects(vertices: &[[f64; 2]]) -> bool {
    if vertices.len() < 4 {
        return false;
    }
    // LCPolygon accepts both open and explicitly closed vertex lists.
    // Count the shared endpoint once so the first and last edges are adjacent.
    let n = vertices.len() - usize::from(vertices[0] == vertices[vertices.len() - 1]);
    for (left, edge) in vertices[..n].windows(2).enumerate() {
        for right in left + 2..n {
            let next = (right + 1) % n;
            if next != left && segments_intersect(edge[0], edge[1], vertices[right], vertices[next])
            {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect_axis_indices(lengths: &[usize]) -> Vec<Vec<usize>> {
        let mut iter = AxisIndexIter::new(lengths);
        let mut out = Vec::new();
        while let Some(indices) = iter.next_into() {
            out.push(indices.to_vec());
            iter.advance();
        }
        out
    }

    #[test]
    fn polygon_self_intersection_ignores_small_world_scale_non_intersecting_shapes() {
        let vertices = [
            [3.0, 0.37],
            [3.0 + 2.0e-5, 0.37],
            [3.0 + 2.0e-5, 0.37 + 2.0e-5],
            [3.0, 0.37 + 2.0e-5],
        ];
        assert!(!polygon_self_intersects(&vertices));

        // VLBI / microarcsecond scale (<= 1e-12 rad) and high-aspect-ratio rectangles.
        let vlbi_square = [
            [0.0, 0.0],
            [5.0e-13, 0.0],
            [5.0e-13, 5.0e-13],
            [0.0, 5.0e-13],
        ];
        assert!(validate_polygon(&vlbi_square).is_ok());

        let thin_rect = [[0.0, 0.0], [1.0e-3, 0.0], [1.0e-3, 5.0e-10], [0.0, 5.0e-10]];
        assert!(validate_polygon(&thin_rect).is_ok());
    }

    #[test]
    fn polygon_self_intersection_still_rejects_crossing_shapes() {
        let vertices = [
            [3.0, 0.37],
            [3.0 + 2.0e-5, 0.37 + 2.0e-5],
            [3.0, 0.37 + 2.0e-5],
            [3.0 + 2.0e-5, 0.37],
        ];
        assert!(polygon_self_intersects(&vertices));
        assert!(validate_polygon(&vertices).is_err());

        // Self-touching T-junction must also be rejected.
        let touching = [[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [1.0, 0.0], [0.0, 2.0]];
        assert!(validate_polygon(&touching).is_err());
    }

    #[test]
    fn validate_polygon_rejects_non_finite_vertices() {
        assert!(validate_polygon(&[[f64::NAN, 0.0], [1.0, 0.0], [0.0, 1.0]]).is_err());
        assert!(validate_polygon(&[[0.0, f64::INFINITY], [1.0, 0.0], [0.0, 1.0]]).is_err());
        assert!(validate_polygon(&[[f64::NEG_INFINITY, 0.0], [1.0, 0.0], [0.0, 1.0]]).is_err());
    }

    #[test]
    fn pixel_centres_on_the_boundary_are_inside() {
        let square = [[1.0, 1.0], [3.0, 1.0], [3.0, 3.0], [1.0, 3.0]];
        assert!(polygon_contains_pixel(&square, [1.0, 1.0]));
        assert!(polygon_contains_pixel(&square, [2.0, 3.0]));
        assert!(polygon_contains_pixel(&square, [2.0, 2.0]));
        assert!(!polygon_contains_pixel(&square, [0.0, 2.0]));
        assert!(!polygon_contains_pixel(&square, [4.0, 4.0]));
    }

    #[test]
    fn large_edge_does_not_inflate_pixel_boundary_and_epsilon_dy_does_not_divide_by_zero() {
        let huge = [[0.0, 0.0], [2.0e6, 0.0], [2.0e6, 2.0e6], [0.0, 2.0e6]];
        assert!(!polygon_contains_pixel(&huge, [1.0e6, -1.5]));
        assert!(!polygon_contains_pixel(&huge, [1.0e6, -0.01]));
        assert!(polygon_contains_pixel(&huge, [1.0e6, 0.0]));

        // Edge with right[1] - left[1] == -f64::EPSILON previously divided by 0.0.
        let near_horizontal = [
            [0.0, 0.5],
            [1.0, 0.5 - f64::EPSILON],
            [1.0, 2.0],
            [0.0, 2.0],
        ];
        assert!(polygon_contains_pixel(&near_horizontal, [0.5, 1.0]));
        assert!(!polygon_contains_pixel(
            &near_horizontal,
            [-0.5, 0.5 - f64::EPSILON]
        ));
    }

    #[test]
    fn axis_index_enumeration_varies_the_last_axis_fastest() {
        assert_eq!(collect_axis_indices(&[]), vec![Vec::<usize>::new()]);
        assert_eq!(
            collect_axis_indices(&[2, 2]),
            vec![vec![0, 0], vec![0, 1], vec![1, 0], vec![1, 1]]
        );
        assert!(collect_axis_indices(&[3, 0]).is_empty());
    }
}
