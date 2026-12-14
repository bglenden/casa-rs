// SPDX-License-Identifier: LGPL-3.0-or-later

use super::{CoordinateSystem, ImageError, SpatialShape, parse_crtf_shape, shape_contains};

/// Add one unqualified CRTF ellipse or circle to an x-major direction-plane mask.
/// The coordinate system must already use the ellipse's world frame.
pub fn union_crtf_ellipse(
    coordinates: &CoordinateSystem,
    geometry: &str,
    [nx, ny]: [usize; 2],
    mask: &mut [bool],
) -> Result<(), ImageError> {
    let invalid = || ImageError::InvalidMetadata("invalid CRTF ellipse or mask dimensions".into());
    if nx.checked_mul(ny) != Some(mask.len()) || coordinates.n_pixel_axes() != 2 {
        return Err(invalid());
    }
    let ellipse = parse_crtf_shape(coordinates, geometry, [0, 1], false)?;
    // A sky circle can have different pixel radii on the two axes.
    let ellipse = match ellipse {
        SpatialShape::Circle { cx, cy, rx, ry } => SpatialShape::Ellipse {
            cx,
            cy,
            semi_major: rx,
            semi_minor: ry,
            cos_pa: 0.0,
            sin_pa: 1.0,
        },
        other => other,
    };
    let SpatialShape::Ellipse {
        cx,
        cy,
        semi_major,
        semi_minor,
        cos_pa,
        sin_pa,
    } = ellipse
    else {
        return Err(invalid());
    };
    if ![cx, cy, semi_major, semi_minor, cos_pa, sin_pa]
        .into_iter()
        .all(f64::is_finite)
        || semi_major <= 0.0
        || semi_minor <= 0.0
    {
        return Err(invalid());
    }
    if (0.0..nx as f64).contains(&cx) && (0.0..ny as f64).contains(&cy) {
        let radii = if cos_pa.abs() <= 1e-7 {
            Some([semi_major, semi_minor])
        } else if sin_pa.abs() <= 1e-7 {
            Some([semi_minor, semi_major])
        } else {
            None
        };
        if let Some(radii) = radii {
            scan_lines(
                [cx as f32, cy as f32],
                radii.map(|r| r as f32),
                [nx, ny],
                mask,
            );
            return Ok(());
        }
    }
    let radius = semi_major.max(semi_minor);
    let bounds = |c: f64, limit: usize| {
        (c - radius).floor() as usize..((c + radius).ceil() as usize).saturating_add(1).min(limit)
    };
    for x in bounds(cx, nx) {
        for y in bounds(cy, ny) {
            mask[x * ny + y] |= shape_contains(&ellipse, x, y);
        }
    }
    Ok(())
}

pub(super) fn epsilon(radius: f32) -> f32 {
    10.0f32.powi((2.0 * f64::from(radius)).log10() as i32 - 5)
}

// LCEllipsoid::defineMask computes each chord relative to its bounding
// box in Float. Both axes contribute a rounding allowance at the ends.
fn scan_lines([cx, cy]: [f32; 2], [rx, ry]: [f32; 2], [nx, ny]: [usize; 2], mask: &mut [bool]) {
    let [ex, ey] = [rx, ry].map(epsilon);
    let left = (cx - rx + 1.0 - ex) as usize;
    let bottom = (cy - ry + 1.0 - ey) as usize;
    let right = ((cx + rx + ex) as usize).min(nx - 1);
    let top = ((cy + ry + ey) as usize).min(ny - 1);
    let x0 = cx - left as f32;
    let y0 = cy - bottom as f32;
    for y in bottom..=top {
        let dy = (y0 - (y - bottom) as f32) / ry;
        let d = 1.0 - dy * dy;
        if d >= 0.0 {
            let half = (d * (rx * rx)).sqrt() + ex;
            let start = left + (x0 - half + 1.0 - ey) as usize;
            let end = left.saturating_add((x0 + half + ey) as usize);
            for x in start..=end.min(right) {
                mask[x * ny + y] = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn both_radii_contribute_to_the_last_pixel_of_a_chord() {
        let mut mask = vec![false; 800 * 800];
        super::scan_lines(
            [324.03574, 333.44157],
            [80.0, 200.0 / 3.0],
            [800, 800],
            &mut mask,
        );
        assert!(mask[379 * 800 + 285]);
        assert!(!mask[380 * 800 + 285]);
    }
}
