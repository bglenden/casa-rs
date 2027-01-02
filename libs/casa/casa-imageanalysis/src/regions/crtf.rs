// SPDX-License-Identifier: LGPL-3.0-or-later

//! CRTF text / file parsing to casacore `WC*` region records (`fromtext`, `fromtextfile`).

use std::f64::consts::FRAC_PI_2;
use std::fs;
use std::path::Path;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, DirectionCoordinate,
};
use casa_core::RecordValue;
use casa_core::measures::MeasFrame;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::doppler::{DopplerRef, MDoppler};
use casa_core::quanta::casacore::mvangle_radians;
use casa_core::quanta::{Quantity, Unit};
use casa_images::ImageError;

use super::frombcs::{coalesce_contiguous, find_pixel_axis, parse_stokes_indices, quantity_to_hz};
use super::records::{
    AbsRelMode, wc_box_record, wc_circle_record, wc_compound_record, wc_ellipse_record,
    wc_polygon_record,
};

#[derive(Clone)]
struct CrtfDefaults {
    coord: Option<DirectionRef>,
    restfreq_hz: Option<f64>,
    veltype: DopplerRef,
    range: Option<String>,
    corr: Option<String>,
}

impl Default for CrtfDefaults {
    fn default() -> Self {
        Self {
            coord: None,
            restfreq_hz: None,
            veltype: DopplerRef::RADIO,
            range: None,
            corr: None,
        }
    }
}

/// Parse a CRTF file into a casacore world region record (`rg.fromtextfile`).
pub fn from_text_file(
    path: &Path,
    shape: &[usize],
    csys: &CoordinateSystem,
    csys_record: Option<&RecordValue>,
) -> Result<RecordValue, ImageError> {
    let text = fs::read_to_string(path)
        .map_err(|err| ImageError::Io(format!("{}: {err}", path.display())))?;
    from_text(&text, shape, csys, csys_record)
}

/// Parse inline CRTF text into a casacore world region record (`rg.fromtext`).
///
/// Mirrors CASA `RegionTextParser` / `CasacRegionManager`: validates comma-separated
/// `global` / per-line key=value qualifiers, transforms sky regions from `coord=...`
/// into the image's direction frame, wraps `range=`/`corr=` qualifiers into
/// `WCExtension` / `WCUnion`, and chains `-` subtraction lines with `WCDifference`.
pub fn from_text(
    text: &str,
    shape: &[usize],
    csys: &CoordinateSystem,
    csys_record: Option<&RecordValue>,
) -> Result<RecordValue, ImageError> {
    let ndim = csys.n_pixel_axes();
    if shape.len() != ndim {
        return Err(ImageError::InvalidMetadata(format!(
            "AnnRegion::_init: Number of coordinate axes ({ndim}) differs from number of dimensions in image shape ({})",
            shape.len()
        )));
    }
    let fallback_rec;
    let rec = match csys_record {
        Some(r) => r,
        None => {
            fallback_rec = csys.to_record();
            &fallback_rec
        }
    };
    let mut globals = CrtfDefaults::default();
    let mut positives: Vec<RecordValue> = Vec::new();
    let mut differences: Vec<RecordValue> = Vec::new();

    for (line_no, raw_line) in text.lines().enumerate() {
        let line = strip_inline_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = strip_keyword_ci(line, "global") {
            apply_qualifiers(rest, &mut globals, line_no + 1)?;
            continue;
        }
        if strip_keyword_ci(line, "ann").is_some() {
            continue;
        }
        let (is_diff, body) = if let Some(after_minus) = line.strip_prefix('-') {
            (true, after_minus.trim_start())
        } else {
            (false, line)
        };
        if strip_keyword_ci(body, "ann").is_some() {
            continue;
        }
        let parsed = parse_crtf_line(body, shape, csys, rec, &globals, line_no + 1)?;
        if is_diff {
            if positives.is_empty() {
                return Err(ImageError::InvalidMetadata(format!(
                    "line# {}: CRTF subtraction '-' requires a preceding positive region",
                    line_no + 1
                )));
            }
            differences.push(parsed);
        } else if !differences.is_empty() {
            let acc = fold_positives_and_diffs(positives, differences)?;
            positives = vec![acc, parsed];
            differences = Vec::new();
        } else {
            positives.push(parsed);
        }
    }

    if positives.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "CRTF specification defines no image regions".into(),
        ));
    }
    fold_positives_and_diffs(positives, differences)
}

fn fold_positives_and_diffs(
    positives: Vec<RecordValue>,
    differences: Vec<RecordValue>,
) -> Result<RecordValue, ImageError> {
    let mut acc = if positives.len() == 1 {
        positives.into_iter().next().unwrap()
    } else {
        wc_compound_record("WCUnion", &positives, "")?
    };
    for diff in differences {
        acc = wc_compound_record("WCDifference", &[acc, diff], "")?;
    }
    Ok(acc)
}

fn parse_crtf_line(
    body: &str,
    shape: &[usize],
    csys: &CoordinateSystem,
    csys_record: &RecordValue,
    globals: &CrtfDefaults,
    line_no: usize,
) -> Result<RecordValue, ImageError> {
    let mut defaults = globals.clone();
    let (shape_expr, qualifiers) = split_shape_and_qualifiers(body);
    if !qualifiers.is_empty() {
        apply_qualifiers(qualifiers, &mut defaults, line_no)?;
    }

    let open = shape_expr.find('[').ok_or_else(|| {
        ImageError::InvalidMetadata(format!(
            "line# {line_no}: malformed CRTF region {shape_expr:?}"
        ))
    })?;
    let keyword = shape_expr[..open].trim().to_ascii_lowercase();
    let inner = shape_expr[open..]
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| {
            ImageError::InvalidMetadata(format!(
                "line# {line_no}: unclosed CRTF brackets in {shape_expr:?}"
            ))
        })?;
    let args = split_top_level(inner, ',');

    let plane = direction_plane(csys)?;
    let (dir_coord, target_frame) = direction_info(csys)?;
    let src_frame = defaults.coord.unwrap_or(target_frame);
    let spatial = build_spatial_wc_record(
        &keyword,
        &args,
        csys,
        csys_record,
        dir_coord,
        src_frame,
        target_frame,
        plane,
        line_no,
    )?;

    extend_with_spectral_and_stokes(
        spatial,
        shape,
        csys,
        csys_record,
        defaults.range.as_deref(),
        defaults.corr.as_deref(),
        defaults.restfreq_hz,
        defaults.veltype,
    )
}

struct SpatialCtx<'a> {
    csys: &'a CoordinateSystem,
    csys_record: &'a RecordValue,
    dir: Option<&'a DirectionCoordinate>,
    src_frame: DirectionRef,
    target_frame: DirectionRef,
    plane: [usize; 2],
    line_no: usize,
}

impl SpatialCtx<'_> {
    fn bad(&self, msg: &str) -> ImageError {
        ImageError::InvalidMetadata(format!("line# {}: {msg}", self.line_no))
    }

    fn scale_rad_per_px(&self) -> Option<[f64; 2]> {
        self.dir
            .map(|d| [d.increment()[0].abs(), d.increment()[1].abs()])
    }

    fn corners_to_polygon(&self, corners: &[[f64; 2]]) -> RecordValue {
        let xs = corners.iter().map(|c| c[0]).collect();
        let ys = corners.iter().map(|c| c[1]).collect();
        wc_polygon_record(xs, "rad", ys, "rad", self.plane, 1, self.csys_record, "")
    }
}

#[allow(clippy::too_many_arguments)]
fn build_spatial_wc_record(
    keyword: &str,
    args: &[&str],
    csys: &CoordinateSystem,
    csys_record: &RecordValue,
    dir: Option<&DirectionCoordinate>,
    src_frame: DirectionRef,
    target_frame: DirectionRef,
    plane: [usize; 2],
    line_no: usize,
) -> Result<RecordValue, ImageError> {
    let ctx = SpatialCtx {
        csys,
        csys_record,
        dir,
        src_frame,
        target_frame,
        plane,
        line_no,
    };
    match keyword {
        "box" => build_crtf_box(args, &ctx),
        "centerbox" => build_crtf_centerbox(args, &ctx),
        "rotbox" => build_crtf_rotbox(args, &ctx),
        "circle" => build_crtf_circle(args, &ctx),
        "annulus" => build_crtf_annulus(args, &ctx),
        "ellipse" => build_crtf_ellipse(args, &ctx),
        "poly" | "polygon" => build_crtf_polygon(args, &ctx),
        _ => Err(ctx.bad(&format!("unsupported CRTF keyword {keyword:?}"))),
    }
}

fn build_crtf_box(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 2 {
        return Err(ctx.bad("CRTF box expects 2 corners"));
    }
    let (p0, is_pix0) = parse_pair_raw(args[0])?;
    let (p1, is_pix1) = parse_pair_raw(args[1])?;
    if is_pix0 != is_pix1 {
        return Err(ctx.bad("cannot mix pixel and world coordinates in CRTF box"));
    }
    let corners = if is_pix0 {
        let ([x0, y0], [x1, y1]) = (p0, p1);
        [
            pixel_pair_to_world_rad(ctx.csys, ctx.plane, [x0, y0])?,
            pixel_pair_to_world_rad(ctx.csys, ctx.plane, [x1, y0])?,
            pixel_pair_to_world_rad(ctx.csys, ctx.plane, [x1, y1])?,
            pixel_pair_to_world_rad(ctx.csys, ctx.plane, [x0, y1])?,
        ]
    } else {
        let [a0, b0] = p0_str_pair(args[0])?;
        let [a1, b1] = p0_str_pair(args[1])?;
        let (lon0, lat0) = (parse_world_angle(a0)?, parse_world_angle(b0)?);
        let (lon1, lat1) = (parse_world_angle(a1)?, parse_world_angle(b1)?);
        [
            convert_dir(lon0, lat0, ctx.src_frame, ctx.target_frame)?,
            convert_dir(lon1, lat0, ctx.src_frame, ctx.target_frame)?,
            convert_dir(lon1, lat1, ctx.src_frame, ctx.target_frame)?,
            convert_dir(lon0, lat1, ctx.src_frame, ctx.target_frame)?,
        ]
    };
    Ok(ctx.corners_to_polygon(&corners))
}

fn build_crtf_centerbox(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 2 {
        return Err(ctx.bad("CRTF centerbox expects center and [width, height]"));
    }
    let (c_src, is_pix_c) = parse_pair_raw(args[0])?;
    let [w_str, h_str] = p0_str_pair(args[1])?;
    let w_pix = parse_crtf_pix(w_str)?;
    let h_pix = parse_crtf_pix(h_str)?;
    let scales = ctx.scale_rad_per_px();
    let corners = match (is_pix_c, w_pix, h_pix) {
        (true, Some(w), Some(h)) => {
            let (hw, hh) = (w * 0.5, h * 0.5);
            [
                pixel_pair_to_world_rad(ctx.csys, ctx.plane, [c_src[0] - hw, c_src[1] - hh])?,
                pixel_pair_to_world_rad(ctx.csys, ctx.plane, [c_src[0] + hw, c_src[1] - hh])?,
                pixel_pair_to_world_rad(ctx.csys, ctx.plane, [c_src[0] + hw, c_src[1] + hh])?,
                pixel_pair_to_world_rad(ctx.csys, ctx.plane, [c_src[0] - hw, c_src[1] + hh])?,
            ]
        }
        _ => {
            let [lon_c, lat_c] =
                point_in_src_or_target(args[0], ctx.csys, ctx.plane, ctx.src_frame)?;
            let hw = 0.5 * extent_to_rad(w_str, scales.map(|s| s[0]))?;
            let hh = 0.5 * extent_to_rad(h_str, scales.map(|s| s[1]))?;
            let src_use = if is_pix_c {
                ctx.target_frame
            } else {
                ctx.src_frame
            };
            let corner = |sx: f64, sy: f64| {
                let [lon_s, lat_s] = shift_direction_true(lon_c, lat_c, sx * hw, sy * hh);
                convert_dir(lon_s, lat_s, src_use, ctx.target_frame)
            };
            [
                corner(1.0, -1.0)?,
                corner(-1.0, -1.0)?,
                corner(-1.0, 1.0)?,
                corner(1.0, 1.0)?,
            ]
        }
    };
    Ok(ctx.corners_to_polygon(&corners))
}

fn build_crtf_rotbox(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 3 {
        return Err(ctx.bad("CRTF rotbox expects center, [width, height], and PA"));
    }
    let (c_src, is_pix_c) = parse_pair_raw(args[0])?;
    let [w_str, h_str] = p0_str_pair(args[1])?;
    let pa = parse_world_angle(args[2])?;
    let w_pix = parse_crtf_pix(w_str)?;
    let h_pix = parse_crtf_pix(h_str)?;
    let scales = ctx.scale_rad_per_px();
    let (sin_p, cos_p) = pa.sin_cos();
    let corners = match (is_pix_c, w_pix, h_pix) {
        (true, Some(w), Some(h)) => {
            let (hw, hh) = (w * 0.5, h * 0.5);
            let corner = |sx: f64, sy: f64| {
                let dx = -sx * hw * cos_p - sy * hh * sin_p;
                let dy = -sx * hw * sin_p + sy * hh * cos_p;
                pixel_pair_to_world_rad(ctx.csys, ctx.plane, [c_src[0] + dx, c_src[1] + dy])
            };
            [
                corner(1.0, -1.0)?,
                corner(-1.0, -1.0)?,
                corner(-1.0, 1.0)?,
                corner(1.0, 1.0)?,
            ]
        }
        _ => {
            let [lon_c, lat_c] =
                point_in_src_or_target(args[0], ctx.csys, ctx.plane, ctx.src_frame)?;
            let hw = 0.5 * extent_to_rad(w_str, scales.map(|s| s[0]))?;
            let hh = 0.5 * extent_to_rad(h_str, scales.map(|s| s[1]))?;
            let src_use = if is_pix_c {
                ctx.target_frame
            } else {
                ctx.src_frame
            };
            let corner = |sx: f64, sy: f64| {
                let de = sx * hw * cos_p + sy * hh * sin_p;
                let dn = -sx * hw * sin_p + sy * hh * cos_p;
                let [lon_s, lat_s] = shift_direction_true(lon_c, lat_c, de, dn);
                convert_dir(lon_s, lat_s, src_use, ctx.target_frame)
            };
            [
                corner(1.0, -1.0)?,
                corner(-1.0, -1.0)?,
                corner(-1.0, 1.0)?,
                corner(1.0, 1.0)?,
            ]
        }
    };
    Ok(ctx.corners_to_polygon(&corners))
}

fn build_crtf_circle(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 2 {
        return Err(ctx.bad("CRTF circle expects center and radius"));
    }
    let center = point_world_rad(
        args[0],
        ctx.csys,
        ctx.dir,
        ctx.src_frame,
        ctx.target_frame,
        ctx.plane,
    )?;
    let (r_val, r_unit) = crtf_radius_quantity(args[1], ctx.dir)?;
    Ok(wc_circle_record(
        [(center[0], "rad"), (center[1], "rad")],
        (r_val.abs(), &r_unit),
        ctx.plane,
        1,
        ctx.csys_record,
        "",
    ))
}

fn build_crtf_annulus(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 2 {
        return Err(ctx.bad("CRTF annulus expects center and [inner_radius, outer_radius]"));
    }
    let center = point_world_rad(
        args[0],
        ctx.csys,
        ctx.dir,
        ctx.src_frame,
        ctx.target_frame,
        ctx.plane,
    )?;
    let [in_str, out_str] = p0_str_pair(args[1])?;
    let r_in = crtf_radius_quantity(in_str, ctx.dir)?;
    let r_out = crtf_radius_quantity(out_str, ctx.dir)?;
    let (in_cmp, out_cmp) = compare_radii(&r_in, &r_out, ctx)?;
    if in_cmp < 0.0 || out_cmp <= 0.0 {
        return Err(ctx.bad("CRTF annulus radii must be non-negative with positive outer radius"));
    }
    if in_cmp >= out_cmp {
        return Err(ctx.bad("Inner radius must be less than outer radius"));
    }
    let outer = wc_circle_record(
        [(center[0], "rad"), (center[1], "rad")],
        (r_out.0, &r_out.1),
        ctx.plane,
        1,
        ctx.csys_record,
        "",
    );
    let inner = wc_circle_record(
        [(center[0], "rad"), (center[1], "rad")],
        (r_in.0, &r_in.1),
        ctx.plane,
        1,
        ctx.csys_record,
        "",
    );
    wc_compound_record("WCDifference", &[outer, inner], "")
}

fn build_crtf_ellipse(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() != 3 {
        return Err(ctx.bad("CRTF ellipse expects center, [major, minor], and PA"));
    }
    let (center, pa_target) = ellipse_center_and_pa(
        args[0],
        args[2],
        ctx.csys,
        ctx.plane,
        ctx.src_frame,
        ctx.target_frame,
    )?;
    let [maj_str, min_str] = p0_str_pair(args[1])?;
    let r0 = crtf_radius_quantity(maj_str, ctx.dir)?;
    let r1 = crtf_radius_quantity(min_str, ctx.dir)?;
    let r0 = (r0.0.abs(), r0.1);
    let r1 = (r1.0.abs(), r1.1);
    let (c0, c1) = compare_radii(&r0, &r1, ctx)?;
    let (maj, min, theta) = if c0 < c1 {
        (r1, r0, pa_target)
    } else {
        (r0, r1, FRAC_PI_2 + pa_target)
    };
    Ok(wc_ellipse_record(
        [(center[0], "rad"), (center[1], "rad")],
        [(maj.0, &maj.1), (min.0, &min.1)],
        theta,
        ctx.plane,
        1,
        ctx.csys_record,
        "",
    ))
}

fn compare_radii(
    a: &(f64, String),
    b: &(f64, String),
    ctx: &SpatialCtx<'_>,
) -> Result<(f64, f64), ImageError> {
    if a.1 == b.1 {
        return Ok((a.0, b.0));
    }
    let rad = Unit::new("rad").expect("built-in rad");
    let to_rad = |val: f64, unit_name: &str| -> Result<f64, ImageError> {
        if unit_name == "pix" {
            let scale = ctx.scale_rad_per_px().map(|s| s[0]).ok_or_else(|| {
                ctx.bad("pixel radius requires direction coordinate to compare with world radius")
            })?;
            return Ok(val * scale);
        }
        let u = Unit::new(unit_name).map_err(|e| ctx.bad(&e.to_string()))?;
        Quantity::with_unit(val, u)
            .get_value_in(&rad)
            .map_err(|e| ctx.bad(&e.to_string()))
    };
    Ok((to_rad(a.0, &a.1)?, to_rad(b.0, &b.1)?))
}

fn build_crtf_polygon(args: &[&str], ctx: &SpatialCtx<'_>) -> Result<RecordValue, ImageError> {
    if args.len() < 3 {
        return Err(ctx.bad("CRTF polygon expects at least 3 vertices"));
    }
    let mut xs = Vec::with_capacity(args.len());
    let mut ys = Vec::with_capacity(args.len());
    for arg in args {
        let w = point_world_rad(
            arg,
            ctx.csys,
            ctx.dir,
            ctx.src_frame,
            ctx.target_frame,
            ctx.plane,
        )?;
        xs.push(w[0]);
        ys.push(w[1]);
    }
    Ok(wc_polygon_record(
        xs,
        "rad",
        ys,
        "rad",
        ctx.plane,
        1,
        ctx.csys_record,
        "",
    ))
}

#[allow(clippy::too_many_arguments)]
fn extend_with_spectral_and_stokes(
    spatial: RecordValue,
    shape: &[usize],
    csys: &CoordinateSystem,
    csys_record: &RecordValue,
    range: Option<&str>,
    corr: Option<&str>,
    restfreq_hz: Option<f64>,
    veltype: DopplerRef,
) -> Result<RecordValue, ImageError> {
    let spec_axis = find_pixel_axis(csys, CoordinateType::Spectral);
    let stokes_axis = find_pixel_axis(csys, CoordinateType::Stokes);
    let world_units = csys.world_axis_units();

    let spec_bounds = match range {
        Some(range_spec) => {
            let axis = spec_axis.ok_or_else(|| {
                ImageError::InvalidMetadata(
                    "CRTF range= requires a spectral axis on the image".into(),
                )
            })?;
            let [c0, c1] = parse_spectral_range_endpoints(
                range_spec,
                csys,
                axis,
                shape[axis],
                restfreq_hz.map(|rf| (rf, veltype)),
            )?;
            Some((axis, [c0, c1]))
        }
        None => None,
    };

    let stokes_runs = match corr {
        Some(corr_spec) => {
            let axis = stokes_axis.ok_or_else(|| {
                ImageError::InvalidMetadata("CRTF corr= requires a Stokes axis on the image".into())
            })?;
            let list_inner = corr_spec
                .trim()
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(corr_spec);
            let indices = parse_stokes_indices(csys, axis, shape[axis], list_inner)?;
            Some((axis, coalesce_contiguous(&indices)))
        }
        None => None,
    };

    if spec_bounds.is_none() && stokes_runs.is_none() {
        return Ok(spatial);
    }

    let ndim = csys.n_pixel_axes();
    let build_ext_box =
        |stokes_pair: Option<(usize, [usize; 2])>| -> Result<RecordValue, ImageError> {
            let mut ext_axes = Vec::new();
            let mut blc_pix = vec![0.0; ndim];
            let mut trc_pix = vec![0.0; ndim];
            if let Some((ax, [c0, c1])) = spec_bounds {
                ext_axes.push(ax);
                blc_pix[ax] = c0 as f64;
                trc_pix[ax] = c1 as f64;
            }
            if let Some((ax, [s0, s1])) = stokes_pair {
                ext_axes.push(ax);
                blc_pix[ax] = s0 as f64;
                trc_pix[ax] = s1 as f64;
            }
            ext_axes.sort_unstable();
            let blc_world = csys.to_world(&blc_pix)?;
            let trc_world = csys.to_world(&trc_pix)?;
            let corner = |world: &[f64]| -> Result<Vec<(f64, String)>, ImageError> {
                ext_axes
                    .iter()
                    .map(|&pax| {
                        let wax = csys.pixel_axis_to_world_axis(pax).ok_or_else(|| {
                            ImageError::InvalidMetadata("extension axis has no world axis".into())
                        })?;
                        Ok((world[wax], world_units[wax].clone()))
                    })
                    .collect()
            };
            let absrel = vec![AbsRelMode::Abs as i32; ext_axes.len()];
            Ok(wc_box_record(
                &corner(&blc_world)?,
                &corner(&trc_world)?,
                &ext_axes,
                &absrel,
                csys_record,
                "",
            ))
        };

    match stokes_runs {
        None => {
            let ext = build_ext_box(None)?;
            wc_compound_record("WCExtension", &[spatial, ext], "")
        }
        Some((ax, runs)) => {
            let mut extended = Vec::with_capacity(runs.len());
            for run in runs {
                let ext = build_ext_box(Some((ax, run)))?;
                extended.push(wc_compound_record(
                    "WCExtension",
                    &[spatial.clone(), ext],
                    "",
                )?);
            }
            if extended.len() == 1 {
                Ok(extended.into_iter().next().unwrap())
            } else {
                wc_compound_record("WCUnion", &extended, "")
            }
        }
    }
}

/// Parse a CRTF `range=[lo, hi]` string into inclusive `(lo, hi)` 0-based channel indices.
///
/// Enforces CASA's CAS-4415 / CAS-4425 / CAS-8072 rules:
/// - Both endpoints must carry explicit units (`pix`, frequency, velocity, or wavelength).
/// - Out-of-order endpoints (`[59pix, 55pix]`) are ordered before clamping.
/// - Reversed spectral increments (`cdelt < 0`) are supported cleanly.
pub(crate) fn parse_spectral_range_endpoints(
    range_text: &str,
    csys: &CoordinateSystem,
    spec_axis: usize,
    nchan: usize,
    override_vel: Option<(f64, DopplerRef)>,
) -> Result<[usize; 2], ImageError> {
    if nchan == 0 {
        return Err(ImageError::CasaSelection(
            "spectral axis has length 0".into(),
        ));
    }
    let inner = range_text
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| {
            ImageError::CasaSelection(format!(
                "expected [min, max] spectral range, got {range_text:?}"
            ))
        })?;
    let parts = split_top_level(inner, ',');
    if parts.len() != 2 {
        return Err(ImageError::CasaSelection(format!(
            "expected [min, max] spectral range, got {range_text:?}"
        )));
    }
    let idx0 = spectral_endpoint_to_channel(parts[0], csys, spec_axis, override_vel)?;
    let idx1 = spectral_endpoint_to_channel(parts[1], csys, spec_axis, override_vel)?;
    if !idx0.is_finite() || !idx1.is_finite() {
        return Err(ImageError::CasaSelection(format!(
            "non-finite spectral range {range_text:?}"
        )));
    }
    let lo_f = idx0.min(idx1);
    let hi_f = idx0.max(idx1);
    let max_idx = (nchan - 1) as f64;
    if hi_f < -0.5 || lo_f > max_idx + 0.5 {
        return Err(ImageError::CasaSelection(format!(
            "spectral range {range_text:?} does not intersect image channels 0..{nchan}"
        )));
    }
    let lo = (lo_f.max(0.0) + 0.5).floor().clamp(0.0, max_idx) as usize;
    let hi = (hi_f.min(max_idx) + 0.5).floor().clamp(0.0, max_idx) as usize;
    if lo > hi {
        return Err(ImageError::CasaSelection(format!(
            "spectral range {range_text:?} selects no channels"
        )));
    }
    Ok([lo, hi])
}

fn spectral_endpoint_to_channel(
    text: &str,
    csys: &CoordinateSystem,
    spec_axis: usize,
    override_vel: Option<(f64, DopplerRef)>,
) -> Result<f64, ImageError> {
    let trimmed = strip_matching_quotes(text.trim());
    if let Some(pix) = parse_crtf_pix(trimmed)? {
        return Ok(pix);
    }
    let coord_idx = csys
        .pixel_axis_owner(spec_axis)
        .map(|(idx, _)| idx)
        .ok_or_else(|| ImageError::InvalidMetadata("missing spectral coordinate owner".into()))?;
    let CoordinateModel::Spectral(spec) = csys.coordinate(coord_idx) else {
        return Err(ImageError::InvalidMetadata(
            "expected spectral coordinate".into(),
        ));
    };
    let freq_hz = if let Some(hz) = quantity_to_hz(trimmed)? {
        hz
    } else {
        let q = Quantity::read(trimmed).map_err(|err| {
            ImageError::CasaSelection(format!(
                "invalid spectral endpoint {trimmed:?} (explicit units required): {err}"
            ))
        })?;
        if q.unit().name().is_empty() {
            return Err(ImageError::CasaSelection(format!(
                "spectral range endpoint {trimmed:?} must specify units (e.g. pix, Hz, km/s)"
            )));
        }
        let m_per_s = Unit::new("m/s").expect("built-in m/s");
        let metre = Unit::new("m").expect("built-in m");
        if q.unit().conformant(&m_per_s) {
            let v_mps = q
                .get_value_in(&m_per_s)
                .map_err(|err| ImageError::CasaSelection(err.to_string()))?;
            if !v_mps.is_finite() {
                return Err(ImageError::CasaSelection(format!(
                    "non-finite velocity endpoint {trimmed:?}"
                )));
            }
            let (rf, vel_type) =
                override_vel.unwrap_or((spec.rest_frequency(), spec.velocity_convention()));
            if !rf.is_finite() || rf <= 0.0 {
                return Err(ImageError::CasaSelection(
                    "velocity spectral range requires a positive rest frequency".into(),
                ));
            }
            MDoppler::new(v_mps / 299_792_458.0, vel_type).shift_frequency_hz(rf)
        } else if q.unit().conformant(&metre) {
            let lam = q
                .get_value_in(&metre)
                .map_err(|err| ImageError::CasaSelection(err.to_string()))?;
            if !lam.is_finite() || lam <= 0.0 {
                return Err(ImageError::CasaSelection(
                    "wavelength must be positive and finite".into(),
                ));
            }
            299_792_458.0 / lam
        } else {
            return Err(ImageError::CasaSelection(format!(
                "unsupported spectral range unit in {trimmed:?}"
            )));
        }
    };
    if !freq_hz.is_finite() {
        return Err(ImageError::CasaSelection(format!(
            "non-finite spectral frequency for endpoint {trimmed:?}"
        )));
    }
    let ch = spec.to_pixel(&[freq_hz])?[0];
    if !ch.is_finite() {
        return Err(ImageError::CasaSelection(format!(
            "non-finite channel coordinate for endpoint {trimmed:?}"
        )));
    }
    Ok(ch)
}

fn apply_qualifiers(
    text: &str,
    defaults: &mut CrtfDefaults,
    line_no: usize,
) -> Result<(), ImageError> {
    for part in split_top_level(text, ',') {
        let Some((raw_key, raw_val)) = part.split_once('=') else {
            return Err(ImageError::InvalidMetadata(format!(
                "line# {line_no}: expected key=value qualifier, got {part:?}"
            )));
        };
        let key = raw_key.trim().to_ascii_lowercase();
        let val = strip_matching_quotes(raw_val.trim());
        // Catch missing comma between qualifiers (`key1=val1 key2=val2`) per CAS-8072.
        if !matches!(key.as_str(), "label" | "range" | "corr")
            && contains_unquoted_assignment(raw_val)
        {
            return Err(ImageError::InvalidMetadata(format!(
                "line# {line_no}: missing comma between CRTF qualifiers in {part:?}"
            )));
        }
        match key.as_str() {
            "coord" => {
                let frame = val.parse::<DirectionRef>().map_err(|_| {
                    ImageError::InvalidMetadata(format!(
                        "line# {line_no}: unknown CRTF direction frame {val:?}"
                    ))
                })?;
                defaults.coord = Some(frame);
            }
            "restfreq" => {
                let hz = quantity_to_hz(val)?.ok_or_else(|| {
                    ImageError::InvalidMetadata(format!(
                        "line# {line_no}: restfreq must be a frequency quantity, got {val:?}"
                    ))
                })?;
                if !hz.is_finite() || hz <= 0.0 {
                    return Err(ImageError::InvalidMetadata(format!(
                        "line# {line_no}: restfreq must be positive and finite, got {val:?}"
                    )));
                }
                defaults.restfreq_hz = Some(hz);
            }
            "veltype" => {
                defaults.veltype = match val.to_ascii_uppercase().as_str() {
                    "RADIO" => DopplerRef::RADIO,
                    "OPTICAL" | "Z" => DopplerRef::Z,
                    "TRUE" | "RELATIVISTIC" | "BETA" => DopplerRef::BETA,
                    _ => {
                        return Err(ImageError::InvalidMetadata(format!(
                            "line# {line_no}: unknown CRTF veltype {val:?}"
                        )));
                    }
                };
            }
            "range" => defaults.range = Some(raw_val.trim().to_owned()),
            "corr" => defaults.corr = Some(raw_val.trim().to_owned()),
            "frame" | "color" | "linewidth" | "linestyle" | "symsize" | "symthick" | "font"
            | "fontsize" | "fontstyle" | "fontweight" | "usetex" | "label" | "labelcolor"
            | "labelpos" | "labeloff" => {}
            _ => {
                return Err(ImageError::InvalidMetadata(format!(
                    "line# {line_no}: unknown CRTF qualifier {raw_key:?}"
                )));
            }
        }
    }
    Ok(())
}

fn contains_unquoted_assignment(raw: &str) -> bool {
    let mut in_sq = false;
    let mut in_dq = false;
    let mut bracket = 0i32;
    for ch in raw.chars() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '[' if !in_sq && !in_dq => bracket += 1,
            ']' if !in_sq && !in_dq => bracket = (bracket - 1).max(0),
            '=' if !in_sq && !in_dq && bracket == 0 => return true,
            _ => {}
        }
    }
    false
}

fn direction_plane(csys: &CoordinateSystem) -> Result<[usize; 2], ImageError> {
    if let Some(idx) = csys.find_coordinate(CoordinateType::Direction) {
        let axes = csys.coordinate_pixel_axes(idx).unwrap_or_default();
        if let [Some(lon), Some(lat)] = axes.as_slice() {
            return Ok([*lon, *lat]);
        }
    }
    if csys.n_pixel_axes() >= 2 {
        Ok([0, 1])
    } else {
        Err(ImageError::InvalidMetadata(
            "CRTF spatial regions require at least 2 pixel axes".into(),
        ))
    }
}

fn direction_info(
    csys: &CoordinateSystem,
) -> Result<(Option<&DirectionCoordinate>, DirectionRef), ImageError> {
    if let Some(idx) = csys.find_coordinate(CoordinateType::Direction)
        && let CoordinateModel::Direction(dir) = csys.coordinate(idx)
    {
        return Ok((Some(dir), dir.direction_ref()));
    }
    Ok((None, DirectionRef::J2000))
}

fn p0_str_pair(pair_text: &str) -> Result<[&str; 2], ImageError> {
    let inner = pair_text
        .trim()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or_else(|| {
            ImageError::InvalidMetadata(format!("expected [x, y] pair, got {pair_text:?}"))
        })?;
    let parts = split_top_level(inner, ',');
    if parts.len() != 2 {
        return Err(ImageError::InvalidMetadata(format!(
            "expected [x, y] pair, got {pair_text:?}"
        )));
    }
    Ok([parts[0], parts[1]])
}

fn parse_pair_raw(pair_text: &str) -> Result<([f64; 2], bool), ImageError> {
    let [a, b] = p0_str_pair(pair_text)?;
    match (parse_crtf_pix(a)?, parse_crtf_pix(b)?) {
        (Some(x), Some(y)) => Ok(([x, y], true)),
        (None, None) => Ok(([0.0, 0.0], false)),
        _ => Err(ImageError::InvalidMetadata(
            "cannot mix pix and world coordinates in a CRTF point".into(),
        )),
    }
}

fn pixel_pair_to_world_rad(
    csys: &CoordinateSystem,
    plane: [usize; 2],
    pix_xy: [f64; 2],
) -> Result<[f64; 2], ImageError> {
    let mut pix = vec![0.0; csys.n_pixel_axes()];
    pix[plane[0]] = pix_xy[0];
    pix[plane[1]] = pix_xy[1];
    let world = csys.to_world(&pix)?;
    let units = csys.world_axis_units();
    let rad = Unit::new("rad").expect("built-in rad");
    let to_rad = |pax: usize| -> Result<(f64, bool), ImageError> {
        let wax = csys
            .pixel_axis_to_world_axis(pax)
            .ok_or_else(|| ImageError::InvalidMetadata("missing world axis".into()))?;
        let unit =
            Unit::new(&units[wax]).map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        let (val, is_angular) = if unit.conformant(&rad) {
            let v = Quantity::with_unit(world[wax], unit)
                .get_value_in(&rad)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            (v, true)
        } else {
            (world[wax], false)
        };
        if !val.is_finite() {
            return Err(ImageError::InvalidMetadata(
                "non-finite world coordinate converted from CRTF pixel".into(),
            ));
        }
        Ok((val, is_angular))
    };
    let (lon, lon_is_angular) = to_rad(plane[0])?;
    let (lat, _) = to_rad(plane[1])?;
    Ok([
        if lon_is_angular {
            wrap_signed_lon_rad(lon)
        } else {
            lon
        },
        lat,
    ])
}

fn wrap_signed_lon_rad(lon: f64) -> f64 {
    let mut wrapped = lon.rem_euclid(std::f64::consts::TAU);
    if wrapped > std::f64::consts::PI {
        wrapped -= std::f64::consts::TAU;
    }
    wrapped
}

fn shift_direction_true(lon_c: f64, lat_c: f64, de: f64, dn: f64) -> [f64; 2] {
    let sep = (de.cos() * dn.cos()).clamp(-1.0, 1.0).acos();
    if sep == 0.0 {
        return [lon_c, lat_c];
    }
    let pa = de.sin().atan2(de.cos() * dn.sin());
    let (sin_d, cos_d) = sep.sin_cos();
    let (sin_lat, cos_lat) = lat_c.sin_cos();
    let lat_s = (sin_lat * cos_d + cos_lat * sin_d * pa.cos())
        .clamp(-1.0, 1.0)
        .asin();
    let lon_s = lon_c + (pa.sin() * sin_d * cos_lat).atan2(cos_d - sin_lat * lat_s.sin());
    [lon_s, lat_s]
}

fn point_in_src_or_target(
    pair_text: &str,
    csys: &CoordinateSystem,
    plane: [usize; 2],
    _src_frame: DirectionRef,
) -> Result<[f64; 2], ImageError> {
    let (pix, is_pix) = parse_pair_raw(pair_text)?;
    if is_pix {
        return pixel_pair_to_world_rad(csys, plane, pix);
    }
    let [a, b] = p0_str_pair(pair_text)?;
    Ok([parse_world_angle(a)?, parse_world_angle(b)?])
}

fn point_world_rad(
    pair_text: &str,
    csys: &CoordinateSystem,
    _dir: Option<&DirectionCoordinate>,
    src_frame: DirectionRef,
    target_frame: DirectionRef,
    plane: [usize; 2],
) -> Result<[f64; 2], ImageError> {
    let (pix, is_pix) = parse_pair_raw(pair_text)?;
    if is_pix {
        return pixel_pair_to_world_rad(csys, plane, pix);
    }
    let [a, b] = p0_str_pair(pair_text)?;
    convert_dir(
        parse_world_angle(a)?,
        parse_world_angle(b)?,
        src_frame,
        target_frame,
    )
}

fn ellipse_center_and_pa(
    center_text: &str,
    pa_text: &str,
    csys: &CoordinateSystem,
    plane: [usize; 2],
    src_frame: DirectionRef,
    target_frame: DirectionRef,
) -> Result<([f64; 2], f64), ImageError> {
    let pa_src = parse_world_angle(pa_text)?;
    let (pix, is_pix) = parse_pair_raw(center_text)?;
    if is_pix {
        return Ok((pixel_pair_to_world_rad(csys, plane, pix)?, pa_src));
    }
    let [a, b] = p0_str_pair(center_text)?;
    let (lon, lat) = (parse_world_angle(a)?, parse_world_angle(b)?);
    let center = convert_dir(lon, lat, src_frame, target_frame)?;
    if src_frame == target_frame {
        return Ok((center, pa_src));
    }
    let eps = 1e-6_f64;
    let dlat = if lat + eps < FRAC_PI_2 { eps } else { -eps };
    let north = convert_dir(lon, lat + dlat, src_frame, target_frame)?;
    let mut dl = (north[0] - center[0]).rem_euclid(std::f64::consts::TAU);
    if dl > std::f64::consts::PI {
        dl -= std::f64::consts::TAU;
    }
    let dn = north[1] - center[1];
    let de = dl * center[1].cos();
    let (de, dn) = if dlat > 0.0 { (de, dn) } else { (-de, -dn) };
    let north_pa = de.atan2(dn);
    Ok((center, pa_src + north_pa))
}

fn convert_dir(
    lon: f64,
    lat: f64,
    from: DirectionRef,
    to: DirectionRef,
) -> Result<[f64; 2], ImageError> {
    if from == to {
        return Ok([wrap_signed_lon_rad(lon), lat]);
    }
    let converted = MDirection::from_angles(lon, lat, from)
        .convert_to(to, &MeasFrame::default())
        .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?;
    let (l, b) = converted.as_angles();
    Ok([wrap_signed_lon_rad(l), b])
}

fn crtf_radius_quantity(
    text: &str,
    dir: Option<&DirectionCoordinate>,
) -> Result<(f64, String), ImageError> {
    let trimmed = strip_matching_quotes(text.trim());
    if let Some(pix) = parse_crtf_pix(trimmed)? {
        if let Some(d) = dir {
            let unit = &d.world_units()[0];
            let (_, increments) = d.reference_and_increment_in_world_units();
            let val = pix * increments[0].abs();
            if !val.is_finite() {
                return Err(ImageError::InvalidMetadata(format!(
                    "non-finite CRTF radius {text:?}"
                )));
            }
            return Ok((val, unit.clone()));
        }
        return Ok((pix, "pix".into()));
    }
    let q = Quantity::read(trimmed).map_err(|err| {
        ImageError::InvalidMetadata(format!("invalid CRTF radius {text:?}: {err}"))
    })?;
    let rad = Unit::new("rad").expect("built-in rad");
    if q.unit().name().is_empty() || !q.unit().conformant(&rad) {
        return Err(ImageError::InvalidMetadata(format!(
            "Quantity {trimmed} is not an angular measure nor is it in pixel units."
        )));
    }
    if !q.value().is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "non-finite CRTF radius {text:?}"
        )));
    }
    Ok((q.value(), q.unit().name().to_owned()))
}

fn extent_to_rad(text: &str, scale_rad_per_px: Option<f64>) -> Result<f64, ImageError> {
    let trimmed = strip_matching_quotes(text.trim());
    if let Some(pix) = parse_crtf_pix(trimmed)? {
        let scale = scale_rad_per_px.ok_or_else(|| {
            ImageError::InvalidMetadata("pixel size requires direction coordinate".into())
        })?;
        let val = pix * scale;
        if !val.is_finite() {
            return Err(ImageError::InvalidMetadata(format!(
                "non-finite CRTF extent {text:?}"
            )));
        }
        return Ok(val);
    }
    parse_world_angle(trimmed)
}

fn parse_crtf_pix(text: &str) -> Result<Option<f64>, ImageError> {
    let lower = strip_matching_quotes(text.trim()).to_ascii_lowercase();
    let Some(num) = lower.strip_suffix("pix") else {
        return Ok(None);
    };
    let val = num
        .trim()
        .parse::<f64>()
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid CRTF pixel {text:?}: {e}")))?;
    if !val.is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "non-finite CRTF pixel {text:?}"
        )));
    }
    Ok(Some(val))
}

/// Parse an angle string (`"4h46m0.5s"`, `12:30:00`, `-18.53.0`, `44d50m13s`, `1.5rad`) to radians.
pub fn parse_world_angle(text: &str) -> Result<f64, ImageError> {
    let trimmed = strip_matching_quotes(text.trim());
    if trimmed.contains(':') {
        return parse_colon_hms(trimmed);
    }
    if is_dot_dms(trimmed) {
        return parse_dot_dms(trimmed);
    }
    if let Ok(rad) = trimmed.parse::<f64>() {
        return if rad.is_finite() {
            Ok(rad)
        } else {
            Err(ImageError::InvalidMetadata(format!(
                "non-finite angle {text:?}"
            )))
        };
    }
    let q = Quantity::read(trimmed)
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid CRTF angle {text:?}: {e}")))?;
    let rad = mvangle_radians(&q)
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid CRTF angle {text:?}: {e}")))?;
    if !rad.is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "non-finite angle {text:?}"
        )));
    }
    Ok(rad)
}

fn parse_unsigned_sexagesimal_part(part: &str, label: &str, full: &str) -> Result<f64, ImageError> {
    let trimmed = part.trim();
    if trimmed.starts_with('+') || trimmed.starts_with('-') {
        return Err(ImageError::InvalidMetadata(format!(
            "unexpected sign in HMS {label} {full:?}"
        )));
    }
    let val: f64 = trimmed
        .parse()
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid HMS {label} {full:?}: {e}")))?;
    if !val.is_finite() || val < 0.0 {
        return Err(ImageError::InvalidMetadata(format!(
            "invalid HMS {label} {full:?}"
        )));
    }
    Ok(val)
}

fn parse_colon_hms(text: &str) -> Result<f64, ImageError> {
    let (sign, rest) = strip_sign(text);
    let parts: Vec<&str> = rest.split(':').collect();
    if !(2..=3).contains(&parts.len()) {
        return Err(ImageError::InvalidMetadata(format!("invalid HMS {text:?}")));
    }
    let h = parse_unsigned_sexagesimal_part(parts[0], "hours", text)?;
    let m = parse_unsigned_sexagesimal_part(parts[1], "minutes", text)?;
    let s = if parts.len() == 3 {
        parse_unsigned_sexagesimal_part(parts[2], "seconds", text)?
    } else {
        0.0
    };
    let rad = (sign * (h + m / 60.0 + s / 3600.0) * 15.0).to_radians();
    if !rad.is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "non-finite HMS {text:?}"
        )));
    }
    Ok(rad)
}

fn is_dot_dms(text: &str) -> bool {
    let (_, rest) = strip_sign(text);
    rest.matches('.').count() >= 2 && rest.chars().all(|c| c.is_ascii_digit() || c == '.')
}

fn parse_dot_dms(text: &str) -> Result<f64, ImageError> {
    let (sign, rest) = strip_sign(text);
    let parts: Vec<&str> = rest.splitn(3, '.').collect();
    let d: f64 = parts[0]
        .parse()
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid DMS deg {text:?}: {e}")))?;
    let m: f64 = parts[1]
        .parse()
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid DMS arcmin {text:?}: {e}")))?;
    let s: f64 = parts[2]
        .parse()
        .map_err(|e| ImageError::InvalidMetadata(format!("invalid DMS arcsec {text:?}: {e}")))?;
    let rad = (sign * (d + m / 60.0 + s / 3600.0)).to_radians();
    if !rad.is_finite() {
        return Err(ImageError::InvalidMetadata(format!(
            "non-finite DMS {text:?}"
        )));
    }
    Ok(rad)
}

fn strip_sign(text: &str) -> (f64, &str) {
    let t = text.trim();
    if let Some(rest) = t.strip_prefix('-') {
        (-1.0, rest.trim())
    } else if let Some(rest) = t.strip_prefix('+') {
        (1.0, rest.trim())
    } else {
        (1.0, t)
    }
}

fn strip_matching_quotes(text: &str) -> &str {
    if text.len() >= 2
        && ((text.starts_with('"') && text.ends_with('"'))
            || (text.starts_with('\'') && text.ends_with('\'')))
    {
        &text[1..text.len() - 1]
    } else {
        text
    }
}

fn strip_inline_comment(line: &str) -> &str {
    let mut in_sq = false;
    let mut in_dq = false;
    for (idx, ch) in line.char_indices() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '#' if !in_sq && !in_dq => return &line[..idx],
            _ => {}
        }
    }
    line
}

fn strip_keyword_ci<'a>(line: &'a str, kw: &str) -> Option<&'a str> {
    let prefix = line.get(..kw.len())?;
    if !prefix.eq_ignore_ascii_case(kw) {
        return None;
    }
    let rest = &line[kw.len()..];
    if rest.is_empty() || rest.starts_with(char::is_whitespace) {
        Some(rest.trim_start())
    } else {
        None
    }
}

fn split_shape_and_qualifiers(body: &str) -> (&str, &str) {
    let mut depth = 0i32;
    let mut seen_open = false;
    let mut in_sq = false;
    let mut in_dq = false;
    for (idx, ch) in body.char_indices() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '[' if !in_sq && !in_dq => {
                depth += 1;
                seen_open = true;
            }
            ']' if !in_sq && !in_dq && seen_open => {
                depth = (depth - 1).max(0);
                if depth == 0 {
                    let after = body[idx + 1..].trim_start();
                    let qualifiers = after.strip_prefix(',').unwrap_or(after).trim();
                    return (body[..=idx].trim(), qualifiers);
                }
            }
            _ => {}
        }
    }
    (body.trim(), "")
}

fn split_top_level(text: &str, sep: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut start = 0usize;
    for (idx, ch) in text.char_indices() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '[' | '(' if !in_sq && !in_dq => depth += 1,
            ']' | ')' if !in_sq && !in_dq => depth = (depth - 1).max(0),
            c if c == sep && depth == 0 && !in_sq && !in_dq => {
                let piece = text[start..idx].trim();
                if !piece.is_empty() {
                    parts.push(piece);
                }
                start = idx + ch.len_utf8();
            }
            _ => {}
        }
    }
    let tail = text[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}
