// SPDX-License-Identifier: LGPL-3.0-or-later
//! Normalization and inverse operations for PSF, weights, primary beam,
//! residual, and model image stores across single/multi-term, faceted, and
//! cube/multi-polarization grids.

use crate::normalizer::io::{
    Image, StagedImage, check_4d, check_coordinates, check_facets, check_not_symlink,
    copy_mask0_streaming, facet_slice_4d, plane_4d, product_name, put_facet_slice_4d, put_plane_4d,
    read_sumwt, same_grid_4d, term_count, uses_weight, valid_pixels_4d, write_mask0_streaming,
};
use crate::normalizer::{Operation, Parameters, Store, StoreKind};
use crate::restart::product_path;
use crate::synthesis_store::{finite, invalid, open_product};
use casa_core::ArrayD;
use casa_images::ImageError;
use casa_imaging_deconvolution::casa_divides_plane;
use casa_imaging_model::{
    PrimaryBeamValidityPolicy, ProductBlankingPolicy, ProductNormalization,
    ProductSupportComparison,
};
use casa_imaging_products::{MosaicSensitivity, ResidualFamily};

/// Fit and store the PSF beam set (on `psf` or `psf.tt0`).
pub(crate) fn fit_psf_beamset(store: &Store, cutoff: f32) -> Result<(), ImageError> {
    store.validate_config()?;
    let name = product_name(store.kind, "psf", 0);
    let path = product_path(&store.prefix, &name);
    check_not_symlink(&path)?;
    let mut image = open_product(&store.prefix, &name, true)?;
    crate::psf_fit::ensure_beam_set(&mut image, cutoff)?;
    image.save()
}

/// Dispatch one in-place normalization or inverse operation.
pub(crate) fn normalize(store: &Store, p: Parameters, op: Operation) -> Result<(), ImageError> {
    store.validate_config()?;
    match op {
        Operation::Psf => normalize_psf(store, p),
        Operation::Weight => normalize_weight(store),
        Operation::Beam => normalize_beam(store, p),
        Operation::Residual(singledish) => normalize_residual(store, p, singledish),
        Operation::Divide => normalize_model(store, p, true),
        Operation::Multiply => normalize_model(store, p, false),
    }
}

fn divide_by_scalar(data: &mut ArrayD<f32>, weight: f32) {
    if casa_divides_plane(f64::from(weight)) {
        data.mapv_inplace(|v| v / weight);
    } else {
        data.fill(0.);
    }
}

fn divide_by_sumwt(data: &mut ArrayD<f32>, sumwt: f32) {
    if sumwt != 1.0 {
        divide_by_scalar(data, sumwt);
    }
}

/// Copy facet 0 (`[0..sx, 0..sy]`) to the center of a zeroed `[nx, ny, 1, 1]`
/// plane (`SynthesisNormalizer::setPsfFromOneFacet`).
fn center_facet0(plane: &ArrayD<f32>, [nx, ny]: [usize; 2], [sx, sy]: [usize; 2]) -> ArrayD<f32> {
    let mut out = ArrayD::<f32>::zeros(ndarray::IxDyn(&[nx, ny, 1, 1]));
    let blc_x = (nx - sx) / 2;
    let blc_y = (ny - sy) / 2;
    for x in 0..sx {
        for y in 0..sy {
            out[[blc_x + x, blc_y + y, 0, 0]] = plane[[x, y, 0, 0]];
        }
    }
    out
}

fn normalize_psf(store: &Store, p: Parameters) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    let [nx, ny, npol, nchan] = store_shape;
    let facet_size = check_facets(store_shape, store.facets)?;
    let moments = term_count(store.kind, "psf");

    // Fast path for single-term unfaceted continuum PSF.
    if moments == 1 && store.facets == 1 && npol == 1 && nchan == 1 {
        let name = product_name(store.kind, "psf", 0);
        check_not_symlink(&product_path(&store.prefix, &name))?;
        let mut image = open_product(&store.prefix, &name, true)?;
        check_4d(&image, store_shape)?;
        let mut data = plane_4d(&image, nx, ny, 0, 0)?;
        let peak = valid_pixels_4d(&image, 0, 0, &data)?
            .iter()
            .copied()
            .fold(0.0_f32, f32::max);
        divide_by_scalar(&mut data, peak);
        finite(&data)?;
        crate::psf_fit::ensure_beam(&mut image, &data, p.cutoff)?;
        put_plane_4d(&mut image, &data, 0, 0)?;
        return image.save();
    }

    let mut images = Vec::with_capacity(moments);
    for term in 0..moments {
        let name = product_name(store.kind, "psf", term);
        check_not_symlink(&product_path(&store.prefix, &name))?;
        let img = open_product(&store.prefix, &name, true)?;
        check_4d(&img, store_shape)?;
        images.push(img);
    }

    // Measure peaks on psf(.tt0) (after facet-0 centering when faceted) and
    // preflight every term and plane for finiteness before mutating disk.
    let mut peaks = vec![vec![0.0_f32; nchan]; npol];
    for (pol, peak_row) in peaks.iter_mut().enumerate() {
        for (chan, peak) in peak_row.iter_mut().enumerate() {
            let raw = plane_4d(&images[0], nx, ny, pol, chan)?;
            let candidate = if store.facets > 1 {
                center_facet0(&raw, [nx, ny], facet_size)
            } else {
                raw
            };
            let valid = valid_pixels_4d(&images[0], pol, chan, &candidate)?;
            finite(&valid)?;
            *peak = valid.iter().copied().fold(0.0_f32, f32::max);
        }
    }
    for write in [false, true] {
        // Normalize highest Taylor term first down to term 0, matching CASA.
        for term in (0..moments).rev() {
            for (pol, peak_row) in peaks.iter().enumerate() {
                for (chan, &peak) in peak_row.iter().enumerate() {
                    let raw = plane_4d(&images[term], nx, ny, pol, chan)?;
                    let mut plane = if store.facets > 1 {
                        center_facet0(&raw, [nx, ny], facet_size)
                    } else {
                        raw
                    };
                    divide_by_scalar(&mut plane, peak);
                    finite(&plane)?;
                    if write {
                        put_plane_4d(&mut images[term], &plane, pol, chan)?;
                    }
                }
            }
        }
    }
    crate::psf_fit::ensure_beam_set(&mut images[0], p.cutoff)?;
    for mut img in images {
        img.save()?;
    }
    Ok(())
}

fn normalize_weight(store: &Store) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    let [nx, ny, npol, nchan] = store_shape;
    if !uses_weight(&store.prefix, store.kind, 0)? {
        return Ok(());
    }
    // CASA's SynthesisNormalizer::divideWeightBySumWt calls base
    // SIImageStore::divideWeightBySumwt(), dividing weight(.tt0) only by
    // sumwt(.tt0)[0, 0, pol, chan] (see docs/CASA (C++) bugs.md).
    let name = product_name(store.kind, "weight", 0);
    check_not_symlink(&product_path(&store.prefix, &name))?;
    let mut weight = open_product(&store.prefix, &name, true)?;
    check_4d(&weight, store_shape)?;
    let (sumwt_img, sumwt) = read_sumwt(&store.prefix, store.kind, 0, store.facets, npol, nchan)?;
    check_coordinates(&weight, &sumwt_img)?;
    drop(sumwt_img);

    if npol == 1 && nchan == 1 {
        let mut data = plane_4d(&weight, nx, ny, 0, 0)?;
        divide_by_sumwt(&mut data, sumwt[[0, 0, 0, 0]]);
        finite(&data)?;
        put_plane_4d(&mut weight, &data, 0, 0)?;
        return weight.save();
    }

    for write in [false, true] {
        for pol in 0..npol {
            for chan in 0..nchan {
                let mut data = plane_4d(&weight, nx, ny, pol, chan)?;
                divide_by_sumwt(&mut data, sumwt[[0, 0, pol, chan]]);
                finite(&data)?;
                if write {
                    put_plane_4d(&mut weight, &data, pol, chan)?;
                }
            }
        }
    }
    weight.save()
}

fn normalize_beam(store: &Store, p: Parameters) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    let [nx, ny, npol, nchan] = store_shape;
    let weighted = uses_weight(&store.prefix, store.kind, 0)?;
    let pb_name = product_name(store.kind, "pb", 0);
    let pb_path = product_path(&store.prefix, &pb_name);
    check_not_symlink(&pb_path)?;

    let sumwt_img = open_product(&store.prefix, &product_name(store.kind, "sumwt", 0), false)?;
    let weight = if weighted {
        let w = open_product(&store.prefix, &product_name(store.kind, "weight", 0), false)?;
        check_4d(&w, store_shape)?;
        check_coordinates(&w, &sumwt_img)?;
        Some(w)
    } else {
        None
    };

    let part_pb = match store.parts.first() {
        Some(part) if product_path(part, &pb_name).is_dir() => {
            let input = open_product(part, &pb_name, false)?;
            check_4d(&input, store_shape)?;
            check_coordinates(&input, &sumwt_img)?;
            Some(input)
        }
        _ => None,
    };

    let pb_exists = pb_path.is_dir();
    let mut staged = if pb_exists {
        None
    } else if let Some(ref template) = part_pb {
        Some(StagedImage::create_like(pb_path.clone(), template, false)?)
    } else if let Some(ref template) = weight {
        Some(StagedImage::create_like(pb_path.clone(), template, false)?)
    } else {
        return Err(invalid("Cannot open primary beam image"));
    };

    let mut existing = if pb_exists {
        let img = open_product(&store.prefix, &pb_name, true)?;
        check_4d(&img, store_shape)?;
        check_coordinates(&img, &sumwt_img)?;
        if let Some(ref src) = part_pb {
            same_grid_4d(&img, src)?;
        }
        if let Some(ref w) = weight {
            same_grid_4d(&img, w)?;
        }
        Some(img)
    } else {
        None
    };
    drop(sumwt_img);

    let target: &mut Image = match (&mut existing, &mut staged) {
        (Some(img), None) => img,
        (None, Some(s)) => s.image_mut(),
        _ => unreachable!("either existing or staged pb image"),
    };

    // Single-plane fast path.
    if npol == 1 && nchan == 1 {
        let mut data = match &part_pb {
            Some(src) => plane_4d(src, nx, ny, 0, 0)?,
            None => plane_4d(target, nx, ny, 0, 0)?,
        };
        normalize_beam_plane(
            &mut data,
            weight.as_ref(),
            part_pb.as_ref().unwrap_or(target),
            0,
            0,
            [nx, ny],
            p,
        )?;
        finite(&data)?;
        if target.default_mask_name().is_none() {
            target.update_generated_mask(&data.mapv(|v| v > p.limit.abs()))?;
        }
        put_plane_4d(target, &data, 0, 0)?;
        return finish_existing_or_staged(existing, staged);
    }

    // Preflight all planes before writing any pixels or mask.
    for write in [false, true] {
        for pol in 0..npol {
            for chan in 0..nchan {
                let mut data = match &part_pb {
                    Some(src) => plane_4d(src, nx, ny, pol, chan)?,
                    None => plane_4d(target, nx, ny, pol, chan)?,
                };
                let mask_src = part_pb.as_ref().unwrap_or(target);
                normalize_beam_plane(&mut data, weight.as_ref(), mask_src, pol, chan, [nx, ny], p)?;
                finite(&data)?;
                if write {
                    put_plane_4d(target, &data, pol, chan)?;
                }
            }
        }
    }
    if target.default_mask_name().is_none() {
        let limit = p.limit.abs();
        write_mask0_streaming(target, store_shape, |img, pol, chan| {
            let plane = plane_4d(img, nx, ny, pol, chan)?;
            Ok(plane.mapv(|v| v > limit))
        })?;
    }
    finish_existing_or_staged(existing, staged)
}

fn normalize_beam_plane(
    data: &mut ArrayD<f32>,
    weight: Option<&Image>,
    mask_src: &Image,
    pol: usize,
    chan: usize,
    [nx, ny]: [usize; 2],
    p: Parameters,
) -> Result<(), ImageError> {
    if let Some(w_img) = weight {
        let w = plane_4d(w_img, nx, ny, pol, chan)?;
        let values = w.iter().map(|&v| f64::from(v)).collect::<Vec<_>>();
        if MosaicSensitivity::try_new(&values)
            .map_err(invalid)?
            .is_none()
        {
            return Ok(());
        }
        let beam =
            MosaicSensitivity::primary_beam_from_weight(&w.iter().copied().collect::<Vec<_>>())
                .map_err(invalid)?;
        let limit = p.limit.abs();
        for (v, b) in data.iter_mut().zip(beam) {
            *v = if b > limit { b } else { 0.0 };
        }
    } else {
        let peak = valid_pixels_4d(mask_src, pol, chan, data)?
            .iter()
            .copied()
            .fold(f32::NEG_INFINITY, f32::max)
            .abs()
            .max(1.0);
        let limit = p.limit.abs();
        data.mapv_inplace(|v| {
            let normed = v / peak;
            if normed > limit { normed } else { 0.0 }
        });
    }
    Ok(())
}

fn finish_existing_or_staged(
    existing: Option<Image>,
    staged: Option<StagedImage>,
) -> Result<(), ImageError> {
    if let Some(mut img) = existing {
        img.save()?;
    }
    if let Some(s) = staged {
        s.publish()?;
    }
    Ok(())
}

fn normalize_residual(store: &Store, p: Parameters, singledish: bool) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    let [nx, ny, npol, nchan] = store_shape;
    let facet_size = check_facets(store_shape, store.facets)?;
    let weighted = uses_weight(&store.prefix, store.kind, 0)?;
    let (sumwt_img, sumwt) = read_sumwt(&store.prefix, store.kind, 0, store.facets, npol, nchan)?;

    let weight = if weighted {
        let w = open_product(&store.prefix, &product_name(store.kind, "weight", 0), false)?;
        check_4d(&w, store_shape)?;
        check_coordinates(&w, &sumwt_img)?;
        Some(w)
    } else {
        None
    };

    // SIImageStoreMultiTerm inherits SIImageStore::divideResidualByWeightSD,
    // which operates on term 0 alone.
    let nterms = if singledish {
        1
    } else {
        term_count(store.kind, "residual")
    };
    let mut residuals = Vec::with_capacity(nterms);
    for term in 0..nterms {
        let name = product_name(store.kind, "residual", term);
        check_not_symlink(&product_path(&store.prefix, &name))?;
        let img = open_product(&store.prefix, &name, true)?;
        check_4d(&img, store_shape)?;
        check_coordinates(&img, &sumwt_img)?;
        residuals.push(img);
    }
    drop(sumwt_img);

    let pb_for_mask = if store.facets == 1 && p.limit >= 0.0 {
        let pb_name = product_name(store.kind, "pb", 0);
        if product_path(&store.prefix, &pb_name).is_dir() {
            let pb = open_product(&store.prefix, &pb_name, false)?;
            same_grid_4d(&residuals[0], &pb)?;
            if pb.default_mask_name().as_deref() == Some("mask0") {
                Some(pb)
            } else {
                None
            }
        } else {
            None
        }
    } else {
        None
    };

    // Fast path for single-term unfaceted continuum residual.
    if nterms == 1 && store.facets == 1 && npol == 1 && nchan == 1 {
        let mut data = plane_4d(&residuals[0], nx, ny, 0, 0)?;
        if singledish {
            if let Some(ref w_img) = weight {
                let w = plane_4d(w_img, nx, ny, 0, 0)?;
                data.zip_mut_with(&w, |v, &wt| *v = if wt > 0.0 { *v / wt } else { 0.0 });
            }
        } else if let Some(ref w_img) = weight {
            let w = plane_4d(w_img, nx, ny, 0, 0)?;
            apply_weighted_residual(
                &mut data,
                &w,
                sumwt[[0, 0, 0, 0]],
                None,
                ResidualFamily::Single,
                p,
            )?;
        } else {
            divide_by_sumwt(&mut data, sumwt[[0, 0, 0, 0]]);
        }
        finite(&data)?;
        update_residual_mask(
            &mut residuals[0],
            pb_for_mask.as_ref(),
            store_shape,
            p.limit,
        )?;
        put_plane_4d(&mut residuals[0], &data, 0, 0)?;
        return residuals[0].save();
    }

    let family = match store.kind {
        StoreKind::Single => ResidualFamily::Single,
        StoreKind::MultiTerm { .. } => ResidualFamily::Taylor,
    };

    // For multi-term weighted stores, CASA computes pbmax once per facet across
    // all (pol, chan) planes (`SIImageStoreMultiTerm::getPbMax()`).
    let mt_facet_peaks =
        if !singledish && weighted && matches!(store.kind, StoreKind::MultiTerm { .. }) {
            Some(facet_weight_peaks(
                weight.as_ref().expect("weight opened"),
                store.facets,
                facet_size,
                npol,
                nchan,
            )?)
        } else {
            None
        };

    for write in [false, true] {
        for fy in 0..store.facets {
            for fx in 0..store.facets {
                let origin = [fx * facet_size[0], fy * facet_size[1]];
                let facet_idx = fy * store.facets + fx;
                for pol in 0..npol {
                    for chan in 0..nchan {
                        let w_slice = weight
                            .as_ref()
                            .map(|w| facet_slice_4d(w, origin, facet_size, pol, chan))
                            .transpose()?;
                        let sw = sumwt[[fx, fy, pol, chan]];
                        for res in &mut residuals {
                            let mut data = facet_slice_4d(res, origin, facet_size, pol, chan)?;
                            if singledish {
                                if let Some(ref w) = w_slice {
                                    data.zip_mut_with(w, |v, &wt| {
                                        *v = if wt > 0.0 { *v / wt } else { 0.0 };
                                    });
                                }
                            } else if let Some(ref w) = w_slice {
                                let peak_override = mt_facet_peaks.as_ref().map(|v| v[facet_idx]);
                                apply_weighted_residual(
                                    &mut data,
                                    w,
                                    sw,
                                    peak_override,
                                    family,
                                    p,
                                )?;
                            } else {
                                divide_by_sumwt(&mut data, sw);
                            }
                            finite(&data)?;
                            if write {
                                put_facet_slice_4d(res, &data, origin, pol, chan)?;
                            }
                        }
                    }
                }
            }
        }
    }

    if store.facets == 1 {
        for res in &mut residuals {
            update_residual_mask(res, pb_for_mask.as_ref(), store_shape, p.limit)?;
        }
    }
    for mut res in residuals {
        res.save()?;
    }
    Ok(())
}

fn update_residual_mask(
    residual: &mut Image,
    pb: Option<&Image>,
    shape: [usize; 4],
    limit: f32,
) -> Result<(), ImageError> {
    if limit >= 0.0
        && residual.default_mask_name().is_none()
        && let Some(pb) = pb
    {
        copy_mask0_streaming(pb, residual, shape)?;
    }
    if limit < 0.0 && residual.default_mask_name().as_deref() == Some("mask0") {
        residual.unset_default_mask()?;
    }
    Ok(())
}

fn normalize_model(store: &Store, p: Parameters, divide: bool) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    let [nx, ny, npol, nchan] = store_shape;
    let facet_size = check_facets(store_shape, store.facets)?;
    if !uses_weight(&store.prefix, store.kind, 0)? {
        return Ok(());
    }
    let sumwt_img = open_product(&store.prefix, &product_name(store.kind, "sumwt", 0), false)?;
    let weight = open_product(&store.prefix, &product_name(store.kind, "weight", 0), false)?;
    check_4d(&weight, store_shape)?;
    check_coordinates(&weight, &sumwt_img)?;

    let nterms = term_count(store.kind, "model");
    let mut models = Vec::with_capacity(nterms);
    for term in 0..nterms {
        let name = product_name(store.kind, "model", term);
        check_not_symlink(&product_path(&store.prefix, &name))?;
        let img = open_product(&store.prefix, &name, true)?;
        check_4d(&img, store_shape)?;
        check_coordinates(&img, &sumwt_img)?;
        models.push(img);
    }
    drop(sumwt_img);

    if p.mode == ProductNormalization::FlatSky {
        for mut m in models {
            m.set_units("Jy/pixel")?;
            m.save()?;
        }
        return Ok(());
    }

    // Fast path for single-term unfaceted continuum model.
    if nterms == 1 && store.facets == 1 && npol == 1 && nchan == 1 {
        let mut data = plane_4d(&models[0], nx, ny, 0, 0)?;
        let w = plane_4d(&weight, nx, ny, 0, 0)?;
        apply_weighted_model(&mut data, &w, None, divide, p)?;
        finite(&data)?;
        models[0].set_units("Jy/pixel")?;
        put_plane_4d(&mut models[0], &data, 0, 0)?;
        return models[0].save();
    }

    let mt_facet_peaks = if matches!(store.kind, StoreKind::MultiTerm { .. }) {
        Some(facet_weight_peaks(
            &weight,
            store.facets,
            facet_size,
            npol,
            nchan,
        )?)
    } else {
        None
    };

    for write in [false, true] {
        for fy in 0..store.facets {
            for fx in 0..store.facets {
                let origin = [fx * facet_size[0], fy * facet_size[1]];
                let facet_idx = fy * store.facets + fx;
                for pol in 0..npol {
                    for chan in 0..nchan {
                        let w = facet_slice_4d(&weight, origin, facet_size, pol, chan)?;
                        let peak_override = mt_facet_peaks.as_ref().map(|v| v[facet_idx]);
                        for m in &mut models {
                            let mut data = facet_slice_4d(m, origin, facet_size, pol, chan)?;
                            apply_weighted_model(&mut data, &w, peak_override, divide, p)?;
                            finite(&data)?;
                            if write {
                                put_facet_slice_4d(m, &data, origin, pol, chan)?;
                            }
                        }
                    }
                }
            }
        }
    }
    for mut m in models {
        m.set_units("Jy/pixel")?;
        m.save()?;
    }
    Ok(())
}

fn facet_weight_peaks(
    weight: &Image,
    facets: usize,
    facet_size: [usize; 2],
    npol: usize,
    nchan: usize,
) -> Result<Vec<f64>, ImageError> {
    let mut peaks = vec![0.0_f64; facets * facets];
    for fy in 0..facets {
        for fx in 0..facets {
            let origin = [fx * facet_size[0], fy * facet_size[1]];
            let mut peak = 0.0_f64;
            for pol in 0..npol {
                for chan in 0..nchan {
                    let w = facet_slice_4d(weight, origin, facet_size, pol, chan)?;
                    finite(&w)?;
                    for &v in &w {
                        peak = peak.max(f64::from(v));
                    }
                }
            }
            peaks[fy * facets + fx] = peak;
        }
    }
    Ok(peaks)
}

fn pb_policy(limit: f32) -> Result<PrimaryBeamValidityPolicy, ImageError> {
    PrimaryBeamValidityPolicy::new(
        limit.abs().max(f32::from_bits(1)),
        ProductSupportComparison::StrictlyGreater,
        ProductBlankingPolicy::Zero,
    )
    .map_err(invalid)
}

fn apply_weighted_residual(
    data: &mut ArrayD<f32>,
    weights: &ArrayD<f32>,
    sum: f32,
    peak_override: Option<f64>,
    family: ResidualFamily,
    p: Parameters,
) -> Result<(), ImageError> {
    let values = weights.iter().map(|&v| f64::from(v)).collect::<Vec<_>>();
    if let Some(peak) = peak_override {
        finite(weights)?;
        divide_by_sumwt(data, sum);
        if peak <= 0.0 {
            return Ok(());
        }
        let pb_scale = (peak as f32).sqrt();
        let pb_scale_sq = f64::from(pb_scale) * f64::from(pb_scale);
        let limit = f64::from(p.limit.abs());
        for (v, &w) in data.iter_mut().zip(weights.iter()) {
            *v = match p.mode {
                ProductNormalization::PbSquare => *v / (pb_scale * pb_scale),
                ProductNormalization::FlatNoise => {
                    let deno = w.abs().sqrt() * pb_scale;
                    if deno > (limit * pb_scale_sq) as f32 {
                        *v / deno
                    } else {
                        0.0
                    }
                }
                ProductNormalization::FlatSky => {
                    let cutoff = match family {
                        ResidualFamily::Single => limit * limit * pb_scale_sq,
                        ResidualFamily::Taylor => limit * pb_scale_sq,
                    };
                    if w > cutoff as f32 { *v / w } else { 0.0 }
                }
                ProductNormalization::UnitResponse => {
                    return Err(invalid("Unsupported unit-response normalization"));
                }
            };
        }
        return Ok(());
    }
    let Some(sensitivity) = MosaicSensitivity::try_new(&values).map_err(invalid)? else {
        divide_by_sumwt(data, sum);
        return Ok(());
    };
    let policy = pb_policy(p.limit)?;
    for (i, v) in data.iter_mut().enumerate() {
        *v = sensitivity
            .normalize_weighted_residual_sample(
                f64::from(*v),
                i,
                p.mode,
                family,
                f64::from(sum),
                policy,
            )
            .map_err(invalid)? as f32;
    }
    Ok(())
}

fn apply_weighted_model(
    data: &mut ArrayD<f32>,
    weights: &ArrayD<f32>,
    peak_override: Option<f64>,
    divide: bool,
    p: Parameters,
) -> Result<(), ImageError> {
    if let Some(peak) = peak_override {
        finite(weights)?;
        if peak <= 0.0 {
            return Ok(());
        }
        let pb_scale = (peak as f32).sqrt();
        let limit = p.limit.abs();
        for (v, &w) in data.iter_mut().zip(weights.iter()) {
            let deno = match p.mode {
                ProductNormalization::FlatNoise => w.abs().sqrt() / pb_scale,
                ProductNormalization::PbSquare => w.abs() / (pb_scale * pb_scale),
                ProductNormalization::FlatSky => continue,
                ProductNormalization::UnitResponse => {
                    return Err(invalid("Unsupported unit-response normalization"));
                }
            };
            *v = if deno > limit {
                if divide { *v / deno } else { *v * deno }
            } else {
                0.0
            };
        }
        return Ok(());
    }
    let values = weights.iter().map(|&v| f64::from(v)).collect::<Vec<_>>();
    let Some(sensitivity) = MosaicSensitivity::try_new(&values).map_err(invalid)? else {
        return Ok(());
    };
    let policy = pb_policy(p.limit)?;
    for (i, v) in data.iter_mut().enumerate() {
        let value = f64::from(*v);
        *v = if divide {
            sensitivity.apparent_to_physical(value, i, p.mode, policy)
        } else {
            sensitivity.physical_to_apparent(value, i, p.mode, policy)
        }
        .map_err(invalid)? as f32;
    }
    Ok(())
}
