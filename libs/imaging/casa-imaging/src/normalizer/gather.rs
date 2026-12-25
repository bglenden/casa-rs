// SPDX-License-Identifier: LGPL-3.0-or-later
//! Partition gather and scatter for PSF, weights, sum-of-weights, residuals,
//! models, and 4D/5D gridded weight densities.

use crate::normalizer::io::{
    Image, StagedImage, check_4d, check_coordinates, check_facets, check_not_symlink,
    density_dimensions, density_plane, plane_4d, product_name, put_density_plane, put_plane_4d,
    same_density_grid, same_grid_4d, term_count, uses_weight, valid_pixels_4d,
};
use crate::normalizer::{Gather, Store};
use crate::restart::product_path;
use crate::synthesis_density::{self, DensityInfo, DensitySum};
use crate::synthesis_store::{finite, invalid, open_product};
use casa_core::{ScalarValue, Value};
use casa_images::ImageError;
use std::path::PathBuf;

/// Combine full-size products from `store.parts` into `store.prefix`.
pub(crate) fn gather(store: &Store, what: Gather) -> Result<(), ImageError> {
    store.validate_config()?;
    match what {
        Gather::Density => gather_density(store),
        Gather::Psf => gather_images(store, true),
        Gather::Residual => gather_images(store, false),
    }
}

/// Copy `model` (all Taylor terms) or `gridwt` (4D/5D) from `store.prefix` to
/// every partition in `store.parts`.
pub(crate) fn scatter(store: &Store, density: bool) -> Result<String, ImageError> {
    store.validate_config()?;
    if density {
        scatter_density(store)
    } else {
        scatter_model(store)
    }
}

struct GatherMember {
    name: String,
    expected_shape: [usize; 4],
    is_psf: bool,
    is_sumwt: bool,
    part_mask: Option<Vec<bool>>,
    last_weighted: Option<bool>,
}

fn gather_members(
    store: &Store,
    store_shape: [usize; 4],
    do_psf: bool,
) -> Result<Vec<GatherMember>, ImageError> {
    let [_, _, npol, nchan] = store_shape;
    let sumwt_shape = [store.facets, store.facets, npol, nchan];
    let mut members = Vec::new();
    if do_psf {
        let moments = term_count(store.kind, "psf");
        for term in 0..moments {
            let weighted = store
                .parts
                .iter()
                .map(|part| uses_weight(part, store.kind, term))
                .collect::<Result<Vec<_>, _>>()?;
            members.push(GatherMember {
                name: product_name(store.kind, "psf", term),
                expected_shape: store_shape,
                is_psf: true,
                is_sumwt: false,
                part_mask: None,
                last_weighted: None,
            });
            members.push(GatherMember {
                name: product_name(store.kind, "sumwt", term),
                expected_shape: sumwt_shape,
                is_psf: false,
                is_sumwt: true,
                part_mask: None,
                last_weighted: weighted.last().copied(),
            });
            if weighted.contains(&true) {
                members.push(GatherMember {
                    name: product_name(store.kind, "weight", term),
                    expected_shape: store_shape,
                    is_psf: false,
                    is_sumwt: false,
                    part_mask: Some(weighted),
                    last_weighted: None,
                });
            }
        }
    } else {
        for term in 0..term_count(store.kind, "residual") {
            members.push(GatherMember {
                name: product_name(store.kind, "residual", term),
                expected_shape: store_shape,
                is_psf: false,
                is_sumwt: false,
                part_mask: None,
                last_weighted: None,
            });
        }
    }
    Ok(members)
}

fn active_parts<'a>(store: &'a Store, member: &GatherMember) -> Vec<&'a PathBuf> {
    store
        .parts
        .iter()
        .enumerate()
        .filter(|(i, _)| member.part_mask.as_ref().is_none_or(|mask| mask[*i]))
        .map(|(_, p)| p)
        .collect()
}

fn gather_images(store: &Store, do_psf: bool) -> Result<(), ImageError> {
    let store_shape = store.shape()?;
    if store.parts.is_empty() {
        return Ok(());
    }
    let members = gather_members(store, store_shape, do_psf)?;
    let is_single_plane = store_shape[2] == 1 && store_shape[3] == 1;
    let all_exist = members
        .iter()
        .all(|m| product_path(&store.prefix, &m.name).is_dir());

    if is_single_plane && all_exist {
        return gather_images_fast_single_plane(store, &members);
    }

    // Preflight all parts and existing outputs before writing any destination.
    for member in &members {
        validate_gather_member(store, member)?;
    }
    let mut staged_outputs = Vec::new();
    let mut existing_outputs = Vec::new();
    for member in &members {
        let target_path = product_path(&store.prefix, &member.name);
        check_not_symlink(&target_path)?;
        if target_path.is_dir() {
            existing_outputs.push((member, open_product(&store.prefix, &member.name, true)?));
        } else {
            let first = active_parts(store, member)
                .into_iter()
                .next()
                .ok_or_else(|| invalid("No active partitions to gather"))?;
            let template = open_product(first, &member.name, false)?;
            let mut staged = StagedImage::create_like(target_path, &template, member.is_sumwt)?;
            stream_gather_into(store, member, staged.image_mut())?;
            apply_sumwt_flag(member, staged.image_mut())?;
            staged_outputs.push(staged);
        }
    }
    for (member, mut output) in existing_outputs {
        stream_gather_into(store, member, &mut output)?;
        apply_sumwt_flag(member, &mut output)?;
        output.save()?;
    }
    for staged in staged_outputs {
        staged.publish()?;
    }
    Ok(())
}

/// Fast 1-pass path for existing single-plane `[nx, ny, 1, 1]` continuum stores.
fn gather_images_fast_single_plane(
    store: &Store,
    members: &[GatherMember],
) -> Result<(), ImageError> {
    let mut results = Vec::with_capacity(members.len());
    for member in members {
        let target_path = product_path(&store.prefix, &member.name);
        check_not_symlink(&target_path)?;
        let output = open_product(&store.prefix, &member.name, true)?;
        check_4d(&output, member.expected_shape)?;
        let [nx, ny, _, _] = member.expected_shape;
        let mut sum = plane_4d(&output, nx, ny, 0, 0)?;
        sum.fill(0.0);
        for part in active_parts(store, member) {
            let source = open_product(part, &member.name, false)?;
            if member.is_psf {
                check_4d(&source, member.expected_shape)?;
            } else {
                same_grid_4d(&source, &output)?;
            }
            let pixels = plane_4d(&source, nx, ny, 0, 0)?;
            sum += &pixels;
        }
        finite(&sum)?;
        results.push((member, output, sum));
    }
    for (member, mut output, sum) in results {
        apply_sumwt_flag(member, &mut output)?;
        put_plane_4d(&mut output, &sum, 0, 0)?;
        output.save()?;
    }
    Ok(())
}

fn validate_gather_member(store: &Store, member: &GatherMember) -> Result<(), ImageError> {
    let target_path = product_path(&store.prefix, &member.name);
    check_not_symlink(&target_path)?;
    let parts = active_parts(store, member);
    let first_part = parts
        .first()
        .ok_or_else(|| invalid("No active partitions to gather"))?;
    let template = if target_path.is_dir() {
        let out = open_product(&store.prefix, &member.name, false)?;
        check_4d(&out, member.expected_shape)?;
        out
    } else {
        let first = open_product(first_part, &member.name, false)?;
        check_4d(&first, member.expected_shape)?;
        first
    };
    let [nx, ny, npol, nchan] = member.expected_shape;
    for part in &parts {
        let source = open_product(part, &member.name, false)?;
        if member.is_psf {
            check_4d(&source, member.expected_shape)?;
        } else {
            same_grid_4d(&source, &template)?;
        }
    }
    // Preflight finite plane sums so a late nonfinite value never leaves
    // earlier planes or sibling members modified on disk.
    let mut sum = ndarray::ArrayD::<f32>::zeros(ndarray::IxDyn(&[nx, ny, 1, 1]));
    for pol in 0..npol {
        for chan in 0..nchan {
            sum.fill(0.0);
            for part in &parts {
                let source = open_product(part, &member.name, false)?;
                let pixels = plane_4d(&source, nx, ny, pol, chan)?;
                sum += &pixels;
            }
            finite(&sum)?;
        }
    }
    Ok(())
}

fn stream_gather_into(
    store: &Store,
    member: &GatherMember,
    output: &mut Image,
) -> Result<(), ImageError> {
    let [nx, ny, npol, nchan] = member.expected_shape;
    let parts = active_parts(store, member);
    let mut sum = ndarray::ArrayD::<f32>::zeros(ndarray::IxDyn(&[nx, ny, 1, 1]));
    for pol in 0..npol {
        for chan in 0..nchan {
            sum.fill(0.0);
            for part in &parts {
                let source = open_product(part, &member.name, false)?;
                let pixels = plane_4d(&source, nx, ny, pol, chan)?;
                sum += &pixels;
            }
            finite(&sum)?;
            put_plane_4d(output, &sum, pol, chan)?;
        }
    }
    Ok(())
}

fn apply_sumwt_flag(member: &GatherMember, output: &mut Image) -> Result<(), ImageError> {
    if member.is_sumwt
        && let Some(flag) = member.last_weighted
    {
        let mut info = output.misc_info();
        info.upsert("useweightimage", Value::Scalar(ScalarValue::Bool(flag)));
        output.set_misc_info(info)?;
    }
    Ok(())
}

fn gather_density(store: &Store) -> Result<(), ImageError> {
    let target_path = product_path(&store.prefix, "gridwt");
    check_not_symlink(&target_path)?;
    if store.parts.is_empty() {
        let existing = open_product(&store.prefix, "gridwt", false)?;
        let shape = density_dimensions(&existing)?;
        let _ = DensityInfo::read(&existing, shape[3], shape[4])?;
        return Ok(());
    }
    let full_exists = target_path.is_dir();
    let template = if full_exists {
        open_product(&store.prefix, "gridwt", false)?
    } else {
        let first_path = product_path(&store.parts[0], "gridwt");
        check_not_symlink(&first_path)?;
        open_product(&store.parts[0], "gridwt", false)?
    };
    let shape = density_dimensions(&template)?;
    let [nx, ny, _, nchan, nmaps] = shape;
    let full_meta = DensityInfo::read(&template, nchan, nmaps)?;

    // Single-plane existing destination fast path (one read pass per part).
    if full_exists && nchan == 1 && nmaps == 1 && template.ndim() == 4 {
        drop(template);
        return gather_density_fast_single(store, [nx, ny, 1, 1, 1], full_meta);
    }

    // Preflight all partitions' metadata, coordinates, shapes, and pixel sums.
    let mut preflight_sum = DensitySum::new(full_meta.clone(), nchan, nmaps)?;
    let mut part_metas = Vec::with_capacity(store.parts.len());
    for part in &store.parts {
        let part_path = product_path(part, "gridwt");
        check_not_symlink(&part_path)?;
        let source = open_product(part, "gridwt", false)?;
        same_density_grid(&source, &template)?;
        let meta = DensityInfo::read(&source, nchan, nmaps)?;
        preflight_sum.merge_part_meta(meta.as_ref())?;
        part_metas.push(meta);
    }

    if !full_exists {
        let mut staged = StagedImage::create_like(target_path, &template, true)?;
        let density_sum = stream_density_gather(
            store,
            shape,
            full_meta,
            &part_metas,
            Some(staged.image_mut()),
        )?;
        let mut info = staged.image_mut().misc_info();
        density_sum.finish(&mut info)?;
        staged.image_mut().set_misc_info(info)?;
        return staged.publish();
    }

    drop(template);
    // Preflight finite sums & combined coefficients before mutating existing file.
    let density_sum = stream_density_gather(store, shape, full_meta.clone(), &part_metas, None)?;
    let mut output = open_product(&store.prefix, "gridwt", true)?;
    let mut info = output.misc_info();
    density_sum.finish(&mut info)?;
    let _ = stream_density_gather(store, shape, full_meta, &part_metas, Some(&mut output))?;
    output.set_misc_info(info)?;
    output.save()
}

fn gather_density_fast_single(
    store: &Store,
    shape: [usize; 5],
    full_meta: Option<DensityInfo>,
) -> Result<(), ImageError> {
    let mut output = open_product(&store.prefix, "gridwt", true)?;
    let mut density_sum = DensitySum::new(full_meta, 1, 1)?;
    let mut sum = density_plane(&output, shape, 0, 0)?;
    sum.fill(0.0);
    for part in &store.parts {
        let part_path = product_path(part, "gridwt");
        check_not_symlink(&part_path)?;
        let source = open_product(part, "gridwt", false)?;
        same_density_grid(&source, &output)?;
        let meta = DensityInfo::read(&source, 1, 1)?;
        density_sum.merge_part_meta(meta.as_ref())?;
        let pixels = density_plane(&source, shape, 0, 0)?;
        density_sum.add_plane(meta.as_ref(), 0, &pixels)?;
        sum += &pixels;
    }
    finite(&sum)?;
    density_sum.add_sum_plane(0, &sum);
    let mut info = output.misc_info();
    density_sum.finish(&mut info)?;
    output.set_misc_info(info)?;
    put_density_plane(&mut output, &sum, 0, 0)?;
    output.save()
}

fn stream_density_gather(
    store: &Store,
    shape: [usize; 5],
    full_meta: Option<DensityInfo>,
    part_metas: &[Option<DensityInfo>],
    mut output: Option<&mut Image>,
) -> Result<DensitySum, ImageError> {
    let [nx, ny, _, nchan, nmaps] = shape;
    let is_5d = output.as_ref().map_or(nmaps > 1, |img| img.ndim() == 5);
    let plane_shape = if is_5d {
        vec![nx, ny, 1, 1, 1]
    } else {
        vec![nx, ny, 1, 1]
    };
    let mut density_sum = DensitySum::new(full_meta, nchan, nmaps)?;
    for meta in part_metas {
        density_sum.merge_part_meta(meta.as_ref())?;
    }
    let mut sum = ndarray::ArrayD::<f32>::zeros(ndarray::IxDyn(&plane_shape));
    for map in 0..nmaps {
        for chan in 0..nchan {
            let slot = density_sum.slot(chan, map, nchan);
            sum.fill(0.0);
            for (part, meta) in store.parts.iter().zip(part_metas) {
                let source = open_product(part, "gridwt", false)?;
                let pixels = density_plane(&source, shape, chan, map)?;
                density_sum.add_plane(meta.as_ref(), slot, &pixels)?;
                if pixels.shape() == sum.shape() {
                    sum += &pixels;
                } else {
                    for (dst, &src) in sum.iter_mut().zip(pixels.iter()) {
                        *dst += src;
                    }
                }
            }
            finite(&sum)?;
            density_sum.add_sum_plane(slot, &sum);
            if let Some(ref mut out) = output {
                put_density_plane(out, &sum, chan, map)?;
            }
        }
    }
    Ok(density_sum)
}

fn scatter_density(store: &Store) -> Result<String, ImageError> {
    if store.parts.is_empty() {
        return Ok(String::new());
    }
    let source_path = product_path(&store.prefix, "gridwt");
    check_not_symlink(&source_path)?;
    let source = open_product(&store.prefix, "gridwt", false)?;
    let shape = density_dimensions(&source)?;
    let [_, _, _, nchan, nmaps] = shape;
    let source_meta = DensityInfo::read(&source, nchan, nmaps)?;
    let checker = DensitySum::new(source_meta, nchan, nmaps)?;

    // Preflight all source planes and all partitions before writing anything.
    let mut single_plane = None;
    if nchan == 1 && nmaps == 1 {
        let plane = density_plane(&source, shape, 0, 0)?;
        synthesis_density::check_pixels(&plane)?;
        single_plane = Some(plane);
    } else {
        for map in 0..nmaps {
            for chan in 0..nchan {
                let plane = density_plane(&source, shape, chan, map)?;
                synthesis_density::check_pixels(&plane)?;
            }
        }
    }
    for part in &store.parts {
        let part_path = product_path(part, "gridwt");
        check_not_symlink(&part_path)?;
        if part_path.is_dir() {
            let dest = open_product(part, "gridwt", false)?;
            same_density_grid(&dest, &source)?;
            let meta = DensityInfo::read(&dest, nchan, nmaps)?;
            checker.check(meta.as_ref())?;
        }
    }

    // Commit to each partition (staging newly created partitions atomically).
    let mut staged_outputs = Vec::new();
    let mut existing_outputs = Vec::new();
    for part in &store.parts {
        let part_path = product_path(part, "gridwt");
        if part_path.is_dir() {
            let dest = open_product(part, "gridwt", true)?;
            existing_outputs.push(dest);
        } else {
            let mut staged = StagedImage::create_like(part_path, &source, false)?;
            copy_density_planes(&source, staged.image_mut(), shape, single_plane.as_ref())?;
            staged_outputs.push(staged);
        }
    }
    for mut dest in existing_outputs {
        copy_density_planes(&source, &mut dest, shape, single_plane.as_ref())?;
        dest.save()?;
    }
    for staged in staged_outputs {
        staged.publish()?;
    }
    Ok(source_path.display().to_string())
}

fn copy_density_planes(
    source: &Image,
    dest: &mut Image,
    shape: [usize; 5],
    cached_single: Option<&ndarray::ArrayD<f32>>,
) -> Result<(), ImageError> {
    if let Some(plane) = cached_single {
        return put_density_plane(dest, plane, 0, 0);
    }
    let [_, _, _, nchan, nmaps] = shape;
    for map in 0..nmaps {
        for chan in 0..nchan {
            let plane = density_plane(source, shape, chan, map)?;
            put_density_plane(dest, &plane, chan, map)?;
        }
    }
    Ok(())
}

fn scatter_model(store: &Store) -> Result<String, ImageError> {
    let store_shape = store.shape()?;
    if store.parts.is_empty() {
        return Ok(String::new());
    }
    let nterms = term_count(store.kind, "model");
    let [nx, ny, npol, nchan] = store_shape;
    let mut sources = Vec::with_capacity(nterms);
    let mut cached_singles = Vec::new();

    // Preflight all source model terms, planes, and every partition before writing.
    for term in 0..nterms {
        let name = product_name(store.kind, "model", term);
        let src_path = product_path(&store.prefix, &name);
        check_not_symlink(&src_path)?;
        let src = open_product(&store.prefix, &name, false)?;
        check_4d(&src, store_shape)?;
        check_facets(store_shape, store.facets)?;
        if npol == 1 && nchan == 1 {
            let raw = plane_4d(&src, nx, ny, 0, 0)?;
            let valid = valid_pixels_4d(&src, 0, 0, &raw)?;
            finite(&valid)?;
            cached_singles.push(Some(valid));
        } else {
            for pol in 0..npol {
                for chan in 0..nchan {
                    let raw = plane_4d(&src, nx, ny, pol, chan)?;
                    let valid = valid_pixels_4d(&src, pol, chan, &raw)?;
                    finite(&valid)?;
                }
            }
            cached_singles.push(None);
        }
        for part in &store.parts {
            let dst_path = product_path(part, &name);
            check_not_symlink(&dst_path)?;
            if dst_path.is_dir() {
                let dst = open_product(part, &name, false)?;
                check_4d(&dst, store_shape)?;
                check_coordinates(&dst, &src)?;
            }
        }
        sources.push((name, src));
    }

    let mut staged_outputs = Vec::new();
    let mut existing_outputs = Vec::new();
    for (term, (name, src)) in sources.iter().enumerate() {
        for part in &store.parts {
            let dst_path = product_path(part, name);
            if dst_path.is_dir() {
                existing_outputs.push((term, open_product(part, name, true)?));
            } else {
                let mut staged = StagedImage::create_like(dst_path, src, false)?;
                staged.image_mut().set_units("Jy/pixel")?;
                copy_model_planes(
                    src,
                    staged.image_mut(),
                    store_shape,
                    cached_singles[term].as_ref(),
                )?;
                staged_outputs.push(staged);
            }
        }
    }
    for (term, mut dst) in existing_outputs {
        dst.set_units("Jy/pixel")?;
        copy_model_planes(
            &sources[term].1,
            &mut dst,
            store_shape,
            cached_singles[term].as_ref(),
        )?;
        dst.save()?;
    }
    for staged in staged_outputs {
        staged.publish()?;
    }
    let first = product_name(store.kind, "model", 0);
    Ok(product_path(&store.prefix, &first).display().to_string())
}

fn copy_model_planes(
    source: &Image,
    dest: &mut Image,
    shape: [usize; 4],
    cached_single: Option<&ndarray::ArrayD<f32>>,
) -> Result<(), ImageError> {
    if let Some(plane) = cached_single {
        return put_plane_4d(dest, plane, 0, 0);
    }
    let [nx, ny, npol, nchan] = shape;
    for pol in 0..npol {
        for chan in 0..nchan {
            let raw = plane_4d(source, nx, ny, pol, chan)?;
            let valid = valid_pixels_4d(source, pol, chan, &raw)?;
            put_plane_4d(dest, &valid, pol, chan)?;
        }
    }
    Ok(())
}
