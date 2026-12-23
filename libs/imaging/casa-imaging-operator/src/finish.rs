// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parallel transform finishing and model preparation helpers for
//! [`MeasurementOperator`].

use ndarray::Array2;
use num_complex::{Complex, Complex64};

use crate::accumulator::{AccumulatorLayout, GridAccumulator, GridScalar, Mode};
use crate::backend::PreparedModelGrids;
use crate::convolution::ImageCorrection;
use crate::error::OperatorError;
use crate::fft::PlaneFft;
use crate::geometry::GridGeometry;
use crate::half_plane::{PairComponent, RealPlaneFft, crop_real_into_slice, write_shifted_real};
use crate::operator::{
    MeasurementOperator, ModelImages, ModelPlane, ModelPlanePrescale, ModelPrescale, NormalImages,
    NormalPlane, plane_prescale,
};
use crate::runner::TaskRunner;

/// Minimum grid cell count for enabling multi-threaded FFTW plans when fewer
/// independent blocks exist than available workers. Below this size, cached
/// single-threaded plans avoid owned-plan setup overhead.
const MIN_THREADED_FFT_CELLS: usize = 512 * 512;

fn fft_threads_for_blocks(shape: [usize; 2], workers: usize, blocks: usize) -> usize {
    if workers <= 1 || blocks == 0 || shape[0].saturating_mul(shape[1]) < MIN_THREADED_FFT_CELLS {
        return 1;
    }
    (workers / blocks).max(1)
}

struct ImageSpec {
    plane_local: usize,
    slot: usize,
    mode: Mode,
    term: usize,
    pol: usize,
}

struct HalfPlaneTermJob {
    plane_local: usize,
    slot: usize,
    mode: Mode,
    term: usize,
}

struct HalfPlaneLane {
    jobs: Vec<HalfPlaneTermJob>,
    results: Vec<(HalfPlaneTermJob, Vec<Array2<f32>>)>,
}

struct FullModelTask<'a, 'm, T> {
    plane: &'m ModelPlane,
    prescale: ModelPlanePrescale<'a>,
    gpol: usize,
    term: usize,
    grid: &'a mut [Complex<T>],
}

enum HalfModelTarget<'a, T> {
    Single {
        gpol: usize,
        half_grid: &'a mut [Complex<T>],
    },
    Pair {
        gpol: usize,
        half_grid_g: &'a mut [Complex<T>],
        half_grid_p: &'a mut [Complex<T>],
    },
}

struct HalfModelTask<'a, 'm, T> {
    plane: &'m ModelPlane,
    prescale: ModelPlanePrescale<'a>,
    term: usize,
    target: HalfModelTarget<'a, T>,
}

enum HalfPlaneScratch {
    Direct,
    ByRequestedPol(Vec<Vec<f64>>),
    ByGridPol(Vec<Vec<f64>>),
}

impl MeasurementOperator {
    pub(crate) fn finish_planes_with<T: GridScalar>(
        &self,
        mut acc: GridAccumulator,
        runner: &impl TaskRunner,
    ) -> Result<NormalImages, OperatorError> {
        self.inverse_fft_full_planes::<T>(&mut acc, runner)?;
        let layout = acc.layout();
        let pols = self.polarization().requested().len();
        let specs = collect_image_specs(layout, pols);
        let outputs = self.crop_and_combine_full_planes::<T>(&acc, &specs, runner)?;
        let mut planes = empty_normal_planes(layout.planes().len());
        for (spec, image) in specs.into_iter().zip(outputs) {
            let plane = &mut planes[spec.plane_local];
            plane_slot_mut(plane, spec.slot).push(image);
            plane
                .sumwt
                .push(self.plane_sumwt(&acc, spec.plane_local, spec.pol, spec.term));
        }
        Ok(normal_images(layout, pols, planes))
    }

    fn inverse_fft_full_planes<T: GridScalar>(
        &self,
        acc: &mut GridAccumulator,
        runner: &impl TaskRunner,
    ) -> Result<(), OperatorError> {
        let shape = self.geometry().grid_shape();
        let measured = self.measured_fft();
        let block_cells = acc.layout().block_cells();
        let block_count = acc.layout().blocks();
        if block_count == 0 {
            return Ok(());
        }
        let fft_threads = fft_threads_for_blocks(shape, runner.parallelism(), block_count);
        if runner.parallelism() <= 1 || block_count <= 1 {
            let mut fft = PlaneFft::<T>::with_threads(shape, measured, fft_threads)?;
            for block in T::cells_mut(acc.storage_mut()).chunks_exact_mut(block_cells) {
                fft.transform(block, true)?;
            }
            return Ok(());
        }
        let mut blocks: Vec<&mut [Complex<T>]> = T::cells_mut(acc.storage_mut())
            .chunks_exact_mut(block_cells)
            .collect();
        runner.run_mut(&mut blocks, |_, block| {
            let mut fft = PlaneFft::<T>::with_threads(shape, measured, fft_threads)?;
            fft.transform(block, true)
        })
    }

    fn crop_and_combine_full_planes<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        specs: &[ImageSpec],
        runner: &impl TaskRunner,
    ) -> Result<Vec<Array2<f32>>, OperatorError> {
        if runner.parallelism() <= 1 || specs.len() >= runner.parallelism() {
            let mut outputs: Vec<Option<Array2<f32>>> = (0..specs.len()).map(|_| None).collect();
            runner.run_mut(&mut outputs, |index, slot| {
                *slot = Some(self.crop_single_full_image::<T>(acc, &specs[index]));
                Ok::<_, OperatorError>(())
            })?;
            return Ok(outputs
                .into_iter()
                .map(|image| image.expect("every output image was built"))
                .collect());
        }
        let mut outputs = Vec::with_capacity(specs.len());
        for spec in specs {
            outputs.push(self.crop_striped_full_image::<T>(acc, spec, runner)?);
        }
        Ok(outputs)
    }

    fn crop_single_full_image<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        spec: &ImageSpec,
    ) -> Array2<f32> {
        let [width, height] = self.geometry().image().shape;
        let mut image = Array2::<f32>::zeros((height, width));
        if width > 0 && height > 0 {
            let active = active_full_blocks::<T>(self, acc, spec);
            let correct = spec.mode != Mode::Weight || self.cf().corrects_weight_image();
            let magnitude = spec.mode == Mode::Weight && self.cf().weight_image_magnitude();
            fill_full_image_rows(
                self.geometry(),
                self.cf().image_correction(),
                &active,
                correct,
                magnitude,
                0,
                image.as_slice_mut().expect("standard layout image"),
            );
        }
        image
    }

    fn crop_striped_full_image<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        spec: &ImageSpec,
        runner: &impl TaskRunner,
    ) -> Result<Array2<f32>, OperatorError> {
        let [width, height] = self.geometry().image().shape;
        let mut buf = vec![0.0_f32; width * height];
        if width > 0 && height > 0 {
            let active = active_full_blocks::<T>(self, acc, spec);
            let correction = self.cf().image_correction();
            let correct = spec.mode != Mode::Weight || self.cf().corrects_weight_image();
            let magnitude = spec.mode == Mode::Weight && self.cf().weight_image_magnitude();
            let strips = (runner.parallelism() * 4).clamp(1, height);
            let mut tasks = Vec::with_capacity(strips);
            let mut rest = buf.as_mut_slice();
            for strip in 0..strips {
                let y0 = strip * height / strips;
                let y1 = (strip + 1) * height / strips;
                let (slice, tail) = rest.split_at_mut((y1 - y0) * width);
                rest = tail;
                tasks.push((y0, slice));
            }
            debug_assert!(rest.is_empty());
            runner.run_mut(&mut tasks, |_, (y_start, out)| {
                fill_full_image_rows(
                    self.geometry(),
                    correction,
                    &active,
                    correct,
                    magnitude,
                    *y_start,
                    out,
                );
                Ok::<_, OperatorError>(())
            })?;
        }
        Ok(Array2::from_shape_vec((height, width), buf)
            .expect("buffer length matches [height, width]"))
    }

    pub(crate) fn finish_planes_half_plane_with<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        halo_x: usize,
        runner: &impl TaskRunner,
    ) -> Result<NormalImages, OperatorError> {
        let layout = acc.layout();
        let pols = self.polarization().requested().len();
        let jobs = collect_half_plane_jobs(layout);
        if jobs.is_empty() {
            let _ = RealPlaneFft::<T>::new(self.geometry().grid_shape(), self.measured_fft())?;
            return Ok(normal_images(
                layout,
                pols,
                empty_normal_planes(layout.planes().len()),
            ));
        }
        let lane_count = runner.parallelism().min(jobs.len()).max(1);
        let fft_threads = fft_threads_for_blocks(
            self.geometry().grid_shape(),
            runner.parallelism(),
            lane_count,
        );
        let chunk_size = jobs.len().div_ceil(lane_count);
        let mut iter = jobs.into_iter();
        let mut lanes: Vec<HalfPlaneLane> = (0..lane_count)
            .map(|_| {
                let jobs: Vec<_> = iter.by_ref().take(chunk_size).collect();
                let cap = jobs.len();
                HalfPlaneLane {
                    jobs,
                    results: Vec::with_capacity(cap),
                }
            })
            .filter(|lane| !lane.jobs.is_empty())
            .collect();

        if lanes.len() <= 1 {
            for lane in &mut lanes {
                self.run_half_plane_finish_lane::<T>(
                    acc,
                    halo_x,
                    fft_threads,
                    &lane.jobs,
                    &mut lane.results,
                )?;
            }
        } else {
            runner.run_mut(&mut lanes, |_, lane| {
                self.run_half_plane_finish_lane::<T>(
                    acc,
                    halo_x,
                    fft_threads,
                    &lane.jobs,
                    &mut lane.results,
                )
            })?;
        }

        let mut planes = empty_normal_planes(layout.planes().len());
        for lane in lanes {
            for (job, pol_images) in lane.results {
                let plane = &mut planes[job.plane_local];
                for (pol, image) in pol_images.into_iter().enumerate() {
                    plane_slot_mut(plane, job.slot).push(image);
                    plane
                        .sumwt
                        .push(self.plane_sumwt(acc, job.plane_local, pol, job.term));
                }
            }
        }
        Ok(normal_images(layout, pols, planes))
    }

    fn run_half_plane_finish_lane<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        halo_x: usize,
        fft_threads: usize,
        batch: &[HalfPlaneTermJob],
        results: &mut Vec<(HalfPlaneTermJob, Vec<Array2<f32>>)>,
    ) -> Result<(), OperatorError> {
        let layout = acc.layout();
        let gpols = layout.pols();
        let pols = self.polarization().requested().len();
        let [width, height] = self.geometry().image().shape;
        let image_cells = width * height;
        let mut fft = RealPlaneFft::<T>::with_threads(
            self.geometry().grid_shape(),
            self.measured_fft(),
            fft_threads,
        )?;
        let mut work = vec![Complex::<T>::default(); fft.spectrum_len()];
        let mut scratch = if gpols == 1 {
            HalfPlaneScratch::Direct
        } else if pols <= gpols {
            HalfPlaneScratch::ByRequestedPol(vec![vec![0.0_f64; image_cells]; pols])
        } else {
            HalfPlaneScratch::ByGridPol(vec![vec![0.0_f64; image_cells]; gpols])
        };
        for job in batch {
            let images = self.finish_one_half_plane_term::<T>(
                acc,
                halo_x,
                job,
                &mut fft,
                &mut work,
                &mut scratch,
            )?;
            results.push((
                HalfPlaneTermJob {
                    plane_local: job.plane_local,
                    slot: job.slot,
                    mode: job.mode,
                    term: job.term,
                },
                images,
            ));
        }
        Ok(())
    }

    fn finish_one_half_plane_term<T: GridScalar>(
        &self,
        acc: &GridAccumulator,
        halo_x: usize,
        job: &HalfPlaneTermJob,
        fft: &mut RealPlaneFft<T>,
        work: &mut [Complex<T>],
        scratch: &mut HalfPlaneScratch,
    ) -> Result<Vec<Array2<f32>>, OperatorError> {
        let gpols = acc.layout().pols();
        let pols = self.polarization().requested().len();
        let [width, height] = self.geometry().image().shape;
        let correct = job.mode != Mode::Weight || self.cf().corrects_weight_image();
        let magnitude = job.mode == Mode::Weight && self.cf().weight_image_magnitude();
        let partner = self.polarization().conj_partner().unwrap_or([0, 1, 2, 3]);
        match scratch {
            HalfPlaneScratch::Direct => {
                fft.fold_and_inverse(acc.block::<T>(job.plane_local, 0, job.term), halo_x, work)?;
                Ok(self.extract_single_gpol_half_plane(
                    work,
                    (pols, job.mode, correct, magnitude),
                    [width, height],
                ))
            }
            HalfPlaneScratch::ByRequestedPol(pol_accum) => {
                for buf in pol_accum.iter_mut() {
                    buf.fill(0.0);
                }
                for (gpol, &partner_u8) in partner.iter().enumerate().take(gpols) {
                    let p = usize::from(partner_u8);
                    if p == gpol {
                        let active = self.active_single_coeffs(pols, gpol, job.mode);
                        if active.is_empty() {
                            continue;
                        }
                        fft.fold_and_inverse(
                            acc.block::<T>(job.plane_local, gpol, job.term),
                            halo_x,
                            work,
                        )?;
                        self.accumulate_active_half_plane(work, &active, correct, pol_accum);
                    } else if gpol < p {
                        let plus_active = self.active_pair_coeffs(pols, gpol, job.mode, false);
                        let minus_active = self.active_pair_coeffs(pols, gpol, job.mode, true);
                        let block_g = acc.block::<T>(job.plane_local, gpol, job.term);
                        let block_p = acc.block::<T>(job.plane_local, p, job.term);
                        if !plus_active.is_empty() {
                            fft.fold_pair_and_inverse(
                                block_g,
                                block_p,
                                halo_x,
                                PairComponent::Plus,
                                work,
                            )?;
                            self.accumulate_active_half_plane(
                                work,
                                &plus_active,
                                correct,
                                pol_accum,
                            );
                        }
                        if !minus_active.is_empty() {
                            fft.fold_pair_and_inverse(
                                block_g,
                                block_p,
                                halo_x,
                                PairComponent::Minus,
                                work,
                            )?;
                            self.accumulate_active_half_plane(
                                work,
                                &minus_active,
                                correct,
                                pol_accum,
                            );
                        }
                    }
                }
                Ok(pol_accum
                    .iter()
                    .map(|buf| narrow_real_image(buf, [width, height], magnitude))
                    .collect())
            }
            HalfPlaneScratch::ByGridPol(gpol_images) => {
                for (gpol, &partner_u8) in partner.iter().enumerate().take(gpols) {
                    let p = usize::from(partner_u8);
                    if p == gpol {
                        fft.fold_and_inverse(
                            acc.block::<T>(job.plane_local, gpol, job.term),
                            halo_x,
                            work,
                        )?;
                        crop_real_into_slice(
                            self.geometry(),
                            self.cf().image_correction(),
                            work,
                            correct,
                            &mut gpol_images[gpol],
                        );
                    } else if gpol < p {
                        let block_g = acc.block::<T>(job.plane_local, gpol, job.term);
                        let block_p = acc.block::<T>(job.plane_local, p, job.term);
                        fft.fold_pair_and_inverse(
                            block_g,
                            block_p,
                            halo_x,
                            PairComponent::Plus,
                            work,
                        )?;
                        crop_real_into_slice(
                            self.geometry(),
                            self.cf().image_correction(),
                            work,
                            correct,
                            &mut gpol_images[gpol],
                        );
                        fft.fold_pair_and_inverse(
                            block_g,
                            block_p,
                            halo_x,
                            PairComponent::Minus,
                            work,
                        )?;
                        crop_real_into_slice(
                            self.geometry(),
                            self.cf().image_correction(),
                            work,
                            correct,
                            &mut gpol_images[p],
                        );
                    }
                }
                Ok((0..pols)
                    .map(|pol| self.requested_real_image(pol, gpol_images, job.mode))
                    .collect())
            }
        }
    }

    fn extract_single_gpol_half_plane<T: GridScalar>(
        &self,
        spectrum: &[Complex<T>],
        (pols, mode, correct, magnitude): (usize, Mode, bool, bool),
        [width, height]: [usize; 2],
    ) -> Vec<Array2<f32>> {
        let mut active = Vec::with_capacity(pols);
        for pol in 0..pols {
            let coeff = self.pol_real_coeff(pol, 0, mode);
            if coeff != 0.0 {
                active.push((pol, coeff));
            }
        }
        let mut outputs: Vec<Array2<f32>> =
            (0..pols).map(|_| Array2::zeros((height, width))).collect();
        if active.is_empty() || width == 0 || height == 0 {
            return outputs;
        }
        let mut out_slices: Vec<&mut [f32]> = outputs
            .iter_mut()
            .map(|img| img.as_slice_mut().expect("standard layout image"))
            .collect();
        let geometry = self.geometry();
        let [nx, ny] = geometry.grid_shape();
        let (cx, cy) = (nx / 2, ny / 2);
        let spec_nx = cx + 1;
        let [ix, iy] = geometry.image_origin();
        let correction = self.cf().image_correction();
        for y in 0..height {
            let gy = iy + y;
            let m = if gy < cy { gy + cy } else { gy - cy };
            let row = &spectrum[m * spec_nx..][..spec_nx];
            let dst_row_offset = y * width;
            for x in 0..width {
                let gx = ix + x;
                let l = if gx < cx { gx + cx } else { gx - cx };
                let cell = row[l >> 1];
                let raw = if (l & 1) == 0 { cell.re } else { cell.im }.into_f64();
                let factor = if correct { correction.at(gx, gy) } else { 1.0 };
                let cropped = raw * factor;
                for &(pol, coeff) in &active {
                    let value = 0.0_f64 + coeff * cropped;
                    out_slices[pol][dst_row_offset + x] =
                        if magnitude { value.abs() } else { value } as f32;
                }
            }
        }
        outputs
    }

    fn active_single_coeffs(&self, pols: usize, gpol: usize, mode: Mode) -> Vec<(usize, f64)> {
        let mut active = Vec::with_capacity(pols);
        for pol in 0..pols {
            let coeff = self.pol_real_coeff(pol, gpol, mode);
            if coeff != 0.0 {
                active.push((pol, coeff));
            }
        }
        active
    }

    fn active_pair_coeffs(
        &self,
        pols: usize,
        gpol: usize,
        mode: Mode,
        minus: bool,
    ) -> Vec<(usize, f64)> {
        let mut active = Vec::with_capacity(pols);
        for pol in 0..pols {
            let coeff = match mode {
                Mode::Data => self.polarization().to_requested(pol, gpol),
                Mode::Psf | Mode::Weight => self.polarization().to_requested_psf(pol, gpol),
            };
            let weight = if minus {
                -2.0 * coeff.im
            } else {
                2.0 * coeff.re
            };
            if weight != 0.0 {
                active.push((pol, weight));
            }
        }
        active
    }

    fn accumulate_active_half_plane<T: GridScalar>(
        &self,
        spectrum: &[Complex<T>],
        active: &[(usize, f64)],
        correct: bool,
        pol_accum: &mut [Vec<f64>],
    ) {
        if active.is_empty() {
            return;
        }
        let geometry = self.geometry();
        let [nx, ny] = geometry.grid_shape();
        let (cx, cy) = (nx / 2, ny / 2);
        let spec_nx = cx + 1;
        let [ix, iy] = geometry.image_origin();
        let [width, height] = geometry.image().shape;
        let correction = self.cf().image_correction();
        for y in 0..height {
            let gy = iy + y;
            let m = if gy < cy { gy + cy } else { gy - cy };
            let row = &spectrum[m * spec_nx..][..spec_nx];
            let dst_row_offset = y * width;
            for x in 0..width {
                let gx = ix + x;
                let l = if gx < cx { gx + cx } else { gx - cx };
                let cell = row[l >> 1];
                let raw = if (l & 1) == 0 { cell.re } else { cell.im }.into_f64();
                let factor = if correct { correction.at(gx, gy) } else { 1.0 };
                let cropped = raw * factor;
                for &(pol, coeff) in active {
                    pol_accum[pol][dst_row_offset + x] += coeff * cropped;
                }
            }
        }
    }

    fn pol_real_coeff(&self, pol: usize, gpol: usize, mode: Mode) -> f64 {
        let coeff = match mode {
            Mode::Data => self.polarization().to_requested(pol, gpol),
            Mode::Psf | Mode::Weight => self.polarization().to_requested_psf(pol, gpol),
        };
        coeff.re
    }

    pub(crate) fn prepare_model_with_correction_and_runner(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        correction: &ImageCorrection,
        runner: &impl TaskRunner,
    ) -> Result<PreparedModelGrids, OperatorError> {
        let planes = self.validate_model_inputs(model, prescale, correction)?;
        let grid_pols = self.polarization().grid_pols();
        for (index, plane) in model.planes.iter().enumerate() {
            let factor = plane_prescale(prescale, index, grid_pols);
            self.validate_plane_inputs(plane, factor)?;
        }
        let mut grids = self.empty_model_grids(crate::accumulator::PlaneRange::new(
            model.first_plane,
            planes,
        ))?;
        let terms = grids.layout().terms();
        let block_cells = grids.layout().block_cells();
        match self.precision() {
            crate::accumulator::GridPrecision::F32 => {
                self.prepare_full_model_typed::<f32>(
                    model,
                    prescale,
                    correction,
                    (terms, block_cells),
                    &mut grids,
                    runner,
                )?;
            }
            crate::accumulator::GridPrecision::F64 => {
                self.prepare_full_model_typed::<f64>(
                    model,
                    prescale,
                    correction,
                    (terms, block_cells),
                    &mut grids,
                    runner,
                )?;
            }
        }
        Ok(grids)
    }

    fn prepare_full_model_typed<T: GridScalar>(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        correction: &ImageCorrection,
        (terms, block_cells): (usize, usize),
        grids: &mut PreparedModelGrids,
        runner: &impl TaskRunner,
    ) -> Result<(), OperatorError> {
        let grid_pols = self.polarization().grid_pols();
        let shape = self.geometry().grid_shape();
        let measured = self.measured_fft();
        let per_plane = grid_pols * terms * block_cells;
        let cells = grids.cells_mut::<T>();
        let mut tasks = Vec::with_capacity(model.planes.len() * grid_pols * terms);
        for (index, plane_cells) in cells.chunks_exact_mut(per_plane).enumerate() {
            let plane = &model.planes[index];
            let factor = plane_prescale(prescale, index, grid_pols);
            for (block_index, grid) in plane_cells.chunks_exact_mut(block_cells).enumerate() {
                tasks.push(FullModelTask {
                    plane,
                    prescale: factor,
                    gpol: block_index / terms,
                    term: block_index % terms,
                    grid,
                });
            }
        }
        let fft_threads = fft_threads_for_blocks(shape, runner.parallelism(), tasks.len());
        if runner.parallelism() <= 1 || tasks.len() <= 1 {
            let mut fft = PlaneFft::<T>::with_threads(shape, measured, fft_threads)?;
            for task in tasks {
                self.fill_full_model_block(
                    &mut fft,
                    task.plane,
                    task.prescale,
                    correction,
                    task.gpol,
                    task.term,
                    task.grid,
                    false,
                )?;
            }
            return Ok(());
        }
        runner.run_mut(&mut tasks, |_, task| {
            let mut fft = PlaneFft::<T>::with_threads(shape, measured, fft_threads)?;
            self.fill_full_model_block(
                &mut fft,
                task.plane,
                task.prescale,
                correction,
                task.gpol,
                task.term,
                task.grid,
                false,
            )
        })
    }

    pub(crate) fn prepare_model_half_plane_with_runner(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        runner: &impl TaskRunner,
    ) -> Result<PreparedModelGrids, OperatorError> {
        if !self.supports_half_plane(crate::accumulator::ModeSet::DATA) {
            return Err(OperatorError::ModelShape {
                reason: "operator does not support half-plane model grids",
            });
        }
        let correction = self.cf().image_correction();
        let planes = self.validate_model_inputs(model, prescale, correction)?;
        let grid_pols = self.polarization().grid_pols();
        for (index, plane) in model.planes.iter().enumerate() {
            let factor = plane_prescale(prescale, index, grid_pols);
            self.validate_plane_inputs(plane, factor)?;
            self.validate_half_plane_prescale(factor)?;
        }
        let mut grids = self.empty_model_grids_half_plane(crate::accumulator::PlaneRange::new(
            model.first_plane,
            planes,
        ))?;
        let terms = grids.layout().terms();
        let block_cells = grids.layout().block_cells();
        let halo_x = usize::from(self.cf().max_half_support()[0]);
        match self.precision() {
            crate::accumulator::GridPrecision::F32 => {
                self.prepare_half_model_typed::<f32>(
                    model,
                    prescale,
                    correction,
                    (terms, block_cells, halo_x),
                    &mut grids,
                    runner,
                )?;
            }
            crate::accumulator::GridPrecision::F64 => {
                self.prepare_half_model_typed::<f64>(
                    model,
                    prescale,
                    correction,
                    (terms, block_cells, halo_x),
                    &mut grids,
                    runner,
                )?;
            }
        }
        Ok(grids)
    }

    fn prepare_half_model_typed<T: GridScalar>(
        &self,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        correction: &ImageCorrection,
        (terms, block_cells, halo_x): (usize, usize, usize),
        grids: &mut PreparedModelGrids,
        runner: &impl TaskRunner,
    ) -> Result<(), OperatorError> {
        let grid_pols = self.polarization().grid_pols();
        let partner = self.polarization().conj_partner().unwrap_or([0, 1, 2, 3]);
        let shape = self.geometry().grid_shape();
        let measured = self.measured_fft();
        let per_plane = grid_pols * terms * block_cells;
        let cells = grids.cells_mut::<T>();
        let mut tasks = Vec::with_capacity(model.planes.len() * grid_pols * terms);
        for (index, plane_cells) in cells.chunks_exact_mut(per_plane).enumerate() {
            let plane = &model.planes[index];
            let factor = plane_prescale(prescale, index, grid_pols);
            let mut blocks: Vec<Option<&mut [Complex<T>]>> = plane_cells
                .chunks_exact_mut(block_cells)
                .map(Some)
                .collect();
            for term in 0..terms {
                for gpol in 0..grid_pols {
                    let p = usize::from(partner[gpol]);
                    if p == gpol {
                        let half_grid = blocks[gpol * terms + term]
                            .take()
                            .expect("single half-plane model block");
                        tasks.push(HalfModelTask {
                            plane,
                            prescale: factor,
                            term,
                            target: HalfModelTarget::Single { gpol, half_grid },
                        });
                    } else if gpol < p {
                        let half_grid_g = blocks[gpol * terms + term]
                            .take()
                            .expect("pair g half-plane model block");
                        let half_grid_p = blocks[p * terms + term]
                            .take()
                            .expect("pair p half-plane model block");
                        tasks.push(HalfModelTask {
                            plane,
                            prescale: factor,
                            term,
                            target: HalfModelTarget::Pair {
                                gpol,
                                half_grid_g,
                                half_grid_p,
                            },
                        });
                    }
                }
            }
        }
        let lane_count = runner.parallelism().min(tasks.len()).max(1);
        let fft_threads = fft_threads_for_blocks(shape, runner.parallelism(), lane_count);
        if runner.parallelism() <= 1 || tasks.len() <= 1 {
            return self.run_half_model_lane(
                shape,
                measured,
                fft_threads,
                correction,
                halo_x,
                &mut tasks,
            );
        }
        let chunk_size = tasks.len().div_ceil(lane_count);
        let mut iter = tasks.into_iter();
        let mut lanes: Vec<Vec<HalfModelTask<'_, '_, T>>> = (0..lane_count)
            .map(|_| iter.by_ref().take(chunk_size).collect())
            .filter(|batch: &Vec<_>| !batch.is_empty())
            .collect();
        runner.run_mut(&mut lanes, |_, batch| {
            self.run_half_model_lane(shape, measured, fft_threads, correction, halo_x, batch)
        })
    }

    fn run_half_model_lane<T: GridScalar>(
        &self,
        shape: [usize; 2],
        measured: bool,
        fft_threads: usize,
        correction: &ImageCorrection,
        halo_x: usize,
        batch: &mut [HalfModelTask<'_, '_, T>],
    ) -> Result<(), OperatorError> {
        let mut fft = RealPlaneFft::<T>::with_threads(shape, measured, fft_threads)?;
        let mut work = vec![Complex::<T>::default(); fft.spectrum_len()];
        let has_pair = batch
            .iter()
            .any(|task| matches!(task.target, HalfModelTarget::Pair { .. }));
        let mut work_im = if has_pair {
            vec![Complex::<T>::default(); fft.spectrum_len()]
        } else {
            Vec::new()
        };
        for task in batch.iter_mut() {
            match &mut task.target {
                HalfModelTarget::Single { gpol, half_grid } => {
                    self.fill_half_model_block(
                        &mut fft,
                        &mut work,
                        task.plane,
                        task.prescale,
                        correction,
                        (*gpol, task.term),
                        half_grid,
                        halo_x,
                    )?;
                }
                HalfModelTarget::Pair {
                    gpol,
                    half_grid_g,
                    half_grid_p,
                } => {
                    self.fill_half_model_pair(
                        &mut fft,
                        &mut work,
                        &mut work_im,
                        task.plane,
                        task.prescale,
                        correction,
                        (*gpol, task.term),
                        half_grid_g,
                        half_grid_p,
                        halo_x,
                    )?;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_full_model_block<T: GridScalar>(
        &self,
        fft: &mut PlaneFft<T>,
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        correction: &ImageCorrection,
        gpol: usize,
        term: usize,
        grid: &mut [Complex<T>],
        clear: bool,
    ) -> Result<(), OperatorError> {
        let [nx, _] = self.geometry().grid_shape();
        let [ix, iy] = self.geometry().image_origin();
        let image_shape = self.geometry().image().shape;
        let requested = self.polarization().requested().len();
        let factor = match prescale {
            ModelPlanePrescale::Shared(factor) => factor,
            ModelPlanePrescale::ByGridPol(factors) => Some(&factors[gpol]),
        };
        if clear {
            grid.fill(Complex::default());
        }
        for y in 0..image_shape[1] {
            for x in 0..image_shape[0] {
                let mut value = Complex64::default();
                for pol in 0..requested {
                    let coefficient = self.polarization().from_requested(gpol, pol);
                    if coefficient != Complex64::default() {
                        value +=
                            coefficient * f64::from(plane.images[term * requested + pol][(y, x)]);
                    }
                }
                if let Some(factor) = factor {
                    value *= f64::from(factor[(y, x)]);
                }
                value *= correction.model_at(ix + x, iy + y);
                grid[(iy + y) * nx + ix + x] =
                    Complex::new(T::from_f64(value.re), T::from_f64(value.im));
            }
        }
        fft.transform(grid, false)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_half_model_block<T: GridScalar>(
        &self,
        fft: &mut RealPlaneFft<T>,
        work: &mut [Complex<T>],
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        correction: &ImageCorrection,
        (gpol, term): (usize, usize),
        half_grid: &mut [Complex<T>],
        halo_x: usize,
    ) -> Result<(), OperatorError> {
        let shape = self.geometry().grid_shape();
        let [ix, iy] = self.geometry().image_origin();
        let image_shape = self.geometry().image().shape;
        let requested = self.polarization().requested().len();
        let factor = match prescale {
            ModelPlanePrescale::Shared(factor) => factor,
            ModelPlanePrescale::ByGridPol(factors) => Some(&factors[gpol]),
        };
        work.fill(Complex::default());
        for y in 0..image_shape[1] {
            for x in 0..image_shape[0] {
                let mut value = 0.0_f64;
                for pol in 0..requested {
                    let coefficient = self.polarization().from_requested(gpol, pol).re;
                    if coefficient != 0.0 {
                        value +=
                            coefficient * f64::from(plane.images[term * requested + pol][(y, x)]);
                    }
                }
                if let Some(factor) = factor {
                    value *= f64::from(factor[(y, x)]);
                }
                value *= correction.model_at(ix + x, iy + y);
                write_shifted_real(shape, work, ix + x, iy + y, T::from_f64(value));
            }
        }
        fft.forward_into_half_plane(work, half_grid, halo_x)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_half_model_pair<T: GridScalar>(
        &self,
        fft: &mut RealPlaneFft<T>,
        work_re: &mut [Complex<T>],
        work_im: &mut [Complex<T>],
        plane: &ModelPlane,
        prescale: ModelPlanePrescale<'_>,
        correction: &ImageCorrection,
        (gpol, term): (usize, usize),
        half_grid_g: &mut [Complex<T>],
        half_grid_p: &mut [Complex<T>],
        halo_x: usize,
    ) -> Result<(), OperatorError> {
        let shape = self.geometry().grid_shape();
        let [ix, iy] = self.geometry().image_origin();
        let image_shape = self.geometry().image().shape;
        let requested = self.polarization().requested().len();
        let factor = match prescale {
            ModelPlanePrescale::Shared(factor) => factor,
            ModelPlanePrescale::ByGridPol(factors) => Some(&factors[gpol]),
        };
        work_re.fill(Complex::default());
        work_im.fill(Complex::default());
        for y in 0..image_shape[1] {
            for x in 0..image_shape[0] {
                let mut value_re = 0.0_f64;
                let mut value_im = 0.0_f64;
                for pol in 0..requested {
                    let coefficient = self.polarization().from_requested(gpol, pol);
                    if coefficient != Complex64::default() {
                        let sample = f64::from(plane.images[term * requested + pol][(y, x)]);
                        value_re += coefficient.re * sample;
                        value_im += coefficient.im * sample;
                    }
                }
                let scale = factor.map_or(1.0, |f| f64::from(f[(y, x)]))
                    * correction.model_at(ix + x, iy + y);
                write_shifted_real(
                    shape,
                    work_re,
                    ix + x,
                    iy + y,
                    T::from_f64(value_re * scale),
                );
                write_shifted_real(
                    shape,
                    work_im,
                    ix + x,
                    iy + y,
                    T::from_f64(value_im * scale),
                );
            }
        }
        fft.forward_pair_into_half_plane(work_re, work_im, half_grid_g, half_grid_p, halo_x)?;
        Ok(())
    }
}

fn collect_image_specs(layout: &AccumulatorLayout, pols: usize) -> Vec<ImageSpec> {
    let mut specs = Vec::with_capacity(layout.planes().len() * layout.terms() * pols);
    for plane_local in 0..layout.planes().len() {
        for (slot, mode) in [Mode::Data, Mode::Psf, Mode::Weight]
            .into_iter()
            .enumerate()
        {
            let Some(terms) = layout.term_range(mode) else {
                continue;
            };
            for term in terms {
                for pol in 0..pols {
                    specs.push(ImageSpec {
                        plane_local,
                        slot,
                        mode,
                        term,
                        pol,
                    });
                }
            }
        }
    }
    specs
}

fn collect_half_plane_jobs(layout: &AccumulatorLayout) -> Vec<HalfPlaneTermJob> {
    let mut jobs = Vec::with_capacity(layout.planes().len() * layout.terms());
    for plane_local in 0..layout.planes().len() {
        for (slot, mode) in [Mode::Data, Mode::Psf, Mode::Weight]
            .into_iter()
            .enumerate()
        {
            let Some(terms) = layout.term_range(mode) else {
                continue;
            };
            for term in terms {
                jobs.push(HalfPlaneTermJob {
                    plane_local,
                    slot,
                    mode,
                    term,
                });
            }
        }
    }
    jobs
}

fn active_full_blocks<'a, T: GridScalar>(
    operator: &MeasurementOperator,
    acc: &'a GridAccumulator,
    spec: &ImageSpec,
) -> Vec<(Complex64, &'a [Complex<T>])> {
    let gpols = acc.layout().pols();
    let mut active = Vec::with_capacity(gpols);
    for gpol in 0..gpols {
        let coefficient = match spec.mode {
            Mode::Data => operator.polarization().to_requested(spec.pol, gpol),
            Mode::Psf | Mode::Weight => operator.polarization().to_requested_psf(spec.pol, gpol),
        };
        if coefficient != Complex64::default() {
            active.push((
                coefficient,
                acc.block::<T>(spec.plane_local, gpol, spec.term),
            ));
        }
    }
    active
}

fn fill_full_image_rows<T: GridScalar>(
    geometry: &GridGeometry,
    correction: &ImageCorrection,
    active: &[(Complex64, &[Complex<T>])],
    correct: bool,
    magnitude: bool,
    y_start: usize,
    out_rows: &mut [f32],
) {
    let [nx, _] = geometry.grid_shape();
    let [ix, iy] = geometry.image_origin();
    let [width, _] = geometry.image().shape;
    if width == 0 {
        return;
    }
    for (local_y, out_row) in out_rows.chunks_exact_mut(width).enumerate() {
        let gy = iy + y_start + local_y;
        let row_offset = gy * nx + ix;
        for (x, dst) in out_row.iter_mut().enumerate() {
            let factor = if correct {
                correction.at(ix + x, gy)
            } else {
                1.0
            };
            let cell_index = row_offset + x;
            let mut sum = Complex64::default();
            for (coeff, block) in active {
                let cell = block[cell_index];
                let corrected =
                    Complex64::new(cell.re.into_f64() * factor, cell.im.into_f64() * factor);
                sum += coeff * corrected;
            }
            *dst = if magnitude { sum.norm() } else { sum.re } as f32;
        }
    }
}

fn narrow_real_image(buf: &[f64], [width, height]: [usize; 2], magnitude: bool) -> Array2<f32> {
    let narrowed: Vec<f32> = buf
        .iter()
        .map(|&value| if magnitude { value.abs() } else { value } as f32)
        .collect();
    Array2::from_shape_vec((height, width), narrowed)
        .expect("narrowed buffer matches [height, width]")
}

fn empty_normal_planes(count: usize) -> Vec<NormalPlane> {
    (0..count)
        .map(|_| NormalPlane {
            data: Vec::new(),
            psf: Vec::new(),
            weight: Vec::new(),
            sumwt: Vec::new(),
        })
        .collect()
}

fn plane_slot_mut(plane: &mut NormalPlane, slot: usize) -> &mut Vec<Array2<f32>> {
    match slot {
        0 => &mut plane.data,
        1 => &mut plane.psf,
        2 => &mut plane.weight,
        _ => unreachable!("valid mode slot"),
    }
}

fn normal_images(
    layout: &AccumulatorLayout,
    pols: usize,
    planes: Vec<NormalPlane>,
) -> NormalImages {
    NormalImages {
        first_plane: layout.planes().start,
        pols,
        data_terms: layout.term_range(Mode::Data).map_or(0, |terms| terms.len()),
        psf_terms: layout.term_range(Mode::Psf).map_or(0, |terms| terms.len()),
        planes,
    }
}

#[cfg(test)]
mod tests {
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;

    use super::*;
    use crate::accumulator::{GridPrecision, ModeSet, PlaneRange};
    use crate::geometry::{GridPadding, ImageExtent};
    use crate::operator::Basis;
    use crate::polarization::PolarizationRouting;
    use crate::spheroidal::Spheroidal;

    struct ParallelRunner(usize);

    impl TaskRunner for ParallelRunner {
        fn run_mut<T: Send, E: Send>(
            &self,
            items: &mut [T],
            op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
        ) -> Result<(), E> {
            for (index, item) in items.iter_mut().enumerate() {
                op(index, item)?;
            }
            Ok(())
        }

        fn parallelism(&self) -> usize {
            self.0
        }
    }

    #[test]
    fn fft_threads_scales_for_large_grids_with_few_blocks() {
        assert_eq!(fft_threads_for_blocks([256, 256], 4, 1), 1);
        assert_eq!(fft_threads_for_blocks([512, 512], 1, 1), 1);
        assert_eq!(fft_threads_for_blocks([512, 512], 4, 0), 1);
        assert_eq!(fft_threads_for_blocks([512, 512], 4, 1), 4);
        assert_eq!(fft_threads_for_blocks([512, 512], 4, 2), 2);
        assert_eq!(fft_threads_for_blocks([512, 512], 4, 4), 1);
        assert_eq!(fft_threads_for_blocks([512, 512], 4, 8), 1);
    }

    #[test]
    fn multi_threaded_single_block_finish_and_model_match_serial() {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [512, 512],
                increment_rad: [-1.0e-5, 1.0e-5],
                reference_pixel: [256, 256],
            },
            GridPadding::None,
        )
        .expect("geometry");
        let polarization = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("routing");
        let cf = Spheroidal::new(&geometry, &polarization);
        let operator = MeasurementOperator::new(
            geometry,
            Basis::Constant,
            polarization,
            Box::new(cf),
            GridPrecision::F32,
        );

        // Model preparation (both full-plane and half-plane) with 1 vs 4 FFT threads.
        let mut sky = Array2::<f32>::zeros((512, 512));
        sky[(256, 256)] = 1.0;
        sky[(120, 340)] = -0.75;
        sky[(400, 90)] = 0.5;
        let model = ModelImages {
            first_plane: 0,
            planes: vec![ModelPlane { images: vec![sky] }],
        };
        let full_serial = operator
            .prepare_model_with(&model, ModelPrescale::Unit, &ParallelRunner(1))
            .expect("serial full model");
        let full_threaded = operator
            .prepare_model_with(&model, ModelPrescale::Unit, &ParallelRunner(4))
            .expect("threaded full model");
        let max_full_model_diff = full_serial
            .block::<f32>(0, 0, 0)
            .iter()
            .zip(full_threaded.block::<f32>(0, 0, 0))
            .map(|(a, b)| (a - b).norm())
            .fold(0.0_f32, f32::max);
        assert!(
            max_full_model_diff < 1.0e-5,
            "full model diff={max_full_model_diff}"
        );

        let half_serial = operator
            .prepare_model_half_plane_with_runner(&model, ModelPrescale::Unit, &ParallelRunner(1))
            .expect("serial half model");
        let half_threaded = operator
            .prepare_model_half_plane_with_runner(&model, ModelPrescale::Unit, &ParallelRunner(4))
            .expect("threaded half model");
        let max_half_model_diff = half_serial
            .block::<f32>(0, 0, 0)
            .iter()
            .zip(half_threaded.block::<f32>(0, 0, 0))
            .map(|(a, b)| (a - b).norm())
            .fold(0.0_f32, f32::max);
        assert!(
            max_half_model_diff < 1.0e-5,
            "half model diff={max_half_model_diff}"
        );

        // Full-plane and half-plane inverse FFT finish with 1 vs 4 FFT threads.
        let mut acc_serial = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
        let mut acc_threaded = operator.accumulator(PlaneRange::single(0), None, ModeSet::DATA);
        for acc in [&mut acc_serial, &mut acc_threaded] {
            let cells = <f32 as GridScalar>::cells_mut(acc.storage_mut());
            cells[256 * 512 + 256] = Complex::new(2.0, 0.0);
            cells[250 * 512 + 260] = Complex::new(0.5, -0.25);
            cells[262 * 512 + 252] = Complex::new(0.5, 0.25);
        }
        let img_serial = operator
            .finish_with(acc_serial, &ParallelRunner(1))
            .expect("serial finish");
        let img_threaded = operator
            .finish_with(acc_threaded, &ParallelRunner(4))
            .expect("threaded finish");
        let max_full_diff = img_serial
            .data(0, 0, 0)
            .iter()
            .zip(img_threaded.data(0, 0, 0))
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f32, f32::max);
        assert!(max_full_diff < 1.0e-5, "full finish diff={max_full_diff}");

        let mut h_serial =
            operator.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
        let mut h_threaded =
            operator.accumulator_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
        for acc in [&mut h_serial, &mut h_threaded] {
            let cells = <f32 as GridScalar>::cells_mut(acc.storage_mut());
            cells[0] = Complex::new(1.25, -0.5);
            cells[cells.len() / 2] = Complex::new(3.0, 0.0);
        }
        let himg_serial = operator
            .finish_with(h_serial, &ParallelRunner(1))
            .expect("serial half finish");
        let himg_threaded = operator
            .finish_with(h_threaded, &ParallelRunner(4))
            .expect("threaded half finish");
        let max_half_diff = himg_serial
            .data(0, 0, 0)
            .iter()
            .zip(himg_threaded.data(0, 0, 0))
            .map(|(a, b)| (a - b).abs())
            .fold(0.0_f32, f32::max);
        assert!(max_half_diff < 1.0e-5, "half finish diff={max_half_diff}");
    }
}
