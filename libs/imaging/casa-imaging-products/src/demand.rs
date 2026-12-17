// SPDX-License-Identifier: LGPL-3.0-or-later

//! Checked array and metadata residency owned by continuum product generation.

use std::mem::size_of;

use casa_imaging_deconvolution::NormalBasis;
use casa_imaging_model::{
    CompiledProblem, ProductBeamRule, ProductPixelMask, ProductRole, ProductValidityRule,
    ReconstructionBasis, RestoringBeamPolicy,
};
use num_complex::Complex64;

use crate::{
    CasaImageWriter, ContinuumProductInputs, PlannedContinuumGeneration, ProductStoragePlan,
    ProductsError, PublishedContinuumGeneration, PublishedMember, RestoringBeam,
};

/// Checked owned-array and metadata demand for one planned continuum generation.
///
/// It describes the products' payload, validity and working arrays, and what
/// the image writer holds, so the run admits the whole phase once before
/// production starts. The generated summary's owned metadata and temporary
/// beam arrays are included; allocator bookkeeping, the borrowed plan and
/// borrowed reconstruction inputs are not charged here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContinuumGenerationDemand {
    storage_plan: ProductStoragePlan,
    algorithm_scratch_bytes: u64,
    retained_metadata_bytes: u64,
    beam_scratch_bytes: u64,
    writer_bytes: u64,
    maximum_member_payload_bytes: u64,
    maximum_member_validity_bytes: u64,
    maximum_window_payload_bytes: u64,
    maximum_window_validity_bytes: u64,
    peak_residency_bytes: u64,
}

impl ContinuumGenerationDemand {
    /// Explicit selected window bound used by this generation.
    #[must_use]
    pub const fn storage_plan(self) -> ProductStoragePlan {
        self.storage_plan
    }

    /// Largest resident numeric output window used by generation.
    #[must_use]
    pub const fn maximum_window_payload_bytes(self) -> u64 {
        self.maximum_window_payload_bytes
    }

    /// Largest resident stored-mask window.
    #[must_use]
    pub const fn maximum_window_validity_bytes(self) -> u64 {
        self.maximum_window_validity_bytes
    }

    /// Maximum product-algorithm working-array bytes retained with production.
    #[must_use]
    pub const fn algorithm_scratch_bytes(self) -> u64 {
        self.algorithm_scratch_bytes
    }

    /// Owned generation summary, member names and beam arrays.
    #[must_use]
    pub const fn retained_metadata_bytes(self) -> u64 {
        self.retained_metadata_bytes
    }

    /// Peak beam phase, including parallel input conversion, fitting and slots.
    #[must_use]
    pub const fn beam_scratch_bytes(self) -> u64 {
        self.beam_scratch_bytes
    }

    /// What the CASA image writer holds: one member's image buffers and
    /// metadata, and the staged members' records.
    #[must_use]
    pub const fn writer_bytes(self) -> u64 {
        self.writer_bytes
    }

    /// Largest single member's binary32 payload.
    #[must_use]
    pub const fn maximum_member_payload_bytes(self) -> u64 {
        self.maximum_member_payload_bytes
    }

    /// Largest single member's byte-addressed validity array.
    #[must_use]
    pub const fn maximum_member_validity_bytes(self) -> u64 {
        self.maximum_member_validity_bytes
    }

    /// Bounded owned arrays, retained metadata, temporary beam storage and
    /// the image writer: the products phase's one charge.
    #[must_use]
    pub const fn peak_residency_bytes(self) -> u64 {
        self.peak_residency_bytes
    }
}

/// The shapes a generation's demand depends on, as the run's final normal
/// state and model have them: the compiled problem fixes them before the
/// run ([`Self::of_problem`]), and the completion carries them after it
/// ([`Self::of_inputs`]).
struct Shapes<'a> {
    problem: &'a CompiledProblem,
    basis: NormalBasis,
    /// Image domains.
    domains: usize,
    /// The normal state's channel planes.
    channels: usize,
    polarizations: usize,
    /// Reconstruction-coefficient terms and normal moments.
    terms: usize,
    moments: usize,
    /// Each model domain's plane, in canonical order.
    model_planes: Vec<[usize; 2]>,
}

impl<'a> Shapes<'a> {
    fn of_inputs(inputs: &'a ContinuumProductInputs<'_>) -> Self {
        let state = inputs.normal_state();
        Self {
            problem: inputs.problem(),
            basis: state.basis(),
            domains: state.domain_count(),
            channels: state.channel_count(),
            polarizations: state.polarization_count(),
            terms: state.coefficient_term_count(),
            moments: state.normal_moment_count(),
            model_planes: inputs
                .final_model()
                .shape()
                .domains()
                .iter()
                .map(|domain| domain.pixels())
                .collect(),
        }
    }

    /// The shapes a run of `problem` completes with: the model it compiled
    /// (`ModelLifecycleContract::target`), and a normal state of one channel
    /// plane per model coefficient (one for a Taylor basis, whose terms and
    /// `2·terms − 1` moments are its own).
    fn of_problem(problem: &'a CompiledProblem) -> Self {
        let model = problem.model_lifecycle().target();
        let model_planes: Vec<[usize; 2]> = model
            .domains()
            .iter()
            .map(|domain| domain.pixels())
            .collect();
        let (basis, channels, terms, moments) = match problem.reconstruction().basis() {
            ReconstructionBasis::Taylor { terms } => (NormalBasis::Taylor, 1, terms, 2 * terms - 1),
            ReconstructionBasis::ChannelLocal { .. } => {
                (NormalBasis::ChannelLocal, model.coefficients(), 1, 1)
            }
            _ => (NormalBasis::Constant, model.coefficients(), 1, 1),
        };
        Self {
            problem,
            basis,
            domains: model_planes.len(),
            channels,
            polarizations: model.polarizations(),
            terms,
            moments,
            model_planes,
        }
    }
}

/// The largest arrays one member and one window hold.
#[derive(Default)]
struct MemberBounds {
    member_payload: u64,
    member_validity: u64,
    window_payload: u64,
    window_validity: u64,
    windows: usize,
}

impl PlannedContinuumGeneration {
    /// Derive current-catalog array and metadata demand for these inputs, the
    /// ones this plan was made from.
    ///
    /// # Errors
    ///
    /// Fails when the storage plan cannot lay out a member or a byte
    /// calculation overflows.
    pub fn demand(
        &self,
        inputs: &ContinuumProductInputs<'_>,
        storage_plan: ProductStoragePlan,
        writer: &CasaImageWriter,
    ) -> Result<ContinuumGenerationDemand, ProductsError> {
        self.demand_of(&Shapes::of_inputs(inputs), storage_plan, writer)
    }

    /// [`Self::demand`] before the run: from the shapes its problem fixes,
    /// which its completion then has, so that a run can tell before its
    /// passes whether its products fit. A plan of `problem`
    /// ([`Self::for_problem`]) gives the demand [`Self::demand`] gives once
    /// the run completes.
    ///
    /// # Errors
    ///
    /// As [`Self::demand`].
    pub fn planned_demand(
        &self,
        problem: &CompiledProblem,
        storage_plan: ProductStoragePlan,
        writer: &CasaImageWriter,
    ) -> Result<ContinuumGenerationDemand, ProductsError> {
        self.demand_of(&Shapes::of_problem(problem), storage_plan, writer)
    }

    fn demand_of(
        &self,
        shapes: &Shapes<'_>,
        storage_plan: ProductStoragePlan,
        writer: &CasaImageWriter,
    ) -> Result<ContinuumGenerationDemand, ProductsError> {
        let bounds = self.member_bounds(storage_plan)?;
        let maximum_windows = bounds.windows;
        let restores = match shapes.basis {
            NormalBasis::Taylor => {
                self.requires_beam()
                    && shapes.problem.products().restoring_beam() != RestoringBeamPolicy::None
            }
            _ => self.members().iter().any(|member| {
                matches!(
                    member.role(),
                    ProductRole::RestoredImage(_) | ProductRole::PbCorrectedImage(_)
                )
            }),
        };
        let beam_jobs = if self.requires_beam() {
            shapes
                .domains
                .checked_mul(shapes.channels)
                .and_then(|count| count.checked_mul(shapes.polarizations))
                .ok_or(ProductsError::ResourceDemandOverflow(
                    "generation beam count",
                ))?
        } else {
            0
        };
        let workers = match shapes.basis {
            NormalBasis::Taylor if cfg!(unix) && restores => storage_plan.maximum_workers(),
            NormalBasis::Taylor => 1,
            _ if cfg!(unix) && maximum_windows == 1 && restores => storage_plan.maximum_workers(),
            _ => storage_plan
                .maximum_workers()
                .min(maximum_windows.max(beam_jobs)),
        };
        let storage_plan = ProductStoragePlan::new(storage_plan.maximum_channels(), workers)?;
        let windows = shapes.channels.div_ceil(storage_plan.maximum_channels());
        let window_workers = workers.min(maximum_windows);
        let fft_threads = storage_plan.fft_threads(windows);
        let restoration_plan_bytes = if restores {
            let per_lane = shapes.model_planes.iter().fold(0_u64, |peak, &shape| {
                peak.max(casa_fft::uncached_plan_bytes(shape, fft_threads) as u64)
            });
            checked_mul(per_lane, window_workers as u64, "restoration FFT plans")?
        } else {
            0
        };
        let algorithm_scratch_bytes = checked_add(
            self.algorithm_scratch_bytes(shapes, &bounds, window_workers)?,
            restoration_plan_bytes,
            "threaded restoration FFT plan",
        )?;
        let beam_workers = if matches!(shapes.basis, NormalBasis::Taylor) {
            beam_jobs.min(1)
        } else {
            workers.min(beam_jobs)
        };
        let (retained_metadata_bytes, member_beam_bytes, beam_scratch_bytes) =
            self.metadata_demand(shapes, beam_workers)?;
        let writer_bytes =
            writer.residency_bytes(self, bounds.window_payload, bounds.window_validity)?;
        let peak_residency_bytes = if matches!(shapes.basis, NormalBasis::Taylor) {
            // The coupled family is built whole, then published member by
            // member: it peaks at the larger stage, not at their sum (#738).
            let stages = taylor_stages(shapes, beam_scratch_bytes, restoration_plan_bytes)?;
            let building = checked_add(
                stages.building,
                self.saved_mosaic_beam_read_bytes
                    .max(self.saved_residual_mask_read_bytes.unwrap_or(0)),
                "Taylor saved image mask",
            )?;
            let publishing = [
                bounds.member_payload,
                bounds.member_validity,
                bounds.window_payload,
                bounds.window_validity,
                writer_bytes,
                self.saved_residual_mask_read_bytes.unwrap_or(0),
            ]
            .into_iter()
            .try_fold(stages.retained, |sum, bytes| {
                checked_add(sum, bytes, "Taylor publication residency")
            })?;
            checked_add(
                retained_metadata_bytes,
                building.max(publishing),
                "Taylor generation residency",
            )?
        } else {
            // Fit beams, prepare each member's windows with the open writer,
            // then flush completed windows through the full writer caches (#728).
            let beam_fitting = checked_add(
                retained_metadata_bytes,
                beam_scratch_bytes,
                "product beam fitting residency",
            )?;
            let writer_open_bytes =
                writer.open_residency_bytes(self, bounds.window_payload, maximum_windows > 1)?;
            let preparing_windows = checked_add(
                checked_add(
                    retained_metadata_bytes,
                    member_beam_bytes,
                    "product preparation metadata",
                )?,
                checked_add(
                    algorithm_scratch_bytes,
                    writer_open_bytes,
                    "product preparation scratch and open writer",
                )?,
                "product window preparation residency",
            )?;
            let saved_mask = self.shared_saved_mask_bytes();
            let slots_bytes = checked_add(
                checked_mul(
                    checked_add(
                        bounds.window_payload,
                        bounds.window_validity,
                        "window slot arrays",
                    )?,
                    window_workers as u64,
                    "parallel write window slots",
                )?,
                checked_add(
                    saved_mask,
                    bytes_for::<Option<crate::ProductWindow>>(
                        window_workers,
                        "product window slots",
                    )?,
                    "saved mask and slot headers",
                )?,
                "product writing window slots",
            )?;
            let writing_windows = checked_add(
                checked_add(
                    retained_metadata_bytes,
                    member_beam_bytes,
                    "product writing metadata",
                )?,
                checked_add(
                    slots_bytes,
                    writer_bytes,
                    "product writing slots and writer",
                )?,
                "product window writing residency",
            )?;
            beam_fitting.max(preparing_windows).max(writing_windows)
        };
        Ok(ContinuumGenerationDemand {
            storage_plan,
            algorithm_scratch_bytes,
            retained_metadata_bytes,
            beam_scratch_bytes,
            writer_bytes,
            maximum_member_payload_bytes: bounds.member_payload,
            maximum_member_validity_bytes: bounds.member_validity,
            maximum_window_payload_bytes: bounds.window_payload,
            maximum_window_validity_bytes: bounds.window_validity,
            peak_residency_bytes,
        })
    }

    fn shared_saved_mask_bytes(&self) -> u64 {
        let saved_mask = self.saved_residual_mask_read_bytes.unwrap_or(0);
        match self.saved_cube_pbcor_mask {
            Some(crate::plan::SavedPbcorMask::Existing(bytes)) => saved_mask.max(bytes),
            _ => saved_mask,
        }
    }

    /// The largest member and window arrays, and the most windows a member
    /// takes.
    fn member_bounds(
        &self,
        storage_plan: ProductStoragePlan,
    ) -> Result<MemberBounds, ProductsError> {
        let mut bounds = MemberBounds {
            windows: 1,
            ..MemberBounds::default()
        };
        for member in self.members() {
            let values = member.payload_values();
            bounds.member_payload = bounds
                .member_payload
                .max(bytes_for::<f32>(values, "member payload")?);
            bounds.member_validity = bounds
                .member_validity
                .max(bytes_for::<bool>(values, "member validity")?);
            let layout = storage_plan.layout(member.axes())?;
            bounds.windows = bounds
                .windows
                .max(layout.shape()[layout.spectral_axis()].div_ceil(layout.maximum_channels()));
            let window_values = layout.maximum_values();
            bounds.window_payload = bounds
                .window_payload
                .max(bytes_for::<f32>(window_values, "product window payload")?);
            bounds.window_validity = bounds
                .window_validity
                .max(bytes_for::<bool>(window_values, "product window validity")?);
        }
        Ok(bounds)
    }

    /// The products' working arrays: the algorithm's scratch and an active
    /// window per lane.
    fn algorithm_scratch_bytes(
        &self,
        shapes: &Shapes<'_>,
        bounds: &MemberBounds,
        window_workers: usize,
    ) -> Result<u64, ProductsError> {
        let taylor = matches!(shapes.basis, NormalBasis::Taylor);
        let mut bytes = if taylor {
            checked_add(
                taylor_scratch_bytes(shapes)?,
                checked_add(
                    bounds.member_payload,
                    bounds.member_validity,
                    "coupled member arrays",
                )?,
                "coupled member production scratch",
            )?
        } else {
            generic_scratch_bytes(self, shapes)?
        };
        let saved_mask = self.shared_saved_mask_bytes();
        // Taylor reads the saved PB while building the family and reads
        // its saved mask later, when writing a member. Generic publication
        // retains one saved mask across all its active product windows.
        let saved_image_bytes = if taylor {
            self.saved_mosaic_beam_read_bytes.max(saved_mask)
        } else {
            self.saved_mosaic_beam_read_bytes
        };
        bytes = checked_add(bytes, saved_image_bytes, "saved image plane")?;
        bytes = checked_add(
            bytes,
            self.saved_cube_model_read_bytes,
            "saved cube model plane",
        )?;
        bytes = checked_add(
            bytes,
            checked_add(
                bounds.window_payload,
                bounds.window_validity,
                "active product window",
            )?,
            "windowed production scratch",
        )?;
        // Each lane can retain a completed window while another lane still owns
        // its plane workspace. Beam fitting joins before these windows begin.
        bytes = checked_mul(bytes, window_workers as u64, "parallel product windows")?;
        if !taylor {
            bytes = checked_add(bytes, saved_mask, "shared saved product mask")?;
            bytes = checked_add(
                bytes,
                bytes_for::<Option<crate::ProductWindow>>(window_workers, "product window slots")?,
                "parallel product slots",
            )?;
            if generic_requires_restoration(self) {
                let planning = shapes
                    .model_planes
                    .iter()
                    .try_fold(0_u64, |maximum, &shape| {
                        Ok::<_, ProductsError>(maximum.max(fft_planning_bytes(shape)?))
                    })?;
                bytes = checked_add(bytes, planning, "restoration FFT planning")?;
            }
        }
        Ok(bytes)
    }

    fn metadata_demand(
        &self,
        shapes: &Shapes<'_>,
        workers: usize,
    ) -> Result<(u64, u64, u64), ProductsError> {
        let domains = shapes.domains;
        let fitted = if !self.requires_beam() {
            0
        } else {
            match shapes.basis {
                // One beam per polarization's family per image domain.
                NormalBasis::Taylor => domains.checked_mul(shapes.polarizations).ok_or(
                    ProductsError::ResourceDemandOverflow("generation beam count"),
                )?,
                _ => domains
                    .checked_mul(shapes.channels)
                    .and_then(|count| count.checked_mul(shapes.polarizations))
                    .ok_or(ProductsError::ResourceDemandOverflow(
                        "generation beam count",
                    ))?,
            }
        };
        let restoring_policy = shapes.problem.products().restoring_beam();
        let restoring = match (restoring_policy, shapes.basis) {
            (RestoringBeamPolicy::None, _) => 0,
            (RestoringBeamPolicy::Common | RestoringBeamPolicy::Fixed(_), NormalBasis::Taylor) => {
                domains
            }
            (RestoringBeamPolicy::PerPlane, NormalBasis::Taylor) => {
                domains.checked_mul(shapes.polarizations).ok_or(
                    ProductsError::ResourceDemandOverflow("generation beam count"),
                )?
            }
            _ => fitted,
        };
        let mut retained = checked_add(
            size_of::<PublishedContinuumGeneration>() as u64,
            bytes_for::<PublishedMember>(self.members().len(), "published members")?,
            "generation summary",
        )?;
        for count in [fitted, restoring] {
            retained = checked_add(
                retained,
                bytes_for::<Option<RestoringBeam>>(count, "generation beams")?,
                "generation metadata",
            )?;
        }
        let mut active_member_beams = 0;
        for member in self.members() {
            let beams = match member.beam_rule() {
                ProductBeamRule::None
                | ProductBeamRule::Restoring(RestoringBeamPolicy::None)
                | ProductBeamRule::Metadata(RestoringBeamPolicy::None) => 0,
                ProductBeamRule::Fitted => fitted / domains,
                ProductBeamRule::Restoring(
                    RestoringBeamPolicy::Common | RestoringBeamPolicy::Fixed(_),
                )
                | ProductBeamRule::Metadata(
                    RestoringBeamPolicy::Common | RestoringBeamPolicy::Fixed(_),
                ) => 1,
                _ => restoring / domains,
            };
            let beam_bytes = bytes_for::<Option<RestoringBeam>>(beams, "member beams")?;
            active_member_beams = active_member_beams.max(beam_bytes);
            for bytes in [
                bytes_for::<u8>(member.name().len(), "member name")?,
                beam_bytes,
            ] {
                retained = checked_add(retained, bytes, "member metadata")?;
            }
        }
        let common_scratch = if restoring_policy == RestoringBeamPolicy::Common
            && matches!(
                shapes.basis,
                NormalBasis::Constant | NormalBasis::ChannelLocal
            ) {
            checked_add(
                bytes_for::<RestoringBeam>(fitted / domains, "common valid beams")?,
                checked_mul(
                    bytes_for::<casa_numerics::EllipticalGaussian>(
                        fitted / domains,
                        "common numeric beams",
                    )?,
                    2,
                    "common converted and mutable numeric beams",
                )?,
                "common beam scratch",
            )?
        } else {
            0
        };
        let mut fitting_scratch = 0;
        if self.requires_beam() {
            for &shape in &shapes.model_planes {
                let cells = checked_shape_values([shape[0], shape[1], 1, 1])?;
                let input = bytes_for::<f32>(cells, "beam real PSF")?;
                // Paged channel-local PSFs allocate a Complex64 plane while
                // converting to f32; resident bases borrow their slices.
                let conversion = if shapes.basis == NormalBasis::ChannelLocal {
                    bytes_for::<Complex64>(cells, "beam complex PSF")?
                } else {
                    0
                };
                fitting_scratch = fitting_scratch.max(
                    checked_add(conversion, input, "beam input conversion")?.max(checked_add(
                        input,
                        casa_imaging_deconvolution::psf_fit_workspace_bytes(shape),
                        "beam fitting workspace",
                    )?),
                );
            }
            fitting_scratch = checked_mul(fitting_scratch, workers as u64, "parallel beam fits")?;
            fitting_scratch = checked_add(
                fitting_scratch,
                bytes_for::<Option<Option<RestoringBeam>>>(workers, "beam summary slots")?,
                "parallel beam summaries",
            )?;
        }
        Ok((
            retained,
            active_member_beams,
            active_member_beams.max(common_scratch).max(fitting_scratch),
        ))
    }
}

fn generic_requires_restoration(planned: &PlannedContinuumGeneration) -> bool {
    planned.members().iter().any(|member| {
        matches!(
            member.role(),
            ProductRole::RestoredImage(_) | ProductRole::PbCorrectedImage(_)
        )
    })
}

fn generic_scratch_bytes(
    planned: &PlannedContinuumGeneration,
    shapes: &Shapes<'_>,
) -> Result<u64, ProductsError> {
    let requires_validity = planned.members().iter().any(|member| {
        member.validity() != ProductValidityRule::All
            || matches!(member.storage().pixel_mask(), ProductPixelMask::Explicit(_))
    });
    let requires_restoration = generic_requires_restoration(planned);
    let rescale_residual = matches!(
        shapes.problem.products().restoring_beam(),
        RestoringBeamPolicy::Fixed(_) | RestoringBeamPolicy::Common
    );
    let mut maximum = 0;
    for &shape in &shapes.model_planes {
        let cells = checked_shape_values([shape[0], shape[1], 1, 1])?;
        let plane = bytes_for::<f32>(cells, "generic plane")?;
        let validity = if requires_validity {
            bytes_for::<bool>(cells, "generic validity plane")?
        } else {
            0
        };
        let normal_read = if shapes.basis == NormalBasis::ChannelLocal {
            checked_add(
                bytes_for::<Complex64>(cells, "paged normal input")?,
                bytes_for::<f64>(cells, "paged sensitivity conversion")?,
                "paged normal field read",
            )?
        } else {
            0
        };
        let model_read =
            bytes_for::<casa_imaging_model::ModelSample>(cells, "generic model input plane")?;
        let cached_spectra = if requires_restoration {
            let spectrum = casa_fft::RealFft2::<f64>::spectrum_len(shape)
                .ok_or(ProductsError::ResourceDemandOverflow("FFT spectrum"))?;
            let cached = if rescale_residual { 2 } else { 1 };
            bytes_for::<Complex64>(
                spectrum
                    .checked_mul(cached)
                    .ok_or(ProductsError::ResourceDemandOverflow("FFT spectra"))?,
                "cached restoration spectra",
            )?
        } else {
            0
        };
        // Substage 1: reading model plane (`model_real_plane`) while holding cached spectra.
        let model_stage = checked_add(
            checked_add(plane, model_read, "generic model plane and sample read")?,
            cached_spectra,
            "generic model read and cached spectra",
        )?;
        // Substage 2: reading/normalizing normal planes, PB correction, and validity checks.
        let norm_planes = if requires_restoration { 3 } else { 2 };
        let normal_stage = checked_add(
            checked_add(
                checked_mul(plane, norm_planes, "generic real planes")?,
                validity,
                "generic planes and validity",
            )?,
            checked_add(
                normal_read,
                cached_spectra,
                "normal read and cached spectra",
            )?,
            "generic normalization and validity substage",
        )?;
        // Substage 3: restoration FFT convolution (excluding single-process planning).
        let mut lane = model_stage.max(normal_stage);
        if requires_restoration {
            let restoration_stage = checked_add(
                checked_mul(plane, 2, "generic restoration real planes")?,
                fft_convolution_workspace_bytes(shape, rescale_residual)?,
                "generic restoration convolution substage",
            )?;
            lane = lane.max(restoration_stage);
        }
        maximum = maximum.max(lane);
    }
    let beam_table = match planned.primary_beam_model {
        Some(
            crate::AnalyticPrimaryBeamModel::CasaVlaBand
            | crate::AnalyticPrimaryBeamModel::CasaAlma12mAiry
            | crate::AnalyticPrimaryBeamModel::CasaAca7mAiry,
        ) => casa_numerics::AnnularApertureVoltageTable::BYTES as u64,
        _ => 0,
    };
    checked_add(maximum, beam_table, "generic analytic beam table")
}

fn taylor_scratch_bytes(shapes: &Shapes<'_>) -> Result<u64, ProductsError> {
    let mut maximum = 0_u64;
    for &shape in &shapes.model_planes {
        let parts = TaylorParts::of_shape(shapes, shape)?;
        let domain_bytes = checked_add(
            checked_add(
                parts.all_retained()?,
                parts.transient,
                "Taylor algorithm scratch",
            )?,
            parts.restoration.unwrap_or(0),
            "Taylor restoration scratch",
        )?;
        maximum = maximum.max(domain_bytes);
    }
    Ok(maximum)
}

/// What the coupled Taylor family holds while `TaylorProducts::build`
/// builds it, at its largest stage, and once it is built
/// ([`taylor_stages`]).
struct TaylorStages {
    building: u64,
    retained: u64,
}

/// The stages of the coupled Taylor families, one per polarization (#738).
/// Each reads its PSF and weight moments, residual and model terms and
/// sensitivity, solves the principal residuals and fits the beam; then all
/// polarizations restore their terms on one shared FFT plan, and the PB,
/// PB-corrected, spectral-index and mask planes come after restoration's
/// FFT workspace and plans are dropped. When imaging multiple domains,
/// `produce_taylor_members` builds and drops one domain's families at a
/// time, so stages peak at the largest domain's building/retained size.
fn taylor_stages(
    shapes: &Shapes<'_>,
    beam_scratch: u64,
    restoration_plan_bytes: u64,
) -> Result<TaylorStages, ProductsError> {
    let mut max_building = 0_u64;
    let mut max_retained = 0_u64;
    for &shape in &shapes.model_planes {
        let parts = TaylorParts::of_shape(shapes, shape)?;
        let planes = |count: u64| checked_mul(count, parts.plane, "Taylor stage planes");
        let others = checked_mul(
            parts.retained,
            parts.polarizations.saturating_sub(1),
            "Taylor other polarizations",
        )?;
        // PSF and weight moments, residual and model terms, the sensitivity.
        let read = checked_add(
            planes(2 * parts.moments + 2 * parts.terms + 1)?,
            checked_mul(parts.moments, size_of::<f32>() as u64, "Taylor sum weights")?,
            "Taylor read family",
        )?;
        let solved = checked_add(
            checked_add(read, planes(parts.terms)?, "Taylor principal residuals")?,
            others,
            "Taylor families beside one solved",
        )?;
        let retained = parts.all_retained()?;
        let mut building = checked_add(retained, parts.transient, "Taylor built family")?
            .max(checked_add(solved, beam_scratch, "Taylor beam fit")?);
        if let Some(restoration) = parts.restoration {
            let restoration = checked_add(
                restoration,
                restoration_plan_bytes,
                "Taylor restoration FFT plan",
            )?;
            // The kernel and the workspace's output are in `restoration`; the
            // terms restored before the last are beside it.
            building = building.max(checked_add(
                checked_add(solved, restoration, "Taylor restoration")?,
                planes(parts.terms.saturating_sub(1))?,
                "Taylor restored terms",
            )?);
        }
        max_building = max_building.max(building);
        max_retained = max_retained.max(retained);
    }
    Ok(TaylorStages {
        building: max_building,
        retained: max_retained,
    })
}

/// The pieces of the coupled Taylor families' demand.
struct TaylorParts {
    /// One `f32` plane.
    plane: u64,
    terms: u64,
    moments: u64,
    /// The families, one per polarization.
    polarizations: u64,
    /// Every plane one polarization's built family keeps, its validity and
    /// sum weights.
    retained: u64,
    /// The principal residuals and PB0 source the build keeps beside the
    /// family, and the normal solve.
    transient: u64,
    /// The restoring kernel and one FFT convolution's workspace, when the
    /// products restore, and a plane more when a given restoring beam
    /// rescales the residuals.
    restoration: Option<u64>,
}

impl TaylorParts {
    fn of_shape(shapes: &Shapes<'_>, shape: [usize; 2]) -> Result<Self, ProductsError> {
        let cells = checked_shape_values([shape[0], shape[1], 1, 1])?;
        let terms = u64::try_from(shapes.terms)
            .map_err(|_| ProductsError::ResourceDemandOverflow("Taylor term count"))?;
        let moments = u64::try_from(shapes.moments)
            .map_err(|_| ProductsError::ResourceDemandOverflow("Taylor moment count"))?;
        let cells = u64::try_from(cells)
            .map_err(|_| ProductsError::ResourceDemandOverflow("Taylor cell count"))?;

        // TaylorProducts retains PSF and weight moments; residual, model,
        // restored, PB and PB-corrected term families; alpha, PB-corrected alpha,
        // alpha-error, sensitivity and mask;
        // two validity planes; and scalar sum weights until every planned member
        // has been copied into the produced generation.
        let retained_f32_planes = checked_add(
            checked_mul(moments, 2, "Taylor PSF and weight planes")?,
            checked_add(
                checked_mul(terms, 5, "Taylor term families")?,
                5,
                "Taylor scalar product planes",
            )?,
            "Taylor retained plane count",
        )?;
        let retained = checked_add(
            checked_mul(
                checked_mul(retained_f32_planes, cells, "Taylor retained values")?,
                size_of::<f32>() as u64,
                "Taylor retained payload bytes",
            )?,
            checked_add(
                checked_mul(
                    checked_mul(2, cells, "Taylor validity values")?,
                    size_of::<bool>() as u64,
                    "Taylor validity bytes",
                )?,
                checked_mul(moments, size_of::<f32>() as u64, "Taylor sum weights")?,
                "Taylor validity and sum-weight bytes",
            )?,
            "Taylor retained scratch",
        )?;

        // Construction additionally retains the principal residual family and PB0
        // source plane. The normal solve owns three dense term matrices plus two
        // term vectors at its peak. This intentionally follows the product owner's
        // concrete current data structures, rather than a runtime approximation.
        let transient_planes = checked_mul(
            checked_add(terms, 1, "Taylor transient plane count")?,
            checked_mul(
                cells,
                size_of::<f32>() as u64,
                "Taylor transient plane bytes",
            )?,
            "Taylor transient planes",
        )?;
        let term_square = checked_mul(terms, terms, "Taylor normal matrix values")?;
        let solve = checked_mul(
            checked_add(
                checked_mul(term_square, 3, "Taylor normal matrices")?,
                checked_mul(terms, 2, "Taylor solve vectors")?,
                "Taylor solve values",
            )?,
            size_of::<f64>() as u64,
            "Taylor solve bytes",
        )?;
        let plane = checked_mul(cells, size_of::<f32>() as u64, "Taylor plane bytes")?;
        let restoration = taylor_restoration_workspace_bytes(
            shape,
            plane,
            shapes.problem.products().restoring_beam(),
            shapes.polarizations,
        )?;
        Ok(Self {
            plane,
            terms,
            moments,
            polarizations: u64::try_from(shapes.polarizations)
                .map_err(|_| ProductsError::ResourceDemandOverflow("Taylor polarizations"))?,
            retained,
            transient: checked_add(transient_planes, solve, "Taylor transient scratch")?,
            restoration,
        })
    }

    /// Every polarization's built family.
    fn all_retained(&self) -> Result<u64, ProductsError> {
        checked_mul(self.retained, self.polarizations, "Taylor families")
    }
}

fn taylor_restoration_workspace_bytes(
    shape: [usize; 2],
    plane: u64,
    policy: RestoringBeamPolicy,
    polarizations: usize,
) -> Result<Option<u64>, ProductsError> {
    if policy == RestoringBeamPolicy::None {
        return Ok(None);
    }
    // A fixed beam, or a common beam across multiple polarizations, can
    // smooth a residual while the last term's restoring spectrum is live.
    // `fft_convolution_workspace_bytes` accounts for the rescaled output
    // plane when `rescale_residual` holds, so Taylor charges one real plane
    // for the restoring kernel / in-place restored residual.
    let rescale_residual = matches!(policy, RestoringBeamPolicy::Fixed(_))
        || (policy == RestoringBeamPolicy::Common && polarizations > 1);
    checked_add(
        checked_add(
            plane,
            fft_convolution_workspace_bytes(shape, rescale_residual)?,
            "Taylor convolution scratch",
        )?,
        fft_planning_bytes(shape)?,
        "Taylor restoration FFT planning",
    )
    .map(Some)
}

fn fft_planning_bytes(shape: [usize; 2]) -> Result<u64, ProductsError> {
    let spectrum = casa_fft::RealFft2::<f64>::spectrum_len(shape)
        .ok_or(ProductsError::ResourceDemandOverflow("FFT spectrum"))?;
    let _ = spectrum
        .checked_add(64)
        .and_then(|values| values.checked_mul(size_of::<Complex64>()))
        .ok_or(ProductsError::ResourceDemandOverflow("FFTW planning"))?;
    Ok(casa_fft::planning_bytes::<f64>(spectrum))
}

fn fft_convolution_workspace_bytes(
    shape: [usize; 2],
    rescale_residual: bool,
) -> Result<u64, ProductsError> {
    let cells = checked_shape_values([shape[0], shape[1], 1, 1])?;
    let spectrum = casa_fft::RealFft2::<f64>::spectrum_len(shape)
        .ok_or(ProductsError::ResourceDemandOverflow("FFT spectrum"))?;
    // The normalized smoothing convolution owns two transient half-spectra.
    // The previous model convolution can also leave one restoring spectrum.
    let spectra = if rescale_residual { 3 } else { 2 };
    let spectral_bytes = bytes_for::<Complex64>(
        spectrum
            .checked_mul(spectra)
            .ok_or(ProductsError::ResourceDemandOverflow("FFT spectra"))?,
        "FFT spectra",
    )?;
    let output = if rescale_residual {
        bytes_for::<f32>(cells, "FFT output plane")?
    } else {
        0
    };
    checked_add(spectral_bytes, output, "FFT spectra and output")
}

fn checked_shape_values(shape: [usize; 4]) -> Result<usize, ProductsError> {
    shape.into_iter().try_fold(1usize, |values, extent| {
        values
            .checked_mul(extent)
            .ok_or(ProductsError::ResourceDemandOverflow("member shape"))
    })
}

fn bytes_for<T>(count: usize, what: &'static str) -> Result<u64, ProductsError> {
    let count = u64::try_from(count).map_err(|_| ProductsError::ResourceDemandOverflow(what))?;
    checked_mul(count, size_of::<T>() as u64, what)
}

fn checked_add(left: u64, right: u64, what: &'static str) -> Result<u64, ProductsError> {
    left.checked_add(right)
        .ok_or(ProductsError::ResourceDemandOverflow(what))
}

fn checked_mul(left: u64, right: u64, what: &'static str) -> Result<u64, ProductsError> {
    left.checked_mul(right)
        .ok_or(ProductsError::ResourceDemandOverflow(what))
}

#[cfg(test)]
mod tests {
    #[test]
    fn multiple_polarizations_charge_taylor_common_beam_residual_smoothing() {
        use super::{RestoringBeamPolicy, size_of, taylor_restoration_workspace_bytes};

        let shape = [8, 16];
        let plane = (8 * 16 * size_of::<f32>()) as u64;
        let spectrum = (8 * 9 * size_of::<num_complex::Complex64>()) as u64;
        let workspace = |policy, polarizations| {
            taylor_restoration_workspace_bytes(shape, plane, policy, polarizations)
                .unwrap()
                .unwrap()
        };

        let single = workspace(RestoringBeamPolicy::Common, 1);
        assert_eq!(workspace(RestoringBeamPolicy::PerPlane, 2), single);
        assert_eq!(
            workspace(RestoringBeamPolicy::Common, 2),
            single + plane + spectrum
        );
    }

    #[test]
    fn demand_arithmetic_fails_closed() {
        assert!(matches!(
            super::checked_mul(u64::MAX, 2, "test"),
            Err(crate::ProductsError::ResourceDemandOverflow("test"))
        ));
        assert!(matches!(
            super::checked_shape_values([usize::MAX, 2, 1, 1]),
            Err(crate::ProductsError::ResourceDemandOverflow("member shape"))
        ));
    }
}
