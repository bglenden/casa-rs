// SPDX-License-Identifier: LGPL-3.0-or-later
//! The one availability gate: what the installed
//! implementation cannot run, checked once on the compiled problem, the
//! run's backend and its host, before any phase.

use std::{error::Error, fmt};

use casa_imaging_model::{
    CompiledProblem, DensityCells, FrequencyFrame, InstrumentResponse, MsColumnKind,
    PolarizationCoordinate, ProductKind, ReconstructionAlgorithm, ReconstructionBasis,
    RequiredCapability, SpectralFrameAnchor, SpectralKernel, WeightingScheme,
};
use casa_imaging_operator::{DeviceAccounting, DeviceCapabilities, GridPrecision};
use casa_imaging_runtime::HostResources;
use casa_imaging_runtime::pass::BackendChoice;

use crate::BackendRequest;

/// One reason the installed implementation cannot run a problem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Unsupported {
    /// MEM is verified only for a single standard Stokes I continuum domain.
    MemScope,
    /// The major-cycle pass has no implementation of a capability the
    /// problem requires.
    Capability(RequiredCapability),
    /// The AWP2 route does not have a verified polarized Taylor combination.
    PolarizedTaylorKernelSet,
    /// The Metal backend needs a Metal device, which the host lacks.
    NoMetalDevice,
    /// Metal accumulates its grids in `f32` (ADR-0016 decision 6).
    F64GridsOnMetal,
    /// The requested kernel set or domain combination lacks a Metal route (#653).
    KernelSetOnMetal,
    /// Facets support constant-basis MFS and the verified standard Taylor and cube modes (#1063).
    FacetedBasis,
    /// Facets grid with the standard or W-projection kernel set; AW and
    /// mosaic facets remain unsupported (#1063, #1070).
    FacetedKernelSet,
    /// W-facet modes outside the verified scalar continuum scope (#1063).
    FacetedWMode,
    /// Multi-channel AW cubes use the verified interpolation, frame
    /// and weighting combinations (#1121).
    MultiChannelWindowAwCube,
    /// AW projection grids a square image of square cells: its native
    /// convolution functions and their cache are laid out on one axis.
    NonSquareAwProjection,
    /// The AW catalog keys its cells on the first MeasurementSet's
    /// frequencies and first cross-correlation sample; a list of them waits
    /// for cells over all of them (#980).
    SeveralMeasurementSetsAwProjection,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MemScope => formatter.write_str(
                "MEM currently supports one standard Stokes I MFS domain with a continuum weighting scheme (#1060)",
            ),
            Self::Capability(capability) => write!(
                formatter,
                "the major-cycle pass has no implementation of {capability:?}"
            ),
            Self::PolarizedTaylorKernelSet => formatter.write_str(
                "deconvolver='mtmfs' with gridder='awp2' currently images Stokes I only (#1071)",
            ),
            Self::NoMetalDevice => {
                formatter.write_str("the Metal backend needs a unified-memory Metal 3 device")
            }
            Self::F64GridsOnMetal => formatter.write_str("the Metal backend grids in f32 only"),
            Self::KernelSetOnMetal => formatter.write_str(
                "the Metal backend supports standard, non-conjugate mosaic and single-domain W or AW projection (#653)",
            ),
            Self::FacetedBasis => formatter.write_str(
                "facets image single-term MFS, standard two-term MT-MFS in Stokes I with natural \
                 or Briggs weighting or IQUV with natural weighting, or standard natural-weighted \
                 Stokes I same-frame nearest-channel dirty/Högbom cubes (#1063)",
            ),
            Self::FacetedKernelSet => {
                formatter.write_str("facets grid with standard or W projection only (#1063)")
            }
            Self::FacetedWMode => formatter.write_str(
                "W-projection facets need Stokes I, Högbom or dirty MFS, natural or uniform \
                 weighting, explicit W planes and one image domain (#1063)",
            ),
            Self::MultiChannelWindowAwCube => formatter.write_str(
                "AW projection of a multi-channel window supports the interpolation, \
                 frame and weighting combinations documented for tclean; this combination \
                 is tracked in #1121",
            ),
            Self::NonSquareAwProjection => formatter.write_str(
                "AW projection images a square imsize of square cells; the standard, W and \
                 mosaic gridders image any other",
            ),
            Self::SeveralMeasurementSetsAwProjection => formatter.write_str(
                "the awproject gridder images one MeasurementSet; the standard, wproject and \
                 mosaic gridders image a list of them (#980)",
            ),
        }
    }
}

/// Why a compiled problem cannot run on this build and host; every reason
/// in deterministic order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImplementationUnavailable {
    unsupported: Vec<Unsupported>,
}

impl ImplementationUnavailable {
    /// Every unsupported requirement.
    #[must_use]
    pub fn unsupported(&self) -> &[Unsupported] {
        &self.unsupported
    }
}

impl fmt::Display for ImplementationUnavailable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the installed imaging implementation cannot run this request: ")?;
        for (index, reason) in self.unsupported.iter().enumerate() {
            if index > 0 {
                formatter.write_str("; ")?;
            }
            write!(formatter, "{reason}")?;
        }
        Ok(())
    }
}

impl Error for ImplementationUnavailable {}

/// The device `requested` resolves to for `problem` at `precision` on
/// `host`. `cpu` and `gpu` are taken as asked ([`check`] refuses a `gpu`
/// request the device cannot run). `auto` takes the GPU where [`check`]
/// admits the problem there and the GPU route has been compared with the
/// CPU's end to end (`gpu_checked`), and the CPU otherwise: off macOS,
/// without a device, for the AW and AWP2 kernel sets, for conjugate
/// mosaic beams, for an explicit `gridprecision = f64`, and for combinations
/// outside the T1 Metal laws. A mosaic goes to the GPU since its Metal laws
/// landed (#787; the owner kept `auto`'s rule, 2026-10-19). Single-domain
/// `WPlanes` and standard `IQUV` `Taylor` / `MODEL_DATA` writes route to
/// Metal under `auto` since M11 `FP-32hd` fixed-point accumulation beat
/// balanced CPU `f64` on M4.
#[must_use]
pub fn resolve_backend(
    problem: &CompiledProblem,
    requested: BackendRequest,
    precision: Option<GridPrecision>,
    host: &HostResources,
) -> BackendChoice {
    let caps = crate::default_device_driver()
        .capabilities()
        .map(|mut caps| {
            let host_ws =
                DeviceCapabilities::from_host_memory(host.available_memory).max_working_set_bytes;
            if host_ws < caps.max_working_set_bytes {
                caps.max_working_set_bytes = host_ws;
            }
            caps
        })
        .unwrap_or_else(|| DeviceCapabilities::from_host_memory(host.available_memory));
    resolve_backend_with_capabilities(problem, requested, precision, host, Some(caps))
}

/// As [`resolve_backend`], evaluating capability-driven GPU routing formulas
/// (such as the multi-domain simultaneous working-set ceiling) against
/// explicit `capabilities` (`None` falls back to
/// [`DeviceCapabilities::from_host_memory`]).
#[must_use]
pub fn resolve_backend_with_capabilities(
    problem: &CompiledProblem,
    requested: BackendRequest,
    precision: Option<GridPrecision>,
    host: &HostResources,
    capabilities: Option<DeviceCapabilities>,
) -> BackendChoice {
    let caps =
        capabilities.unwrap_or_else(|| DeviceCapabilities::from_host_memory(host.available_memory));
    match requested {
        BackendRequest::Cpu => BackendChoice::Cpu,
        BackendRequest::Gpu => BackendChoice::Metal,
        BackendRequest::Auto
            if gpu_checked(problem, caps)
                && check(problem, BackendChoice::Metal, precision, host).is_ok() =>
        {
            BackendChoice::Metal
        }
        BackendRequest::Auto => BackendChoice::Cpu,
    }
}

/// Estimated simultaneous device working-set bytes for a multi-domain standard
/// Stokes I Constant MFS outlier pass: each domain's `1.2×` padded `f32`
/// primary + compensated rounding-loss grids (data + PSF = `2 × 24 B/cell`)
/// plus its device ring buffer.
fn multi_domain_working_set_bytes(problem: &CompiledProblem) -> u64 {
    const BYTES_PER_CELL_DATA_PSF: u64 = 2 * (8 + 16);
    let per_domain_ring = crate::default_device_driver().ring_bytes(2);
    problem
        .geometry()
        .domains()
        .iter()
        .map(|domain| {
            let [w, h] = domain.shape().pixels();
            let padded_w = ((w as u64).saturating_mul(6)).div_ceil(5);
            let padded_h = ((h as u64).saturating_mul(6)).div_ceil(5);
            padded_w
                .saturating_mul(padded_h)
                .saturating_mul(BYTES_PER_CELL_DATA_PSF)
                .saturating_add(per_domain_ring)
        })
        .fold(0_u64, u64::saturating_add)
}

/// Whether a T1 law compares this GPU route with the CPU and benchmarks show
/// Metal beats balanced CPU `f64`. Single-domain Stokes I without visibility
/// writes covers all admitted bases (including faceted standard imaging);
/// non-faceted single-domain runs also route to Metal for Stokes I
/// `Constant`/`Taylor` with optional `MODEL_DATA` writes (standard,
/// non-conjugate mosaic, and `WPlanes`) and for standard full-Stokes (`IQUV`)
/// `Constant`/`ChannelLocal`/`Taylor` with optional `MODEL_DATA` writes.
/// Multi-domain standard Stokes I `Constant` MFS outlier runs (`#822`, and
/// `g55` call #13 `SNR.MS.MFS-Main` verified CPU-vs-Metal `<= 1.11e-5` peak /
/// `<= 2.96e-6` NRMS across all 3 domains and `MODEL_DATA`) also route to GPU
/// for `Natural`/`Briggs` weighting and `Hogbom`/`Multiscale` deconvolution
/// with optional `MODEL_DATA` writes whenever their simultaneous multi-domain
/// device working set fits `capabilities.multi_domain_working_set_budget()`.
/// Single-polarization non-I (`StokesQ`, `CircularRl`), other outlier runs
/// (including `Dirty`), `AW`/`AWP2`, and conjugate mosaic beams stay on the
/// CPU under `auto`.
fn gpu_checked(problem: &CompiledProblem, capabilities: DeviceCapabilities) -> bool {
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    use ReconstructionBasis::{ChannelLocal, Constant, Taylor};

    let domains = problem.geometry().domains().len();
    let coordinates = problem.reconstruction().polarization().coordinates();
    let basis = problem.reconstruction().basis();
    let writes = problem
        .observation_transaction()
        .write_set()
        .visibility_columns();
    if !crate::imaging::metal_kernel_set(problem, BackendRequest::Auto) {
        return false;
    }
    if domains == 1 && coordinates == [StokesI] && writes.is_empty() {
        return true;
    }

    let faceted = problem
        .required_capabilities()
        .contains(&RequiredCapability::FacetedGeometry);
    let only_model_write = matches!(writes, [access] if access.column() == MsColumnKind::ModelData);
    let allow_writes = writes.is_empty() || only_model_write;
    if domains == 1 && !faceted {
        if allow_writes && coordinates == [StokesI] && matches!(basis, Constant | Taylor { .. }) {
            return true;
        }
        if allow_writes
            && coordinates == [StokesI, StokesQ, StokesU, StokesV]
            && crate::imaging::standard_kernel_set(problem)
            && matches!(basis, Constant | ChannelLocal { .. } | Taylor { .. })
        {
            return true;
        }
    }

    let standard_mfs_outlier = crate::imaging::standard_kernel_set(problem)
        && problem.observation().sources().len() == 1
        && matches!(
            problem.weighting().scheme(),
            WeightingScheme::Natural | WeightingScheme::Briggs { .. }
        )
        && matches!(basis, Constant)
        && matches!(
            problem.reconstruction().algorithm(),
            ReconstructionAlgorithm::Hogbom | ReconstructionAlgorithm::Multiscale { .. }
        )
        && !faceted;
    standard_mfs_outlier
        && domains >= 2
        && coordinates == [StokesI]
        && allow_writes
        && multi_domain_working_set_bytes(problem) <= capabilities.multi_domain_working_set_budget()
}

/// Require the installed implementation to run `problem` on `backend` at
/// `precision` (`None`: `f64` on the CPU, `f32` on Metal) on `host`.
pub fn check(
    problem: &CompiledProblem,
    backend: BackendChoice,
    precision: Option<GridPrecision>,
    host: &HostResources,
) -> Result<(), ImplementationUnavailable> {
    let mut unsupported = problem
        .required_capabilities()
        .iter()
        .copied()
        .filter(|capability| !supports_capability(*capability))
        .map(Unsupported::Capability)
        .collect::<Vec<_>>();
    if matches!(
        problem.reconstruction().algorithm(),
        ReconstructionAlgorithm::Mem
    ) && (!matches!(
        problem.reconstruction().basis(),
        ReconstructionBasis::Constant
    ) || problem.reconstruction().polarization().coordinates()
        != [PolarizationCoordinate::StokesI]
        || problem.geometry().domains().len() != 1
        || problem
            .required_capabilities()
            .contains(&RequiredCapability::FacetedGeometry)
        || !crate::imaging::standard_kernel_set(problem)
        || problem
            .science()
            .measurement_equation()
            .instrument_response()
            != InstrumentResponse::Scalar
        || matches!(
            problem.weighting().scheme(),
            WeightingScheme::BriggsBandwidthTaper { .. }
        )
        || problem.observation().sources().len() != 1
        || problem
            .observation_transaction()
            .write_set()
            .visibility_columns()
            .iter()
            .any(|access| access.column() != MsColumnKind::ModelData))
    {
        unsupported.push(Unsupported::MemScope);
    }
    if matches!(
        problem.reconstruction().basis(),
        ReconstructionBasis::Taylor { .. }
    ) && problem.reconstruction().polarization().coordinates()
        != [PolarizationCoordinate::StokesI]
        && !crate::imaging::polarized_taylor_kernel_set(problem)
    {
        unsupported.push(Unsupported::PolarizedTaylorKernelSet);
    }
    if problem
        .required_capabilities()
        .contains(&RequiredCapability::FacetedGeometry)
    {
        let standard = crate::imaging::faceted_standard_kernel_set(problem);
        let basis = problem.reconstruction().basis();
        use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
        let coordinates = problem.reconstruction().polarization().coordinates();
        let standard_i = standard && coordinates == [StokesI];
        let weighting = problem.weighting().scheme();
        let taylor = standard
            && matches!(basis, ReconstructionBasis::Taylor { terms: 2 })
            && match coordinates {
                [StokesI] => matches!(
                    weighting,
                    WeightingScheme::Natural | WeightingScheme::Briggs { .. }
                ),
                [StokesI, StokesQ, StokesU, StokesV] => weighting == WeightingScheme::Natural,
                _ => false,
            };
        let spectral = problem.geometry().spectral();
        let cube = standard_i
            && weighting == WeightingScheme::Natural
            && matches!(basis, ReconstructionBasis::ChannelLocal { .. })
            && matches!(
                problem.reconstruction().algorithm(),
                ReconstructionAlgorithm::Dirty | ReconstructionAlgorithm::Hogbom
            )
            && problem.science().spectral().sampling().kernel() == SpectralKernel::Nearest
            && spectral.source_frame() == spectral.output_frame()
            && !matches!(spectral.anchor(), SpectralFrameAnchor::Conversion { .. });
        if !matches!(basis, ReconstructionBasis::Constant) && !taylor && !cube {
            unsupported.push(Unsupported::FacetedBasis);
        }
        let equation = problem.science().measurement_equation();
        if !standard && equation.w_projection().is_none() {
            unsupported.push(Unsupported::FacetedKernelSet);
        }
        if let Some(w) = equation.w_projection()
            && matches!(
                problem.reconstruction().basis(),
                ReconstructionBasis::Constant
            )
            && (equation.instrument_response() != InstrumentResponse::Scalar
                || problem.reconstruction().polarization().coordinates()
                    != [PolarizationCoordinate::StokesI]
                || !matches!(
                    problem.reconstruction().algorithm(),
                    ReconstructionAlgorithm::Dirty | ReconstructionAlgorithm::Hogbom
                )
                || !matches!(
                    problem.weighting().scheme(),
                    WeightingScheme::Natural | WeightingScheme::Uniform
                )
                || matches!(problem.weighting().density_cells(), DensityCells::Box(_))
                || w.planes().is_none_or(|planes| planes.get() < 2)
                || problem.geometry().domains().len() != 1)
        {
            unsupported.push(Unsupported::FacetedWMode);
        }
    }
    if matches!(
        problem.reconstruction().basis(),
        ReconstructionBasis::ChannelLocal { .. }
    ) && problem
        .required_capabilities()
        .contains(&RequiredCapability::AwProjection)
        && problem
            .observation_transaction()
            .read_set()
            .sources()
            .iter()
            .flat_map(|source| source.selection().spectral_windows())
            .any(|window| window.channel_indices().len() > 1)
        && !aw_multichannel_sampling_supported(
            problem.science().spectral().sampling().kernel(),
            problem.geometry().spectral().source_frame(),
            problem.geometry().spectral().output_frame(),
            matches!(
                problem.geometry().spectral().anchor(),
                SpectralFrameAnchor::Conversion { .. }
            ),
            problem.weighting().scheme(),
        )
    {
        unsupported.push(Unsupported::MultiChannelWindowAwCube);
    }
    if problem
        .required_capabilities()
        .contains(&RequiredCapability::AwProjection)
        && problem.geometry().domains().iter().any(|domain| {
            let [nx, ny] = domain.shape().pixels();
            let [dx, dy] = domain.direction().increment_rad();
            nx != ny || dx.abs() != dy.abs()
        })
    {
        unsupported.push(Unsupported::NonSquareAwProjection);
    }
    if problem.observation().sources().len() > 1 && !crate::imaging::multi_store_kernel_set(problem)
    {
        unsupported.push(Unsupported::SeveralMeasurementSetsAwProjection);
    }
    if backend == BackendChoice::Metal {
        if !host.metal {
            unsupported.push(Unsupported::NoMetalDevice);
        }
        if precision == Some(GridPrecision::F64) {
            unsupported.push(Unsupported::F64GridsOnMetal);
        }
        if !crate::imaging::metal_kernel_set(problem, BackendRequest::Gpu) {
            unsupported.push(Unsupported::KernelSetOnMetal);
        }
    }
    unsupported.sort_unstable();
    unsupported.dedup();
    if unsupported.is_empty() {
        Ok(())
    } else {
        Err(ImplementationUnavailable { unsupported })
    }
}

/// Scientific capabilities of the major-cycle pass. Full-Mueller responses
/// have no implementation, and CASA 6.7.6.14 disabled `.alpha.pbcor`
/// (`PbCorrectedSpectralIndex`, CAS-13814), so `tclean` does not request it.
const fn supports_capability(capability: RequiredCapability) -> bool {
    matches!(
        capability,
        RequiredCapability::Polarization(_)
            | RequiredCapability::FacetedGeometry
            | RequiredCapability::WProjection
            | RequiredCapability::AwProjection
            | RequiredCapability::PrimaryBeamResponse
            | RequiredCapability::SpectralFrameTransform
            | RequiredCapability::SpectralResampling
            | RequiredCapability::CommonBeamSpectralCoupling
            | RequiredCapability::SequentialContinuumTransform
            | RequiredCapability::ConstantBasis
            | RequiredCapability::MultiDomainGeometry
            | RequiredCapability::TaylorBasis
            | RequiredCapability::ChannelLocalBasis
            | RequiredCapability::DirtyReconstruction
            | RequiredCapability::HogbomReconstruction
            | RequiredCapability::ClarkReconstruction
            | RequiredCapability::MemReconstruction
            | RequiredCapability::MultiscaleReconstruction
            | RequiredCapability::MtmfsReconstruction
            | RequiredCapability::NaturalWeighting
            | RequiredCapability::UniformWeighting
            | RequiredCapability::BriggsWeighting
            | RequiredCapability::BriggsBandwidthTaperWeighting
            | RequiredCapability::BriggsAbsoluteWeighting
            | RequiredCapability::RadialWeighting
            | RequiredCapability::UvTaper
            | RequiredCapability::UnitResponseNormalization
            | RequiredCapability::FlatNoiseNormalization
            | RequiredCapability::FlatSkyNormalization
            | RequiredCapability::PbSquareNormalization
            | RequiredCapability::Product(
                ProductKind::Psf
                    | ProductKind::Residual
                    | ProductKind::Model
                    | ProductKind::RestoredImage
                    | ProductKind::SumWeights
                    | ProductKind::Weight
                    | ProductKind::Sensitivity
                    | ProductKind::Mask
                    | ProductKind::Beam
                    | ProductKind::PrimaryBeam
                    | ProductKind::PbCorrectedImage
                    | ProductKind::TaylorTerms
                    | ProductKind::SpectralIndex
                    | ProductKind::SpectralIndexError
                    | ProductKind::SpectralCurvature
            )
    )
}

/// Nearest uses native channels. Linear keeps the interpolated plane and
/// frequency together through the shared resampler (#1121).
fn aw_multichannel_sampling_supported(
    kernel: SpectralKernel,
    source: FrequencyFrame,
    output: FrequencyFrame,
    tracked: bool,
    weighting: WeightingScheme,
) -> bool {
    use FrequencyFrame::{Barycentric, Lsrk, Rest, Topocentric};

    let common_weighting = matches!(
        weighting,
        WeightingScheme::Natural | WeightingScheme::Briggs { .. } | WeightingScheme::Uniform
    );
    match kernel {
        SpectralKernel::Nearest => {
            output != Rest || (source == Topocentric && weighting == WeightingScheme::Natural)
        }
        SpectralKernel::Cubic => match (source, output) {
            (Topocentric, Rest) => common_weighting,
            (Topocentric, Topocentric) => {
                tracked && common_weighting || weighting == WeightingScheme::Natural
            }
            (Topocentric | Barycentric, Topocentric | Barycentric) => tracked && common_weighting,
            (Lsrk | Topocentric | Barycentric, Lsrk) | (Lsrk, Topocentric | Barycentric) => {
                common_weighting
            }
            _ => false,
        },
        SpectralKernel::Linear => match (source, output) {
            (Topocentric, Rest) => weighting == WeightingScheme::Natural,
            (Lsrk, Lsrk) => true,
            (Lsrk | Topocentric | Barycentric, Lsrk | Topocentric | Barycentric) => {
                common_weighting
            }
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multi_channel_aw_rest_accepts_natural_nearest_from_topo() {
        use FrequencyFrame::{Barycentric, Lsrk, Rest, Topocentric};

        for source in [Topocentric, Lsrk, Barycentric, Rest] {
            for weighting in [
                WeightingScheme::Natural,
                WeightingScheme::Briggs { robust: 0.5 },
                WeightingScheme::Uniform,
            ] {
                assert_eq!(
                    aw_multichannel_sampling_supported(
                        SpectralKernel::Nearest,
                        source,
                        Rest,
                        true,
                        weighting
                    ),
                    source == Topocentric && weighting == WeightingScheme::Natural,
                    "REST from {source:?} with {weighting:?}",
                );
            }
        }
    }

    #[test]
    fn multi_channel_aw_accepts_verified_linear_frame_pairs() {
        let lsrk = FrequencyFrame::Lsrk;
        let topo = FrequencyFrame::Topocentric;
        let bary = FrequencyFrame::Barycentric;
        let natural = WeightingScheme::Natural;
        for frame in [
            lsrk,
            topo,
            FrequencyFrame::Barycentric,
            FrequencyFrame::Rest,
        ] {
            assert_eq!(
                aw_multichannel_sampling_supported(
                    SpectralKernel::Nearest,
                    lsrk,
                    frame,
                    true,
                    natural
                ),
                frame != FrequencyFrame::Rest,
            );
            for (weighting, converted) in [
                (natural, true),
                (WeightingScheme::Briggs { robust: 0.5 }, true),
                (WeightingScheme::Uniform, true),
                (WeightingScheme::Radial, false),
                (
                    WeightingScheme::BriggsAbsolute {
                        robust: 0.5,
                        noise_jy: 1.0,
                    },
                    false,
                ),
                (WeightingScheme::BriggsBandwidthTaper { robust: 0.5 }, false),
            ] {
                assert_eq!(
                    aw_multichannel_sampling_supported(
                        SpectralKernel::Linear,
                        frame,
                        lsrk,
                        true,
                        weighting
                    ),
                    frame == lsrk
                        || (matches!(
                            frame,
                            FrequencyFrame::Topocentric | FrequencyFrame::Barycentric
                        ) && converted),
                    "linear from {frame:?} with {weighting:?}",
                );
                for (source, expected) in [
                    (
                        lsrk,
                        frame == lsrk || ((frame == topo || frame == bary) && converted),
                    ),
                    (
                        topo,
                        (converted && (frame == lsrk || frame == topo || frame == bary))
                            || (frame == FrequencyFrame::Rest && weighting == natural),
                    ),
                    (
                        bary,
                        converted && (frame == lsrk || frame == topo || frame == bary),
                    ),
                    (FrequencyFrame::Rest, false),
                ] {
                    assert_eq!(
                        aw_multichannel_sampling_supported(
                            SpectralKernel::Linear,
                            source,
                            frame,
                            true,
                            weighting
                        ),
                        expected,
                        "linear from {source:?} to {frame:?} with {weighting:?}",
                    );
                }
            }
            assert!(!aw_multichannel_sampling_supported(
                SpectralKernel::Identity,
                lsrk,
                frame,
                true,
                natural
            ));
        }
    }

    #[test]
    fn multi_channel_aw_cubic_accepts_verified_frame_pairs() {
        use FrequencyFrame::{Barycentric, Lsrk, Rest, Topocentric};

        for source in [Lsrk, Topocentric, Barycentric, Rest] {
            for output in [Lsrk, Topocentric, Barycentric, Rest] {
                for (weighting, supported) in [
                    (WeightingScheme::Natural, true),
                    (WeightingScheme::Briggs { robust: 0.5 }, true),
                    (WeightingScheme::Uniform, true),
                    (WeightingScheme::Radial, false),
                ] {
                    assert_eq!(
                        aw_multichannel_sampling_supported(
                            SpectralKernel::Cubic,
                            source,
                            output,
                            true,
                            weighting
                        ),
                        match (source, output) {
                            (Topocentric, Rest) => supported,
                            (
                                Lsrk | Topocentric | Barycentric,
                                Lsrk | Topocentric | Barycentric,
                            ) => {
                                supported
                            }
                            _ => false,
                        },
                        "cubic from {source:?} to {output:?} with {weighting:?}",
                    );
                }
            }
        }
    }

    #[test]
    fn multi_channel_aw_cubic_accepts_natural_on_the_topo_data_axis() {
        for weighting in [
            WeightingScheme::Natural,
            WeightingScheme::Briggs { robust: 0.5 },
            WeightingScheme::Uniform,
        ] {
            assert_eq!(
                aw_multichannel_sampling_supported(
                    SpectralKernel::Cubic,
                    FrequencyFrame::Topocentric,
                    FrequencyFrame::Topocentric,
                    false,
                    weighting,
                ),
                weighting == WeightingScheme::Natural,
            );
        }
    }

    #[test]
    fn the_pass_runs_every_convolution_function_set_and_publication_beam() {
        for capability in [
            RequiredCapability::WProjection,
            RequiredCapability::AwProjection,
            RequiredCapability::PrimaryBeamResponse,
            RequiredCapability::Product(ProductKind::Weight),
            RequiredCapability::Product(ProductKind::Sensitivity),
            RequiredCapability::Product(ProductKind::PrimaryBeam),
            RequiredCapability::Product(ProductKind::PbCorrectedImage),
            RequiredCapability::Polarization(PolarizationCoordinate::StokesQ),
            RequiredCapability::Polarization(PolarizationCoordinate::CircularRl),
            RequiredCapability::FacetedGeometry,
            RequiredCapability::UvTaper,
        ] {
            assert!(supports_capability(capability), "{capability:?}");
        }
    }

    #[test]
    fn full_mueller_and_the_corrected_spectral_index_wait() {
        for capability in [
            RequiredCapability::FullMuellerResponse,
            RequiredCapability::Product(ProductKind::PbCorrectedSpectralIndex),
        ] {
            assert!(!supports_capability(capability), "{capability:?}");
        }
    }
}
