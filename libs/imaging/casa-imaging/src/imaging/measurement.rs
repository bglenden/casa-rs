// SPDX-License-Identifier: LGPL-3.0-or-later
//! The measurement operator, spectral resampler and weighting rule of one
//! compiled problem, projected from `CompiledProblem`.

use casa_core::Correlation;
use casa_imaging_model::{
    AntennaResponseClass, CompiledImageDomain, CompiledProblem, DensityCells,
    DomainGridderOverride, FrequencyFrame, InstrumentModel, NativeSpacingSelection,
    ReconstructionBasis, SpectralKernel, SpectralWcs, WProjectionContract,
};
use casa_imaging_operator::{
    AiryDish, AwCatalog, Awp2Sampling, Basis, CacheBound, CacheCharge, ConvolutionFunctionSet,
    DensityCellRule, DensityGridShape, GridGeometry, GridPadding, GridPrecision, ImageExtent,
    MeasurementOperator, MosaicBufferBand, MosaicPb, MosaicRules, MosaicWindow, PaddingFactor,
    PolarizationRouting, PrimaryBeam, SpectralAxis, SpectralResampler, Spheroidal, WAdmitRule,
    WPlaneCount, WPlanes, should_use_wstack,
};
use casa_imaging_runtime::pass::{BackendChoice, RowSamples};
use casa_imaging_runtime::{
    Demand, FRAME_MARGIN, HostResources, Reservation, ResourcePolicy, admit_owned, free_memory,
    row_layout,
};

use super::ImagingError;
use super::observation_source::StoreKeys;
use crate::{AwCatalogDeployment, Awp2Deployment, BackendRequest};

/// Widefield W-stacking (`wgridder`) contract attached to a single-domain
/// `wproject` [`DomainOperator`] when [`should_use_wstack`] selects W-stacking
/// over single-FFT [`WPlanes`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct WStackDomainSpec {
    /// CASA `WProjectFT` `|w|` admission rule (`owp`).
    pub(crate) admit_rule: WAdmitRule,
    /// Selected-observation `max(|w|)` estimate in wavelengths from compilation.
    pub(crate) contract_max_w_lambda: f64,
}

/// The operator of one image domain and the resampler that places rows on
/// its planes.
pub(crate) struct DomainOperator {
    pub(crate) operator: MeasurementOperator,
    pub(crate) resampler: SpectralResampler,
    /// Whether the kernel set grids a sensitivity (weight) image
    /// (`ConvolutionFunctionSet::weight_taps`): mosaic and AW.
    pub(crate) weight_image: bool,
    /// Present when this domain executes via improved W-stacking (`wgridder`)
    /// rather than single-FFT [`WPlanes`].
    pub(crate) wstack: Option<WStackDomainSpec>,
    /// The charge of the kernel set, held while the operator lives.
    kernels: Kernels,
}

/// The charge of a kernel set: admitted before the set was built or, for
/// an AW catalog whose holders are the passes' workers, admitted once the
/// run has chosen its workers (#737).
enum Kernels {
    Admitted {
        _charge: Reservation,
    },
    /// An AW catalog's charge at its cache's bound, for at most `ceiling`
    /// holders. An `automatic` bound (`cf_resident_mb = auto`) rises, as the
    /// charge is admitted, into the memory the chosen workers leave (#449).
    Catalog {
        charge: CacheCharge,
        bound: CacheBound,
        ceiling: usize,
        automatic: bool,
    },
}

impl DomainOperator {
    /// The charge held with an already-admitted kernel set.
    pub(crate) fn retained_kernel_bytes(&self) -> u64 {
        match &self.kernels {
            Kernels::Admitted { _charge } => _charge.memory(),
            Kernels::Catalog { .. } => 0,
        }
    }

    /// Bytes the kernel set still to be admitted holds for passes on
    /// `workers` streaming workers, at most the ceiling it was opened for,
    /// at its cache's bound now; zero for a set already admitted.
    pub(crate) fn pending_kernel_bytes(&self, workers: usize) -> u64 {
        match &self.kernels {
            Kernels::Admitted { .. } => 0,
            Kernels::Catalog {
                charge,
                bound,
                ceiling,
                ..
            } => charge.bytes(workers.clamp(1, *ceiling), bound.bytes()),
        }
    }

    /// Admit the kernel set's charge for passes on `workers` streaming
    /// workers, if it is still to be admitted. An automatic cell cache first
    /// takes what it can of `spare`, the bytes the run's chosen workers
    /// leave free: every cell when they fit, otherwise as much more bound as
    /// `spare` allows. What the raise costs comes off `spare`, and what it
    /// saves goes back for the next catalog ([`CacheCharge::raise_within`]).
    pub(crate) fn admit_kernels(
        &mut self,
        admission: KernelAdmission<'_>,
        workers: usize,
        spare: &mut u64,
    ) -> Result<(), ImagingError> {
        if let Kernels::Catalog {
            charge,
            bound,
            ceiling,
            automatic,
        } = &self.kernels
        {
            let holders = workers.clamp(1, *ceiling);
            let minimum = charge.bytes(holders, bound.bytes());
            if *automatic {
                let floor_bytes = bound.bytes() as u64;
                let spare_before_bytes = *spare;
                let charged_before_bytes = minimum;
                let charged_after_bytes = charge.raise_within(holders, bound, spare);
                let every_bytes = charge.every_bytes();
                let raised_bytes = bound.bytes().min(every_bytes as usize) as u64;
                tracing::info!(
                    target: "casa_imaging::aw_cell_cache",
                    floor_bytes,
                    raised_bytes,
                    every_bytes,
                    charged_before_bytes,
                    charged_after_bytes,
                    spare_before_bytes,
                    holders = holders as u64,
                    "AW cell cache: {:.0} MB of {:.0} MB of cells resident at most (auto)",
                    raised_bytes as f64 / 1e6,
                    every_bytes as f64 / 1e6
                );
            }
            let memory = charge.bytes(holders, bound.bytes());
            self.kernels = Kernels::Admitted {
                _charge: admit_owned(
                    admission.host,
                    admission.policy,
                    &Demand {
                        phase: "convolution functions",
                        memory,
                    },
                    memory.saturating_sub(minimum),
                    casa_imaging_runtime::OwnerBytes {
                        cf_cells: memory,
                        ..Default::default()
                    },
                )?,
            };
        }
        Ok(())
    }
}

/// Correlation types every block delivers, in block order: the first
/// source's selection, which every partition of every source must share.
pub(crate) fn selected_correlations(
    problem: &CompiledProblem,
) -> Result<Vec<Correlation>, ImagingError> {
    let mut layouts = problem
        .observation_transaction()
        .read_set()
        .sources()
        .iter()
        .flat_map(|source| source.selection().partitions())
        .map(|selection| {
            selection
                .products()
                .iter()
                .map(|product| product.correlation_type())
                .collect::<Vec<_>>()
        });
    let first = layouts.next().ok_or(ImagingError::Unsupported {
        reason: "the selection names no correlations",
    })?;
    if layouts.any(|layout| layout != first) {
        return Err(ImagingError::Unsupported {
            reason: "selected partitions differ in their correlations",
        });
    }
    Ok(first)
}

/// The most samples a row of `problem`'s source places and predicts on any
/// of its image domains, which share one resampler
/// ([`SpectralResampler::samples_per_row`],
/// [`SpectralResampler::prediction_samples_per_row`]).
pub(crate) fn row_samples(problem: &CompiledProblem) -> Result<RowSamples, ImagingError> {
    let basis = basis(problem)?;
    let spectrum = row_layout(problem).spectrum;
    let mut placed = 0_usize;
    let mut predicted = 0_usize;
    for domain in problem.geometry().domains() {
        let resampler = resampler(problem, domain, basis, 1.0)?;
        placed = placed.max(resampler.samples_per_row(spectrum));
        predicted = predicted.max(resampler.prediction_samples_per_row(spectrum.channels));
    }
    Ok(RowSamples { placed, predicted })
}

/// The grid basis of the compiled reconstruction basis. A Taylor basis
/// expands about the image's reference frequency.
pub(crate) fn basis(problem: &CompiledProblem) -> Result<Basis, ImagingError> {
    Ok(match problem.reconstruction().basis() {
        ReconstructionBasis::Constant => Basis::Constant,
        ReconstructionBasis::Taylor { terms } => Basis::Taylor {
            terms: terms as u32,
            reference_hz: reference_frequency_hz(problem)?,
        },
        ReconstructionBasis::ChannelLocal { channels } => Basis::ChannelLocal {
            planes: channels as u32,
        },
    })
}

/// The image's spectral reference frequency (CASA `reffreq`).
pub(crate) fn reference_frequency_hz(problem: &CompiledProblem) -> Result<f64, ImagingError> {
    match problem.geometry().spectral().wcs() {
        SpectralWcs::Linear {
            reference_frequency_hz,
            ..
        } => Ok(*reference_frequency_hz),
        SpectralWcs::Tabular {
            channel_centres_hz, ..
        } => Ok(channel_centres_hz[0]),
    }
}

/// The grid precision: the requested one, else (`gridprecision = auto`) f64 on the
/// CPU for every basis, since CASA accumulates its grids in double
/// (`useDoublePrec`, `SynthesisUtilMethods.cc:3722`), and f32 on Metal,
/// which accumulates in `f32` only.
///
/// A cube is no exception: an f32 running sum drifts with the number of
/// samples a cell takes, and a mosaic's weight image takes every sample of
/// a channel at the uv origin (#659).
pub(crate) const fn precision(
    backend: BackendChoice,
    requested: Option<GridPrecision>,
) -> GridPrecision {
    if let Some(precision) = requested {
        return precision;
    }
    match backend {
        BackendChoice::Cpu => GridPrecision::F64,
        BackendChoice::Metal => GridPrecision::F32,
    }
}

/// Whether every image domain grids with the standard kernel set.
pub(crate) fn standard_kernel_set(problem: &CompiledProblem) -> bool {
    problem
        .geometry()
        .domains()
        .iter()
        .all(|domain| domain_kernel_set_kind(problem, domain) == KernelSetKind::Standard)
}

/// Whether faceted domains grid with the standard kernel set.
pub(crate) fn faceted_standard_kernel_set(problem: &CompiledProblem) -> bool {
    problem
        .geometry()
        .domains()
        .iter()
        .filter(|domain| domain.facets().len() > 1)
        .all(|domain| domain_kernel_set_kind(problem, domain) == KernelSetKind::Standard)
}

/// Whether the installed gridders image polarized Taylor families across
/// all domains.
pub(crate) fn polarized_taylor_kernel_set(problem: &CompiledProblem) -> bool {
    problem.geometry().domains().iter().all(|domain| {
        matches!(
            domain_kernel_set_kind(problem, domain),
            KernelSetKind::Standard
                | KernelSetKind::Mosaic
                | KernelSetKind::WPlanes
                | KernelSetKind::Aw
        )
    })
}

/// Keep explicit `AW`/`AWP2` wide-field requests separate from automatic
/// selection until representative timing rows beat balanced CPU `f64`
/// execution; single-domain `WPlanes` uses Metal under `auto` (backed by M4
/// `FP-32hd` probes and T1 laws).
pub(crate) fn metal_kernel_set(problem: &CompiledProblem, request: BackendRequest) -> bool {
    let domains = problem.geometry().domains();
    domains
        .iter()
        .all(|domain| match domain_kernel_set_kind(problem, domain) {
            KernelSetKind::Standard => true,
            KernelSetKind::Mosaic => !mosaic_conjugate_beams(problem),
            KernelSetKind::WPlanes => domains.len() == 1,
            KernelSetKind::Aw | KernelSetKind::Awp2 => {
                request == BackendRequest::Gpu && domains.len() == 1
            }
        })
}

/// Whether the problem's mosaic grids with its conjugate beams.
fn mosaic_conjugate_beams(problem: &CompiledProblem) -> bool {
    problem
        .science()
        .measurement_equation()
        .mosaic_conjugate_beams()
}

/// Whether the problem's kernel sets grid several MeasurementSets: the
/// standard set and the W planes, which key no row on its MeasurementSet,
/// and the mosaic set, which keys its beams on each row's window key and
/// dish classes over every MeasurementSet ([`StoreKeys`]). The AW catalog
/// keys its cells on the first MeasurementSet's frequencies and first
/// cross-correlation sample.
pub(crate) fn multi_store_kernel_set(problem: &CompiledProblem) -> bool {
    problem.geometry().domains().iter().all(|domain| {
        matches!(
            domain_kernel_set_kind(problem, domain),
            KernelSetKind::Standard | KernelSetKind::WPlanes | KernelSetKind::Mosaic
        )
    })
}

/// Which kernel set the compiled problem's measurement equation names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KernelSetKind {
    /// The standard spheroidal set (`GridFT`).
    Standard,
    /// W-projection planes (`WProjectFT`).
    WPlanes,
    /// The heterogeneous-array mosaic beams (`MosaicFT` with
    /// `HetArrayConvFunc`).
    Mosaic,
    /// The AW catalog (`AWProjectFT`).
    Aw,
    /// The resident AWPLPG kernels.
    Awp2,
}

fn kernel_set_kind(problem: &CompiledProblem) -> KernelSetKind {
    let equation = problem.science().measurement_equation();
    if equation.aw_projection().is_some() {
        KernelSetKind::Aw
    } else if equation.w_projection().is_some() {
        KernelSetKind::WPlanes
    } else if matches!(
        problem.science().instrument_model(),
        Some(InstrumentModel::CasaVlaAwplpg | InstrumentModel::CasaVlaAwplpgSquint)
    ) {
        KernelSetKind::Awp2
    } else if matches!(
        problem.science().instrument_model(),
        Some(
            InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1
                | InstrumentModel::CasaEvlaCommonInterferometricResponseV1
                | InstrumentModel::CasaVlaCommon { .. }
                | InstrumentModel::CasaAiryHeterogeneousInterferometricResponseV1
        )
    ) {
        KernelSetKind::Mosaic
    } else {
        KernelSetKind::Standard
    }
}

fn domain_kernel_set_kind(
    problem: &CompiledProblem,
    domain: &CompiledImageDomain,
) -> KernelSetKind {
    match domain.gridder_override() {
        DomainGridderOverride::Inherit => kernel_set_kind(problem),
        DomainGridderOverride::Standard => KernelSetKind::Standard,
        DomainGridderOverride::WProjection(_) => KernelSetKind::WPlanes,
    }
}

/// The operator of a chart of `extent` (an image domain, or one of its
/// facets) with the kernel set the domain names: the
/// standard spheroidal set, W-projection planes sized by the W contract,
/// the mosaic primary beams of the selected windows, or the AW catalog of
/// `aw_catalog`, in the requested precision or the one `backend` grids at.
/// The mosaic set takes one dish per aperture class of `keys`
/// (`HetArrayConvFunc::findAntennaSizes`), the order the rows' antenna
/// types index, and the beams of each window under its key. Mosaic and AW
/// grid without padding (CASA `MosaicFT`, `AWProjectFT`); the others on
/// CASA's composite-padded grid.
/// The kernel set is admitted as [`kernel_set`] says, and its charge lives
/// with the operator.
#[allow(clippy::too_many_arguments)]
pub(crate) fn domain_operator(
    problem: &CompiledProblem,
    domain: &CompiledImageDomain,
    extent: ImageExtent,
    frequency_scale: f64,
    correlations: &[Correlation],
    backend: BackendChoice,
    requested_precision: Option<GridPrecision>,
    requested_padding: Option<PaddingFactor>,
    deployment: (Option<(&AwCatalogDeployment, f64)>, Option<&Awp2Deployment>),
    keys: &StoreKeys,
    admission: KernelAdmission<'_>,
) -> Result<DomainOperator, ImagingError> {
    let kind = domain_kernel_set_kind(problem, domain);
    let w_contract = match domain.gridder_override() {
        DomainGridderOverride::Inherit => problem.science().measurement_equation().w_projection(),
        DomainGridderOverride::Standard => None,
        DomainGridderOverride::WProjection(contract) => Some(contract),
    };
    // Each CASA facet's GridFT pads its own facet grid.
    let padding = match kind {
        KernelSetKind::Standard => {
            GridPadding::CasaComposite(requested_padding.unwrap_or(PaddingFactor::TCLEAN))
        }
        KernelSetKind::WPlanes => GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        KernelSetKind::Mosaic | KernelSetKind::Aw | KernelSetKind::Awp2 => GridPadding::None,
    };
    let geometry = GridGeometry::new(extent, padding)?;
    let polarization = PolarizationRouting::compile(
        correlations,
        problem.reconstruction().polarization().coordinates(),
    )?;
    let basis = basis(problem)?;
    let mut resampler = resampler(problem, domain, basis, frequency_scale)?;
    if super::rest_aw_uses_native_wavelengths(problem)
        && problem.weighting().casa_cube_density_padding().is_some()
    {
        resampler = resampler.with_rest_aw_density();
    }
    // The catalog uses a scaled BARY axis. Restore the reporting LSRK
    // frequency for CASA's Float rounding and retain our projected uvw.
    let spectral = problem.geometry().spectral();
    if let Some((_, scale)) = deployment.0
        && spectral.source_frame() == FrequencyFrame::Lsrk
        && spectral.output_frame() == FrequencyFrame::Barycentric
        && problem.science().spectral().sampling().kernel() == SpectralKernel::Cubic
    {
        resampler = resampler.with_density_wavelength_scale(scale);
    }
    let single_domain = problem.geometry().domains().len() == 1
        && problem.geometry().domains()[0].facets().len() == 1;
    let (cf, kernels, wstack) = if kind == KernelSetKind::WPlanes
        && let Some(contract) = w_contract
        && should_use_wstack(
            &geometry,
            basis,
            &polarization,
            contract.planes().map(std::num::NonZeroUsize::get),
            contract.maximum_abs_w_lambda(),
            single_domain,
        ) {
        let count = w_plane_count(contract)?;
        let admit_rule = WAdmitRule::from_w_plane_count(&geometry, count);
        let spec = WStackDomainSpec {
            admit_rule,
            contract_max_w_lambda: contract.maximum_abs_w_lambda(),
        };
        tracing::info!(
            grid_nx = geometry.grid_shape()[0],
            grid_ny = geometry.grid_shape()[1],
            contract_max_w_lambda = format_args!("{:.1}", contract.maximum_abs_w_lambda()),
            wprojplanes = admit_rule.planes,
            "widefield wproject dispatching to improved W-stacking (wgridder)"
        );
        let charge = admission.admit("convolution functions", Spheroidal::bytes(&geometry))?;
        (
            Box::new(Spheroidal::new(&geometry, &polarization)) as Box<dyn ConvolutionFunctionSet>,
            Kernels::Admitted { _charge: charge },
            Some(spec),
        )
    } else {
        let (cf, kernels) = kernel_set(
            problem,
            kind,
            w_contract,
            (&geometry, &polarization),
            deployment,
            keys,
            admission,
        )?;
        (cf, kernels, None)
    };
    Ok(DomainOperator {
        operator: MeasurementOperator::new(
            geometry,
            basis,
            polarization,
            cf,
            precision(backend, requested_precision),
        ),
        resampler,
        weight_image: matches!(
            kind,
            KernelSetKind::Mosaic | KernelSetKind::Aw | KernelSetKind::Awp2
        ),
        wstack,
        kernels,
    })
}

/// Build a lightweight standard continuum [`DomainOperator`] for density
/// weighting on `domain`, allowing both even and odd image dimensions.
pub(crate) fn standard_density_operator(
    problem: &CompiledProblem,
    domain: &CompiledImageDomain,
    correlations: &[Correlation],
    admission: KernelAdmission<'_>,
) -> Result<DomainOperator, ImagingError> {
    let shape = domain.shape().pixels();
    let extent = ImageExtent {
        shape,
        increment_rad: domain.direction().increment_rad(),
        reference_pixel: [shape[0] / 2, shape[1] / 2],
    };
    let geometry = GridGeometry::new(extent, GridPadding::CasaComposite(PaddingFactor::TCLEAN))?;
    let polarization = PolarizationRouting::compile(
        correlations,
        problem.reconstruction().polarization().coordinates(),
    )?;
    let basis = Basis::Constant;
    let resampler = SpectralResampler::direct(basis)?;
    let (cf, kernels) = kernel_set(
        problem,
        KernelSetKind::Standard,
        None,
        (&geometry, &polarization),
        (None, None),
        &StoreKeys::new([], Vec::new()),
        admission,
    )?;
    Ok(DomainOperator {
        operator: MeasurementOperator::new(geometry, basis, polarization, cf, GridPrecision::F64),
        resampler,
        weight_image: false,
        wstack: None,
        kernels,
    })
}

/// Where a run admits its kernel sets: its host and policy, and the most
/// workers that fetch cells from a paged set, the policy's; the run admits
/// a paged set's charge once it has chosen how many do
/// ([`DomainOperator::admit_kernels`]).
#[derive(Clone, Copy)]
pub(crate) struct KernelAdmission<'a> {
    pub(crate) host: &'a HostResources,
    pub(crate) policy: &'a ResourcePolicy,
    pub(crate) workers: usize,
}

impl KernelAdmission<'_> {
    fn admit(self, phase: &'static str, memory: u64) -> Result<Reservation, ImagingError> {
        Ok(admit_owned(
            self.host,
            self.policy,
            &Demand { phase, memory },
            0,
            casa_imaging_runtime::OwnerBytes {
                cf_cells: memory,
                ..Default::default()
            },
        )?)
    }
}

fn w_plane_count(contract: WProjectionContract) -> Result<WPlaneCount, ImagingError> {
    match (contract.planes(), contract.statistics()) {
        (Some(planes), _) => Ok(WPlaneCount::Fixed(planes.get() as u32)),
        (None, Some(statistics)) => Ok(WPlaneCount::Auto {
            min_w: statistics.minimum_abs_w_lambda(),
            max_w: contract.maximum_abs_w_lambda(),
            rms_w: statistics.rms_w_lambda(),
        }),
        (None, None) => Err(ImagingError::Unsupported {
            reason: "an automatic W-plane count needs the selection's w statistics",
        }),
    }
}

/// Build one chart's W kernels on bounded parallel lanes and retain their exact
/// resident charge.
fn w_kernel_set(
    geometry: &GridGeometry,
    polarization: &PolarizationRouting,
    count: WPlaneCount,
    admission: KernelAdmission<'_>,
) -> Result<(WPlanes, Kernels), ImagingError> {
    let screen_budget = free_memory(admission.host, admission.policy) / 2;
    // No stream producer runs during setup, so W-plane generation may use the
    // policy's full compute worker count rather than `streaming_workers`.
    let build_workers = admission.policy.cores(admission.host).workers.max(1);
    let lanes = (1..=build_workers)
        .rev()
        .find(|&lanes| {
            WPlanes::screens_bytes(geometry, count, lanes).is_ok_and(|bytes| bytes <= screen_budget)
        })
        .unwrap_or(1);
    let screening = admission.admit(
        "W-projection screens",
        WPlanes::screens_bytes(geometry, count, lanes)?,
    )?;
    let fixed = WPlanes::fixed_resident_bytes(geometry, count)?;
    let kernels = std::sync::Mutex::new(admission.admit("convolution functions", fixed)?);
    let set = WPlanes::build_admitted(
        geometry,
        polarization,
        count,
        lanes,
        |cell_bytes| -> Result<(), ImagingError> {
            let charge = admission.admit("convolution functions", cell_bytes)?;
            kernels
                .lock()
                .expect("kernel reservation lock poisoned")
                .join(charge);
            Ok(())
        },
    )?;
    drop(screening);
    let mut kernels = kernels
        .into_inner()
        .expect("kernel reservation lock poisoned");
    kernels.retain(set.resident_bytes());
    tracing::debug!(
        target: "casa_imaging::w_kernel_charge",
        lanes,
        resident_bytes = set.resident_bytes(),
        reserved_bytes = kernels.memory(),
        "W-projection kernels retained"
    );
    Ok((set, Kernels::Admitted { _charge: kernels }))
}

/// The kernel set of `kind` on `geometry` routing `polarization`, with the
/// charge of what it holds, admitted before it is built. W-projection and
/// mosaic sets are built in two stages, their screens and then the kernels
/// cut from them, each admitted before it allocates; the screens' charge
/// is released once the kernels are built. An AW catalog's charge, its
/// cache bound and what its workers can hold beyond it
/// ([`AwCatalog::charge_bytes`]), is known once its index is read, for
/// each count of workers up to `admission`'s, and is admitted when the run
/// has chosen its workers.
fn kernel_set(
    problem: &CompiledProblem,
    kind: KernelSetKind,
    w_contract: Option<WProjectionContract>,
    (geometry, polarization): (&GridGeometry, &PolarizationRouting),
    (aw_catalog, awp2): (Option<(&AwCatalogDeployment, f64)>, Option<&Awp2Deployment>),
    keys: &StoreKeys,
    admission: KernelAdmission<'_>,
) -> Result<(Box<dyn ConvolutionFunctionSet>, Kernels), ImagingError> {
    const PHASE: &str = "convolution functions";
    Ok(match kind {
        KernelSetKind::Standard => {
            let kernels = admission.admit(PHASE, Spheroidal::bytes(geometry))?;
            (
                Box::new(Spheroidal::new(geometry, polarization)),
                Kernels::Admitted { _charge: kernels },
            )
        }
        KernelSetKind::WPlanes => {
            let contract = w_contract.expect("the kind names a W contract");
            let count = w_plane_count(contract)?;
            let (set, kernels) = w_kernel_set(geometry, polarization, count, admission)?;
            (Box::new(set), kernels)
        }
        KernelSetKind::Mosaic => {
            let (set, kernels) =
                mosaic_kernel_set(problem, geometry, polarization, keys, admission)?;
            (Box::new(set), kernels)
        }
        KernelSetKind::Awp2 => {
            let deployment = awp2.ok_or(ImagingError::Unsupported {
                reason: "AWP2 requires a VLA dish surface and beam frequencies",
            })?;
            let sampling = if deployment.pa_centres.is_empty() {
                Awp2Sampling::new(geometry, deployment.single_field)?
            } else if [Correlation::RR, Correlation::LL]
                .iter()
                .all(|hand| polarization.correlations().contains(hand))
            {
                Awp2Sampling::squinted(geometry)?
            } else {
                return Err(ImagingError::Unsupported {
                    reason: "AWP2 squint requires RR and LL data (#1071)",
                });
            };
            let screen_charge = admission.admit(
                "AWP2 aperture screens",
                sampling.screens_bytes(
                    deployment.frequencies_hz.len(),
                    deployment.w_planes.len(),
                    deployment.pa_centres.len(),
                ),
            )?;
            let screens = sampling.screens(
                &deployment.frequencies_hz,
                deployment.surface.clone(),
                deployment.legacy_vla,
                &deployment.w_planes,
                &deployment.pa_centres,
            )?;
            let mut kernels = admission.admit(PHASE, screens.kernel_bytes(geometry))?;
            let set = screens.finish(
                geometry,
                polarization,
                deployment.frequencies_hz.clone(),
                deployment.w_planes.clone(),
                deployment.row_frequency_hz,
                (deployment.pa_centres.clone(), deployment.feed_angle_rad),
            );
            drop(screen_charge);
            kernels.retain(set.resident_bytes());
            (Box::new(set), Kernels::Admitted { _charge: kernels })
        }
        KernelSetKind::Aw => {
            let (deployment, gridding_frequency_scale) =
                aw_catalog.ok_or(ImagingError::Unsupported {
                    reason: "an A-projection run needs its convolution-function catalog",
                })?;
            let catalog = AwCatalog::open_casa(
                &deployment.root,
                deployment.indexing.clone(),
                geometry,
                polarization,
                deployment.resident_bytes,
            )?
            .with_prediction_frequency_scale(gridding_frequency_scale)
            .with_native_prediction_frequency(super::rest_aw_uses_native_wavelengths(problem));
            let kernels = Kernels::Catalog {
                charge: catalog.cache_charge(),
                bound: catalog.cache_bound(),
                ceiling: admission.workers.max(1),
                automatic: deployment.automatic,
            };
            (Box::new(catalog), kernels)
        }
    })
}

/// Common and heterogeneous mosaics both release their screen scratch
/// after packing. Retain only the dense cells, mapping and image correction
/// counted by MosaicPb::resident_bytes for the lifetime of this set.
fn mosaic_kernel_set(
    problem: &CompiledProblem,
    geometry: &GridGeometry,
    polarization: &PolarizationRouting,
    keys: &StoreKeys,
    admission: KernelAdmission<'_>,
) -> Result<(MosaicPb, Kernels), ImagingError> {
    if keys.dish_classes.is_empty() {
        return Err(ImagingError::Unsupported {
            reason: "the mosaic set needs the dishes of its instrument model",
        });
    }
    let dishes = keys
        .dish_classes
        .iter()
        .map(|class| match class {
            AntennaResponseClass::CasaAlma12m => AiryDish::casa_alma(12.0, geometry).into(),
            AntennaResponseClass::CasaAca7m => AiryDish::casa_alma(7.0, geometry).into(),
            AntennaResponseClass::CasaVla => match problem.science().instrument_model() {
                Some(InstrumentModel::CasaVlaCommon { nvss: true }) => PrimaryBeam::VLA_NVSS,
                _ => PrimaryBeam::VLA,
            },
            AntennaResponseClass::CasaEvla => {
                keys.mosaic_voltage_pattern.unwrap_or(PrimaryBeam::Evla)
            }
            AntennaResponseClass::CasaAiry {
                dish_diameter_m_bits,
            } => AiryDish::casa_airy(f64::from_bits(*dish_diameter_m_bits)).into(),
        })
        .collect::<Vec<_>>();
    let frequency_hz = reference_frequency_hz(problem)?;
    let rest = problem.geometry().spectral().output_frame() == FrequencyFrame::Rest;
    let rest_resampler = rest
        .then(|| {
            resampler(
                problem,
                &problem.geometry().domains()[0],
                basis(problem)?,
                1.0,
            )
        })
        .transpose()?;
    let windows = mosaic_windows(problem, keys, rest_resampler.as_ref())?;
    if keys.dish_classes.as_slice() == [AntennaResponseClass::CasaVla] {
        let screening = admission.admit(
            "common mosaic screens",
            MosaicPb::simple_imaging_bytes(geometry, &windows)?,
        )?;
        let screens =
            MosaicPb::simple_imaging_screens(geometry, polarization, dishes[0], &windows)?;
        let mut kernels = admission.admit("convolution functions", screens.kernel_bytes())?;
        let set = screens.finish()?;
        drop(screening);
        kernels.retain(set.resident_bytes());
        return Ok((set, Kernels::Admitted { _charge: kernels }));
    }
    let rules = if mosaic_conjugate_beams(problem) {
        MosaicRules::TcleanConjugateBeams
    } else {
        MosaicRules::Tclean
    };
    let screening = admission.admit(
        "mosaic screens",
        MosaicPb::screens_bytes(rules, geometry, frequency_hz, &dishes, &windows)?,
    )?;
    let screens = MosaicPb::screens(
        rules,
        geometry,
        polarization,
        frequency_hz,
        &dishes,
        &windows,
    )?;
    let mut kernels = admission.admit("convolution functions", screens.kernel_bytes())?;
    let set = screens.finish()?;
    drop(screening);
    kernels.retain(set.resident_bytes());
    Ok((set, Kernels::Admitted { _charge: kernels }))
}

/// The selected spectral windows of every store under their keys
/// (`keys`), as the mosaic set keys them (CASA's `msId_spw`): every
/// channel of the window, its first channel width and the selected
/// channels at its first visibility buffer in the beam selection frame.
/// For tracked cubes, use the frequencies passed by `MosaicFT::put`
/// after `FTMachine::interpolateFrequencyTogrid` in REST.
fn mosaic_windows(
    problem: &CompiledProblem,
    keys: &StoreKeys,
    rest_resampler: Option<&SpectralResampler>,
) -> Result<Vec<MosaicWindow>, ImagingError> {
    let mut windows = Vec::new();
    let sources = problem.observation_transaction().read_set().sources();
    for (store, source) in sources.iter().enumerate() {
        for window in source.selection().spectral_windows() {
            let catalog = window
                .coordinate_catalog()
                .ok_or(ImagingError::Unsupported {
                    reason: "the mosaic set needs every window's channel frequencies",
                })?;
            let [factor, topo] =
                window
                    .first_buffer_beam_factors()
                    .ok_or(ImagingError::Unsupported {
                        reason: "the mosaic set needs every window's LSRK factor",
                    })?;
            let selected = window
                .channel_indices()
                .iter()
                .map(|index| {
                    catalog
                        .channel_frequency_hz(*index as usize)
                        .map(|hz| hz * factor)
                        .ok_or(ImagingError::Unsupported {
                            reason: "a selected channel lies outside its window",
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let (selected, buffer_band) = if let Some(resampler) = rest_resampler {
                let native_band = MosaicBufferBand {
                    channels: selected.len(),
                    lowest_topocentric_hz: selected.iter().copied().fold(f64::INFINITY, f64::min)
                        * (topo / factor),
                };
                let mut selection_centres = None;
                if super::uses_tracked_widths(problem)
                    && let Some(NativeSpacingSelection::Pair(pair)) = window.native_spacing()
                {
                    selection_centres =
                        Some(pair.map(|index| {
                            catalog.channel_frequencies_hz()[index as usize] * factor
                        }));
                }
                (
                    resampler.mosaic_buffer_frequencies(selected, selection_centres),
                    Some(native_band),
                )
            } else {
                (selected, None)
            };
            windows.push(MosaicWindow {
                spectral_window: keys.window(store, window.spectral_window_id()),
                window_frequencies_hz: catalog.channel_frequencies_hz().to_vec(),
                channel_width_hz: catalog.first_channel_width_hz(),
                selected_frequencies_hz: selected,
                buffer_band,
            });
        }
    }
    Ok(windows)
}

pub(crate) fn image_extent(domain: &CompiledImageDomain) -> Result<ImageExtent, ImagingError> {
    let direction = domain.direction();
    let reference = direction.reference_pixel();
    if reference
        .iter()
        .any(|pixel| pixel.fract() != 0.0 || *pixel < 0.0)
    {
        return Err(ImagingError::Unsupported {
            reason: "an odd image size is not supported: the reference pixel, half the size, \
                     must be a whole pixel",
        });
    }
    Ok(ImageExtent {
        shape: domain.shape().pixels(),
        increment_rad: direction.increment_rad(),
        reference_pixel: [reference[0] as usize, reference[1] as usize],
    })
}

/// CASA `FTMachine` channel mapping for a channel-local basis; every native
/// channel on plane 0 otherwise.
fn resampler(
    problem: &CompiledProblem,
    domain: &CompiledImageDomain,
    basis: Basis,
    frequency_scale: f64,
) -> Result<SpectralResampler, ImagingError> {
    let Basis::ChannelLocal { planes } = basis else {
        return Ok(SpectralResampler::direct(basis)?);
    };
    let kernel = match problem.science().spectral().sampling().kernel() {
        SpectralKernel::Nearest | SpectralKernel::Identity => {
            casa_imaging_operator::SpectralKernel::Nearest
        }
        SpectralKernel::Linear => casa_imaging_operator::SpectralKernel::Linear,
        SpectralKernel::Cubic => casa_imaging_operator::SpectralKernel::Cubic,
        SpectralKernel::ChannelIntegration { .. } => {
            return Err(ImagingError::Unsupported {
                reason: "cube interpolation is nearest, linear or cubic",
            });
        }
    };
    let spectral = problem.geometry().domain_spectral(domain);
    let mut axis = match spectral.wcs() {
        SpectralWcs::Tabular {
            channel_centres_hz,
            channel_boundaries_hz,
        } => {
            let step = match channel_centres_hz.as_slice() {
                [_, second, ..] => *second - channel_centres_hz[0],
                _ => channel_boundaries_hz[1] - channel_boundaries_hz[0],
            };
            if frequency_scale == 1.0 {
                SpectralAxis::tabular(channel_centres_hz, step)?
            } else {
                let scaled = channel_centres_hz
                    .iter()
                    .map(|hz| hz * frequency_scale)
                    .collect::<Vec<_>>();
                SpectralAxis::tabular(&scaled, step * frequency_scale)?
            }
        }
        SpectralWcs::Linear { .. } => {
            let [reference_pixel, reference_hz, increment_hz] =
                spectral.linear_grid().expect("a linear spectral grid");
            let first = reference_hz - reference_pixel * increment_hz;
            let (first, step) = if frequency_scale == 1.0 {
                (first, increment_hz)
            } else {
                (first * frequency_scale, increment_hz * frequency_scale)
            };
            SpectralAxis::new(first, step, planes)?
        }
    };
    if let Some([to_lsrk, to_reporting]) = spectral.reporting_conversions()
        && let SpectralWcs::Linear {
            reference_pixel,
            reference_frequency_hz,
            increment_hz,
            ..
        } = spectral.wcs()
    {
        axis = axis.with_reporting_conversion(
            [*reference_pixel, *reference_frequency_hz, *increment_hz],
            to_lsrk,
            to_reporting,
        );
        if spectral.source_frame() == casa_imaging_model::FrequencyFrame::Lsrk {
            axis = axis.with_exact_width_from_below();
        }
    }
    if super::uses_tracked_widths(problem) {
        axis = axis.with_integral_width_at_coordinate_precision();
    }
    Ok(SpectralResampler::channel_local(axis, kernel)
        .with_terminal_plane_outside(spectral.terminal_plane_outside()))
}

/// The widest spacing between adjacent selected native channels of any
/// selected spectral window, from the storage owner's `CHAN_FREQ` catalog,
/// widened by [`FRAME_MARGIN`]. A window without a catalog makes it
/// infinite, so every wave holds the whole model.
pub(crate) fn native_spacing_hz(problem: &CompiledProblem) -> f64 {
    let mut widest = 0.0_f64;
    for window in problem
        .observation_transaction()
        .read_set()
        .sources()
        .iter()
        .flat_map(|source| source.selection().spectral_windows())
    {
        let Some(catalog) = window.coordinate_catalog() else {
            return f64::INFINITY;
        };
        for pair in window.channel_indices().windows(2) {
            let (Some(first), Some(second)) = (
                catalog.channel_frequency_hz(pair[0] as usize),
                catalog.channel_frequency_hz(pair[1] as usize),
            ) else {
                return f64::INFINITY;
            };
            widest = widest.max((second - first).abs());
        }
    }
    widest * (1.0 + FRAME_MARGIN)
}

/// Shape of the weight-density grid of `domain`: one global plane on CASA's
/// `VisImagingWeight` cells, or one plane per output channel plus the
/// compiled padding planes on each side on `BriggsCubeWeightor` cells;
/// under `mosweight` those planes for each of its fields.
pub(crate) fn density_shape(
    problem: &CompiledProblem,
    domain: &CompiledImageDomain,
) -> Result<DensityGridShape, ImagingError> {
    let [width, height] = domain.shape().pixels();
    let scope = problem.weighting().density_scope();
    let (planes, padding, rule) = if scope.is_per_channel() {
        let (planes, padding) = padded_channel_planes(problem)?;
        (planes, padding, DensityCellRule::Cube)
    } else {
        (1, 0, DensityCellRule::Standard)
    };
    let fields = scope.fields().cloned();
    let increment = domain.direction().increment_rad();
    let cells = problem.weighting().density_cells();
    let ([width, height], increment_rad, box_half_width) =
        density_cells(cells, rule, [width, height], increment);
    // The grid is charged by its bytes ([`DensityGridShape::bytes`]): for a
    // per-field cube density (#1085) only one field's cube is held at once.
    let grid_planes = match (&fields, rule) {
        (Some(fields), DensityCellRule::Standard) => planes.checked_mul(fields.count()),
        _ => Some(planes),
    };
    grid_planes
        .filter(|planes| u32::try_from(*planes).is_ok())
        .and_then(|planes| {
            width
                .checked_mul(height)
                .and_then(|plane| plane.checked_mul(planes))
                .and_then(|cells| cells.checked_add(planes))
        })
        .and_then(|values| values.checked_mul(size_of::<f64>()))
        .ok_or(ImagingError::Unsupported {
            reason: "the weight-density grid overflows",
        })?;
    Ok(DensityGridShape {
        width,
        height,
        planes,
        padding,
        box_half_width,
        increment_rad,
        rule,
        fields,
    })
}

/// The planes of one per-channel density and the padding planes on each
/// side among them: CASA always pads the cube density axis
/// (`BriggsCubeWeightor::estimateSwingChanPad`, or a fixed swing pad under
/// `multiField`), and a contract without the padding cannot reproduce it.
fn padded_channel_planes(problem: &CompiledProblem) -> Result<(usize, u32), ImagingError> {
    let overflow = || ImagingError::Unsupported {
        reason: "the padded density axis overflows",
    };
    let padding =
        problem
            .weighting()
            .casa_cube_density_padding()
            .ok_or(ImagingError::Unsupported {
                reason: "a per-channel weight density needs its compiled padding",
            })?;
    let planes = padding
        .checked_mul(2)
        .and_then(|padding| padding.checked_add(problem.geometry().spectral().output_channels()))
        .ok_or_else(overflow)?;
    Ok((planes, u32::try_from(padding).map_err(|_| overflow())?))
}

/// The cells, cell increments and box half-width of a density grid over an
/// image of `pixels` and `increment` (`SynthesisImagerVi2::weight`). CASA's
/// continuum uniform and Briggs density (`VisImagingWeight`) has `n` cells
/// a side for `npixels = n`, else the image's, each `(n·Δ)/n` wide;
/// superuniform's box and the cube weightor's keep the image's cells and
/// increments.
fn density_cells(
    cells: DensityCells,
    rule: DensityCellRule,
    pixels: [usize; 2],
    increment: [f64; 2],
) -> ([usize; 2], [f64; 2], usize) {
    let visimagingweight = |[nx, ny]: [usize; 2]| {
        [
            DensityGridShape::visimagingweight_increment(nx, increment[0]),
            DensityGridShape::visimagingweight_increment(ny, increment[1]),
        ]
    };
    match (cells, rule) {
        (DensityCells::Box(half_width), _) => (pixels, increment, half_width.get()),
        (DensityCells::Square(side), _) => {
            let side = [side.get(); 2];
            (side, visimagingweight(side), 0)
        }
        (DensityCells::Image, DensityCellRule::Standard) => (pixels, visimagingweight(pixels), 0),
        (DensityCells::Image, DensityCellRule::Cube) => (pixels, increment, 0),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::*;

    /// Every W-facet owns and charges its own retained kernel set (#1063).
    #[test]
    fn each_w_facet_retains_its_kernel_set_charge() {
        let host = HostResources {
            threads: 2,
            performance_cores: 2,
            available_memory: 1 << 40,
            metal: false,
        };
        let policy = ResourcePolicy::Exclusive;
        let admission = KernelAdmission {
            host: &host,
            policy: &policy,
            workers: 1,
        };
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [64, 64],
                increment_rad: [-0.001, 0.001],
                reference_pixel: [32, 32],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .unwrap();
        let pol = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[casa_imaging_model::PolarizationCoordinate::StokesI],
        )
        .unwrap();
        let mut owners = Vec::new();
        for _ in 0..4 {
            let (set, charge) = w_kernel_set(&geometry, &pol, WPlaneCount::Fixed(4), admission)
                .expect("W kernels fit");
            let Kernels::Admitted { ref _charge } = charge else {
                panic!("W set is admitted")
            };
            assert!(set.resident_bytes() > 0);
            assert_eq!(_charge.memory(), set.resident_bytes());
            owners.push((set, charge));
        }
        let charged: u64 = owners
            .iter()
            .map(|(_, charge)| match charge {
                Kernels::Admitted { _charge } => _charge.memory(),
                Kernels::Catalog { .. } => unreachable!(),
            })
            .sum();
        assert_eq!(
            charged,
            owners
                .iter()
                .map(|(set, _)| set.resident_bytes())
                .sum::<u64>()
        );
    }

    /// `SynthesisImagerVi2::weight`: `npixels = n` makes the continuum
    /// density `n × n` whatever the image's shape, each cell `(n·Δ)/n`; the
    /// image's own size takes the same arithmetic; superuniform's box and the
    /// cube weightor keep the image's cells and increments.
    #[test]
    fn density_cells_size_casas_grids() {
        let cells = |count| NonZeroUsize::new(count).expect("non-zero");
        // A 0.1-radian cell: in double, (3·0.1)/3 is 0.10000000000000002.
        let increment = [-0.1, 0.1];
        let casa = 0.100_000_000_000_000_02;
        let image = [100, 60];
        for (side, expected) in [(3, casa), (4, 0.1)] {
            assert_eq!(
                density_cells(
                    DensityCells::Square(cells(side)),
                    DensityCellRule::Standard,
                    image,
                    increment
                ),
                ([side, side], [-expected, expected], 0),
                "{side}"
            );
        }
        assert_eq!(
            density_cells(
                DensityCells::Image,
                DensityCellRule::Standard,
                [3, 3],
                increment
            ),
            ([3, 3], [-casa, casa], 0)
        );
        for rule in [DensityCellRule::Standard, DensityCellRule::Cube] {
            assert_eq!(
                density_cells(DensityCells::Box(cells(3)), rule, image, increment),
                (image, increment, 3)
            );
        }
        assert_eq!(
            density_cells(
                DensityCells::Image,
                DensityCellRule::Cube,
                [3, 3],
                increment
            ),
            ([3, 3], increment, 0)
        );
    }
}
