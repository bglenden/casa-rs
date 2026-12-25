// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]
//!
//! <details>
//! <summary>API details</summary>
//!
//! The shared radio-interferometric measurement operator.
//!
//! This crate owns the forward operator `A` (model image to predicted
//! visibilities) and its adjoint `A*` (weighted visibilities to unnormalised
//! image-domain normal images) as one implementation parameterised by a
//! convolution-function set ([`ConvolutionFunctionSet`]: the standard
//! [`Spheroidal`] set, [`WPlanes`], the [`AwCatalog`] and the mosaic
//! [`MosaicPb`]) and a gridding backend ([`GridBackend`]: [`CpuBackend`]
//! here; the Metal backend in `casa-imaging-metal` grids into
//! [`GridStorage::Device`] cells). It also owns the global weighting generation
//! ([`WeightingGeneration`]), the spectral resampler that turns native
//! rows into [`Placement`]s, and CASA's visibility-domain continuum fit
//! ([`fit_and_subtract_continuum`]).
//!
//! The design is ADR-0016 (decision 1).
//!
//! # Conventions
//!
//! Grid and image planes are `[y][x]`, x fastest. Visibilities follow the
//! MeasurementSet convention `V = ∫ I e^{+2πi(ul + vm)}`; the adjoint uses
//! an unnormalised inverse FFT, so a source at direction cosines `(l, m)`
//! lands on image pixel `(l/Δx, m/Δy)` from the reference pixel with the
//! signed WCS increments. Values in a [`SampleBlock`] are pre-multiplied by
//! the imaging weight and the phase-centre phasor `e^{iφ}`; prediction
//! applies `e^{−iφ}`. The image correction is one real diagonal applied on
//! both sides of the operator (CASA divides the model and the image by the
//! same spheroidal response), so `A*` is the exact adjoint of `A` up to the
//! polarization basis, whose image-domain conversion follows CASA's
//! `StokesImageUtil` including its `1/2` factors and `sumwt` rule.
//!
//! </details>

mod accumulator;
mod aw;
mod backend;
mod boxcar;
mod compensation;
mod continuum;
mod convolution;
mod cpu;
mod dense;
mod device;
mod edge;
mod error;
mod fft;
mod finish;
mod geometry;
mod half_plane;
mod mosaic;
mod native;
mod operator;
mod polarization;
mod resample;
mod runner;
mod sample;
mod spheroidal;
mod spheroidal_svd;
mod weighting;
mod wplanes;
mod wstack;

pub use accumulator::{
    AccumulatorLayout, DeferredWork, DeviceCells, GridAccumulator, GridDomain, GridPrecision,
    GridScalar, GridStorage, Mode, ModeSet, PlaneRange, StagedDeviceCells, Tile,
};
pub use aw::{
    AwCatalog, AwCatalogError, AwIndexing, AwLegacyFrequencyMap, AwPaRotation, Awp2, Awp2Sampling,
    Awp2Screens, CASA_AW_ATERM_OVERSAMPLING, CASA_AW_CONV_SIZE, CASA_AW_NO_ATERM_OVERSAMPLING,
    CacheBound, CacheCharge, CfCacheValidation, CfFillPlan, DryGridSpec, EvlaApertureGrid,
    EvlaApertureModel, EvlaAwWorkspace, LegacyEpConvolution, LegacyEpWPlanePlan,
    LegacyPbWConvolution, NativeAwGenerationError, NativeAwPair, NativeAwPlane, NativeCacheLock,
    NativeCacheState, NativeManifest, UVGRID_IMAGE_NAME, first_covered_pa, stored_pa_rad,
};
pub use backend::{GridBackend, ModelPlaneGrids, PreparedModelGrids, Work};
/// A mosaic dish class's voltage pattern ([`MosaicPb::screens`]).
pub use casa_numerics::PrimaryBeam;
pub use continuum::{
    ContinuumFitError, ContinuumFitStatus, ContinuumRowInput, ContinuumRowResult, ContinuumSample,
    fit_and_subtract_continuum,
};
pub use convolution::{
    CellHold, ConvolutionFunctionSet, DenseCell, GridEdge, HermitianSymmetry, ImageCorrection,
    KernelNormalisation, MuellerRouting, RowContext, TapFootprint, TapLayout, TapUse,
};
pub use cpu::CpuBackend;
pub use device::{
    DEVICE_STAGE_TIMING, DeviceAccounting, DeviceCapabilities, DeviceDriver, DeviceGridBackend,
    DeviceKernelStore, DeviceNoiseRow, DeviceNoiseTerm, DeviceTuning, DeviceWStacker,
    DirectFillSlice, DirectFillWork, DirectRingLease, LinearCubePair, NoDeviceBackend,
    NoDeviceCommandToken, NoDeviceDirectLease, NoDeviceDirectScratch, NoDeviceDirectSlice,
    NoDeviceDriver, NoDeviceKernels, ParallelFor, SvdMemoryCaps,
};
pub use edge::{CellBox, Reach, clipped_kernel_sum};
pub use error::{DeviceFailure, OperatorError};
pub use geometry::{CellLocation, GridGeometry, GridPadding, ImageExtent, PaddingFactor};
pub use mosaic::{
    AiryDish, MOSAIC_OVERSAMPLING, MosaicBufferBand, MosaicPb, MosaicRules, MosaicScreens,
    MosaicWindow, SavedMosaicPlanes, SimpleMosaicScreens, pair_plane,
};
pub use native::{
    DeviceNativeCells, NO_CELL, NativeModel, NativeSource, NativeTarget, NativeTerm, STENCIL,
};
pub use operator::{
    Basis, MeasurementOperator, ModelImages, ModelPlane, ModelPrescale, NormalImages, NormalPlane,
};
pub use polarization::{FeedBasis, GridPolarization, PolarizationRouting, SumwtSource};
pub use resample::{
    CubeWeightEvaluator, NativeRow, PlaceStats, PlacedRow, PredictionScratch, RowFlags,
    RowSpectrum, RowWeights, SpectralAxis, SpectralKernel, SpectralResampler, WeightSlots,
};
pub use runner::TaskRunner;
pub use sample::{CfKey, Placement, SampleBlock, SampleBuffer};
pub use spheroidal::{SPHEROIDAL_OVERSAMPLING, SPHEROIDAL_SUPPORT, Spheroidal, grdsf};
pub use spheroidal_svd::{
    EY21_MODES, SPHEROIDAL_SVD_EY21_MODES, SPHEROIDAL_SVD_RANK, SpheroidalSvd,
};
pub use weighting::{
    BandwidthTaper, DensityCellRule, DensityFieldKeys, DensityGrid, DensityGridShape, DensityUv,
    RobustFactors, Taper, WeightingGeneration, build_density_grid,
};
pub use wplanes::{MAX_W_PLANES, WPlaneCount, WPlanes};
pub use wstack::{
    CpuWStacker, EsKernel, MAX_SAMPLES_PER_TILE_WORK, MAX_W_UV, MAX_W_W, ORIG_INDEX_MASK, TileSpan,
    UV_FRAC_SCALE, W_FLIPPED_BIT, WAdmitRule, WSTACK_MIN_FRESNEL_TURNS, WSTACK_MIN_GRID_SIDE,
    WSTACK_TILE_SIDE, WStackBucket, WStackConfig, WStackCpuFft, WStackExtraPol, WStackPlan,
    WStackSample, WStackSampleStore, WStackStoreBuilder, accumulate_normal_images,
    expand_model_to_grid_pols_f32, finalize_normal_images, finalize_normal_images_f32,
    image_min_n_minus_1, should_use_wstack,
};

/// The C heap FFTW keeps for the plans the process caches
/// ([`casa_fft::PLAN_CACHE_BYTES`]), which every transform of the operator
/// and the minor cycle plans through.
pub const FFT_PLAN_CACHE_BYTES: usize = casa_fft::PLAN_CACHE_BYTES;

/// Heap bytes planning the operator's complex transform of `cells` grid
/// cells holds while FFTW plans it ([`casa_fft::planning_bytes`]). The
/// process plans one transform at a time.
#[must_use]
pub const fn grid_planning_bytes(cells: usize) -> u64 {
    casa_fft::planning_bytes::<f64>(cells)
}

/// Heap bytes planning the operator's real half-plane transform over
/// `grid_shape = [nx, ny]` holds while FFTW plans it.
#[must_use]
pub const fn half_plane_planning_bytes(grid_shape: [usize; 2]) -> u64 {
    casa_fft::planning_bytes::<f64>(grid_shape[1] * (grid_shape[0] / 2 + 1))
}

// CASA simulator GridFT BOX mode.
pub use boxcar::Boxcar;
