// SPDX-License-Identifier: LGPL-3.0-or-later
//! The AW-projection kernel set: a catalog of CASA `CFS_*`/`WTCFS_*`
//! convolution-function images read header-first at open and cell by cell
//! on demand into a bounded cache, with the LibRA/CASA index rules pinned
//! (`TransformMachines2/{CFCache,CFBuffer,AWVisResampler,AWProjectFT}.cc`),
//! and native EVLA generation that writes the same images
//! (`AWConvFunc::makeConvFunction2`, `CFCell::makePersistent`).

mod awp2;
mod cache;
mod cell_image;
mod evla;
mod generation;
mod native;
mod native_cache;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use casa_core::Correlation;
use casa_imaging_model::NativeAwRequestInput;
use num_complex::Complex32;
use thiserror::Error;

pub use awp2::{Awp2, Awp2Sampling, Awp2Screens};
pub use cache::{CacheBound, CacheCharge};
pub use evla::{EvlaApertureGrid, EvlaApertureModel};
pub use legacy_ep::{LegacyEpConvolution, LegacyEpWPlanePlan};
pub use legacy_pbw::LegacyPbWConvolution;
pub use native::{EvlaAwWorkspace, NativeAwPair, NativeAwPlane};
pub use native_cache::{NativeCacheLock, NativeCacheState, NativeManifest};
pub use pa::{first_covered_pa, stored_pa_rad};
pub use rotation::AwPaRotation;
use rotation::PaSchedule;

#[cfg(test)]
use cell_image::{convolution_origin, dense_cell_padded};
use cell_image::{load_group, read_header};
use native_cache::{STAGING_PREFIX, write_manifest};

mod legacy_ep;
mod legacy_model;
mod legacy_pbw;
mod pa;
mod rotation;

use crate::accumulator::Mode;
use crate::error::OperatorError;

use crate::convolution::{
    CellHold, ConvolutionFunctionSet, DenseCell, ImageCorrection, KernelNormalisation,
    MuellerRouting, RowContext, TapFootprint, TapLayout, TapUse,
};
use crate::dense::dense_cell_bytes;
use crate::geometry::GridGeometry;
use crate::polarization::PolarizationRouting;
use crate::sample::CfKey;
use crate::weighting::SPEED_OF_LIGHT_M_PER_S;

/// `CFStore2::makePersistent`: the imaging cell prefix.
const IMAGING_PREFIX: &str = "CFS_";
/// `CFStore2::makePersistent` with the `WT` qualifier: the weight cell prefix.
const WEIGHT_PREFIX: &str = "WTCFS_";
/// `AWProjectFT`: Mueller elements of a 4 × 4 matrix, `element = 4·i + j`.
const MUELLER_ELEMENTS: u32 = 16;
/// Heap bytes opening, reading or writing one cell image holds besides its
/// pixels: its table's description, coordinate and misc-info records. The
/// `kernel_memory` laws measure about 3 KiB for a write.
const CELL_IMAGE_RECORD_BYTES: usize = 16 << 10;

/// A native A/W request or numerical calculation could not be completed.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum NativeAwGenerationError {
    /// Dish samples are not finite, regularly spaced, or physically valid.
    #[error("EVLA dish surface requires finite, uniformly spaced radius/height/slope samples")]
    InvalidSurface,
    /// The requested receiver band is outside the implemented EVLA proof.
    #[error("native EVLA aperture supports only L, S and C receiver bands (0.9 to 8 GHz)")]
    UnsupportedFrequency,
    /// Aperture geometry or numerical sampling is invalid.
    #[error(
        "native aperture grid requires a finite positive cell size, frequency, and even extent"
    )]
    InvalidGrid,
    /// The caller did not supply the declared numerical workspace.
    #[error("native A/W generation workspace does not fit the requested grid")]
    WorkspaceMismatch,
    /// A generated value or normalization is invalid.
    #[error("native A/W generation produced an invalid numerical value")]
    InvalidNumerics,
}

/// A CASA convolution-function cache could not be opened or written.
#[derive(Debug, Error)]
pub enum AwCatalogError {
    /// The cache directory cannot be listed or a cell image cannot be read.
    #[error("AW cache {path}: {detail}")]
    Cache {
        /// The directory or cell image.
        path: PathBuf,
        /// What failed.
        detail: String,
    },
    /// A cell could not be generated natively.
    #[error("native EVLA generation: {0}")]
    Generation(#[from] NativeAwGenerationError),
    /// A generated cell image could not be written.
    #[error("writing cell {path}: {detail}")]
    Write {
        /// The cell image.
        path: PathBuf,
        /// What failed.
        detail: String,
    },
}

fn cache_error(path: impl AsRef<Path>, detail: impl Into<String>) -> AwCatalogError {
    AwCatalogError::Cache {
        path: path.as_ref().to_path_buf(),
        detail: detail.into(),
    }
}

/// How a catalog maps rows to cells.
#[derive(Clone, Debug, PartialEq)]
pub struct AwIndexing {
    /// `conjbeams`: the cell frequency is `√(2f₀² − f²)` with `f₀` the
    /// image reference frequency (`CFBuffer::initMaps`), else `f`.
    pub conjugate_beams: bool,
    /// The image reference frequency `f₀` in Hz.
    pub image_reference_hz: f64,
    /// The strict PA tolerance in radians (`computepastep`).
    pub pa_tolerance_rad: f32,
    /// Feed 0's first receptor angle for antenna 0, by spectral window.
    /// Empty for a native catalog with a single PA buffer.
    pub feed_zero_angles_rad: Option<Arc<[f32]>>,
    /// Rotation of a single imported aperture buffer, if requested.
    pub rotation: Option<AwPaRotation>,
}

/// Header of one cell image, read at open (`CFCache::getCFParams`).
#[derive(Clone, Debug)]
struct CellHeader {
    path: PathBuf,
    /// `[nx, ny]` of the image.
    shape: [usize; 2],
    /// `Sampling`.
    sampling: u16,
    /// `Xsupport`, `Ysupport`.
    support: [u16; 2],
    /// `MuellerElement`.
    mueller: u32,
    /// `WValue`.
    w_value: f64,
    /// The working field a native cell was generated on, in radians
    /// (`CasaRsSkyIncrement · CasaRsWorkingSize`); absent in CASA's caches.
    working_field_rad: Option<f64>,
    /// `WIncr`.
    w_increment: f64,
    /// `ParallacticAngle` in degrees.
    pa_deg: f64,
    /// The spectral reference value as CASA holds it (`Float`).
    frequency_hz: f64,
    /// Both kernel axes are one linear coordinate with an identity PC matrix.
    rotatable: bool,
}

/// The imaging and weight images of one (PA, frequency, w, Mueller) cell.
#[derive(Clone, Debug)]
struct CellFiles {
    imaging: CellHeader,
    weight: CellHeader,
}

/// One (PA, frequency, w) group's supports; its cells, one per Mueller
/// element in the catalog's element order, are [`AwCatalog::group_cells`].
#[derive(Clone, Debug)]
struct Group {
    /// The largest declared half support over the group's imaging cells:
    /// the imaging dense cell is padded to it, and `AWVisResampler`'s
    /// `onGrid` test for a data row uses it (`CF Support: 4 (6)` in CASA's
    /// log is the imaging support with the weight support in brackets).
    imaging_half_support: [u16; 2],
    /// The same over the weight cells, which the PSF and weight image use.
    weight_half_support: [u16; 2],
    /// Imaging and weight pointing origins for this group's PA buffer.
    odd_pointing_origin: [bool; 2],
}

impl Group {
    fn bytes(&self, elements: usize, oversampling: u16) -> u64 {
        dense_cell_bytes(elements, oversampling, self.imaging_half_support)
            + dense_cell_bytes(elements, oversampling, self.weight_half_support)
    }

    fn new(cells: &[CellFiles], odd_pointing_origin: [bool; 2]) -> Self {
        let largest = |select: fn(&CellFiles) -> &CellHeader| {
            cells.iter().map(select).fold([0_u16; 2], |half, header| {
                [
                    half[0].max(header.support[0]),
                    half[1].max(header.support[1]),
                ]
            })
        };
        let imaging_half_support = largest(|cell| &cell.imaging);
        let weight_half_support = largest(|cell| &cell.weight);
        Self {
            imaging_half_support,
            weight_half_support,
            odd_pointing_origin,
        }
    }
}

/// Form the group index from the sorted cells. CASA's `PhaseGrad` uses the
/// maximum width of the PA buffer (`CFBuffer::getMaxCFSize`). Its resampler
/// reads the gradient about `width/2`, one fine pixel before the gradient's
/// origin for odd widths. Take the width from the buffer used by each mode.
/// This avoids CASA's reuse of a wider gradient left by another buffer (#1070).
fn index_groups(cells: &[CellFiles], elements: usize, groups_per_pa: usize) -> Vec<Group> {
    let mut groups = Vec::with_capacity(cells.len() / elements);
    for pa_cells in cells.chunks_exact(elements * groups_per_pa) {
        let widths = pa_cells
            .iter()
            .fold([0_usize; 2], |[imaging, weight], cell| {
                [
                    imaging.max(cell.imaging.shape[0]),
                    weight.max(cell.weight.shape[0]),
                ]
            });
        let odd = widths.map(|width| !width.is_multiple_of(2));
        groups.extend(
            pa_cells
                .chunks_exact(elements)
                .map(|cells| Group::new(cells, odd)),
        );
    }
    groups
}

/// The loaded taps of one group.
struct Loaded {
    imaging: Arc<DenseCell>,
    weight: Arc<DenseCell>,
    /// The cache clock at the group's last use; eviction takes the oldest.
    last_use: u64,
}

impl Loaded {
    fn bytes(&self) -> usize {
        self.imaging.bytes() + self.weight.bytes()
    }
}

/// Heap bytes of one loaded cell besides its taps: the [`Arc`]'s two counts
/// and the [`DenseCell`] they share.
const ARC_CELL_BYTES: usize = 2 * size_of::<usize>() + size_of::<DenseCell>();

/// The bounded cell cache: least recently used eviction once the loaded
/// cells exceed the catalog's [`CacheBound`]; a cell a worker holds stays
/// alive through its [`CellHold`] after eviction.
struct Lru {
    /// One slot per group, allocated once at open (#745 review).
    slots: Vec<Slot>,
    /// Use counter stamped on every fetch.
    clock: u64,
    bytes: usize,
    /// Groups read from disk since the catalog opened.
    loads: u64,
}

/// A group's place in the cache.
enum Slot {
    /// Not loaded.
    Empty,
    /// A fetcher is reading it from disk, outside the cache's lock; another
    /// fetcher of it waits for that load rather than reading the group again
    /// (#744).
    Loading,
    /// Its loaded taps.
    Loaded(Loaded),
}

/// The AW-projection kernel set over a CASA convolution-function cache.
///
/// Cells are keyed on the parallactic-angle cell, the frequency cell and
/// the w-plane (`CfKey::group`); the Mueller elements live inside the cell
/// as planes, routed by [`MuellerRouting`] with CASA's selection of both
/// the cell and its input polarization (`AWVisResampler`). Prediction
/// divides once by the kernel sum and `sumwt += W·|N|`
/// ([`KernelNormalisation::KernelSum`]); the pointing ramp applies to
/// every row ([`ConvolutionFunctionSet::pointing_ramp`]). An imported row
/// uses the first sorted PA buffer within the strict compute tolerance.
/// The supported runtime rotation regrids the saved aperture at each
/// rotation epoch. Further rotation combinations remain open in #1070.
///
/// # Panics
///
/// [`ConvolutionFunctionSet::taps`] and [`ConvolutionFunctionSet::weight_taps`]
/// are infallible: a cell image that was validated at open but cannot be
/// read when a row first needs it is a catalog broken under the run, and
/// the catalog panics with the cell's path rather than gridding without it.
pub struct AwCatalog {
    root: PathBuf,
    indexing: AwIndexing,
    prediction_frequency_scale: f64,
    prediction_uses_native_frequency: bool,
    legacy_prediction_origin: bool,
    legacy_frequency_map: Option<AwLegacyFrequencyMap>,
    pa_deg: Vec<f64>,
    frequencies_hz: Vec<f64>,
    w_values: Vec<f64>,
    w_increment: f64,
    mueller_elements: Vec<u32>,
    /// Every cell, by group and then Mueller element: group `g`'s are
    /// `cells[g·E..(g + 1)·E]` with `E` the number of elements.
    cells: Vec<CellFiles>,
    /// Temporary header and path storage while opening before PA coalescing.
    header_opening_bytes: usize,
    groups: Vec<Group>,
    rotations: PaSchedule,
    oversampling: u16,
    max_half_support: [u16; 2],
    mueller: MuellerRouting,
    correction: ImageCorrection,
    lru: Mutex<Lru>,
    bound: CacheBound,
    /// Signalled whenever a group's load ends, loaded or not, for the
    /// fetchers waiting on it ([`Slot::Loading`]).
    load_ended: Condvar,
}

/// The last legacy A/W range's frequency map, indexed by the compact
/// visibility buffer formed from the envelope of all selected ranges.
#[derive(Clone, Copy, Debug)]
pub struct AwLegacyFrequencyMap {
    /// Start of the compact visibility buffer, as a physical channel index.
    pub start_channel: usize,
    /// Stride of the compact visibility buffer through physical channels.
    pub channel_stride: usize,
    /// Number of entries defined in the last range's frequency map.
    pub mapped_channels: usize,
    /// Frequency of map entry zero in Hz.
    pub start_hz: f64,
    /// Frequency difference between map entries in Hz.
    pub increment_hz: f64,
}

impl AwLegacyFrequencyMap {
    fn frequency(self, channel: usize) -> Option<f64> {
        let offset = channel.checked_sub(self.start_channel)?;
        let compact = offset.checked_div(self.channel_stride)?;
        if compact < self.mapped_channels && offset.is_multiple_of(self.channel_stride) {
            Some(self.start_hz + compact as f64 * self.increment_hz)
        } else {
            // CASA's out-of-range lookup is unchecked. For other samples,
            // keep the nearest cell at the physical frequency.
            None
        }
    }
}

impl std::fmt::Debug for AwCatalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AwCatalog")
            .field("root", &self.root)
            .field("pa_deg", &self.pa_deg)
            .field("frequencies_hz", &self.frequencies_hz)
            .field("w_values", &self.w_values)
            .field("mueller_elements", &self.mueller_elements)
            .finish_non_exhaustive()
    }
}

impl AwCatalog {
    /// Open the cache at `root`: read every `CFS_*`/`WTCFS_*` image's
    /// coordinates and misc info (`CFCache::fillCFListFromDisk`), sort the
    /// unique parallactic angles, frequencies, w values and Mueller
    /// elements, and build the routing of `polarization`'s correlations
    /// over `geometry`'s grid. Pixels are read on demand, at most
    /// `bound_bytes` of cells resident.
    ///
    /// # Errors
    ///
    /// The directory cannot be listed, a cell is unreadable or malformed,
    /// a cell lacks its partner, a (PA, frequency, w) group lacks a Mueller
    /// element, or the catalog has no element for a selected correlation.
    pub fn open_casa(
        root: impl AsRef<Path>,
        indexing: AwIndexing,
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        bound_bytes: usize,
    ) -> Result<Self, AwCatalogError> {
        Self::open(
            root.as_ref(),
            indexing,
            geometry,
            polarization,
            bound_bytes,
            false,
            None,
        )
    }

    /// Open a CASA cache for the old VisBuffer AW predictor. That predictor
    /// uses a different fine-pixel origin and always gathers the model from
    /// the conjugate Mueller hand, regardless of the original W sign.
    ///
    /// # Errors
    /// The cache is malformed or cannot route a selected correlation.
    pub fn open_legacy_casa(
        root: impl AsRef<Path>,
        indexing: AwIndexing,
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        bound_bytes: usize,
    ) -> Result<Self, AwCatalogError> {
        Self::open(
            root.as_ref(),
            indexing,
            geometry,
            polarization,
            bound_bytes,
            true,
            None,
        )
    }

    fn open(
        root: &Path,
        indexing: AwIndexing,
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        bound_bytes: usize,
        legacy: bool,
        live_pa_deg: Option<&[f64]>,
    ) -> Result<Self, AwCatalogError> {
        let root = root.to_path_buf();
        let mut cells = read_cells(&root)?;
        let header_opening_bytes = coalesce_imported_pa(&mut cells, live_pa_deg.is_none());
        // A native cell's working field is the image field times the
        // oversampling: `working_size · working_increment = sampling · n · Δx`.
        let [grid_n, _] = geometry.grid_shape();
        let image_increment = geometry.image().increment_rad[0].abs();
        for header in cells.iter().map(|cell| &cell.imaging) {
            let Some(working_field) = header.working_field_rad else {
                continue;
            };
            let expected = image_increment * f64::from(header.sampling) * grid_n as f64;
            if (working_field - expected).abs() > 1.0e-6 * expected {
                return Err(cache_error(
                    &header.path,
                    format!(
                        "generated for a working field of {working_field} rad, the image needs \
                         {expected} rad: the cache belongs to another image geometry"
                    ),
                ));
            }
        }
        // Sorted unique values, held at their length: the catalog keeps them
        // and its charge counts their capacity (#745 review). Values equal
        // under `total_cmp` share their bits, so the order among them is moot.
        let unique = |values: Vec<f64>| {
            let mut values = values;
            values.sort_unstable_by(f64::total_cmp);
            values.dedup_by(|a, b| a.to_bits() == b.to_bits());
            values.shrink_to_fit();
            values
        };
        let pa_deg = unique(cells.iter().map(|cell| cell.imaging.pa_deg).collect());
        if !legacy && indexing.feed_zero_angles_rad.is_none() && pa_deg.len() != 1 {
            return Err(cache_error(
                &root,
                "multiple PA buffers require feed-0 angles",
            ));
        }
        let frequencies_hz = unique(cells.iter().map(|cell| cell.imaging.frequency_hz).collect());
        let w_values = unique(cells.iter().map(|cell| cell.imaging.w_value).collect());
        let mut mueller_elements = cells
            .iter()
            .map(|cell| cell.imaging.mueller)
            .collect::<Vec<_>>();
        mueller_elements.sort_unstable();
        mueller_elements.dedup();
        mueller_elements.shrink_to_fit();
        let w_increment = cells[0].imaging.w_increment;
        let oversampling = cells[0].imaging.sampling;
        if cells.iter().any(|cell| {
            cell.imaging.w_increment.to_bits() != w_increment.to_bits()
                || cell.imaging.sampling != oversampling
        }) {
            return Err(cache_error(&root, "cells disagree on WIncr or Sampling"));
        }
        // Order the cells in place by group and element: distinct keys over
        // every (group, element) pair leave cell `i` at key `i`.
        let index_of = |values: &[f64], value: f64| {
            values
                .binary_search_by(|listed| listed.total_cmp(&value))
                .expect("listed value")
        };
        let elements = mueller_elements.len();
        let key = |cell: &CellFiles| {
            let header = &cell.imaging;
            let group = (index_of(&pa_deg, header.pa_deg) * frequencies_hz.len()
                + index_of(&frequencies_hz, header.frequency_hz))
                * w_values.len()
                + index_of(&w_values, header.w_value);
            let plane = mueller_elements
                .binary_search(&header.mueller)
                .expect("listed element");
            group * elements + plane
        };
        cells.sort_unstable_by_key(key);
        if let Some(pair) = cells.windows(2).find(|pair| key(&pair[0]) == key(&pair[1])) {
            return Err(cache_error(&pair[1].imaging.path, "duplicate cell key"));
        }
        if cells.len() != pa_deg.len() * frequencies_hz.len() * w_values.len() * elements {
            return Err(cache_error(
                &root,
                "a (PA, frequency, w) group lacks a Mueller element",
            ));
        }
        let max_half_support = cells.iter().fold([0_u16; 2], |largest, cell| {
            [0, 1].map(|axis| {
                largest[axis]
                    .max(cell.imaging.support[axis])
                    .max(cell.weight.support[axis])
            })
        });
        let per_pa = frequencies_hz.len() * w_values.len();
        let groups = index_groups(&cells, elements, per_pa);
        let rotatable = cells
            .iter()
            .all(|cell| cell.imaging.rotatable && cell.weight.rotatable);
        let rotations = PaSchedule::new(&indexing, &pa_deg, rotatable, legacy, live_pa_deg)
            .map_err(|error| cache_error(&root, error))?;
        let variants = rotations
            .group_count(groups.len(), per_pa)
            .filter(|&count| count <= usize::from(u16::MAX) + 1)
            .ok_or_else(|| {
                cache_error(
                    &root,
                    "too many AW convolution groups for the selected rotation step",
                )
            })?;
        let mueller = routing(&mueller_elements, polarization, legacy).ok_or_else(|| {
            cache_error(
                &root,
                "selected correlations have missing or overlapping Mueller routes",
            )
        })?;
        let [nx, ny] = geometry.grid_shape();
        // `AWProjectFT::getImage` and `getWeightImage` divide every image
        // by the sampling sinc `sin(x)/x`, `x = π(i − n/2)/(n·sampling)`;
        // the spheroidal lives in the cells under `psterm`, and
        // `initializeToVis` leaves the model uncorrected (its `sincConv`
        // is reset to one).
        let sampling_correction = |len: usize| {
            (0..len)
                .map(|index| {
                    if index == len / 2 {
                        return 1.0;
                    }
                    let x = std::f64::consts::PI * (index as f64 - (len / 2) as f64)
                        / (len as f64 * f64::from(oversampling));
                    x / x.sin()
                })
                .collect::<Vec<_>>()
        };
        Ok(Self {
            root,
            indexing,
            prediction_frequency_scale: 1.0,
            prediction_uses_native_frequency: false,
            legacy_prediction_origin: legacy,
            legacy_frequency_map: None,
            pa_deg,
            frequencies_hz,
            w_values,
            w_increment,
            mueller_elements,
            lru: Mutex::new(Lru {
                slots: (0..variants).map(|_| Slot::Empty).collect(),
                clock: 0,
                bytes: 0,
                loads: 0,
            }),
            bound: CacheBound::new(bound_bytes),
            cells,
            header_opening_bytes,
            groups,
            rotations,
            oversampling,
            max_half_support,
            mueller,
            correction: ImageCorrection::split(
                sampling_correction(nx),
                sampling_correction(ny),
                vec![1.0; nx],
                vec![1.0; ny],
            ),
            load_ended: Condvar::new(),
        })
    }

    /// Heap bytes [`Self::generate_native`] holds at most for `input` on
    /// `workers` workers (#738, #708): for each worker, the working grid
    /// ([`EvlaAwWorkspace::bytes`]) and the cell image being written (a crop
    /// of the working grid at most as wide, as its pixel array and the copy
    /// the image takes of it, and the image's table and records, 16 KiB);
    /// planning the grid's transform, which the process does one at a time
    /// and then caches for every workspace; and the bookkeeping that grows
    /// with the request (#747 review): the work list, two presence bits per
    /// cell for the state a fill checks first, and the request manifest.
    #[must_use]
    pub const fn generation_bytes(input: &NativeAwRequestInput, workers: usize) -> u64 {
        let workers = if workers > 1 { workers } else { 1 };
        let cells = input.grid.size * input.grid.size;
        let worker = EvlaAwWorkspace::bytes(input.grid.size)
            + 2 * cells * size_of::<Complex32>()
            + CELL_IMAGE_RECORD_BYTES;
        let apertures =
            input.pa_values.len() * input.frequencies.len() * input.mueller_elements.len();
        let bookkeeping = generation::units_bytes(apertures, workers)
            + native_cache::cache_state_bytes(input)
            + native_cache::manifest_bytes(input);
        (workers * worker + bookkeeping) as u64 + casa_fft::planning_bytes::<f32>(cells)
    }

    /// Generate every cell of `input` natively into `root` as CASA-format
    /// images (`CFS_<pa>_0_CF_<f>_<w>_<m>.im` and the `WTCFS_` partner, one
    /// baseline type) so [`AwCatalog::open_casa`] serves them, and record
    /// `input` in the directory's request manifest
    /// ([`AwCatalog::native_cache_state`]).
    ///
    /// Without `only_missing` the directory is cleared first
    /// ([`AwCatalog::clear_native`]). With it, the cells already present
    /// are kept, and the directory must hold nothing of another request
    /// ([`NativeCacheState::fillable`]). Each cell image is published only
    /// once complete, and the manifest is written last, so generation that
    /// fails or stops part way never leaves a directory that claims a
    /// request it does not hold (#739 review). The caller holds the
    /// exclusive [`NativeCacheLock`].
    ///
    /// The cells are generated on up to `workers` threads, each with its
    /// own workspace, and are the cells one worker generates (#708).
    ///
    /// # Errors
    ///
    /// Generation fails or an image cannot be written, or `only_missing`
    /// is asked of a directory that holds cells of another request.
    pub fn generate_native(
        root: impl AsRef<Path>,
        input: &NativeAwRequestInput,
        only_missing: bool,
        workers: usize,
    ) -> Result<(), AwCatalogError> {
        let root = root.as_ref();
        if only_missing {
            let state = Self::native_cache_state(root, input)?;
            if !state.fillable() {
                return Err(cache_error(
                    root,
                    format!("cannot fill in a cache of another request: {state}"),
                ));
            }
        } else {
            Self::clear_native(root)?;
        }
        std::fs::create_dir_all(root)
            .map_err(|error| cache_error(root, format!("cannot create: {error}")))?;
        let units = generation::units(root, input, only_missing, workers);
        generation::generate(
            root,
            input,
            &units,
            generation::GenerationOptions {
                only_missing,
                legacy_coordinates: None,
                legacy_vla_feed: false,
                pa_index_offset: 0,
            },
            workers,
        )?;
        write_manifest(root, input)
    }

    /// Form the original VLA feed cells in a caller-owned, empty staging directory.
    /// # Errors
    /// The request cannot be generated or an image cannot be written.
    pub fn generate_legacy_vla(
        root: &Path,
        input: &NativeAwRequestInput,
        band: &str,
        spectral: &casa_coordinates::SpectralCoordinate,
        workers: usize,
    ) -> Result<(), AwCatalogError> {
        Self::generate_legacy_l_band(root, input, band, spectral, true, workers)
    }

    /// Form cells for the legacy CASA L-band reader in an empty staging
    /// directory. `legacy_vla_feed` selects the original VLA feed instead
    /// of the EVLA feed. Both use the same legacy cell coordinates.
    /// # Errors
    /// The request cannot be generated or an image cannot be written.
    pub fn generate_legacy_l_band(
        root: &Path,
        input: &NativeAwRequestInput,
        band: &str,
        spectral: &casa_coordinates::SpectralCoordinate,
        legacy_vla_feed: bool,
        workers: usize,
    ) -> Result<(), AwCatalogError> {
        Self::generate_legacy_l_band_at(root, input, band, spectral, legacy_vla_feed, workers, 0)
    }

    /// The cache directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Sorted unique parallactic angles of the cells, in degrees.
    #[must_use]
    pub fn parallactic_angles_deg(&self) -> &[f64] {
        &self.pa_deg
    }

    /// Sorted unique cell frequencies in Hz.
    #[must_use]
    pub fn frequencies_hz(&self) -> &[f64] {
        &self.frequencies_hz
    }

    /// Use the gridding frequency scale when computing wavelengths from
    /// the original, unrotated MeasurementSet W. The rotated gridding UVW
    /// already incorporates this scale. It does not change the native
    /// channel frequencies used to select CF frequency cells.
    #[must_use]
    pub fn with_prediction_frequency_scale(mut self, scale: f64) -> Self {
        self.prediction_frequency_scale = scale;
        self
    }

    /// Use the stored frequency for REST AW prediction's original W.
    #[must_use]
    pub fn with_native_prediction_frequency(mut self, native: bool) -> Self {
        self.prediction_uses_native_frequency = native;
        self
    }

    /// Use a saved legacy visibility-buffer map to select prediction cells.
    #[must_use]
    pub fn with_legacy_frequency_map(mut self, mapping: Option<AwLegacyFrequencyMap>) -> Self {
        self.legacy_frequency_map = mapping;
        self
    }

    /// Sorted unique w values in wavelengths.
    #[must_use]
    pub fn w_values(&self) -> &[f64] {
        &self.w_values
    }

    /// `WIncr`: `w_index = clamp(round(√(wIncr·|w|)), 0, nW−1)`.
    #[must_use]
    pub const fn w_increment(&self) -> f64 {
        self.w_increment
    }

    /// Sorted unique Mueller elements, the plane order inside every cell.
    #[must_use]
    pub fn mueller_elements(&self) -> &[u32] {
        &self.mueller_elements
    }

    /// Fine offsets per cell (`Sampling`).
    #[must_use]
    pub const fn oversampling(&self) -> u16 {
        self.oversampling
    }

    /// Number of (PA, frequency, w) groups, including rotated variants.
    #[must_use]
    pub fn groups(&self) -> usize {
        self.rotations
            .group_count(self.groups.len(), self.groups_per_pa())
            .expect("validated group count")
    }

    /// Bytes of cells resident in the cache now.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.lru.lock().expect("cache lock").bytes
    }

    /// Cell groups read from disk since the catalog opened: one per group
    /// while the cache holds every group, however many workers fetch it at
    /// once (#744).
    #[must_use]
    pub fn loads(&self) -> u64 {
        self.lru.lock().expect("cache lock").loads
    }

    /// Read all groups up front so prediction can use only checked pixels.
    /// Callers first admit memory for a bound retaining every group.
    ///
    /// # Errors
    /// A group cannot be read or the current cache bound would evict it.
    pub fn preload_cells(&self) -> Result<(), AwCatalogError> {
        if self.cache_charge().every_bytes() > self.bound.bytes() as u64 {
            return Err(cache_error(
                &self.root,
                "the cache bound cannot retain every group",
            ));
        }
        for group in 0..self.groups() {
            self.try_loaded(group)?;
        }
        Ok(())
    }

    /// Bytes the catalog holds at most from its open on, with `holders`
    /// workers fetching cells, at its cache's bound now
    /// ([`CacheCharge::bytes`]).
    #[must_use]
    pub fn charge_bytes(&self, holders: usize) -> u64 {
        self.cache_charge().bytes(holders, self.bound.bytes())
    }

    /// The cache's bound, which a run may raise ([`CacheBound::raise`]).
    #[must_use]
    pub fn cache_bound(&self) -> CacheBound {
        self.bound.clone()
    }

    /// What the catalog holds as a function of its cache's bound and the
    /// workers fetching from it.
    #[must_use]
    pub fn cache_charge(&self) -> CacheCharge {
        let lru = self.lru.lock().expect("cache lock");
        let paths = self
            .cells
            .iter()
            .map(|cell| cell.imaging.path.capacity() + cell.weight.path.capacity());
        let index = self.root.capacity()
            + self.cells.capacity() * size_of::<CellFiles>()
            + size_of::<usize>()
            + paths.clone().sum::<usize>()
            + self.groups.capacity() * size_of::<Group>()
            + self.rotations.resident_bytes()
            + self
                .indexing
                .rotation
                .as_ref()
                .map_or(0, AwPaRotation::samples_bytes)
            + self
                .indexing
                .feed_zero_angles_rad
                .as_ref()
                .map_or(0, |angles| {
                    angles.len() * size_of::<f32>() + 2 * size_of::<usize>()
                })
            + size_of::<f64>()
            + size_of::<bool>()
            + (self.pa_deg.capacity() + self.frequencies_hz.capacity() + self.w_values.capacity())
                * size_of::<f64>()
            + self.mueller_elements.capacity() * size_of::<u32>()
            + lru.slots.capacity() * size_of::<Slot>();
        let opening = (self.cells.len() * size_of::<f64>()).max(self.header_opening_bytes) as u64;
        let elements = self.mueller_elements.len();
        let group = |group: &Group| group.bytes(elements, self.oversampling);
        let read = |cells: &[CellFiles]| {
            let plane = |header: &CellHeader| header.shape[0] * header.shape[1];
            let imaging = cells.iter().map(|cell| plane(&cell.imaging)).sum::<usize>();
            let weight = cells.iter().map(|cell| plane(&cell.weight)).sum::<usize>();
            // `load_group`'s header and plane lists.
            let lists = elements
                * (size_of::<&CellHeader>() + size_of::<(Vec<Complex32>, [usize; 2], [u16; 2])>());
            let rotation = if !self.rotations.has_rotation() {
                0
            } else {
                // The rotated output and its two f64 interpolation planes.
                3 * cells
                    .iter()
                    .flat_map(|cell| [&cell.imaging, &cell.weight])
                    .map(plane)
                    .max()
                    .unwrap_or(0)
            };
            ((2 * imaging.max(weight) + rotation) * size_of::<Complex32>()
                + lists
                + CELL_IMAGE_RECORD_BYTES) as u64
        };
        CacheCharge {
            kept: index as u64 + self.mueller.bytes() + self.correction.resident_bytes(),
            opening,
            every: (0..lru.slots.len())
                .map(|id| group(&self.groups[self.source_group(id)]))
                .sum(),
            largest: self.groups.iter().map(group).max().unwrap_or(0),
            groups: lru.slots.len() as u64,
            reading: self
                .cells
                .chunks_exact(elements)
                .map(read)
                .max()
                .unwrap_or(0),
        }
    }

    fn source_group(&self, group: usize) -> usize {
        self.rotations
            .source(group, self.groups.len(), self.groups_per_pa())
            .0
    }

    fn groups_per_pa(&self) -> usize {
        self.frequencies_hz.len() * self.w_values.len()
    }

    /// Group `group`'s cells, one per Mueller element.
    fn group_cells(&self, group: usize) -> &[CellFiles] {
        let elements = self.mueller_elements.len();
        &self.cells[group * elements..(group + 1) * elements]
    }

    /// The first PA in the catalog's sorted order strictly within the
    /// tolerance of `pa_rad`, as `CFStore2::nearestPA` tests its Float
    /// radians. A row outside every interval has no imported buffer.
    #[must_use]
    pub fn pa_cell(&self, pa_rad: f32) -> Option<usize> {
        first_covered_pa(&self.pa_deg, pa_rad, self.indexing.pa_tolerance_rad)
    }

    fn row_pa_cell(&self, row: &RowContext) -> Option<usize> {
        self.rotations.legacy_pa(row.time_s).or_else(|| {
            self.indexing
                .feed_zero_angles_rad
                .as_ref()
                .map_or(Some(0), |angles| {
                    self.pa_cell(
                        (-row.parallactic_angle_rad[0]) as f32
                            + angles[row.spectral_window as usize],
                    )
                })
        })
    }

    /// The frequency cell of a row at `freq_hz`: the nearest listed
    /// frequency to `√(2f₀² − f²)` under `conjbeams`, to `f` otherwise
    /// (`CFBuffer::initMaps`, `nearestFreqNdx`).
    #[must_use]
    pub fn frequency_cell(&self, freq_hz: f64) -> usize {
        let target = if self.indexing.conjugate_beams {
            conjugate_frequency(freq_hz, self.indexing.image_reference_hz)
        } else {
            freq_hz
        };
        nearest(&self.frequencies_hz, target).0
    }

    /// The w-plane of `w_lambda` from the CASA resampler's cache layout.
    #[must_use]
    pub fn w_cell(&self, w_lambda: f64) -> usize {
        let plane = (self.w_increment * w_lambda.abs()).sqrt();
        if self.legacy_prediction_origin {
            // The legacy AWVisResampler uses the original CFBuffer truncation
            // and offset. The synthesis resampler rounds after CAS-13191.
            (plane as usize).min(self.w_values.len()).saturating_sub(1)
        } else {
            (plane.round() as usize).min(self.w_values.len() - 1)
        }
    }

    /// The group of a (PA, frequency, w) cell triple.
    #[must_use]
    pub fn group_index(&self, pa: usize, frequency: usize, w: usize) -> usize {
        (pa * self.frequencies_hz.len() + frequency) * self.w_values.len() + w
    }

    /// Fetch group `group`'s cells from the cache, or load them.
    ///
    /// The cache's lock is held only to look a group up and to insert it,
    /// never while a group is read from disk, so a load does not stall the
    /// other workers' fetches, hits included (#744). One fetcher at a time
    /// reads a group: it marks the group loading, and another fetcher of
    /// that group waits for the load to end and then finds it cached. A
    /// load that panics unmarks its group as it unwinds, so a waiter reads
    /// the group itself.
    fn loaded(&self, group: usize) -> (Arc<DenseCell>, Arc<DenseCell>) {
        self.try_loaded(group)
            .unwrap_or_else(|error| panic!("AW cell group {group} cannot be read: {error}"))
    }

    fn try_loaded(&self, group: usize) -> Result<(Arc<DenseCell>, Arc<DenseCell>), AwCatalogError> {
        let mut lru = self.lru.lock().expect("cache lock");
        loop {
            lru.clock += 1;
            let now = lru.clock;
            match &mut lru.slots[group] {
                Slot::Loaded(loaded) => {
                    loaded.last_use = now;
                    return Ok((loaded.imaging.clone(), loaded.weight.clone()));
                }
                Slot::Empty => break,
                Slot::Loading => {}
            }
            lru = self.load_ended.wait(lru).expect("cache lock");
        }
        lru.slots[group] = Slot::Loading;
        lru.loads += 1;
        drop(lru);
        let loading = Loading {
            catalog: self,
            group,
        };
        let (source, angle) = self
            .rotations
            .source(group, self.groups.len(), self.groups_per_pa());
        let mut loaded = load_group(
            self.group_cells(source),
            &self.groups[source],
            self.oversampling,
            angle,
            self.legacy_prediction_origin,
        )?;
        let mut lru = self.lru.lock().expect("cache lock");
        lru.clock += 1;
        loaded.last_use = lru.clock;
        let pair = (loaded.imaging.clone(), loaded.weight.clone());
        lru.bytes += loaded.bytes();
        // Caching the group ends its load in the same lock hold, so no
        // other fetcher can mark it loading in between.
        lru.slots[group] = Slot::Loaded(loaded);
        // Evict the least recently used loaded group but the one just loaded.
        let bound = self.bound.bytes();
        while lru.bytes > bound {
            let Some(oldest) = lru
                .slots
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != group)
                .filter_map(|(other, slot)| match slot {
                    Slot::Loaded(loaded) => Some((other, loaded.last_use)),
                    Slot::Empty | Slot::Loading => None,
                })
                .min_by_key(|(_, last_use)| *last_use)
                .map(|(other, _)| other)
            else {
                break;
            };
            if let Slot::Loaded(cell) = std::mem::replace(&mut lru.slots[oldest], Slot::Empty) {
                lru.bytes -= cell.bytes();
            }
        }
        loading.cached(lru);
        Ok(pair)
    }
}

/// A group one fetcher is reading ([`AwCatalog::loaded`]). Its load ends
/// with the group cached ([`Self::cached`]) or, dropped as a failed load
/// unwinds, with the group unmarked; either way the fetchers waiting on it
/// wake.
struct Loading<'c> {
    catalog: &'c AwCatalog,
    group: usize,
}

impl Loading<'_> {
    /// The group is cached and unmarked in `lru`, one lock hold, which this
    /// releases before it wakes the waiters.
    fn cached(self, lru: MutexGuard<'_, Lru>) {
        drop(lru);
        self.catalog.load_ended.notify_all();
        std::mem::forget(self);
    }
}

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        // Only a failed load drops its mark here: a cached group's mark
        // went with its insert ([`Self::cached`]). The load holds no lock,
        // so it cannot have poisoned this one; a poisoned lock is another
        // thread's panic, which ends the pass.
        if let Ok(mut lru) = self.catalog.lru.lock() {
            lru.slots[self.group] = Slot::Empty;
        }
        self.catalog.load_ended.notify_all();
    }
}

impl AwCatalog {
    /// `group` is the gridding cell (the conjugate-frequency cell under
    /// `conjbeams`, `DataToGrid` with `conjBeams`); `cube` the cell a
    /// prediction reads: the native frequency's (`GridToData`,
    /// `nearestFreqNdx(spw, chan)`) at the w-plane of the unrotated w
    /// ([`Self::prediction_w`]). Both use the row's rotation epoch
    /// (`AWProjectFT::setupVBStore` runs for gridding and prediction).
    fn lookup_key(
        &self,
        row: &RowContext,
        freq_hz: f64,
        w_lambda: f64,
        prediction_hz: Option<f64>,
    ) -> CfKey {
        let pa = self
            .row_pa_cell(row)
            .expect("AW row PA coverage was checked");
        let w = self.w_cell(w_lambda);
        let native_frequency_hz = freq_hz * row.native_frequency_ratio;
        let start =
            self.rotations
                .group_start(row.time_s, pa, self.groups.len(), self.groups_per_pa());
        let group = start + self.frequency_cell(native_frequency_hz) * self.w_values.len() + w;
        let prediction_w = self.w_cell(self.prediction_w(row, freq_hz, w_lambda));
        let native = start
            + nearest(
                &self.frequencies_hz,
                prediction_hz.unwrap_or(native_frequency_hz),
            )
            .0 * self.w_values.len()
            + prediction_w;
        CfKey::new(
            u16::try_from(group).expect("AW group fits u16"),
            u16::try_from(native).expect("AW group fits u16"),
        )
    }
}

impl ConvolutionFunctionSet for AwCatalog {
    fn key(&self, row: &RowContext, freq_hz: f64, w_lambda: f64) -> CfKey {
        self.lookup_key(row, freq_hz, w_lambda, None)
    }

    fn prediction_key(
        &self,
        row: &RowContext,
        freq_hz: f64,
        w_lambda: f64,
        channel: usize,
    ) -> CfKey {
        let prediction_hz = self
            .legacy_frequency_map
            .and_then(|map| map.frequency(channel));
        self.lookup_key(row, freq_hz, w_lambda, prediction_hz)
    }

    fn validate_row_context(&self, row: &RowContext) -> Result<(), OperatorError> {
        self.row_pa_cell(row).map(|_| ()).ok_or(OperatorError::ConvolutionFunction {
            reason: "no imported AW buffer within computepastep of a selected row's parallactic angle",
        })
    }

    fn taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        hold.lend_keyed(key, 0, || self.loaded(usize::from(key.group)).0)
    }

    /// The gridding group's imaging support, to which its dense imaging
    /// cell is padded, read from the index without loading the group.
    fn gridding_half_support(&self, key: CfKey) -> [u16; 2] {
        self.groups[self.source_group(usize::from(key.group))].imaging_half_support
    }

    fn weight_half_support(&self, key: CfKey) -> Option<[u16; 2]> {
        Some(self.groups[self.source_group(usize::from(key.group))].weight_half_support)
    }

    /// The PSF grids with the weight cells ([`Self::psf_taps`]).
    fn psf_half_support(&self, key: CfKey) -> [u16; 2] {
        self.groups[self.source_group(usize::from(key.group))].weight_half_support
    }

    /// The catalog's one `Sampling`, which every dense cell carries.
    fn gridding_oversampling(&self, _key: CfKey) -> u16 {
        self.oversampling
    }

    fn max_half_support(&self) -> [u16; 2] {
        self.max_half_support
    }

    fn weight_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> Option<TapLayout<'s>> {
        Some(hold.lend_keyed(key, 1, || self.loaded(usize::from(key.group)).1))
    }

    /// `AWProjectFT::findConvFunction` maps `cfwts2_p` when `makingPSF`:
    /// the PSF is gridded with the weight cell at the sample's uv position.
    fn psf_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        hold.lend_keyed(key, 1, || self.loaded(usize::from(key.group)).1)
    }

    fn prediction_taps<'s>(&'s self, key: CfKey, hold: &'s mut CellHold) -> TapLayout<'s> {
        hold.lend_keyed(key, 2, || self.loaded(usize::from(key.cube)).0)
    }

    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }

    /// `GridToData` keys its w-plane and tap conjugation on
    /// `vb_p->uvw()(2, irow)`, the MeasurementSet w before the
    /// phase-centre rotation, while `DataToGrid` reads the rotated
    /// `uvw_p` (#667). Both use `vbs.freq_p`; for a tracked TOPO cube
    /// the resampler grid frequency needs its scale to LSRK (#1121).
    fn prediction_w(&self, row: &RowContext, freq_hz: f64, w_lambda: f64) -> f64 {
        row.original_uvw_m.map_or(w_lambda, |uvw_m| {
            let scale = if self.prediction_uses_native_frequency {
                row.native_frequency_ratio
            } else {
                self.prediction_frequency_scale
            };
            uvw_m[2] * (freq_hz * scale) / SPEED_OF_LIGHT_M_PER_S
        })
    }

    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }

    /// `AWVisResampler::DataToGrid`: `sumwt += W·|norm|`; `GridToData`
    /// divides by the summed norm once.
    fn normalisation(&self) -> KernelNormalisation {
        KernelNormalisation::KernelSum
    }

    fn pointing_ramp(&self) -> bool {
        true
    }

    fn pointing_origin_shift(&self, key: CfKey, weight: bool) -> bool {
        self.groups[self.source_group(usize::from(key.group))].odd_pointing_origin
            [usize::from(weight)]
    }

    fn tap_id(&self, key: CfKey, usage: TapUse) -> (CfKey, TapUse) {
        // A placement pairs two groups. The same native cell may serve
        // predictions for many gridding groups and vice versa.
        let (group, mode) = match usage {
            TapUse::Predict => (key.cube, Mode::Data),
            TapUse::Grid(Mode::Data) => (key.group, Mode::Data),
            TapUse::Grid(Mode::Psf | Mode::Weight) => (key.group, Mode::Weight),
        };
        (CfKey::new(group, 0), TapUse::Grid(mode))
    }

    fn tap_footprint(&self) -> TapFootprint {
        let rows = crate::geometry::CellLocation::fine_rows(self.oversampling) as u64;
        let planes = self.mueller_elements.len();
        let cells = 2 * self.groups();
        let norm_bytes =
            cells as u64 * rows * rows * planes as u64 * size_of::<num_complex::Complex64>() as u64;
        let total: u64 = (0..self.groups())
            .map(|id| self.groups[self.source_group(id)].bytes(planes, self.oversampling))
            .sum();
        TapFootprint {
            tap_bytes: total - norm_bytes,
            norm_bytes,
            cells,
        }
    }

    /// Keep the magnitude of the polarization-combined sensitivity.
    fn weight_image_magnitude(&self) -> bool {
        true
    }

    fn weighs_samples_off_the_grid(&self) -> bool {
        true
    }

    fn hermitian_symmetry(&self) -> crate::convolution::HermitianSymmetry {
        crate::convolution::HermitianSymmetry::General
    }
}

/// CASA imports PA buffers in ascending header order. A new angle within
/// one degree of the previous buffer replaces its angle and cells
/// (CFCache::fillCFListFromDisk, CFStore2::resize). Thus only the last
/// buffer survives each run of neighboring angles within that tolerance.
fn coalesce_imported_pa(cells: &mut Vec<CellFiles>, imported: bool) -> usize {
    if !imported {
        let paths = cells
            .iter()
            .map(|cell| cell.imaging.path.capacity() + cell.weight.path.capacity())
            .max()
            .unwrap_or(0);
        return CELL_IMAGE_RECORD_BYTES + 4 * paths;
    }
    cells.sort_unstable_by(|a, b| b.imaging.pa_deg.total_cmp(&a.imaging.pa_deg));
    let tolerance = 1.0_f32.to_radians();
    let mut next = None::<f64>;
    let mut keep = true;
    let mut discarded = 0;
    let mut max_paths = 0;
    cells.retain_mut(|cell| {
        let angle = cell.imaging.pa_deg;
        let paths = cell.imaging.path.capacity() + cell.weight.path.capacity();
        max_paths = max_paths.max(paths);
        // CASA groups cell headers by Float degrees before the PA lookup.
        // Use the first raw key in each bucket for all of its paired cells.
        if next.is_none_or(|next| next as f32 != angle as f32) {
            keep = next.is_none_or(|next| stored_pa_rad(next) - stored_pa_rad(angle) >= tolerance);
            next = Some(angle);
        }
        if keep {
            let angle = next.expect("every cell belongs to a PA bucket");
            cell.imaging.pa_deg = angle;
            cell.weight.pa_deg = angle;
        } else {
            discarded += paths;
        }
        keep
    });
    discarded + CELL_IMAGE_RECORD_BYTES + 4 * max_paths
}

/// Every cell of the cache at `root` (`CFCache::fillCFListFromDisk`): each
/// `CFS_` image's header with its `WTCFS_` partner's, which shares the name
/// after the prefix. The directory is listed first to count the cells, so
/// the list is allocated once, at its length, and opening holds no table of
/// names beside it (#745 review).
fn read_cells(root: &Path) -> Result<Vec<CellFiles>, AwCatalogError> {
    let entries =
        || {
            let listing = std::fs::read_dir(root)
                .map_err(|error| cache_error(root, format!("cannot list: {error}")))?;
            Ok::<_, AwCatalogError>(listing.map(|entry| {
                entry.map_err(|error| cache_error(root, format!("cannot list: {error}")))
            }))
        };
    let named = |entry: &std::fs::DirEntry, prefix: &str| {
        let name = entry.file_name();
        name.to_str()
            .and_then(|name| name.strip_prefix(prefix))
            .map(str::to_owned)
    };
    let (mut imaging, mut weight) = (0_usize, 0_usize);
    for entry in entries()? {
        let entry = entry?;
        if named(&entry, WEIGHT_PREFIX).is_some() {
            weight += 1;
        } else if named(&entry, IMAGING_PREFIX).is_some() {
            imaging += 1;
        }
    }
    if imaging == 0 {
        return Err(cache_error(root, "no CFS_ cell images"));
    }
    let mut cells = Vec::with_capacity(imaging);
    for entry in entries()? {
        let entry = entry?;
        let Some(rest) = named(&entry, IMAGING_PREFIX) else {
            continue;
        };
        let header = read_header(&entry.path())?;
        let partner = root.join(format!("{WEIGHT_PREFIX}{rest}"));
        if !partner.exists() {
            return Err(cache_error(&header.path, "paired WTCFS_ cell is missing"));
        }
        let partner = read_header(&partner)?;
        if partner.mueller != header.mueller
            || partner.w_value.to_bits() != header.w_value.to_bits()
            || partner.pa_deg.to_bits() != header.pa_deg.to_bits()
            || partner.sampling != header.sampling
        {
            return Err(cache_error(
                &partner.path,
                "WTCFS_ cell disagrees with its CFS_ cell",
            ));
        }
        cells.push(CellFiles {
            imaging: header,
            weight: partner,
        });
    }
    // Every CFS_ cell found its partner, so a WTCFS_ cell over their count
    // has none.
    if weight > cells.len() {
        for entry in entries()? {
            let entry = entry?;
            if let Some(rest) = named(&entry, WEIGHT_PREFIX)
                && !root.join(format!("{IMAGING_PREFIX}{rest}")).exists()
            {
                return Err(cache_error(entry.path(), "paired CFS_ cell is missing"));
            }
        }
    }
    Ok(cells)
}

/// `AWVisResampler`'s routes through diagonal Mueller cells. Each selected
/// correlation (the `outer` loop of `DataToGrid` and `GridToData`) has the
/// element `e` of its own hand (`RR, RL, LR, LL` → `0, 5, 10, 15`,
/// `AWProjectFT::makeCFPolMap`) and the partner `15 − e` (`RR ↔ LL`,
/// `RL ↔ LR`), or `e` again when the partner hand is not a selected
/// correlation (`PolOuterProduct::makeConjPol2CFMat` keeps the direct
/// entry). `getConvFunc_p` selects the own cell for `w > 0` and the
/// partner's otherwise in the adjoint, the reverse in the forward
/// transform (`GridToData` passes `mNdx` and `conjMNdx` swapped); the hand
/// of the selected cell is `element % npol`, CASA's index into the
/// visibility axis, so
///
/// `DataToGrid`: `grid[pol_map[outer]] += vis[hand(cell)] ⋆ cell`,
/// `GridToData`: `vis[outer] += model[pol_map[hand(cell)]] ⋆ cell`.
///
/// `None` when a cell is missing or two outer correlations route one
/// (grid, visibility) pair through different cells (a non-canonical
/// three-correlation selection, where `element % npol` collides).
fn routing(
    elements: &[u32],
    polarization: &PolarizationRouting,
    legacy: bool,
) -> Option<MuellerRouting> {
    let pol_map = polarization.pol_map();
    let correlations = polarization.correlations();
    let plane_of = |element: u32| {
        elements
            .binary_search(&element)
            .ok()
            .map(|plane| u8::try_from(plane).expect("planes fit u8"))
    };
    let selected = |element: u32| {
        correlations
            .iter()
            .zip(pol_map)
            .any(|(correlation, target)| {
                target.is_some() && mueller_element(*correlation) == Some(element)
            })
    };
    let hand = |element: u32| element as usize % pol_map.len();
    let empty = || vec![vec![None; pol_map.len()]; polarization.grid_pols()];
    let mut adjoint = [empty(), empty()];
    let mut forward = [empty(), empty()];
    for (outer, (correlation, target)) in correlations.iter().zip(pol_map).enumerate() {
        let Some(gpol) = *target else {
            continue;
        };
        let own = mueller_element(*correlation)?;
        let partner = Some(MUELLER_ELEMENTS - 1 - own)
            .filter(|partner| selected(*partner))
            .unwrap_or(own);
        for positive in [false, true] {
            let cell = if positive { own } else { partner };
            let plane = plane_of(cell)?;
            if adjoint[usize::from(positive)][usize::from(gpol)][hand(cell)]
                .replace(plane)
                .is_some()
            {
                return None;
            }
            // The old VisBuffer returns the Mueller ID from the conjugate
            // map even when it reads the direct cell at W <= 0.
            let grid_hand = if legacy { partner } else { cell };
            if let Some(input_grid) = pol_map[hand(grid_hand)] {
                forward[usize::from(!positive)][usize::from(input_grid)][outer] = Some(plane);
            }
        }
    }
    Some(MuellerRouting {
        adjoint,
        forward,
        conj_partner: MuellerRouting::IDENTITY_CONJ_PARTNER,
    })
}

/// The diagonal Mueller element of a parallel or cross hand.
fn mueller_element(correlation: Correlation) -> Option<u32> {
    Some(match correlation {
        Correlation::RR | Correlation::XX => 0,
        Correlation::RL | Correlation::XY => 5,
        Correlation::LR | Correlation::YX => 10,
        Correlation::LL | Correlation::YY => 15,
        _ => return None,
    })
}

/// `SynthesisUtils::conjFreq`: `√(2f₀² − f²)`.
fn conjugate_frequency(frequency_hz: f64, reference_hz: f64) -> f64 {
    (2.0 * reference_hz * reference_hz - frequency_hz * frequency_hz).sqrt()
}

/// `SynthesisUtils::nearestValue`: the first listed value at the smallest
/// distance.
fn nearest(values: &[f64], target: f64) -> (usize, f64) {
    let mut best = (0, f64::INFINITY);
    for (index, value) in values.iter().enumerate() {
        let distance = (value - target).abs();
        if distance < best.1 {
            best = (index, distance);
        }
    }
    (best.0, values[best.0])
}

#[cfg(test)]
mod tests;
