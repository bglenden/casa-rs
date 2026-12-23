// SPDX-License-Identifier: LGPL-3.0-or-later
//! The W-projection kernel set, pinned to CASA `WPConvFunc::findConvFunction`
//! (`TransformMachines2/WPConvFunc.cc`), `WProjectFT` and `wprojgrid.f`.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use casa_fft::Fft1Many;
use num_complex::{Complex32, Complex64};

use crate::convolution::{
    CellHold, ConvolutionFunctionSet, DenseCell, GridEdge, ImageCorrection, KernelNormalisation,
    MuellerRouting, RowContext, TapFootprint, TapLayout,
};
use crate::dense::{dense_cell_from_quadrant_bytes, dense_cell_from_quadrant_fn};
use crate::error::OperatorError;
use crate::fft::PlaneFft;
use crate::geometry::{GridGeometry, GridPadding, next_larger_even_composite};
use crate::polarization::PolarizationRouting;
use crate::sample::CfKey;
use crate::spheroidal::grdsf;

/// CASA `WPConvFunc`: fine offsets per cell when there is more than one
/// plane (`convSampling_p = 4`).
const W_OVERSAMPLING: u16 = 4;
/// `WPConvFunc`: a plane's support reaches the last fine pixel whose
/// modulus exceeds this fraction of the peak-normalised plane.
const SUPPORT_THRESHOLD: f64 = 1.0e-3;
/// Per-lane thread spawn and scoped-handle bookkeeping when building planes
/// across multiple lanes.
const LANE_OVERHEAD_BYTES: usize = 4096;
/// Minimum screen cell count before using FFTW's internal threading when fewer
/// planes are transforming concurrently than available worker threads.
const MIN_THREADED_FFT_CELLS: usize = 512 * 512;
/// Minimum screen side before switching to the compact zero-row-pruned 1D FFT path.
const MIN_PRUNED_CONV_SIZE: usize = 64;
/// Maximum number of columns batched together in the L2-resident column FFT buffer.
const COL_FFT_BATCH: usize = 16;

/// The most w-planes a set holds: a plane is keyed by a 16-bit index
/// ([`CfKey::group`]).
pub const MAX_W_PLANES: usize = 1 << 16;

/// How many w-planes to build.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum WPlaneCount {
    /// `wprojplanes` given by the request: the largest `|w|` the planes
    /// reach is `0.25 / |Δx|` wavelengths (`WPConvFunc::findConvFunction`
    /// with `maxW_p = −1`, as tclean constructs it).
    Fixed(u32),
    /// A restored `WProjectFT` with an already chosen plane count and
    /// the largest measured absolute w in wavelengths.
    Restored {
        /// Number of convolution planes saved in the record.
        planes: u32,
        /// Maximum absolute w before CASA's 5% margin.
        max_w: f64,
    },
    /// `wprojplanes = −1`: the count follows CASA's `wStat` of the selected
    /// data at the top frequency.
    Auto {
        /// `min |w| · ν_min / c` over the selection, in wavelengths.
        min_w: f64,
        /// `max |w| · ν_max / c` over the selection, in wavelengths.
        max_w: f64,
        /// `√(mean w²) · ν_max / c` over the selection, in wavelengths.
        rms_w: f64,
    },
}

/// The W-projection kernel set: one dense complex cell per w-plane,
/// `C ⋆ FT[e^{2πi w(√(1−l²−m²)−1)}]` sampled four times per cell, scalar
/// Mueller routing and the paired `1/(grdsf · sinc)` correction.
#[derive(Clone, Debug)]
pub struct WPlanes {
    planes: Vec<DenseCell>,
    w_scale: f64,
    screen_size: usize,
    max_half_support: u16,
    mueller: MuellerRouting,
    correction: ImageCorrection,
}

/// What sizes a W-projection set before it is built
/// (`WPConvFunc::findConvFunction`): the plane count, the largest `|w|` the
/// planes reach, the grid's padding factor, the side of the screen they are
/// transformed on and its oversampling.
#[derive(Clone, Copy, Debug)]
struct WLayout {
    planes: usize,
    max_uvw: f64,
    padding: f32,
    conv_size: usize,
    sampling: u16,
}

impl WLayout {
    fn new(geometry: &GridGeometry, count: WPlaneCount) -> Result<Self, OperatorError> {
        // `WProjectFT` pads its grid and its screens by one factor,
        // `padding_p`: tclean's 1.2, the simulator tool's 1.0.
        let GridPadding::CasaComposite(padding) = geometry.padding() else {
            return Err(OperatorError::ConvolutionFunction {
                reason: "W projection needs a CASA-padded grid",
            });
        };
        let padding = padding.get();
        let image = geometry.image();
        let [nx, ny] = image.shape;
        let increment = image.increment_rad;
        // `WPConvFunc::findConvFunction`: the plane count and the largest
        // |w| the planes reach.
        let (planes, max_uvw) = match count {
            WPlaneCount::Fixed(planes) => (planes as usize, 0.25 / increment[0].abs()),
            WPlaneCount::Restored { planes, max_w } => (planes as usize, 1.05 * max_w),
            WPlaneCount::Auto {
                min_w,
                max_w,
                rms_w,
            } => {
                let mean = 0.5 * (min_w + max_w);
                let max_uvw = if rms_w < mean {
                    1.05 * max_w
                } else {
                    rms_w / mean * 1.05 * max_w
                };
                let half_fov = increment[0].abs() * nx.max(ny) as f64 / 2.0;
                let planes = (max_uvw * half_fov.sin().abs()) as usize;
                (planes, max_uvw)
            }
        };
        if planes == 0 {
            return Err(OperatorError::ConvolutionFunction {
                reason: "W projection needs at least one plane",
            });
        }
        if planes > MAX_W_PLANES {
            return Err(OperatorError::ConvolutionFunction {
                reason: "W projection keys its planes by a 16-bit index: at most 65,536 planes",
            });
        }
        let sampling = if planes > 1 { W_OVERSAMPLING } else { 1 };
        // `convSize = max(Int(nx*padding), Int(ny*padding))`, stepped to
        // `nextLargerEven` for more than one plane only. `CompositeNumber::
        // nextLargerEven` returns the first even composite strictly above
        // its argument, so a padded size that is itself composite (1200 →
        // 1440) steps up (to 1458); the grid keeps 1440 because `FTMachine`
        // asks for the composite above `Int(1.2 n − 0.5)`. One plane keeps
        // the raw padded size; CASA transforms it odd as well, while the
        // plane FFT here swaps quadrants of even sides only, so an odd raw
        // size (101 → 121) takes the next even one (#652, record 43). The
        // product is CASA's `Int · Float`, in single precision.
        let padded = ((nx as f32 * padding) as usize).max((ny as f32 * padding) as usize);
        let conv_size = if planes > 1 {
            next_larger_even_composite(padded + 1)
        } else {
            padded + padded % 2
        };
        Ok(Self {
            planes,
            max_uvw,
            padding,
            conv_size,
            sampling,
        })
    }

    /// Worker lanes used for transforming planes `1..self.planes`.
    fn lanes(self, workers: usize) -> usize {
        if self.planes <= 2 {
            1
        } else {
            workers.clamp(1, self.planes - 1)
        }
    }
}

/// Shared read-only parameters for transforming individual W-projection planes.
struct WPlaneParams<'a> {
    conv_size: usize,
    inner: usize,
    sampling: u16,
    w_scale: f64,
    screen_increment: [f64; 2],
    taper: &'a [f64],
}

/// Sets `failed` when a worker unwinds so peer lanes stop before their next plane.
struct StopOnPanic<'a>(&'a AtomicBool);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Relaxed);
        }
    }
}

impl WPlanes {
    /// Build the planes for `geometry`'s image on its CASA-padded grid on one
    /// worker lane without an external cell admission hook.
    ///
    /// # Errors
    ///
    /// As [`Self::build_admitted`].
    pub fn new(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        count: WPlaneCount,
    ) -> Result<Self, OperatorError> {
        Self::new_parallel(geometry, polarization, count, 1)
    }

    /// Build the planes on up to `workers` lanes without an external cell
    /// admission hook.
    ///
    /// # Errors
    ///
    /// As [`Self::build_admitted`].
    pub fn new_parallel(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        count: WPlaneCount,
        workers: usize,
    ) -> Result<Self, OperatorError> {
        Self::build_admitted(geometry, polarization, count, workers, |_| Ok(()))
    }

    /// Temporary heap bytes [`Self::build_admitted`] holds at most beside the
    /// retained set on up to `workers` lanes: one complex screen per active
    /// lane, the serialized FFT planning scratch, the sky taper, the per-plane
    /// slot table and scoped-thread bookkeeping.
    ///
    /// # Errors
    ///
    /// The plane count resolves to zero, exceeds [`MAX_W_PLANES`], or the grid
    /// is not CASA-padded.
    pub fn screens_bytes(
        geometry: &GridGeometry,
        count: WPlaneCount,
        workers: usize,
    ) -> Result<u64, OperatorError> {
        let layout = WLayout::new(geometry, count)?;
        let lanes = layout.lanes(workers);
        let screen = layout.conv_size * layout.conv_size * size_of::<Complex64>();
        let taper = layout.conv_size / usize::from(layout.sampling) * size_of::<f64>();
        let slots = layout.planes * size_of::<Option<DenseCell>>();
        let overhead = if lanes > 1 {
            lanes * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        Ok((lanes * screen + taper + slots + overhead) as u64
            + casa_fft::planning_bytes::<f64>(layout.conv_size * layout.conv_size))
    }

    /// Resident heap bytes [`Self`] holds beside its per-plane dense cells:
    /// the plane table, Mueller routing and image-domain corrections.
    ///
    /// # Errors
    ///
    /// As [`Self::screens_bytes`].
    pub fn fixed_resident_bytes(
        geometry: &GridGeometry,
        count: WPlaneCount,
    ) -> Result<u64, OperatorError> {
        let layout = WLayout::new(geometry, count)?;
        Ok((layout.planes * size_of::<DenseCell>()) as u64
            + MuellerRouting::MAXIMUM_BYTES
            + ImageCorrection::bytes(geometry.grid_shape()))
    }

    /// Build the planes on up to `workers` lanes, cropping each plane directly
    /// from its transformed screen into its [`DenseCell`] without retaining
    /// uncropped quadrants. Calls `admit_cell(bytes)` with the exact byte size
    /// of each plane's dense cell immediately before allocating it.
    ///
    /// # Errors
    ///
    /// The plane count resolves to zero or exceeds [`MAX_W_PLANES`], the FFT
    /// cannot be planned, the plane-0 kernel has no peak or no positive
    /// integral, or `admit_cell` refuses a plane's cell.
    pub fn build_admitted<E>(
        geometry: &GridGeometry,
        polarization: &PolarizationRouting,
        count: WPlaneCount,
        workers: usize,
        admit_cell: impl Fn(u64) -> Result<(), E> + Sync,
    ) -> Result<Self, E>
    where
        E: From<OperatorError> + Send,
    {
        let layout = WLayout::new(geometry, count)?;
        let WLayout {
            planes,
            max_uvw,
            padding,
            conv_size,
            sampling,
        } = layout;
        let image = geometry.image();
        let [nx, ny] = image.shape;
        let increment = image.increment_rad;
        // `wScale = Float((wConvSize-1)*(wConvSize-1))/maxUVW`.
        let w_scale = f64::from(((planes - 1) * (planes - 1)) as f32) / max_uvw;
        let inner = conv_size / usize::from(sampling);
        // The screen's sky sampling: `incr · convSampling · padding·n/convSize`,
        // with `padding·n` CASA's `Float` product.
        let screen_increment = [
            increment[0] * f64::from(sampling) * f64::from(padding * nx as f32) / conv_size as f64,
            increment[1] * f64::from(sampling) * f64::from(padding * ny as f32) / conv_size as f64,
        ];
        let taper = (0..inner)
            .map(|index| grdsf((index as f64 - (inner / 2) as f64).abs() / (inner / 2) as f64))
            .collect::<Vec<_>>();
        let params = WPlaneParams {
            conv_size,
            inner,
            sampling,
            w_scale,
            screen_increment,
            taper: &taper,
        };

        let lanes = layout.lanes(workers);
        let lane_threads = fft_threads_for_screens(conv_size, workers, lanes);
        let mut ws0 = WPlaneWorkspace::new(&params, lane_threads)?;
        let (peak, scale, cell0) = build_plane_zero(&mut ws0, &params, &admit_cell)?;

        let mut slots = Vec::with_capacity(planes);
        slots.resize_with(planes, || None);
        slots[0] = Some(cell0);

        if planes > 1 {
            build_remaining_planes(
                &mut ws0,
                &params,
                planes,
                lanes,
                lane_threads,
                peak,
                scale,
                &mut slots,
                &admit_cell,
            )?;
        }
        drop(ws0);
        drop(taper);

        let mut cells = Vec::with_capacity(planes);
        for slot in slots {
            cells.push(slot.expect("every w-plane was built"));
        }
        let max_half_support = cells.last().expect("at least one plane").support()[0] / 2;
        Ok(WPlanes {
            max_half_support,
            planes: cells,
            w_scale,
            screen_size: conv_size,
            mueller: MuellerRouting::scalar_for(polarization),
            correction: build_correction(geometry.grid_shape(), sampling),
        })
    }

    /// Bytes the set holds: its kernels and its corrections.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.planes
            .iter()
            .map(|cell| cell.bytes() as u64)
            .sum::<u64>()
            + (self.planes.capacity() * size_of::<DenseCell>()) as u64
            + self.mueller.bytes()
            + self.correction.resident_bytes()
    }
}

/// Per-lane scratch and FFT plans for building W-projection planes.
enum WPlaneWorkspace {
    /// Zero-row-pruned compact path: stores only the `2 * (inner / 2)` non-zero
    /// wrapped rows and transforms only the columns needed for support and crop.
    Pruned(Box<PrunedWorkspace>),
    /// Full corner-wrapped `conv_size × conv_size` screen with unshifted 2D FFT
    /// (used for single-plane `sampling == 1` sets and tiny screens).
    Full {
        screen: Vec<Complex64>,
        fft: PlaneFft<f64>,
        dirty: bool,
    },
}

struct PrunedWorkspace {
    conv_size: usize,
    half: usize,
    col_batch: usize,
    rows: Vec<Complex64>,
    col_buf: Vec<Complex64>,
    row0: Vec<Complex64>,
    quad: Vec<Complex32>,
    row_fft: Fft1Many<f64>,
    col_fft_single: Fft1Many<f64>,
    col_fft_batch: Fft1Many<f64>,
    dirty: bool,
}

impl WPlaneWorkspace {
    fn new(params: &WPlaneParams<'_>, threads: usize) -> Result<Self, OperatorError> {
        let half = params.inner / 2;
        let row_count = 2 * half;
        if params.conv_size >= MIN_PRUNED_CONV_SIZE && half > 0 && row_count * 2 <= params.conv_size
        {
            Ok(Self::Pruned(Box::new(PrunedWorkspace::new(
                params.conv_size,
                half,
                threads,
            )?)))
        } else {
            Ok(Self::Full {
                screen: vec![Complex64::default(); params.conv_size * params.conv_size],
                fft: PlaneFft::<f64>::with_threads(
                    [params.conv_size, params.conv_size],
                    false,
                    threads,
                )?,
                dirty: false,
            })
        }
    }
}

impl PrunedWorkspace {
    fn new(conv_size: usize, half: usize, threads: usize) -> Result<Self, OperatorError> {
        let row_count = 2 * half;
        let col_batch = (conv_size - row_count - 1).clamp(1, COL_FFT_BATCH);
        let row_fft = Fft1Many::<f64>::with_threads(conv_size, row_count, 1, conv_size, threads)?
            .with_estimated_plan();
        let col_fft_single =
            Fft1Many::<f64>::with_threads(conv_size, 1, 1, 1, threads)?.with_estimated_plan();
        let col_fft_batch =
            Fft1Many::<f64>::with_threads(conv_size, col_batch, col_batch, 1, threads)?
                .with_estimated_plan();
        Ok(Self {
            conv_size,
            half,
            col_batch,
            rows: vec![Complex64::default(); row_count * conv_size],
            col_buf: vec![Complex64::default(); col_batch * conv_size],
            row0: vec![Complex64::default(); conv_size / 2],
            quad: Vec::new(),
            row_fft,
            col_fft_single,
            col_fft_batch,
            dirty: false,
        })
    }

    fn prepare_rows(&mut self, params: &WPlaneParams<'_>, w: f64) -> Result<(), OperatorError> {
        if self.dirty {
            self.rows.fill(Complex64::default());
        }
        self.dirty = true;
        make_w_plane_compact(
            &mut self.rows,
            self.conv_size,
            params.inner,
            params.screen_increment,
            params.taper,
            w,
        );
        self.row_fft.transform(&mut self.rows, false)?;
        Ok(())
    }

    fn transform_single_col(&mut self, x: usize) -> Result<(), OperatorError> {
        let (n, h) = (self.conv_size, self.half);
        let col = &mut self.col_buf[..n];
        for (r, slot) in col.iter_mut().enumerate().take(h) {
            *slot = self.rows[r * n + x];
        }
        col[h..n - h].fill(Complex64::default());
        for (r, slot) in col[n - h..].iter_mut().enumerate() {
            *slot = self.rows[(h + r) * n + x];
        }
        self.col_fft_single.transform(col, false)?;
        Ok(())
    }

    fn compute_row0_approx(&mut self) {
        let half_c = self.conv_size / 2;
        self.row0.fill(Complex64::default());
        for row in self.rows.chunks_exact(self.conv_size) {
            for (acc, &val) in self.row0.iter_mut().zip(&row[..half_c]) {
                *acc += val;
            }
        }
    }

    fn support_and_fill_quad(
        &mut self,
        sampling: u16,
        peak: f64,
        mut col0_valid: bool,
    ) -> Result<usize, OperatorError> {
        let n = self.conv_size;
        let fallback = n / 2 / usize::from(sampling) - 1;
        let mut y_trial = 0_usize;
        for trial in (1..=n / 2 - 2).rev() {
            if f64::from(normalize_pixel(self.col_buf[trial], peak).norm()) > SUPPORT_THRESHOLD {
                y_trial = trial;
                break;
            }
        }
        self.compute_row0_approx();
        let mut hit = y_trial;
        for trial in (y_trial + 1..=n / 2 - 2).rev() {
            // Margin accounts for summation order vs FFTW butterfly rounding in f64.
            if (self.row0[trial] / peak).norm() > SUPPORT_THRESHOLD * 0.90 {
                self.transform_single_col(trial)?;
                col0_valid = false;
                if f64::from(normalize_pixel(self.col_buf[0], peak).norm()) > SUPPORT_THRESHOLD {
                    hit = trial;
                    break;
                }
            }
        }
        let support = if hit == 0 {
            fallback
        } else {
            let candidate = (0.5 + hit as f64 / f64::from(sampling)) as usize + 1;
            if candidate * usize::from(sampling) * 2 >= n {
                fallback
            } else {
                candidate
            }
        };
        let quad_side = max_quad_pixel(sampling, support) + 1;
        debug_assert!(quad_side <= n);
        self.quad.clear();
        self.quad
            .resize(quad_side * quad_side, Complex32::default());
        if !col0_valid {
            self.transform_single_col(0)?;
        }
        for y in 0..quad_side {
            self.quad[y * quad_side] = normalize_pixel(self.col_buf[y], peak);
        }
        self.fill_quad_columns(quad_side, peak)?;
        Ok(support)
    }

    fn fill_quad_columns(&mut self, quad_side: usize, peak: f64) -> Result<(), OperatorError> {
        let (n, h, b) = (self.conv_size, self.half, self.col_batch);
        let mut x0 = 1;
        while x0 < quad_side {
            let count = (quad_side - x0).min(b);
            for r in 0..h {
                self.col_buf[r * b..r * b + count]
                    .copy_from_slice(&self.rows[r * n + x0..r * n + x0 + count]);
            }
            self.col_buf[h * b..(n - h) * b].fill(Complex64::default());
            for r in 0..h {
                let dst = (n - h + r) * b;
                let src = (h + r) * n + x0;
                self.col_buf[dst..dst + count].copy_from_slice(&self.rows[src..src + count]);
            }
            self.col_fft_batch.transform(&mut self.col_buf, false)?;
            for y in 0..quad_side {
                let src = &self.col_buf[y * b..y * b + count];
                let dst = &mut self.quad[y * quad_side + x0..y * quad_side + x0 + count];
                for (out, &val) in dst.iter_mut().zip(src) {
                    *out = normalize_pixel(val, peak);
                }
            }
            x0 += count;
        }
        Ok(())
    }
}

fn max_quad_pixel(sampling: u16, support: usize) -> usize {
    if sampling == 1 {
        support
    } else {
        support * usize::from(sampling) + usize::from(sampling) / 2
    }
}

/// Transform plane 0 (`w = 0`), extract its peak and real support integral,
/// admit its dense cell and pack it directly from the workspace.
fn build_plane_zero<E>(
    ws: &mut WPlaneWorkspace,
    params: &WPlaneParams<'_>,
    admit_cell: &(impl Fn(u64) -> Result<(), E> + Sync),
) -> Result<(f64, f32, DenseCell), E>
where
    E: From<OperatorError>,
{
    let (peak, support) = match ws {
        WPlaneWorkspace::Pruned(pruned) => {
            pruned.prepare_rows(params, 0.0)?;
            pruned.transform_single_col(0)?;
            let peak = check_peak(pruned.col_buf[0].norm())?;
            let support = pruned.support_and_fill_quad(params.sampling, peak, true)?;
            (peak, support)
        }
        WPlaneWorkspace::Full { screen, fft, dirty } => {
            if *dirty {
                screen.fill(Complex64::default());
            }
            *dirty = true;
            make_w_plane_wrapped(
                screen,
                params.conv_size,
                params.inner,
                params.screen_increment,
                params.taper,
                0.0,
            );
            fft.transform_unshifted(screen, false)?;
            let peak = check_peak(screen[0].norm())?;
            let support = support_of_screen(screen, params.conv_size, params.sampling, peak);
            (peak, support)
        }
    };
    let read_pixel = |x: usize, y: usize| -> Complex32 {
        match &*ws {
            WPlaneWorkspace::Pruned(pruned) => {
                let side = max_quad_pixel(params.sampling, support) + 1;
                pruned.quad[y * side + x]
            }
            WPlaneWorkspace::Full { screen, .. } => {
                quadrant_pixel(screen, params.conv_size, peak, x, y)
            }
        }
    };
    let mut integral = 0.0;
    for iy in -(support as i64)..=support as i64 {
        for ix in -(support as i64)..=support as i64 {
            let x = ix.unsigned_abs() as usize * usize::from(params.sampling);
            let y = iy.unsigned_abs() as usize * usize::from(params.sampling);
            integral += f64::from(read_pixel(x, y).re);
        }
    }
    if !integral.is_finite() || integral <= 0.0 {
        return Err(OperatorError::ConvolutionFunction {
            reason: "the W-projection convolution function integral is not positive",
        }
        .into());
    }
    let scale = (1.0 / integral) as f32;
    let half_support = u16::try_from(support).expect("support fits u16");
    admit_cell(dense_cell_from_quadrant_bytes(
        params.sampling,
        half_support,
    ))?;
    let cell = dense_cell_from_quadrant_fn(params.sampling, half_support, |x, y| {
        read_pixel(x, y) * scale
    });
    Ok((peak, scale, cell))
}

fn check_peak(peak: f64) -> Result<f64, OperatorError> {
    if !peak.is_finite() || peak <= 0.0 {
        return Err(OperatorError::ConvolutionFunction {
            reason: "the W-projection plane-0 kernel has no peak",
        });
    }
    Ok(peak)
}

/// Transform and pack one plane (`plane >= 1`) directly from the workspace.
fn build_plane_cell<E>(
    ws: &mut WPlaneWorkspace,
    params: &WPlaneParams<'_>,
    plane: usize,
    peak: f64,
    scale: f32,
    admit_cell: &(impl Fn(u64) -> Result<(), E> + Sync),
) -> Result<DenseCell, E>
where
    E: From<OperatorError>,
{
    let w = (plane * plane) as f64 / params.w_scale;
    let support = match ws {
        WPlaneWorkspace::Pruned(pruned) => {
            pruned.prepare_rows(params, w)?;
            pruned.transform_single_col(0)?;
            pruned.support_and_fill_quad(params.sampling, peak, true)?
        }
        WPlaneWorkspace::Full { screen, fft, dirty } => {
            if *dirty {
                screen.fill(Complex64::default());
            }
            *dirty = true;
            make_w_plane_wrapped(
                screen,
                params.conv_size,
                params.inner,
                params.screen_increment,
                params.taper,
                w,
            );
            fft.transform_unshifted(screen, false)?;
            support_of_screen(screen, params.conv_size, params.sampling, peak)
        }
    };
    let half_support = u16::try_from(support).expect("support fits u16");
    admit_cell(dense_cell_from_quadrant_bytes(
        params.sampling,
        half_support,
    ))?;
    Ok(match ws {
        WPlaneWorkspace::Pruned(pruned) => {
            let side = max_quad_pixel(params.sampling, support) + 1;
            dense_cell_from_quadrant_fn(params.sampling, half_support, |x, y| {
                pruned.quad[y * side + x] * scale
            })
        }
        WPlaneWorkspace::Full { screen, .. } => cell_from_screen(
            screen,
            params.conv_size,
            peak,
            scale,
            params.sampling,
            half_support,
        ),
    })
}

/// Transform planes `1..planes` on `lanes` threads, reusing `ws0` on the
/// calling thread and spawning `lanes - 1` peer lanes.
#[allow(clippy::too_many_arguments)]
fn build_remaining_planes<E>(
    ws0: &mut WPlaneWorkspace,
    params: &WPlaneParams<'_>,
    planes: usize,
    lanes: usize,
    lane_threads: usize,
    peak: f64,
    scale: f32,
    slots: &mut [Option<DenseCell>],
    admit_cell: &(impl Fn(u64) -> Result<(), E> + Sync),
) -> Result<(), E>
where
    E: From<OperatorError> + Send,
{
    if lanes <= 1 {
        for (plane, slot) in slots.iter_mut().enumerate().skip(1) {
            *slot = Some(build_plane_cell(
                ws0, params, plane, peak, scale, admit_cell,
            )?);
        }
        return Ok(());
    }
    let next = AtomicUsize::new(1);
    let failed = AtomicBool::new(false);
    let shared_slots = Mutex::new(slots);
    let run_lane = |ws: &mut WPlaneWorkspace| -> Result<(), E> {
        let _stop = StopOnPanic(&failed);
        while !failed.load(Ordering::Relaxed) {
            let plane = next.fetch_add(1, Ordering::Relaxed);
            if plane >= planes {
                break;
            }
            match build_plane_cell(ws, params, plane, peak, scale, admit_cell) {
                Ok(cell) => {
                    shared_slots.lock().expect("w-plane slots lock poisoned")[plane] = Some(cell);
                }
                Err(error) => {
                    failed.store(true, Ordering::Relaxed);
                    return Err(error);
                }
            }
        }
        Ok(())
    };
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let first_error = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(lanes - 1);
        for _ in 1..lanes {
            let dispatch = dispatch.clone();
            handles.push(scope.spawn(move || {
                tracing::dispatcher::with_default(&dispatch, || {
                    let mut ws = WPlaneWorkspace::new(params, lane_threads)?;
                    run_lane(&mut ws)
                })
            }));
        }
        let mut first_error = run_lane(ws0).err();
        for handle in handles {
            if let Err(error) = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error
    });
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Normalise one complex screen pixel to plane 0's peak and narrow to `Complex32`.
#[inline]
fn normalize_pixel(value: Complex64, peak: f64) -> Complex32 {
    let value = value / peak;
    Complex32::new(value.re as f32, value.im as f32)
}

/// Positive-quadrant pixel `(x, y)` of an unshifted (corner-wrapped) transformed
/// W-plane screen, normalised to plane 0's peak and narrowed to `Complex32`.
#[inline]
fn quadrant_pixel(
    screen: &[Complex64],
    conv_size: usize,
    peak: f64,
    x: usize,
    y: usize,
) -> Complex32 {
    normalize_pixel(screen[(y % conv_size) * conv_size + (x % conv_size)], peak)
}

/// Support of one plane from the peak-normalised positive axes of its screen.
fn support_of_screen(screen: &[Complex64], conv_size: usize, sampling: u16, peak: f64) -> usize {
    let fallback = conv_size / 2 / usize::from(sampling) - 1;
    let mut support = fallback;
    for trial in (1..=conv_size / 2 - 2).rev() {
        if f64::from(quadrant_pixel(screen, conv_size, peak, trial, 0).norm()) > SUPPORT_THRESHOLD
            || f64::from(quadrant_pixel(screen, conv_size, peak, 0, trial).norm())
                > SUPPORT_THRESHOLD
        {
            support = (0.5 + trial as f64 / f64::from(sampling)) as usize + 1;
            if support * usize::from(sampling) * 2 >= conv_size {
                support = fallback;
            }
            break;
        }
    }
    support
}

/// Pack one plane's dense cell directly from its transformed screen.
fn cell_from_screen(
    screen: &[Complex64],
    conv_size: usize,
    peak: f64,
    scale: f32,
    sampling: u16,
    half_support: u16,
) -> DenseCell {
    dense_cell_from_quadrant_fn(sampling, half_support, |x, y| {
        quadrant_pixel(screen, conv_size, peak, x, y) * scale
    })
}

/// `WProjectFT`'s sinc of the oversampled kernel cell paired with the
/// spheroidal taper (`getImage` divides by `correctX1D · sinc`;
/// `initializeToVis` divides the model by `correctX1D / sinc`).
fn build_correction([grid_nx, grid_ny]: [usize; 2], sampling: u16) -> ImageCorrection {
    let sinc = |len: usize, index: usize| {
        let x = std::f64::consts::PI * (index as f64 - (len / 2) as f64)
            / (len as f64 * f64::from(sampling));
        if index == len / 2 { 1.0 } else { x.sin() / x }
    };
    let spheroidal = |len: usize, index: usize| {
        let nu = ((index as f64 - (len / 2) as f64).abs() / (len / 2) as f64).clamp(0.0, 1.0);
        grdsf(nu)
    };
    let sinc_len = grid_nx.max(grid_ny);
    let image_correction = |len: usize| {
        (0..len)
            .map(|index| {
                let value = spheroidal(len, index) * sinc(sinc_len, index);
                if value.abs() > 1.0e-6 {
                    1.0 / value
                } else {
                    0.0
                }
            })
            .collect::<Vec<_>>()
    };
    let model_correction = |len: usize| {
        (0..len)
            .map(|index| {
                let value = spheroidal(len, index);
                if value.abs() > 1.0e-6 {
                    sinc(len, index) / value
                } else {
                    0.0
                }
            })
            .collect::<Vec<_>>()
    };
    ImageCorrection::split(
        image_correction(grid_nx),
        image_correction(grid_ny),
        model_correction(grid_nx),
        model_correction(grid_ny),
    )
}

impl WPlanes {
    /// Number of planes.
    #[must_use]
    pub fn planes(&self) -> usize {
        self.planes.len()
    }

    /// CASA `wScale`: plane `i` holds `w = i² / wScale`.
    #[must_use]
    pub const fn w_scale(&self) -> f64 {
        self.w_scale
    }

    /// CASA `convSize`: the side of the screen the planes were transformed
    /// on, the padded image size stepped to the even composite strictly
    /// above it for more than one plane.
    #[must_use]
    pub const fn screen_size(&self) -> usize {
        self.screen_size
    }

    /// The plane of `w_lambda`: `nint(√(wScale · |w|))` (`wprojgrid.f`
    /// `swp`), clamped to the planes for a key; a row beyond the last plane
    /// is not gridded ([`Self::admits`]).
    #[must_use]
    pub fn plane_of(&self, w_lambda: f64) -> usize {
        self.plane_index(w_lambda).min(self.planes.len() - 1)
    }

    /// `nint(√(wScale · |w|))` before clamping.
    fn plane_index(&self, w_lambda: f64) -> usize {
        (self.w_scale * w_lambda.abs()).sqrt().round() as usize
    }

    /// Whether `wprojgrid.f` grids a row at `w_lambda`: `owp` rejects a
    /// plane index past the last plane (`loc(3) > wconvsize`).
    #[must_use]
    pub fn admits(&self, w_lambda: f64) -> bool {
        self.plane_index(w_lambda) < self.planes.len()
    }

    /// Half support of plane `plane`.
    #[must_use]
    pub fn half_support(&self, plane: usize) -> u16 {
        self.planes[plane].support()[0] / 2
    }
}

impl ConvolutionFunctionSet for WPlanes {
    fn key(&self, _row: &RowContext, _freq_hz: f64, w_lambda: f64) -> CfKey {
        CfKey::new(
            u16::try_from(self.plane_of(w_lambda)).expect("plane index fits u16"),
            0,
        )
    }

    fn taps<'s>(&'s self, key: CfKey, _hold: &'s mut CellHold) -> TapLayout<'s> {
        self.planes[usize::from(key.group)].layout()
    }

    fn max_half_support(&self) -> [u16; 2] {
        [self.max_half_support; 2]
    }

    fn weight_taps<'s>(&'s self, _key: CfKey, _hold: &'s mut CellHold) -> Option<TapLayout<'s>> {
        None
    }

    fn mueller(&self) -> &MuellerRouting {
        &self.mueller
    }

    fn image_correction(&self) -> &ImageCorrection {
        &self.correction
    }

    /// `wprojgrid.f`: `norm += real(cwt)`, `sumwt += weight · norm`; the
    /// degrid does not divide.
    fn normalisation(&self) -> KernelNormalisation {
        KernelNormalisation::RealSum
    }

    fn pointing_ramp(&self) -> bool {
        false
    }

    /// Every plane's cell, all resident; no weight taps.
    fn tap_footprint(&self) -> TapFootprint {
        TapFootprint::of(self.planes.iter().map(DenseCell::layout))
    }

    fn admits(&self, w_lambda: f64) -> bool {
        Self::admits(self, w_lambda)
    }

    /// `WProjectFT::put` grids through the sectioned `sectgwgridd`, which
    /// clips a support to the grid's sectors and weighs the taps it keeps
    /// (`onmywgrid`); its unsectioned `gwgrid` and the degridder drop a
    /// support that overruns the grid (`owp`).
    fn grid_edge(&self) -> GridEdge {
        GridEdge::Sectioned
    }

    fn hermitian_symmetry(&self) -> crate::convolution::HermitianSymmetry {
        crate::convolution::HermitianSymmetry::Even
    }

    fn is_quadrant_symmetric_os4(&self) -> bool {
        self.planes.len() > 1
            && self.planes.first().is_some_and(|cell| {
                cell.oversampling() == W_OVERSAMPLING && cell.mueller_planes() == 1
            })
    }

    fn quadrant_os4_tap_bytes(&self) -> Option<u64> {
        if !self.is_quadrant_symmetric_os4() {
            return None;
        }
        self.planes
            .iter()
            .map(|cell| cell.layout().quadrant_os4_tap_bytes())
            .sum()
    }
}

fn fft_threads_for_screens(conv_size: usize, workers: usize, lanes: usize) -> usize {
    if workers <= 1 || lanes == 0 || conv_size.saturating_mul(conv_size) < MIN_THREADED_FFT_CELLS {
        return 1;
    }
    (workers / lanes).max(1)
}

#[inline]
fn w_screen_value(r_sq: f64, mag: f64, two_pi_w: f64) -> Complex64 {
    let phase = two_pi_w * ((1.0 - r_sq).sqrt() - 1.0);
    Complex64::from_polar(mag, phase)
}

/// Populate a corner-wrapped W-plane (zero-frequency at `(0, 0)`) into either
/// a full `conv_size × conv_size` screen (`neg_base = conv_size`) or a compact
/// `2 * (inner / 2) × conv_size` row buffer (`neg_base = 2 * (inner / 2)`).
///
/// The caller must provide a zeroed buffer. Exploits exact 4-quadrant `(±l, ±m)`
/// symmetry while handling the axes and asymmetric `-half` borders directly.
fn fill_w_plane_rows(
    buf: &mut [Complex64],
    conv_size: usize,
    neg_base: usize,
    inner: usize,
    increment: [f64; 2],
    taper: &[f64],
    w: f64,
) {
    let h = inner / 2;
    if h == 0 {
        return;
    }
    let two_pi_w = std::f64::consts::TAU * w;
    let taper_centre = taper[h];
    let col_edge = conv_size - h;

    // Origin (0, 0): r_sq = 0.
    buf[0] = w_screen_value(0.0, taper_centre * taper_centre, two_pi_w);

    // Horizontal axis (iy = 0, ix = ±1..±(h-1)).
    for ix in 1..h {
        let l = increment[0] * ix as f64;
        let r_sq = l * l;
        if r_sq < 1.0 {
            let val = w_screen_value(r_sq, taper[h + ix] * taper_centre, two_pi_w);
            buf[ix] = val;
            buf[conv_size - ix] = val;
        }
    }

    // Vertical axis (ix = 0, iy = ±1..±(h-1)).
    for iy in 1..h {
        let m = increment[1] * iy as f64;
        let r_sq = m * m;
        if r_sq < 1.0 {
            let val = w_screen_value(r_sq, taper_centre * taper[h + iy], two_pi_w);
            buf[iy * conv_size] = val;
            buf[(neg_base - iy) * conv_size] = val;
        }
    }

    // Interior 4 quadrants (ix = ±1..±(h-1), iy = ±1..±(h-1)).
    for iy in 1..h {
        let m = increment[1] * iy as f64;
        let m_sq = m * m;
        let taper_y = taper[h + iy];
        let row_pos = iy * conv_size;
        let row_neg = (neg_base - iy) * conv_size;
        for ix in 1..h {
            let l = increment[0] * ix as f64;
            let r_sq = l * l + m_sq;
            if r_sq < 1.0 {
                let val = w_screen_value(r_sq, taper[h + ix] * taper_y, two_pi_w);
                buf[row_pos + ix] = val;
                buf[row_pos + conv_size - ix] = val;
                buf[row_neg + ix] = val;
                buf[row_neg + conv_size - ix] = val;
            }
        }
    }

    // Asymmetric bottom row (iy = -h, ix in -h..h).
    let m_edge = increment[1] * -(h as f64);
    let m_edge_sq = m_edge * m_edge;
    let taper_y_edge = taper[0];
    let row_edge = (neg_base - h) * conv_size;
    let l_edge = increment[0] * -(h as f64);
    let l_edge_sq = l_edge * l_edge;
    let taper_x_edge = taper[0];
    let r_sq_corner = l_edge_sq + m_edge_sq;
    if r_sq_corner < 1.0 {
        buf[row_edge + col_edge] =
            w_screen_value(r_sq_corner, taper_x_edge * taper_y_edge, two_pi_w);
    }
    if m_edge_sq < 1.0 {
        buf[row_edge] = w_screen_value(m_edge_sq, taper_centre * taper_y_edge, two_pi_w);
    }
    for ix in 1..h {
        let l = increment[0] * ix as f64;
        let r_sq = l * l + m_edge_sq;
        if r_sq < 1.0 {
            let val = w_screen_value(r_sq, taper[h + ix] * taper_y_edge, two_pi_w);
            buf[row_edge + ix] = val;
            buf[row_edge + conv_size - ix] = val;
        }
    }

    // Asymmetric left column (ix = -h, iy in -(h-1)..h).
    if l_edge_sq < 1.0 {
        buf[col_edge] = w_screen_value(l_edge_sq, taper_x_edge * taper_centre, two_pi_w);
    }
    for iy in 1..h {
        let m = increment[1] * iy as f64;
        let r_sq = l_edge_sq + m * m;
        if r_sq < 1.0 {
            let val = w_screen_value(r_sq, taper_x_edge * taper[h + iy], two_pi_w);
            buf[iy * conv_size + col_edge] = val;
            buf[(neg_base - iy) * conv_size + col_edge] = val;
        }
    }
}

/// Write a corner-wrapped W-plane into a full zeroed `conv_size × conv_size` screen.
fn make_w_plane_wrapped(
    screen: &mut [Complex64],
    conv_size: usize,
    inner: usize,
    increment: [f64; 2],
    taper: &[f64],
    w: f64,
) {
    debug_assert!(conv_size.is_multiple_of(2));
    fill_w_plane_rows(screen, conv_size, conv_size, inner, increment, taper, w);
}

/// Write a corner-wrapped W-plane into the compact zeroed `2 * (inner / 2) × conv_size` buffer.
fn make_w_plane_compact(
    rows: &mut [Complex64],
    conv_size: usize,
    inner: usize,
    increment: [f64; 2],
    taper: &[f64],
    w: f64,
) {
    debug_assert!(conv_size.is_multiple_of(2));
    let neg_base = 2 * (inner / 2);
    debug_assert_eq!(rows.len(), neg_base * conv_size);
    fill_w_plane_rows(rows, conv_size, neg_base, inner, increment, taper, w);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fft::shift_even;

    fn make_w_plane_naive(
        screen: &mut [Complex64],
        conv_size: usize,
        inner: usize,
        increment: [f64; 2],
        taper: &[f64],
        w: f64,
    ) {
        screen.fill(Complex64::default());
        let centre = (conv_size / 2) as i64;
        let half = (inner / 2) as i64;
        let two_pi_w = std::f64::consts::TAU * w;
        for iy in -half..half {
            let m = increment[1] * iy as f64;
            let m_sq = m * m;
            let taper_y = taper[(iy + half) as usize];
            for ix in -half..half {
                let l = increment[0] * ix as f64;
                let r_sq = l * l + m_sq;
                if r_sq < 1.0 {
                    let phase = two_pi_w * ((1.0 - r_sq).sqrt() - 1.0);
                    let taper_x = taper[(ix + half) as usize];
                    screen[((iy + centre) * conv_size as i64 + ix + centre) as usize] =
                        Complex64::from_polar(taper_x * taper_y, phase);
                }
            }
        }
    }

    #[test]
    fn wrapped_make_w_plane_is_bit_exact_with_shifted_naive_reference() {
        for (conv_size, inner, increment, w) in [
            (64, 16, [-1.0e-3, 1.0e-3], 0.0),
            (64, 16, [-1.0e-3, 1.0e-3], 125.5),
            (84, 21, [-2.5e-2, 3.1e-2], 42.25),
            (40, 40, [-4.0e-2, 4.0e-2], 18.0),
            (8, 2, [-0.3, 0.4], 7.0),
            (8, 1, [-0.1, 0.1], 3.0),
        ] {
            let taper = (0..inner)
                .map(|index| {
                    let h = (inner / 2).max(1) as f64;
                    grdsf((index as f64 - (inner / 2) as f64).abs() / h)
                })
                .collect::<Vec<_>>();
            let mut fast = vec![Complex64::default(); conv_size * conv_size];
            let mut naive = vec![Complex64::new(99.0, -99.0); conv_size * conv_size];
            make_w_plane_wrapped(&mut fast, conv_size, inner, increment, &taper, w);
            make_w_plane_naive(&mut naive, conv_size, inner, increment, &taper, w);
            shift_even(&mut naive, [conv_size, conv_size]);
            for (idx, (a, b)) in fast.iter().zip(&naive).enumerate() {
                assert_eq!(
                    (a.re.to_bits(), a.im.to_bits()),
                    (b.re.to_bits(), b.im.to_bits()),
                    "bit mismatch at idx={idx} (conv_size={conv_size}, inner={inner}, w={w}): fast={a:?} naive={b:?}"
                );
            }
        }
    }

    #[test]
    fn pruned_workspace_matches_full_2d_fft_reference() {
        for (conv_size, sampling, increment, w_list) in [
            (80, 4_u16, [-1.0e-3, 1.0e-3], [0.0, 25.0, 120.5]),
            (128, 4_u16, [-1.5e-3, 1.2e-3], [0.0, 18.25, 85.0]),
        ] {
            let inner = conv_size / usize::from(sampling);
            let taper = (0..inner)
                .map(|index| grdsf((index as f64 - (inner / 2) as f64).abs() / (inner / 2) as f64))
                .collect::<Vec<_>>();
            let params = WPlaneParams {
                conv_size,
                inner,
                sampling,
                w_scale: 1.0,
                screen_increment: increment,
                taper: &taper,
            };
            let mut pruned = PrunedWorkspace::new(conv_size, inner / 2, 1).expect("pruned");
            let mut fft2 = PlaneFft::<f64>::new([conv_size, conv_size], false).expect("fft2");
            let mut ref_screen = vec![Complex64::default(); conv_size * conv_size];
            let mut peak = 0.0;
            for (idx, &w) in w_list.iter().enumerate() {
                make_w_plane_naive(&mut ref_screen, conv_size, inner, increment, &taper, w);
                fft2.transform(&mut ref_screen, false).expect("ref fft");
                let centre = conv_size / 2;
                if idx == 0 {
                    peak = ref_screen[centre * conv_size + centre].norm();
                }
                let want_support =
                    support_of_screen_centered(&ref_screen, conv_size, sampling, peak);

                pruned.prepare_rows(&params, w).expect("prepare");
                pruned.transform_single_col(0).expect("col0");
                let got_peak = pruned.col_buf[0].norm();
                if idx == 0 {
                    assert!((got_peak - peak).abs() <= 1.0e-12 * peak);
                }
                let got_support = pruned
                    .support_and_fill_quad(sampling, peak, true)
                    .expect("quad");
                assert_eq!(got_support, want_support, "conv_size={conv_size} w={w}");
                let side = max_quad_pixel(sampling, got_support) + 1;
                let mut worst = 0.0_f32;
                for y in 0..side {
                    for x in 0..side {
                        let ref_val = normalize_pixel(
                            ref_screen[(centre + y) * conv_size + centre + x],
                            peak,
                        );
                        let got_val = pruned.quad[y * side + x];
                        worst = worst.max((got_val - ref_val).norm());
                    }
                }
                assert!(
                    worst <= 1.0e-6,
                    "conv_size={conv_size} w={w}: worst diff {worst}"
                );
            }
        }
    }

    fn support_of_screen_centered(
        screen: &[Complex64],
        conv_size: usize,
        sampling: u16,
        peak: f64,
    ) -> usize {
        let centre = conv_size / 2;
        let fallback = centre / usize::from(sampling) - 1;
        let mut support = fallback;
        for trial in (1..=centre - 2).rev() {
            let rx = normalize_pixel(screen[centre * conv_size + centre + trial], peak);
            let ry = normalize_pixel(screen[(centre + trial) * conv_size + centre], peak);
            if f64::from(rx.norm()) > SUPPORT_THRESHOLD || f64::from(ry.norm()) > SUPPORT_THRESHOLD
            {
                support = (0.5 + trial as f64 / f64::from(sampling)) as usize + 1;
                if support * usize::from(sampling) * 2 >= conv_size {
                    support = fallback;
                }
                break;
            }
        }
        support
    }

    #[test]
    fn quadrant_symmetric_os4_metadata_and_counting_law() {
        use crate::geometry::PaddingFactor;
        use casa_core::Correlation;
        use casa_imaging_model::PolarizationCoordinate;

        let geometry = GridGeometry::new(
            crate::geometry::ImageExtent {
                shape: [64, 64],
                increment_rad: [-1.0e-3, 1.0e-3],
                reference_pixel: [32, 32],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
        let pol = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("pol");

        let single = WPlanes::new(&geometry, &pol, WPlaneCount::Fixed(1)).expect("1 plane");
        assert!(!single.is_quadrant_symmetric_os4());
        assert_eq!(single.quadrant_os4_tap_bytes(), None);

        let multi = WPlanes::new(&geometry, &pol, WPlaneCount::Fixed(8)).expect("8 planes");
        assert!(multi.is_quadrant_symmetric_os4());
        let expected: u64 = (0..multi.planes())
            .map(|p| {
                let h = u64::from(multi.half_support(p));
                16 * (h + 1) * (h + 1) * size_of::<Complex32>() as u64
            })
            .sum();
        assert_eq!(multi.quadrant_os4_tap_bytes(), Some(expected));
        assert!(expected < multi.tap_footprint().tap_bytes);
    }
}
