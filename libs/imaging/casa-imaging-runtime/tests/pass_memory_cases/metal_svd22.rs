// SPDX-License-Identifier: LGPL-3.0-or-later
//! Counting-law tests for `>= 480^2` full-Stokes `Taylor{2}` standard
//! Spheroidal Metal passes with `svd22` (`svd_lo + 32 MiB hi_hash`) and
//! `FC_SVD22_MODEL` admitted through `WaveDemand` / `MetalSvdAdmission`.

use std::sync::atomic::Ordering;

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, DeviceCapabilities, DeviceTuning, GridGeometry, GridPadding, GridPrecision, ImageExtent,
    MeasurementOperator, ModeSet, ModelImages, ModelPlane, ModelPrescale, PlaneRange,
    PolarizationRouting, PreparedModelGrids, RowContext, RowSpectrum, SpectralResampler,
    Spheroidal, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockShape, BoundedSource, CHUNK_PLACEMENTS, Cancel, DomainProjection,
    MajorCyclePass, MetalSvdAdmission, NativeBlock, NativeRowHeader, Partition, PassDomain,
    Residency, RowAddress, SampleContent, SourceError, WaveDemand, WorkerTeam,
    run_major_cycle_with_device, source_block_bytes,
};
use ndarray::Array2;
use num_complex::Complex32;

use super::{LIVE, MEASURING, PEAK_COMBINED, PEAK_DEVICE, alone};

const SIDE: usize = 480;
const BLOCK_ROWS: usize = 64;
const CORRS: usize = 4;

struct FullStokesRows {
    frequencies: Vec<f64>,
    channels: Vec<u32>,
    projections: Vec<DomainProjection>,
    values: Vec<Complex32>,
    weights: Vec<f32>,
    flags: Vec<bool>,
    next: usize,
}

impl FullStokesRows {
    fn new(geometry: &GridGeometry, rows: usize, channels: usize) -> Self {
        Self::with_spacing(geometry, rows, channels, 1.0e7)
    }

    fn with_spacing(
        geometry: &GridGeometry,
        rows: usize,
        channels: usize,
        spacing_hz: f64,
    ) -> Self {
        let frequencies: Vec<f64> = (0..channels)
            .map(|c| 1.0e9 + c as f64 * spacing_hz)
            .collect();
        let channels_u32: Vec<u32> = (0..channels as u32).collect();
        let [nx, ny] = geometry.grid_shape();
        let inc = 1.0e-4_f64;
        let max_u = (nx as f64 * 0.35) / (nx as f64 * inc);
        let max_v = (ny as f64 * 0.35) / (ny as f64 * inc);
        let mut state = 0x5eed_cafe_1234_u64;
        let mut next_signed = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (f64::from((state >> 32) as u32) / f64::from(u32::MAX)) * 2.0 - 1.0
        };
        let lambda = 299_792_458.0 / frequencies[0];
        let projections = (0..rows)
            .map(|_| DomainProjection {
                uvw_m: [
                    next_signed() * max_u * lambda,
                    next_signed() * max_v * lambda,
                    0.0,
                ],
                row_flag: false,
                phase_shift_m: 0.0,
                pointing_offset_rad: [0.0; 2],
            })
            .collect();
        let per_row = channels * CORRS;
        let values = (0..per_row)
            .map(|i| Complex32::new(0.5 + 0.05 * (i % 7) as f32, -0.25))
            .collect();
        let weights = vec![1.0_f32; per_row];
        let flags = vec![false; per_row];
        Self {
            frequencies,
            channels: channels_u32,
            projections,
            values,
            weights,
            flags,
            next: 0,
        }
    }
}

impl BoundedSource for FullStokesRows {
    fn begin(&mut self, _: PlaneRange, _: bool, _: SampleContent) -> Result<(), SourceError> {
        self.next = 0;
        Ok(())
    }

    fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError> {
        if self.next >= self.projections.len() {
            return Ok(false);
        }
        block.reset(1, &self.channels, &[0, 1, 2, 3]);
        let end = (self.next + BLOCK_ROWS).min(self.projections.len());
        for index in self.next..end {
            block.push_row(
                NativeRowHeader {
                    selection_centres_hz: None,
                    row_flag: false,
                    context: RowContext {
                        native_frequency_ratio: 1.0,
                        original_uvw_m: None,
                        time_s: 0.0,
                        antennas: [0, 1 + (index % 5) as u32],
                        antenna_types: [0, 0],
                        parallactic_angle_rad: [0.0; 2],
                        field: 0,
                        spectral_window: 0,
                    },
                    field_row: index as u64,
                    address: RowAddress {
                        physical_row: index as u64,
                        data_description: 0,
                    },
                },
                std::slice::from_ref(&self.projections[index]),
                &self.frequencies,
                &self.values,
                &self.weights,
                &self.flags,
            );
        }
        self.next = end;
        Ok(true)
    }

    fn maximum_block(&self) -> BlockShape {
        let channels = self.frequencies.len();
        BlockShape {
            rows: BLOCK_ROWS,
            spectrum: RowSpectrum {
                channels,
                first_spacing_hz: if channels > 1 {
                    (self.frequencies[1] - self.frequencies[0]).abs()
                } else {
                    0.0
                },
                span_hz: (self.frequencies[channels - 1] - self.frequencies[0]).abs(),
            },
            correlations: CORRS,
            domains: 1,
        }
    }
}

fn iquv_taylor2_operator() -> MeasurementOperator {
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [SIDE, SIDE],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [SIDE / 2, SIDE / 2],
        },
        GridPadding::None,
    )
    .expect("geometry");
    let routing = PolarizationRouting::compile(
        &[
            Correlation::RR,
            Correlation::RL,
            Correlation::LR,
            Correlation::LL,
        ],
        &[
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesQ,
            PolarizationCoordinate::StokesU,
            PolarizationCoordinate::StokesV,
        ],
    )
    .expect("routing");
    let cf = Spheroidal::new(&geometry, &routing);
    MeasurementOperator::new(
        geometry,
        Basis::Taylor {
            terms: 2,
            reference_hz: 1.02e9,
        },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    )
}

fn prepare_model(op: &MeasurementOperator) -> PreparedModelGrids {
    let planes = op.basis().planes() as usize;
    let terms = op.basis().data_terms();
    let pols = op.polarization().requested().len();
    let model = ModelImages {
        first_plane: 0,
        planes: (0..planes)
            .map(|p| ModelPlane {
                images: (0..terms * pols)
                    .map(|k| {
                        let mut img = Array2::<f32>::zeros((SIDE, SIDE));
                        img[[SIDE / 2 + k + p, SIDE / 2 - k]] = 0.5 + 0.1 * k as f32;
                        img
                    })
                    .collect(),
            })
            .collect(),
    };
    if op.supports_half_plane(ModeSet::DATA) {
        op.prepare_model_half_plane(&model, ModelPrescale::Unit)
    } else {
        op.prepare_model(&model, ModelPrescale::Unit)
    }
    .expect("prepare model")
}

fn prepare_model_window(op: &MeasurementOperator, range: PlaneRange) -> PreparedModelGrids {
    let terms = op.basis().data_terms();
    let pols = op.polarization().requested().len();
    let model = ModelImages {
        first_plane: range.start,
        planes: (range.start..range.end)
            .map(|p| ModelPlane {
                images: (0..terms * pols)
                    .map(|k| {
                        let mut img = Array2::<f32>::zeros((SIDE, SIDE));
                        img[[SIDE / 2 + k + p as usize, SIDE / 2 - k]] = 0.5 + 0.1 * k as f32;
                        img
                    })
                    .collect(),
            })
            .collect(),
    };
    if op.supports_half_plane(ModeSet::DATA) {
        op.prepare_model_half_plane(&model, ModelPrescale::Unit)
    } else {
        op.prepare_model(&model, ModelPrescale::Unit)
    }
    .expect("prepare model window")
}

fn measure_pass(
    pass: &MajorCyclePass<'_>,
    rows: &mut FullStokesRows,
    team: &WorkerTeam,
) -> (u64, u64) {
    // Warm thread/Metal caches once before measuring peak live heap + device.
    run_major_cycle_with_device(
        pass,
        rows,
        team,
        &Cancel::new(),
        &mut |_, _| Ok(()),
        None,
        Some(&casa_imaging_metal::MetalDriver),
        None,
    )
    .expect("warm pass");
    std::thread::sleep(std::time::Duration::from_millis(30));

    let heap_base = LIVE.load(Ordering::Relaxed);
    let dev_base = casa_imaging_metal::device_bytes();
    PEAK_DEVICE.store(dev_base, Ordering::Relaxed);
    PEAK_COMBINED.store(heap_base.saturating_add(dev_base), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let summary = run_major_cycle_with_device(
        pass,
        rows,
        team,
        &Cancel::new(),
        &mut |_, _| Ok(()),
        None,
        Some(&casa_imaging_metal::MetalDriver),
        None,
    )
    .expect("measured pass");
    MEASURING.store(false, Ordering::Relaxed);
    assert!(summary.samples > 0, "expected samples gridded");

    let peak_device = PEAK_DEVICE.load(Ordering::Relaxed).saturating_sub(dev_base);
    let peak_combined = PEAK_COMBINED
        .load(Ordering::Relaxed)
        .saturating_sub(heap_base.saturating_add(dev_base));
    (peak_device, peak_combined)
}

/// `>= 480^2` full-Stokes `Taylor{2}` standard Spheroidal Metal passes admit
/// actual `svd22` (`svd_lo + 32 MiB hi_hash`) and `FC_SVD22_MODEL` bytes, step
/// cleanly across `GridAndModel -> GridOnly -> None`, and keep peak
/// `heap + device <= admitted` in every tier.
#[test]
fn standard_spheroidal_480sq_metal_svd22_stays_within_admission() {
    if !alone("metal_svd22::standard_spheroidal_480sq_metal_svd22_stays_within_admission") {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let operator = iquv_taylor2_operator();
    let resampler = SpectralResampler::direct(operator.basis()).expect("direct");
    let domains = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::Planes { owners: 1 },
    }];
    let mut rows = FullStokesRows::new(operator.geometry(), 128, 4);
    let block = rows.maximum_block();
    let team = WorkerTeam::new(2).expect("team");
    let weighting = WeightingGeneration::Natural { taper: None };
    let tuning = DeviceTuning::from_capabilities(
        casa_imaging_metal::capabilities().unwrap_or(DeviceCapabilities::APPLE_M4_REFERENCE),
    );

    // 1. MC1 (`ModeSet::DATA_PSF`, no model): `svd22` (`Ilv28`) activates on
    //    half-plane (`[244, 481]`, equiv 234,728 >= 230,400) and fits admission.
    assert!(operator.supports_half_plane(ModeSet::DATA_PSF));
    let dp_layout =
        operator.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let expected_dp_svd = casa_imaging_metal::svd22_extra_bytes(operator.cf(), &dp_layout, tuning);
    assert!(
        expected_dp_svd > 250 << 20,
        "480^2 HP Ilv28 svd22 > 250 MiB, got {expected_dp_svd}"
    );
    let dp_demand = WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA_PSF,
        with_model: false,
        native_spacing_hz: 1.0e7,
        workers: 2,
        backend: BackendChoice::Metal,
        device: Some(&casa_imaging_metal::MetalDriver),
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let dp_with = dp_demand.bytes_with_svd(1, MetalSvdAdmission::GridAndModel);
    let dp_without = dp_demand.bytes_with_svd(1, MetalSvdAdmission::None);
    assert_eq!(dp_demand.bytes(1), dp_with);
    // On half-plane 480^2, `dp_without` may be bounded by Finishing rather than
    // Gridding, so `dp_with - dp_without <= expected_dp_svd` while Gridding
    // grows by `expected_dp_svd`.
    assert!(dp_with > dp_without && dp_with - dp_without <= expected_dp_svd);
    assert_eq!(
        dp_demand.plan_metal_svd(1, dp_with),
        MetalSvdAdmission::GridAndModel
    );
    assert_eq!(
        dp_demand.plan_metal_svd(1, dp_with - 1),
        MetalSvdAdmission::None
    );

    let dp_pass = MajorCyclePass {
        domains: &domains,
        weighting: &weighting,
        modes: ModeSet::DATA_PSF,
        refill_scalar_sum_weight: false,
        model: None,
        residency: Residency::All,
        native_spacing_hz: 1.0e7,
        backend: BackendChoice::Metal,
        metal_stage_timing: false,
        metal_svd: MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: None,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
    };
    let dp_admitted = dp_with + source_block_bytes(block);
    let (dp_dev, dp_combined) = measure_pass(&dp_pass, &mut rows, &team);
    assert!(
        dp_dev >= expected_dp_svd,
        "MC1 peak device {dp_dev} < expected svd22 {expected_dp_svd}; svd22 did not activate"
    );
    assert!(
        dp_combined <= dp_admitted,
        "MC1 peak heap+device {dp_combined} (device={dp_dev}) > admitted {dp_admitted}"
    );

    // 2. MC2 (`ModeSet::DATA`, with model): verify GridAndModel, GridOnly, and None.
    let data_layout =
        operator.accumulator_layout_half_plane(PlaneRange::single(0), None, ModeSet::DATA);
    let expected_data_svd =
        casa_imaging_metal::svd22_extra_bytes(operator.cf(), &data_layout, tuning);
    let expected_model_svd = casa_imaging_metal::svd22_model_extra_bytes(
        operator.cf(),
        &data_layout,
        &data_layout,
        tuning,
    );
    assert!(expected_data_svd > 150 << 20);
    assert!(expected_model_svd > 150 << 20);

    let res_demand = WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: 1.0e7,
        workers: 2,
        backend: BackendChoice::Metal,
        device: Some(&casa_imaging_metal::MetalDriver),
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let res_both = res_demand.bytes_with_svd(1, MetalSvdAdmission::GridAndModel);
    let res_grid = res_demand.bytes_with_svd(1, MetalSvdAdmission::GridOnly);
    let res_none = res_demand.bytes_with_svd(1, MetalSvdAdmission::None);
    assert_eq!(res_both - res_grid, expected_model_svd);
    assert_eq!(res_grid - res_none, expected_data_svd);
    assert_eq!(
        res_demand.plan_metal_svd(1, res_both),
        MetalSvdAdmission::GridAndModel
    );
    assert_eq!(
        res_demand.plan_metal_svd(1, res_both - 1),
        MetalSvdAdmission::GridOnly
    );
    assert_eq!(
        res_demand.plan_metal_svd(1, res_grid - 1),
        MetalSvdAdmission::None
    );

    let prepare = |_: usize, _: PlaneRange| Ok(prepare_model(&operator));
    for (tier, wave_bytes, min_dev, max_dev) in [
        (
            MetalSvdAdmission::GridAndModel,
            res_both,
            expected_data_svd + expected_model_svd,
            u64::MAX,
        ),
        (
            MetalSvdAdmission::GridOnly,
            res_grid,
            expected_data_svd,
            expected_data_svd + expected_model_svd,
        ),
        (MetalSvdAdmission::None, res_none, 0, expected_data_svd),
    ] {
        let pass = MajorCyclePass {
            domains: &domains,
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: 1.0e7,
            backend: BackendChoice::Metal,
            metal_stage_timing: false,
            metal_svd: tier,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let admitted = wave_bytes + source_block_bytes(block);
        let (peak_dev, peak_combined) = measure_pass(&pass, &mut rows, &team);
        assert!(
            peak_dev >= min_dev && peak_dev < max_dev,
            "{tier:?}: peak device {peak_dev} outside [{min_dev}, {max_dev})"
        );
        assert!(
            peak_combined <= admitted,
            "{tier:?}: peak heap+device {peak_combined} (device={peak_dev}) > admitted {admitted}"
        );
    }
}

/// #2837: `480^2` 8ch circular `IQUV` linear-cube Metal passes run `2x4ch`
/// half-plane waves with `svd22` + `FC_SVD22_MODEL` active on
/// `LinearCubeResidual`, keeping peak `heap + device <= admitted`.
#[test]
fn standard_spheroidal_480sq_linear_cube_2x4ch_svd22_stays_within_admission() {
    use casa_imaging_operator::{SpectralAxis, SpectralKernel};

    if !alone(
        "metal_svd22::standard_spheroidal_480sq_linear_cube_2x4ch_svd22_stays_within_admission",
    ) {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [SIDE, SIDE],
            increment_rad: [-1.0e-4, 1.0e-4],
            reference_pixel: [SIDE / 2, SIDE / 2],
        },
        GridPadding::None,
    )
    .expect("geometry");
    let routing = PolarizationRouting::compile(
        &[
            Correlation::RR,
            Correlation::RL,
            Correlation::LR,
            Correlation::LL,
        ],
        &[
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesQ,
            PolarizationCoordinate::StokesU,
            PolarizationCoordinate::StokesV,
        ],
    )
    .expect("routing");
    let cf = Spheroidal::new(&geometry, &routing);
    let operator = MeasurementOperator::new(
        geometry,
        Basis::ChannelLocal { planes: 8 },
        routing,
        Box::new(cf),
        GridPrecision::F32,
    );
    let axis = SpectralAxis::new(1.0e9, 1.0e7, 8).expect("axis");
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let native_spacing_hz = 2.5e6;
    assert!(resampler.supports_fused_linear_residual(native_spacing_hz));
    let domains = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::Planes { owners: 1 },
    }];
    let mut rows = FullStokesRows::with_spacing(operator.geometry(), 128, 32, native_spacing_hz);
    let block = rows.maximum_block();
    let team = WorkerTeam::new(2).expect("team");
    let weighting = WeightingGeneration::Natural { taper: None };
    let tuning = DeviceTuning::from_capabilities(
        casa_imaging_metal::capabilities().unwrap_or(DeviceCapabilities::APPLE_M4_REFERENCE),
    );

    // `model_halo = 2`, so each wave of `2x4ch` (`0..4`, `4..8`) holds 6 model planes.
    let wave_layout =
        operator.accumulator_layout_half_plane(PlaneRange::new(0, 4), None, ModeSet::DATA);
    let model_layout =
        operator.accumulator_layout_half_plane(PlaneRange::new(0, 6), None, ModeSet::DATA);
    let expected_grid_svd =
        casa_imaging_metal::svd22_extra_bytes(operator.cf(), &wave_layout, tuning);
    let expected_model_svd = casa_imaging_metal::svd22_model_extra_bytes(
        operator.cf(),
        &wave_layout,
        &model_layout,
        tuning,
    );
    assert!(
        expected_grid_svd > 300 << 20 && expected_model_svd > 450 << 20,
        "expected active 4ch svd22 ({expected_grid_svd}) + 6ch svd_model ({expected_model_svd})"
    );

    let demand = WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz,
        workers: 2,
        backend: BackendChoice::Metal,
        device: Some(&casa_imaging_metal::MetalDriver),
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let wave_bytes = demand.bytes_with_svd(4, MetalSvdAdmission::GridAndModel);
    let admitted = wave_bytes + source_block_bytes(block);
    let prepare = |_: usize, range: PlaneRange| Ok(prepare_model_window(&operator, range));
    let pass = MajorCyclePass {
        domains: &domains,
        weighting: &weighting,
        modes: ModeSet::DATA,
        refill_scalar_sum_weight: false,
        model: Some(&prepare),
        residency: Residency::Waves { planes_per_wave: 4 },
        native_spacing_hz,
        backend: BackendChoice::Metal,
        metal_stage_timing: false,
        metal_svd: MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: None,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
    };
    let (peak_dev, peak_combined) = measure_pass(&pass, &mut rows, &team);
    assert!(
        peak_dev >= expected_grid_svd + expected_model_svd,
        "LinearCubeResidual 2x4ch peak device {peak_dev} < expected svd22+svd_model {}",
        expected_grid_svd + expected_model_svd
    );
    assert!(
        peak_combined <= admitted,
        "LinearCubeResidual 2x4ch peak heap+device {peak_combined} (device={peak_dev}) > admitted {admitted}"
    );
}
