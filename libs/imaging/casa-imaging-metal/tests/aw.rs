// SPDX-License-Identifier: LGPL-3.0-or-later
//! CPU/Metal laws for AW's different gridding, sensitivity and prediction
//! cells. Test every pair, including edges where only one support fits.

use casa_core::Correlation;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
    PolarizationCoordinate,
};
use casa_imaging_operator::{
    AwCatalog, AwIndexing, Awp2Sampling, Basis, CfKey, CpuBackend, GridAccumulator, GridBackend,
    GridGeometry, GridPadding, GridPrecision, GridScalar, ImageExtent, MeasurementOperator, Mode,
    ModeSet, ModelPrescale, Placement, PlaneRange, PolarizationRouting, SampleBuffer, Tile, Work,
};

use casa_imaging_metal::MetalBackend;
use num_complex::Complex32;

use crate::common::{Rng, block, comparison, edge_placements, metal, model, placements};

fn geometry(side: usize, cell: f64) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [side; 2],
            increment_rad: [-cell, cell],
            reference_pixel: [side / 2; 2],
        },
        GridPadding::None,
    )
    .expect("unpadded grid")
}

fn surface() -> EvlaDishSurface {
    EvlaDishSurface::new(
        (0..=125)
            .map(|i| {
                let r = f64::from(i) / 10.0;
                [r, r * r / 36.0, r / 18.0]
            })
            .collect(),
    )
    .expect("EVLA surface")
}

fn routing() -> PolarizationRouting {
    PolarizationRouting::compile(
        &[Correlation::RR, Correlation::LL],
        &[
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesV,
        ],
    )
    .expect("two circular parallel hands")
}

fn compare(operator: &MeasurementOperator, keys: &[CfKey], label: &str) {
    let Some(mut backend) = metal(operator) else {
        return;
    };
    let mut rng = Rng::new(653);
    let tile = Tile::full(operator.geometry().grid_shape());
    let mut placed = edge_placements(operator, keys, tile, &mut rng);
    placed.extend(placements(operator, keys, tile, 1000, 1, &mut rng));
    let buffer = block(&placed, &mut rng);
    let prepared = operator
        .prepare_model(&model(operator, &mut rng), ModelPrescale::Unit)
        .expect("model");
    comparison::grid_both(operator, &mut backend, &buffer, tile, ModeSet::ALL, label);
    comparison::predict(operator, &mut backend, &buffer, &prepared, label);
    comparison::residual(operator, &mut backend, &buffer, &prepared, tile, label);
    let footprint = operator.cf().tap_footprint();
    let held = backend.kernel_bytes_held();
    let charge = casa_imaging_metal::kernel_bytes(operator.cf());
    assert!(
        held >= footprint.tap_bytes + footprint.norm_bytes,
        "{label}: missing cells"
    );
    assert!(
        held <= charge,
        "{label}: {held} bytes held, {charge} charged"
    );
    eprintln!(
        "{label}: {} cells, {held} bytes held, {charge} charged",
        footprint.cells
    );
}

fn request() -> NativeAwRequestInput {
    NativeAwRequestInput {
        surface: surface(),
        antenna_diameter_m: 25.0,
        frequencies: [1.4e9, 1.6e9]
            .into_iter()
            .enumerate()
            .map(|(i, hz)| NativeAwFrequencyGroup {
                spectral_window: i as u32,
                channel_frequencies_hz: vec![hz],
                cf_frequency_hz: hz,
            })
            .collect(),
        w_values: vec![0.0, 2500.0],
        w_increment: 1.0 / 2500.0,
        pa_values: vec![0.31],
        mueller_elements: vec![0, 15],
        reference_frequency_hz: 1.5e9,
        grid: NativeAwGrid {
            size: 64,
            sky_increment_rad: [-4e-4, 4e-4],
            oversampling: 4,
        },
        terms: NativeAwTerms {
            aperture: true,
            w_term: true,
            prolate_spheroidal: false,
            wideband: true,
            conjugate_beams: true,
        },
        maximum_cells: 64,
    }
}

fn indexing() -> AwIndexing {
    AwIndexing {
        conjugate_beams: true,
        image_reference_hz: 1.5e9,
        pa_tolerance_rad: std::f32::consts::TAU,
        feed_zero_angles_rad: None,
        rotation: None,
    }
}

#[test]
fn aw_catalog_copies_each_cell_once_across_all_pairs_and_modes() {
    let shape = geometry(64, 1.0e-4);
    let root = tempfile::tempdir().unwrap();
    AwCatalog::generate_native(root.path(), &request(), false, 2).unwrap();
    // The host can evict all but the newest group. The device accounts for all four.
    let catalog = AwCatalog::open_casa(root.path(), indexing(), &shape, &routing(), 0).unwrap();
    assert_eq!(catalog.groups(), 4);
    let keys: Vec<_> = (0..4)
        .flat_map(|g| (0..4).map(move |p| CfKey::new(g, p)))
        .collect();
    let operator = MeasurementOperator::new(
        shape,
        Basis::Constant,
        routing(),
        Box::new(catalog),
        GridPrecision::F32,
    );
    compare(&operator, &keys, "AW");
}

#[test]
fn awp2_uses_the_correct_signed_row_for_each_transform() {
    let shape = geometry(512, 4.0_f64.to_radians() / 3600.0);
    let frequencies = [1.5e9];
    let w = [0.0, 53803.0];
    let pa = [-1.5, 1.5];
    let screens = Awp2Sampling::squinted(&shape)
        .unwrap()
        .screens(&frequencies, surface(), false, &w, &pa)
        .unwrap();
    let cf = screens.finish(
        &shape,
        &routing(),
        frequencies.into(),
        w.into(),
        1.5e9,
        (pa.into(), 0.0),
    );
    let operator = MeasurementOperator::new(
        shape,
        Basis::Constant,
        routing(),
        Box::new(cf),
        GridPrecision::F32,
    );
    let keys: Vec<_> = (0..4)
        .flat_map(|g| (0..2).map(move |p| CfKey::new(g, p)))
        .collect();
    compare(&operator, &keys, "AWP2");
}

/// Concentrate many ungroupable visibility contributions at the grid centre.
/// Distinct pointing gradients prevent weight pre-summing from masking drift.
fn compact_aw_block(start: usize, scale: [f64; 2], max_w: f64) -> SampleBuffer {
    const COUNT: usize = 4096;
    let mut block = SampleBuffer::with_capacity(2, COUNT);
    for i in start..start + COUNT {
        let w = if i & 1 == 0 { max_w } else { -max_w };
        let group = if i & 2 == 0 { 1 } else { 3 };
        let x = (i % 37) as f64 / 20.0 - 0.9;
        let y = ((i * 7) % 41) as f64 / 20.0 - 1.0;
        let placement = Placement {
            u: x / scale[0],
            v: y / scale[1],
            w,
            prediction_w_positive: w > 0.0,
            phase: (i % 29) as f64 / 13.0,
            plane: 0,
            spectral: if group == 1 { -0.125 } else { 0.15 },
            cf: CfKey::new(group, 4 - group),
            gradient: [i as f32 * 1.0e-6 - 0.03, (i % 733) as f32 * 1.0e-4],
        };
        let noise = (i % 31) as f32 / 31.0;
        block.push(
            placement,
            &[Complex32::new(1.1, -0.7), Complex32::new(0.6, noise)],
            &[0.4 + noise, 1.1],
        );
    }
    block
}

fn compare_aw_accumulation(operator: &MeasurementOperator, tile: Tile, max_w: f64) {
    let Some(backend) = metal(operator) else {
        return;
    };
    let mut backend = backend.with_deferred_grid_completion();
    let geometry = operator.geometry();
    let cf = operator.cf();
    let shape = geometry.grid_shape();
    for mode in [Mode::Data, Mode::Psf, Mode::Weight] {
        let modes = ModeSet {
            data: mode == Mode::Data,
            psf: mode == Mode::Psf,
            weight: mode == Mode::Weight,
        };
        let layout = operator.accumulator_layout(PlaneRange::single(0), Some(tile), modes);
        let mut cpu = CpuBackend::new();
        let mut reference = GridAccumulator::new(layout.clone(), GridPrecision::F64);
        let mut actual = MetalBackend::accumulator(layout).unwrap();
        for index in 0..16 {
            let samples = compact_aw_block(index * 4096, geometry.scale(), max_w);
            cpu.apply(
                &samples.block(),
                cf,
                Work::Grid {
                    mode,
                    acc: &mut reference,
                },
            )
            .unwrap();
            backend
                .apply(
                    &samples.block(),
                    cf,
                    Work::Grid {
                        mode,
                        acc: &mut actual,
                    },
                )
                .unwrap();
        }
        backend.complete().unwrap();
        let held = backend.kernel_bytes_held();
        let charge = casa_imaging_metal::kernel_bytes(cf);
        assert!(
            held > 0 && held <= charge,
            "AW {held} held vs {charge} charged"
        );
        let grids = f32::cells(actual.storage()).chunks_exact(tile.cells());
        let expected = f64::cells(reference.storage()).chunks_exact(tile.cells());
        assert_eq!(grids.len(), expected.len());
        for (index, (grid, truth)) in grids.zip(expected).enumerate() {
            let (nrms, peak) = comparison::grid_error_vs_f64(grid, truth);
            eprintln!(
                "AW {shape:?}, {mode:?}, plane={index}, NRMS={nrms:e}, max/peak={peak:e}, held={held}, charged={charge}"
            );
            assert!(nrms <= 1e-4 && peak <= 1e-4);
        }
        for (a, b) in actual.sumwt().iter().zip(reference.sumwt()) {
            assert!((a - b).abs() <= 1e-4 * b.abs().max(1.0));
        }
    }
}

/// Exercise native EVLA cells at the VLASS angular increment and the largest
/// W plane. Keep the entire 4096 grid. At 12150, use the same centred support
/// with a halo and check each Taylor moment independently on a bounded tile.
#[test]
#[ignore = "large AW precision qualification on an isolated Metal device (#653)"]
fn aw_wide_grids_match_f64() {
    let cell = 0.6_f64.to_radians() / 3600.0;
    let max_w = 1.0 / (4.0 * cell);
    for side in [4096, 12150] {
        let shape = geometry(side, cell);
        let mut input = request();
        input.w_values = vec![0.0, max_w];
        input.w_increment = 1.0 / max_w;
        for freq in &mut input.frequencies {
            freq.cf_frequency_hz *= 2.0;
            freq.channel_frequencies_hz[0] = freq.cf_frequency_hz;
        }
        input.reference_frequency_hz *= 2.0;
        let increment = cell * 20.0 * side as f64 / 2048.0;
        input.grid = NativeAwGrid {
            size: 2048,
            sky_increment_rad: [-increment, increment],
            oversampling: 20,
        };
        let root = tempfile::tempdir().unwrap();
        AwCatalog::generate_native(root.path(), &input, false, 2).unwrap();
        let index = AwIndexing {
            image_reference_hz: input.reference_frequency_hz,
            ..indexing()
        };
        let routing = PolarizationRouting::compile(
            &[Correlation::RR, Correlation::LL],
            &[PolarizationCoordinate::StokesI],
        )
        .unwrap();
        let catalog =
            AwCatalog::open_casa(root.path(), index, &shape, &routing, usize::MAX).unwrap();
        assert_eq!(catalog.groups(), 4);
        let (basis, tile) = if side == 4096 {
            (Basis::Constant, Tile::full(shape.grid_shape()))
        } else {
            (
                Basis::Taylor {
                    terms: 2,
                    reference_hz: input.reference_frequency_hz,
                },
                Tile {
                    origin: [side / 2 - 128; 2],
                    shape: [256; 2],
                },
            )
        };
        let operator =
            MeasurementOperator::new(shape, basis, routing, Box::new(catalog), GridPrecision::F32);
        let half = operator.cf().max_half_support();
        assert!(
            half.into_iter()
                .all(|v| usize::from(v) + 2 < tile.shape[0] / 2)
        );
        eprintln!("AW grid side={side}, tile={tile:?}, max half support={half:?}");
        compare_aw_accumulation(&operator, tile, max_w);
    }
}
