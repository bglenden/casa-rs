// SPDX-License-Identifier: LGPL-3.0-or-later
//! CPU/Metal laws for AW's different gridding, sensitivity and prediction
//! cells. Test every pair, including edges where only one support fits.

use casa_core::Correlation;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
    PolarizationCoordinate,
};
use casa_imaging_operator::{
    AwCatalog, AwIndexing, Awp2Sampling, Basis, CfKey, GridGeometry, GridPadding, GridPrecision,
    ImageExtent, MeasurementOperator, ModeSet, ModelPrescale, PolarizationRouting, Tile,
};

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

#[test]
fn aw_catalog_copies_each_cell_once_across_all_pairs_and_modes() {
    let shape = geometry(64, 1.0e-4);
    let request = NativeAwRequestInput {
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
    };
    let root = tempfile::tempdir().unwrap();
    AwCatalog::generate_native(root.path(), &request, false, 2).unwrap();
    let indexing = AwIndexing {
        conjugate_beams: true,
        image_reference_hz: 1.5e9,
        pa_tolerance_rad: std::f32::consts::TAU,
        feed_zero_angles_rad: None,
        rotation: None,
    };
    // The host can evict all but the newest group. The device accounts for all four.
    let catalog = AwCatalog::open_casa(root.path(), indexing, &shape, &routing(), 0).unwrap();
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
