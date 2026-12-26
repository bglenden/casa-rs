// SPDX-License-Identifier: LGPL-3.0-or-later
//! T0 laws of the mosaic primary-beam kernel set: CASA's pair planes and
//! window cells in the key, the weight image as the beam power at the
//! pointing (which pins the ramp sign), predictions attenuated by the beam
//! at the pointing (the degrid ramp), the exact adjoint with ramps, the
//! unit-sum `sumwt` rule and the split sinc correction.

#[allow(unused_imports)]
use crate::common;

use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    AiryDish, Basis, CellHold, CfKey, ConvolutionFunctionSet, CpuBackend, GridBackend,
    GridGeometry, GridPadding, GridPrecision, ImageExtent, KernelNormalisation,
    MOSAIC_OVERSAMPLING, MeasurementOperator, Mode, ModeSet, ModelImages, ModelPlane,
    ModelPrescale, MosaicPb, MosaicRules, MosaicWindow, OperatorError, Placement, PlaneRange,
    PolarizationRouting, RowContext, SampleBuffer, TapLayout, Work, pair_plane,
};
use casa_numerics::PrimaryBeam;
use common::{IMAGE, Rng, buffer, placements, samples};
use ndarray::Array2;
use num_complex::{Complex32, Complex64};

const XX_YY: [Correlation; 2] = [Correlation::XX, Correlation::YY];
const STOKES_I: [PolarizationCoordinate; 1] = [PolarizationCoordinate::StokesI];
/// 4.1″ cells: the 10.7 m beam spans about sixteen cells at 100 GHz.
const CELL_RAD: f64 = 2.0e-5;
const FREQUENCY_HZ: f64 = 1.0e11;

fn geometry() -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-CELL_RAD, CELL_RAD],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("unpadded geometry")
}

fn context(antenna_types: [u8; 2], spectral_window: u32) -> RowContext {
    RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types,
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window,
    }
}

fn window(spectral_window: u32, selected: Vec<f64>, window_top: f64) -> MosaicWindow {
    MosaicWindow {
        spectral_window,
        window_frequencies_hz: vec![window_top - 2.0e9, window_top],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: selected,
        buffer_band: None,
    }
}

/// ALMA 12 m and ACA 7 m classes, in that order.
fn dishes(geometry: &GridGeometry) -> [PrimaryBeam; 2] {
    [
        AiryDish::casa_alma(12.0, geometry).into(),
        AiryDish::casa_alma(7.0, geometry).into(),
    ]
}

fn routing() -> PolarizationRouting {
    PolarizationRouting::compile(&XX_YY, &STOKES_I).expect("routing")
}

fn mosaic(geometry: &GridGeometry, dishes: &[PrimaryBeam], windows: &[MosaicWindow]) -> MosaicPb {
    MosaicPb::new(
        MosaicRules::Tclean,
        geometry,
        &routing(),
        FREQUENCY_HZ,
        dishes,
        windows,
    )
    .expect("mosaic set")
}

fn single_window_mosaic(geometry: &GridGeometry) -> MosaicPb {
    let dishes = dishes(geometry);
    mosaic(
        geometry,
        &dishes,
        &[window(0, vec![FREQUENCY_HZ], FREQUENCY_HZ)],
    )
}

#[test]
fn mosaic_pointing_admission_truncates_pixels_before_checking_the_image() {
    let geometry = geometry();
    let set = single_window_mosaic(&geometry);
    let middle = (IMAGE / 2) as f64;
    for pixel in [-0.75, 0.0, IMAGE as f64 - 0.25] {
        assert!(set.admits_pointing(&geometry, [(middle - pixel) * CELL_RAD, 0.0]));
        assert!(set.admits_pointing(&geometry, [0.0, (pixel - middle) * CELL_RAD]));
    }
    for pixel in [-1.25, IMAGE as f64 + 0.25] {
        assert!(!set.admits_pointing(&geometry, [(middle - pixel) * CELL_RAD, 0.0]));
        assert!(!set.admits_pointing(&geometry, [0.0, (pixel - middle) * CELL_RAD]));
    }
}

fn operator_with(cf: Box<dyn ConvolutionFunctionSet>) -> MeasurementOperator {
    MeasurementOperator::new(
        geometry(),
        Basis::Constant,
        routing(),
        cf,
        GridPrecision::F64,
    )
}

/// The pointing gradient of a pointing `pixels` from the image centre
/// along the image axes.
fn gradient(geometry: &GridGeometry, pixels: [f64; 2]) -> [f32; 2] {
    let increment = geometry.image().increment_rad;
    geometry.pointing_gradient([pixels[0] * increment[0], pixels[1] * increment[1]])
}

/// Analytic `VP_k · VP_j` (the imaging kernel's response) at `offset`
/// cells of `cell_rad` from the pointing at `frequency_hz`, through the
/// same patterns the set uses.
fn beam_voltage_at(
    pair: [&PrimaryBeam; 2],
    offset: [f64; 2],
    cell_rad: f64,
    frequency_hz: f64,
) -> f64 {
    let radius_deg = ((offset[0] * cell_rad).powi(2) + (offset[1] * cell_rad).powi(2))
        .sqrt()
        .to_degrees();
    let radius = radius_deg * 60.0 * frequency_hz / 1.0e9;
    pair.iter()
        .map(|dish| f64::from(dish.pattern().at_frequency(frequency_hz).voltage(radius)))
        .product()
}

/// [`beam_voltage_at`] on the shared cells at the shared frequency.
fn beam_voltage(pair: [&PrimaryBeam; 2], offset: [f64; 2]) -> f64 {
    beam_voltage_at(pair, offset, CELL_RAD, FREQUENCY_HZ)
}

fn fits(operator: &MeasurementOperator, placement: &Placement) -> bool {
    let mut hold = CellHold::new();
    let taps = operator.cf().taps(placement.cf, &mut hold);
    let location = operator
        .geometry()
        .locate(placement.u, placement.v, taps.oversampling());
    operator.geometry().fits(location, taps.half_support())
}

/// Random placements keyed on random dish pairs, each with the ramp of a
/// random pointing within six cells of the centre.
fn keyed_placements(operator: &MeasurementOperator, count: usize, rng: &mut Rng) -> Vec<Placement> {
    let geometry = operator.geometry();
    let mut placed = placements(geometry, count, 1, rng);
    for placement in &mut placed {
        let types = [(rng.next_u64() % 2) as u8, (rng.next_u64() % 2) as u8];
        placement.cf = operator
            .cf()
            .key(&context(types, 0), FREQUENCY_HZ, placement.w);
        placement.gradient = gradient(geometry, [6.0 * rng.signed(), 6.0 * rng.signed()]);
        placement.u *= 0.6;
        placement.v *= 0.6;
    }
    placed.retain(|placement| fits(operator, placement));
    placed
}

fn grid(operator: &MeasurementOperator, block: &SampleBuffer, mode: Mode) -> (Array2<f32>, f64) {
    let modes = ModeSet {
        data: mode == Mode::Data,
        psf: mode == Mode::Psf,
        weight: mode == Mode::Weight,
    };
    let mut acc = operator.accumulator(PlaneRange::single(0), None, modes);
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Grid {
                mode,
                acc: &mut acc,
            },
        )
        .expect("grid");
    let normal = operator.finish(acc).expect("finish");
    match mode {
        Mode::Data => (normal.data(0, 0, 0).clone(), normal.data_sumwt(0, 0, 0)),
        Mode::Psf => (normal.psf(0, 0, 0).clone(), normal.psf_sumwt(0, 0, 0)),
        Mode::Weight => (
            normal.weight(0, 0, 0).expect("weight image").clone(),
            normal.weight_sumwt(0, 0, 0),
        ),
    }
}

fn predict(
    operator: &MeasurementOperator,
    model: &ModelImages,
    block: &SampleBuffer,
) -> Vec<Complex32> {
    let prepared = operator
        .prepare_model(model, ModelPrescale::Unit)
        .expect("prepared");
    let mut out = vec![Complex32::default(); block.len() * 2];
    CpuBackend::new()
        .apply(
            &block.block(),
            operator.cf(),
            Work::Predict {
                model: &prepared,
                out: &mut out,
            },
        )
        .expect("predict");
    out
}

fn point_model(pixel: [usize; 2]) -> ModelImages {
    let mut image = Array2::<f32>::zeros((IMAGE, IMAGE));
    image[(pixel[1], pixel[0])] = 1.0;
    ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane {
            images: vec![image],
        }],
    }
}

/// A 16-cell image gives a 16-pixel screen whose quarter lattice cannot
/// hold `supportAndNormalizeLatt`'s fallback, and a 32-cell image a beam
/// crop too small for the Lanczos resample: both are typed errors.
#[test]
fn too_small_a_screen_is_a_typed_error_not_a_panic() {
    for side in [16_usize, 32] {
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [side, side],
                increment_rad: [-4.85e-6, 4.85e-6],
                reference_pixel: [side / 2, side / 2],
            },
            GridPadding::None,
        )
        .expect("geometry");
        let dishes = [PrimaryBeam::from(AiryDish::casa_alma(12.0, &geometry))];
        let result = MosaicPb::new(
            MosaicRules::Tclean,
            &geometry,
            &routing(),
            5.0e10,
            &dishes,
            &[window(0, vec![5.0e10], 5.0e10)],
        );
        assert!(
            matches!(result, Err(OperatorError::ConvolutionFunction { .. })),
            "side {side}: {:?}",
            result.err()
        );
    }
}

#[test]
fn keys_follow_the_pair_plane_and_the_window_cells() {
    let geometry = geometry();
    let dishes = dishes(&geometry);
    // Window 1: eight channels at 0.3 GHz from 98 GHz under a 101 GHz
    // top → three cells (98.475, 98.98, 99.485 GHz) with tol 0.505 GHz.
    let eight = (0..8)
        .map(|k| 98.0e9 + k as f64 * 0.3e9)
        .collect::<Vec<_>>();
    let set = mosaic(
        &geometry,
        &dishes,
        &[
            window(0, vec![FREQUENCY_HZ], FREQUENCY_HZ),
            window(1, eight, 101.0e9),
        ],
    );
    assert_eq!(set.dishes(), 2);
    assert_eq!(set.screen_size(), 64);
    assert_eq!(set.frequency_cells(0), Some(&[FREQUENCY_HZ][..]));
    let cells = set.frequency_cells(1).expect("window 1");
    assert_eq!(cells.len(), 3);
    assert!((cells[0] - 98.475e9).abs() < 1.0 && (cells[2] - 99.485e9).abs() < 1.0);
    assert_eq!(set.frequency_cells(7), None);
    // (0,0) → plane 0, (0,1)/(1,0) → 1, (1,1) → 2; cube = window offset +
    // chanMap cell (first within tol/2, else nearest).
    assert_eq!(pair_plane([1, 0], 2), 1);
    assert_eq!(
        set.key(&context([0, 0], 0), FREQUENCY_HZ, 3.0),
        CfKey::new(0, 0)
    );
    assert_eq!(set.key(&context([1, 0], 1), 98.9e9, -3.0), CfKey::new(1, 2));
    assert_eq!(set.key(&context([1, 1], 1), 100.1e9, 0.0), CfKey::new(2, 3));
    // Every cell has ten fine offsets, at least five taps each side, and
    // weight taps of the same support; every pair of a cell's window grids
    // with the same support, the widest pair's (`MosaicFT` takes
    // `max(convSupportPlanes_p)` for every row); the halo is the largest
    // support.
    let mut hold = CellHold::new();
    let mut largest = 0;
    let mut cube_half = [None; 4];
    for group in 0..3 {
        for cube in 0..4 {
            let key = CfKey::new(group, cube);
            let taps = set.taps(key, &mut hold);
            assert_eq!(taps.oversampling(), MOSAIC_OVERSAMPLING);
            assert_eq!(taps.mueller_planes(), 1);
            let half = taps.half_support();
            assert!(half[0] >= 5 && half[0] == half[1], "{key:?}: {half:?}");
            assert_eq!(set.half_support(key), half[0]);
            let mut weight_hold = CellHold::new();
            let weight = set.weight_taps(key, &mut weight_hold).expect("weight taps");
            let weight_half = weight.half_support();
            assert!(
                weight_half[0] >= half[0] && weight_half[0] == weight_half[1],
                "{key:?}: weight {weight_half:?} vs imaging {half:?}"
            );
            assert_eq!(
                set.placement_half_support(key, &mut weight_hold),
                [half[0].max(weight_half[0]), half[1].max(weight_half[1])]
            );
            assert_eq!(
                *cube_half[usize::from(cube)].get_or_insert(half[0]),
                half[0],
                "{key:?}: every pair of a window grids with one support"
            );
            largest = largest.max(weight_half[0]);
        }
    }
    assert_eq!(set.max_half_support(), [largest; 2]);
    assert_eq!(set.normalisation(), KernelNormalisation::UnitSum);
    assert!(set.pointing_ramp());
    assert!(set.resident_bytes() > 0);
}

/// Each pair's half support under `rules`, in pair-plane order.
fn pair_supports(
    rules: MosaicRules,
    geometry: &GridGeometry,
    frequency_hz: f64,
    dishes: &[PrimaryBeam],
) -> Vec<u16> {
    let windows = [MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![frequency_hz],
        channel_width_hz: 1.28e8,
        selected_frequencies_hz: vec![frequency_hz],
        buffer_band: None,
    }];
    let set = MosaicPb::new(rules, geometry, &routing(), frequency_hz, dishes, &windows)
        .expect("mosaic set");
    (0..(dishes.len() * (dishes.len() + 1) / 2) as u16)
        .map(|group| set.half_support(CfKey::new(group, 0)))
        .collect()
}

/// CASA 6.7.6 logs "convolution function support" `[6, 6, 6]` for
/// `sm.predict` and `[7, 6, 6]` for `tclean(gridder='mosaic')` on the #875
/// probe (320² cells of 0.3″ at 230 GHz, ALMA 12 m and ACA 7 m): the
/// supports the pairs find, which the law asserts apart. Both machines'
/// `MosaicFT` grid every pair with the widest (`max(convSupportPlanes_p)`),
/// so tclean's cells hold seven taps each. On 4.1″ cells at 100 GHz the 7 m class alone finds six taps,
/// yet the simulator grids every pair of the heterogeneous set with the
/// widest pair's seven: both sets share one screen, since every simulator
/// dish has a 150″ radius. The simulator's screen has no least size.
#[test]
fn the_simulator_rules_find_casa_v1_supports() {
    let square = |side: usize, cell_arcsec: f64| {
        let cell = (cell_arcsec / 3600.0_f64).to_radians();
        GridGeometry::new(
            ImageExtent {
                shape: [side, side],
                increment_rad: [-cell, cell],
                reference_pixel: [side / 2, side / 2],
            },
            GridPadding::None,
        )
        .expect("geometry")
    };
    let simulator: [PrimaryBeam; 2] = [
        AiryDish::casa_alma_simulator(12.0).into(),
        AiryDish::casa_alma_simulator(7.0).into(),
    ];
    let probe = square(320, 0.3);
    let found = |rules, dishes: &[PrimaryBeam]| {
        let windows = [window(0, vec![230.0e9], 230.0e9)];
        MosaicPb::screens(rules, &probe, &routing(), 230.0e9, dishes, &windows)
            .expect("mosaic screens")
            .found_supports()
    };
    assert_eq!(found(MosaicRules::Simulator, &simulator), [6, 6, 6]);
    assert_eq!(found(MosaicRules::Tclean, &dishes(&probe)), [7, 6, 6]);
    // Imaging supports trim near-zero outer taps inside each window's crop.
    assert_eq!(
        pair_supports(MosaicRules::Simulator, &probe, 230.0e9, &simulator),
        [5, 5, 5]
    );
    assert_eq!(
        pair_supports(MosaicRules::Tclean, &probe, 230.0e9, &dishes(&probe)),
        [6, 6, 6]
    );
    let coarse = square(IMAGE, 4.125);
    assert_eq!(
        pair_supports(
            MosaicRules::Simulator,
            &coarse,
            FREQUENCY_HZ,
            &simulator[1..]
        ),
        [5]
    );
    assert_eq!(
        pair_supports(MosaicRules::Simulator, &coarse, FREQUENCY_HZ, &simulator),
        [5, 5, 5]
    );
    // A 1,024-cell image: the beams span 72 pixels, under tclean's floor
    // of a tenth of the image, so the screens are 80 and 96 pixels
    // (`nextLargerEven(73) = 80`, `nextLargerEven(103) = 108`, `/16·16`).
    let wide = square(1024, 4.125);
    let screen = |rules| {
        let windows = [window(0, vec![FREQUENCY_HZ], FREQUENCY_HZ)];
        MosaicPb::new(rules, &wide, &routing(), FREQUENCY_HZ, &simulator, &windows)
            .expect("mosaic set")
            .screen_size()
    };
    assert_eq!(screen(MosaicRules::Simulator), 80);
    assert_eq!(screen(MosaicRules::Tclean), 96);
}

/// The simulator's `findUsefulChannels`: four 15.625 MHz channels at
/// 230 GHz span less than half its 1.15 GHz tolerance, so they share one
/// cell at the first channel; eight channels 0.3 GHz apart from 98 GHz span
/// 2.1 GHz, `lround(2.1/0.5005) = 4` cells 0.6 GHz apart from 98 GHz.
#[test]
fn the_simulator_rules_take_v1s_frequency_cells() {
    let geometry = geometry();
    let dishes: [PrimaryBeam; 2] = [
        AiryDish::casa_alma_simulator(12.0).into(),
        AiryDish::casa_alma_simulator(7.0).into(),
    ];
    let four = (0..4)
        .map(|k| 230.0e9 + 15.625e6 * f64::from(k))
        .collect::<Vec<_>>();
    let eight = (0..8)
        .map(|k| 98.0e9 + 0.3e9 * f64::from(k))
        .collect::<Vec<_>>();
    let windows = [window(0, four.clone(), four[3]), window(1, eight, 101.0e9)];
    let set = MosaicPb::new(
        MosaicRules::Simulator,
        &geometry,
        &routing(),
        FREQUENCY_HZ,
        &dishes,
        &windows,
    )
    .expect("mosaic set");
    assert_eq!(set.frequency_cells(0), Some(&[230.0e9][..]));
    let cells = set.frequency_cells(1).expect("window 1");
    assert_eq!(cells.len(), 4);
    for (cell, expected) in cells.iter().zip([98.0e9, 98.6e9, 99.2e9, 99.8e9]) {
        assert!((cell - expected).abs() < 1.0, "{cells:?}");
    }
    // Window 0's one cell, then window 1's from cube 1: 98.95 GHz is 0.35
    // GHz from 98.6 GHz and 0.25 GHz from 99.2 GHz, so it takes cell 2.
    assert_eq!(set.key(&context([0, 1], 0), four[2], 0.0).cube, 0);
    assert_eq!(set.key(&context([0, 1], 1), 98.95e9, 0.0).cube, 3);
    assert_eq!(set.key(&context([0, 1], 1), 100.0e9, 0.0).cube, 4);
}

#[test]
fn the_weight_image_is_the_beam_power_at_the_pointing() {
    let geometry = geometry();
    let dishes = dishes(&geometry);
    let set = single_window_mosaic(&geometry);
    // The 12 m × 7 m pair.
    assert_weight_image_is_beam_power(
        geometry,
        set,
        ([0, 1], [&dishes[0], &dishes[1]]),
        FREQUENCY_HZ,
        &mut Rng::new(83),
    );
}

/// CASA's common EVLA beam (`PBMath1DEVLA`), which every antenna of an
/// EVLA MeasurementSet shares, at 1.5 GHz on 72″ cells, where its
/// half-power width spans about 24 cells.
#[test]
fn the_evla_weight_image_is_the_evla_beam_power_at_the_pointing() {
    const EVLA_CELL_RAD: f64 = 3.5e-4;
    const EVLA_HZ: f64 = 1.5e9;
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [IMAGE, IMAGE],
            increment_rad: [-EVLA_CELL_RAD, EVLA_CELL_RAD],
            reference_pixel: [IMAGE / 2, IMAGE / 2],
        },
        GridPadding::None,
    )
    .expect("unpadded geometry");
    let evla = [PrimaryBeam::Evla];
    let set = MosaicPb::new(
        MosaicRules::Tclean,
        &geometry,
        &routing(),
        EVLA_HZ,
        &evla,
        &[MosaicWindow {
            spectral_window: 0,
            window_frequencies_hz: vec![EVLA_HZ - 1.0e8, EVLA_HZ],
            channel_width_hz: 1.0e6,
            selected_frequencies_hz: vec![EVLA_HZ],
            buffer_band: None,
        }],
    )
    .expect("EVLA mosaic set");
    assert_eq!(set.dishes(), 1);
    // `PBMath1D::support`: 58′ at 1 GHz is 64 cells across at 1.5 GHz, so
    // the screen is the image's 64 pixels.
    assert_eq!(set.screen_size(), 64);
    assert_weight_image_is_beam_power(
        geometry,
        set,
        ([0, 0], [&evla[0], &evla[0]]),
        EVLA_HZ,
        &mut Rng::new(97),
    );
}

/// The weight image of rows on the pair `types` of `set` at
/// `frequency_hz`, all with the ramp of a pointing eight cells right and
/// five down of the centre of `geometry`, peaks at the pointing, has the
/// pair's `PB_k · PB_j` profile about it (truncated at the 2.5 % support,
/// so within a few percent of the peak), and holds almost nothing at the
/// mirrored pointing.
fn assert_weight_image_is_beam_power(
    geometry: GridGeometry,
    set: MosaicPb,
    (types, pair): ([u8; 2], [&PrimaryBeam; 2]),
    frequency_hz: f64,
    rng: &mut Rng,
) {
    let cell_rad = geometry.image().increment_rad[1];
    let operator = MeasurementOperator::new(
        geometry,
        Basis::Constant,
        routing(),
        Box::new(set),
        GridPrecision::F64,
    );
    let geometry = operator.geometry();
    let pointing = [8.0, -5.0];
    let mut placed = placements(geometry, 12, 1, rng);
    for placement in &mut placed {
        placement.cf = operator
            .cf()
            .key(&context(types, 0), frequency_hz, placement.w);
        placement.gradient = gradient(geometry, pointing);
        placement.u *= 0.6;
        placement.v *= 0.6;
    }
    placed.retain(|placement| fits(&operator, placement));
    assert!(placed.len() >= 8);
    let mut block = SampleBuffer::new(2);
    for placement in &placed {
        block.push(*placement, &[Complex32::default(); 2], &[1.0; 2]);
    }
    let (image, sumwt) = grid(&operator, &block, Mode::Weight);
    assert_eq!(sumwt, 2.0 * placed.len() as f64);
    let centre = (IMAGE / 2) as f64;
    let expected_peak = [centre + pointing[0], centre + pointing[1]];
    let mut peak = (0, 0, f32::NEG_INFINITY);
    for ((y, x), value) in image.indexed_iter() {
        if *value > peak.2 {
            peak = (x, y, *value);
        }
    }
    assert_eq!(
        (peak.0, peak.1),
        (expected_peak[0] as usize, expected_peak[1] as usize),
        "weight image peak"
    );
    let power = |offset| beam_voltage_at(pair, offset, cell_rad, frequency_hz).powi(2);
    let reference = power([0.0, 0.0]);
    for offset in [
        [3.0, 0.0],
        [0.0, 4.0],
        [-5.0, 2.0],
        [6.0, 6.0],
        [-9.0, -3.0],
    ] {
        let x = (expected_peak[0] + offset[0]) as usize;
        let y = (expected_peak[1] + offset[1]) as usize;
        let actual = f64::from(image[(y, x)] / peak.2);
        let expected = power(offset) / reference;
        assert!(
            (actual - expected).abs() < 5.0e-2,
            "offset {offset:?}: {actual} vs {expected}"
        );
    }
    let mirrored = image[(
        (centre - pointing[1]) as usize,
        (centre - pointing[0]) as usize,
    )];
    assert!(
        mirrored < 0.1 * peak.2,
        "mirrored {mirrored} of peak {}",
        peak.2
    );
}

#[test]
fn predictions_attenuate_the_model_by_the_beam_at_the_pointing() {
    let mut rng = Rng::new(89);
    let geometry = geometry();
    let dishes = dishes(&geometry);
    let operator = operator_with(Box::new(single_window_mosaic(&geometry)));
    let pointing = [10.0, 0.0];
    // Short baselines on the 12 m pair, all with the pointing's ramp.
    let placed = keyed_placements(&operator, 10, &mut rng)
        .into_iter()
        .map(|placement| Placement {
            u: placement.u * 0.2,
            v: placement.v * 0.2,
            cf: operator
                .cf()
                .key(&context([0, 0], 0), FREQUENCY_HZ, placement.w),
            gradient: gradient(&geometry, pointing),
            ..placement
        })
        .collect::<Vec<_>>();
    assert!(placed.len() >= 6);
    let mut block = SampleBuffer::new(2);
    for placement in &placed {
        block.push(*placement, &[Complex32::default(); 2], &[1.0; 2]);
    }
    let centre = IMAGE / 2;
    let at_pointing = predict(
        &operator,
        &point_model([centre + pointing[0] as usize, centre]),
        &block,
    );
    let pair = [&dishes[0], &dishes[0]];
    for offset in [[4.0, 0.0], [0.0, -5.0], [-3.0, 3.0]] {
        let pixel = [
            (centre as f64 + pointing[0] + offset[0]) as usize,
            (centre as f64 + pointing[1] + offset[1]) as usize,
        ];
        let shifted = predict(&operator, &point_model(pixel), &block);
        // The imaging kernel is `FT[VP₁ · VP₂]`: the model is attenuated by
        // the voltage product, not the squared beam of the weight kernel.
        let expected = beam_voltage(pair, offset) / beam_voltage(pair, [0.0, 0.0]);
        // With the ramp's sign wrong the beam would sit at the mirrored
        // pointing, twenty cells away, where it is below a few percent.
        let wrong = beam_voltage(pair, [2.0 * pointing[0] + offset[0], offset[1]])
            / beam_voltage(pair, [0.0, 0.0]);
        assert!(wrong < 0.05, "offset {offset:?}: mirrored beam {wrong}");
        for (shifted, reference) in shifted.iter().zip(&at_pointing) {
            let ratio = f64::from(shifted.norm() / reference.norm());
            assert!(
                (ratio - expected).abs() < 5.0e-2,
                "offset {offset:?}: {ratio} vs {expected}"
            );
        }
    }
}

/// `MosaicFT`'s sectioned gridder (`sectgmosd2`, `onmosgrid`) grids the
/// taps of a sample whose support overruns its sectors where they fall on
/// them, and counts its weight in `sumwt` only when its anchor cell is in
/// them; the sectors (`findGridSector`) cover every column but the grid's
/// last. Its weight gridder (`gmoswgtd`) places the weight taps at the uv
/// origin, keeping only those the sample's support keeps on the whole grid,
/// and counts every sample that reaches it. Its degridder (`sectdmos2`,
/// `omos`) predicts nothing for a support that overruns the grid. A sample
/// whose support misses the grid is not gridded at all.
#[test]
fn a_support_over_the_grid_edge_is_clipped_and_predicts_nothing() {
    let geometry = geometry();
    let operator = operator_with(Box::new(single_window_mosaic(&geometry)));
    let key = operator.cf().key(&context([0, 0], 0), FREQUENCY_HZ, 0.0);
    let half = i64::from(operator.cf().gridding_half_support(key)[0]);
    let weight_half = i64::from(
        operator
            .cf()
            .weight_taps(key, &mut CellHold::new())
            .expect("weight taps")
            .half_support()[0],
    );
    let [nx, _] = geometry.grid_shape();
    let cell = 1.0 / geometry.scale()[0];
    let power = |image: &Array2<f32>| {
        image
            .iter()
            .map(|value| f64::from(*value).powi(2))
            .sum::<f64>()
    };
    // The data, the weight image and the prediction of a sample anchored
    // on column `x`.
    let edge = |x: i64| {
        let u = (x - (nx / 2) as i64) as f64 * cell;
        let placement = Placement {
            u,
            v: 0.0,
            w: 0.0,
            prediction_w_positive: false,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: key,
            gradient: [0.0, 0.0],
        };
        let location = geometry.locate(u, 0.0, MOSAIC_OVERSAMPLING);
        assert_eq!(location.x, x);
        let mut block = SampleBuffer::new(2);
        block.push(placement, &[Complex32::new(1.0, 0.0); 2], &[1.0; 2]);
        let (data, data_sumwt) = grid(&operator, &block, Mode::Data);
        let (weight, weight_sumwt) = grid(&operator, &block, Mode::Weight);
        let predicted = predict(&operator, &point_model([IMAGE / 2, IMAGE / 2]), &block);
        (
            [power(&data), data_sumwt],
            [power(&weight), weight_sumwt],
            predicted,
        )
    };
    let (_, inside, _) = edge(nx as i64 / 2);
    // The sectors' last column, the grid's last, and past the support's
    // reach of the sectors and of the grid.
    let last = nx as i64 - 2;
    let (on, on_weight, on_predicted) = edge(last);
    assert!(
        on[0] > 0.0,
        "a clipped support grids its taps in the sectors"
    );
    assert_eq!(on[1], 2.0, "an anchor in the sectors weighs in sumwt");
    let (off, off_weight, off_predicted) = edge(last + 1);
    assert!(
        off[0] > 0.0,
        "an anchor past the sectors still grids its taps"
    );
    assert!(off[0] < on[0], "fewer of its taps reach the sectors");
    assert_eq!(off[1], 0.0, "an anchor past the sectors weighs nothing");
    for predicted in on_predicted.iter().chain(&off_predicted) {
        assert_eq!(
            *predicted,
            Complex32::default(),
            "a clipped support predicts nothing"
        );
    }
    // The weight image keeps the taps the support keeps on the grid, and
    // weighs every sample that reaches it.
    assert_eq!([on_weight[1], off_weight[1]], [2.0, 2.0]);
    assert!(off_weight[0] < on_weight[0] && on_weight[0] < inside[0]);
    // A support whose first column is the grid's last misses the sectors,
    // and still weighs in the weight image's sum.
    let (missed, missed_weight, _) = edge(last + half + 1);
    assert_eq!(
        missed,
        [0.0, 0.0],
        "a support past the sectors is not gridded"
    );
    assert_eq!(
        missed_weight[1], 2.0,
        "a support that reaches the grid weighs"
    );
    let (_, beyond_weight, _) = edge(last + weight_half + 2);
    assert_eq!(
        beyond_weight,
        [0.0, 0.0],
        "a support off the grid weighs nothing"
    );
}

/// tclean's conjugate beams (`conjbeams` on an image of one plane): a beam
/// at the image frequency is its own conjugate, so its cells are the plain
/// set's. Away from it, gridding takes the imaging cell resampled to the
/// conjugate frequency while prediction keeps the beam's, and a window's
/// supports widen to `⌊s·√(ν_c/ν)/2⌋·2` when that is wider
/// (`HetArrayConvFunc::conjSupport`, `fillConjConvFunc`).
#[test]
fn conjugate_beams_grid_with_the_conjugate_cell_and_predict_with_the_beam() {
    // A screen wide enough for the widened support.
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [128, 128],
            increment_rad: [-CELL_RAD, CELL_RAD],
            reference_pixel: [64, 64],
        },
        GridPadding::None,
    )
    .expect("unpadded geometry");
    let dishes = dishes(&geometry);
    let set = |rules, beam_hz: f64| {
        MosaicPb::new(
            rules,
            &geometry,
            &routing(),
            FREQUENCY_HZ,
            &dishes[..1],
            &[window(0, vec![beam_hz], beam_hz)],
        )
        .expect("mosaic set")
    };
    let dense = |taps: TapLayout<'_>| match taps {
        TapLayout::Dense { data, .. } => data.to_vec(),
        TapLayout::SeparableReal { .. } => panic!("mosaic cells are dense"),
    };
    let close = |a: &[Complex32], b: &[Complex32]| {
        let peak = b.iter().map(|tap| tap.norm()).fold(0.0_f32, f32::max);
        a.len() == b.len()
            && a.iter()
                .zip(b)
                .all(|(a, b)| (a - b).norm() <= 1.0e-6 * peak)
    };
    let mut hold = CellHold::new();
    let key = CfKey::new(0, 0);
    let plain = set(MosaicRules::Tclean, FREQUENCY_HZ);
    let own = set(MosaicRules::TcleanConjugateBeams, FREQUENCY_HZ);
    let own_pred = dense(own.prediction_taps(key, &mut hold));
    let plain_grid = dense(plain.taps(key, &mut hold));
    assert!(close(&own_pred, &plain_grid));
    // Conjugate cells retain full weight support so `ν_c/ν > 1` never clips;
    // at `ν == ν₀`, the inner trimmed box matches `plain.taps`.
    let own_grid = own.taps(key, &mut hold);
    let own_h = usize::from(own_grid.half_support()[0]);
    let own_data = dense(own_grid);
    let plain_grid_taps = plain.taps(key, &mut hold);
    let plain_h = usize::from(plain_grid_taps.half_support()[0]);
    let plain_data = dense(plain_grid_taps);
    assert!(own_h >= plain_h);
    let peak = plain_data
        .iter()
        .map(|tap| tap.norm())
        .fold(0.0_f32, f32::max);
    let (own_side, plain_side) = (2 * own_h + 1, 2 * plain_h + 1);
    let (tiles, pad) = (usize::from(MOSAIC_OVERSAMPLING) + 1, own_h - plain_h);
    for t in 0..tiles * tiles {
        for y in 0..plain_side {
            for x in 0..plain_side {
                let a = own_data[t * own_side * own_side + (y + pad) * own_side + (x + pad)];
                let b = plain_data[t * plain_side * plain_side + y * plain_side + x];
                assert!(
                    (a - b).norm() <= 1.0e-6 * peak,
                    "tile {t} ({x},{y}): {a:?} vs {b:?}"
                );
            }
        }
    }
    assert!(close(
        &dense(own.weight_taps(key, &mut hold).expect("weight")),
        &dense(plain.weight_taps(key, &mut hold).expect("weight"))
    ));
    // At 0.8 ν₀ the conjugate is √1.36 ν₀: the ratio is 1.46.
    let low_hz = 0.8 * FREQUENCY_HZ;
    let ratio = (2.0 * FREQUENCY_HZ.powi(2) - low_hz.powi(2)).sqrt() / low_hz;
    let plain = set(MosaicRules::Tclean, low_hz);
    let conjugate = set(MosaicRules::TcleanConjugateBeams, low_hz);
    let weight_support = usize::from(
        plain
            .weight_taps(key, &mut hold)
            .expect("weight")
            .half_support()[0],
    );
    let conj_weight = usize::from(
        conjugate
            .weight_taps(key, &mut hold)
            .expect("weight")
            .half_support()[0],
    );
    let widened = weight_support.max((weight_support as f64 * ratio.sqrt() / 2.0) as usize * 2);
    assert_eq!(conj_weight, widened);
    let imaging_support = usize::from(conjugate.half_support(key));
    assert!(
        imaging_support >= usize::from(plain.half_support(key)),
        "conjugate imaging support {imaging_support} shrank below plain {}",
        plain.half_support(key)
    );
    let gridding_taps = conjugate.taps(key, &mut hold);
    let gridding_support = usize::from(gridding_taps.half_support()[0]);
    assert_eq!(gridding_support, widened);
    let gridding = dense(gridding_taps);
    let predicting = dense(conjugate.prediction_taps(key, &mut hold));
    assert!(
        !close(&gridding, &predicting),
        "gridding takes the conjugate"
    );
    // The conjugate is the beam's cell resampled: its area renormalisation
    // keeps the unit-sum taps near one.
    let centre_tile = |taps: &[Complex32], support: usize| {
        let side = 2 * support + 1;
        let tiles = usize::from(MOSAIC_OVERSAMPLING) + 1;
        let centre = (tiles / 2) * tiles + tiles / 2;
        taps[centre * side * side..(centre + 1) * side * side]
            .iter()
            .map(|tap| f64::from(tap.re))
            .sum::<f64>()
    };
    let (gridding_sum, predicting_sum) = (
        centre_tile(&gridding, gridding_support),
        centre_tile(&predicting, imaging_support),
    );
    assert!(
        (gridding_sum - predicting_sum).abs() < 0.05 * predicting_sum,
        "tap sums {gridding_sum} and {predicting_sum}"
    );
}

/// `Mode::Psf` grids the weight as a unit visibility through the same
/// ramped kernel the data use, fine offset included (CASA reads the ramped
/// kernel at `ix·sampling + off` for `dopsf` too), so it equals the data
/// grid of unit visibilities placed identically.
#[test]
fn the_psf_is_the_data_grid_of_unit_visibilities_under_ramps() {
    let mut rng = Rng::new(97);
    let geometry = geometry();
    let operator = operator_with(Box::new(single_window_mosaic(&geometry)));
    let placed = keyed_placements(&operator, 24, &mut rng);
    assert!(placed.len() >= 16);
    let mut psf_block = SampleBuffer::new(2);
    let mut data_block = SampleBuffer::new(2);
    for placement in &placed {
        let weights = [0.5 + rng.unit() as f32, 0.5 + rng.unit() as f32];
        psf_block.push(*placement, &[Complex32::default(); 2], &weights);
        data_block.push(
            Placement {
                phase: 0.0,
                ..*placement
            },
            &[
                Complex32::new(weights[0], 0.0),
                Complex32::new(weights[1], 0.0),
            ],
            &weights,
        );
    }
    let (psf, psf_sumwt) = grid(&operator, &psf_block, Mode::Psf);
    let (data, data_sumwt) = grid(&operator, &data_block, Mode::Data);
    assert!((psf_sumwt - data_sumwt).abs() < 1.0e-9 * data_sumwt);
    let peak = common::max_abs(psf.iter().copied());
    assert!(peak > 0.0);
    for (index, (psf, data)) in psf.iter().zip(&data).enumerate() {
        assert!(
            (f64::from(*psf) - f64::from(*data)).abs() < 1.0e-5 * peak,
            "pixel {index}: PSF {psf}, unit-visibility data {data}"
        );
    }
}

#[test]
fn mosaic_kernels_are_exactly_adjoint_with_pointing_ramps() {
    let mut rng = Rng::new(97);
    let geometry = geometry();
    let operator = operator_with(Box::new(single_window_mosaic(&geometry)));
    let placed = keyed_placements(&operator, 150, &mut rng);
    assert!(placed.len() >= 100);
    assert!(placed.iter().any(|placement| placement.cf.group == 1));
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let images = vec![Array2::from_shape_fn((IMAGE, IMAGE), |_| {
        rng.signed() as f32
    })];
    let model = ModelImages {
        first_plane: 0,
        planes: vec![ModelPlane { images }],
    };
    let predicted = predict(&operator, &model, &block);
    let visibility_side = predicted
        .iter()
        .zip(&values)
        .zip(&weights)
        .map(|((ax, d), w)| (Complex64::new(f64::from(ax.re), f64::from(ax.im)).conj() * d * w).re)
        .sum::<f64>();
    let (image, _) = grid(&operator, &block, Mode::Data);
    // The model side carries the sinc and the image side its inverse, so
    // the pairing holds with the model multiplied by the sinc squared.
    let correction = operator.cf().image_correction();
    let image_side = image
        .indexed_iter()
        .map(|((y, x), image)| {
            let factor = correction.model_at(x, y) / correction.at(x, y);
            f64::from(*image) * f64::from(model.planes[0].images[0][(y, x)]) * factor
        })
        .sum::<f64>();
    let scale = common::adjoint_scale(visibility_side, image_side);
    assert!(
        (visibility_side - image_side).abs() <= 1.0e-5 * scale,
        "{visibility_side} vs {image_side}"
    );
}

#[test]
fn sumwt_is_the_weight_sum_and_the_sinc_correction_is_split() {
    let mut rng = Rng::new(101);
    let geometry = geometry();
    let operator = operator_with(Box::new(single_window_mosaic(&geometry)));
    let placed = keyed_placements(&operator, 40, &mut rng);
    let (values, weights) = samples(&placed, 2, &mut rng);
    let block = buffer(&placed, &values, &weights, 2);
    let (_, sumwt) = grid(&operator, &block, Mode::Data);
    let expected = weights.iter().map(|w| f64::from(*w as f32)).sum::<f64>();
    assert!(
        (sumwt - expected).abs() <= 1.0e-12 * expected,
        "{sumwt} vs {expected}"
    );
    // `prepGridForDegrid` multiplies the model by the sinc, `getImage`
    // divides the image by it; unity at the centre.
    let correction = operator.cf().image_correction();
    let centre = IMAGE / 2;
    assert_eq!(correction.at(centre, centre), 1.0);
    assert_eq!(correction.model_at(centre, centre), 1.0);
    assert!(correction.model_at(0, centre) < 1.0);
    assert!(correction.at(0, centre) > 1.0);
    for y in 0..IMAGE {
        for x in 0..IMAGE {
            let product = correction.at(x, y) * correction.model_at(x, y);
            assert!((product - 1.0).abs() < 1.0e-12, "({x}, {y}): {product}");
        }
    }
    // The edge sinc at ten fine offsets: sin(π/20)/(π/20).
    let edge = (std::f64::consts::PI / 20.0).sin() / (std::f64::consts::PI / 20.0);
    assert!((correction.model_at(0, centre) - edge).abs() < 1.0e-6);
}
