// SPDX-License-Identifier: LGPL-3.0-or-later
//! Unit tests for pass partitioning and residency planning.

use super::*;
use casa_core::Correlation;
use casa_imaging_model::PolarizationCoordinate;
use casa_imaging_operator::{
    Basis, GridGeometry, GridPadding, GridPrecision, ImageExtent, PaddingFactor,
    PolarizationRouting, Spheroidal,
};

fn spheroidal_operator() -> MeasurementOperator {
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [64, 64],
            increment_rad: [-1.0e-5, 1.0e-5],
            reference_pixel: [32, 32],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    let polarization = PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("routing");
    let cf = Spheroidal::new(&geometry, &polarization);
    MeasurementOperator::new(
        geometry,
        Basis::Constant,
        polarization,
        Box::new(cf),
        GridPrecision::F64,
    )
}

fn rows_of(partition: &Partition) -> Vec<Range<usize>> {
    let Partition::Regions { regions, .. } = partition else {
        panic!("regions");
    };
    regions.iter().map(|region| region.rows.clone()).collect()
}

/// Work gathered at the grid's centre, as uv samples are: equal-height
/// strips give the middle owner nearly all of it, balanced strips give
/// each owner its share to within one row's work. The strips still
/// cover the grid once, each with at least one row and the kernel halo.
#[test]
fn balanced_regions_share_centre_heavy_work() {
    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    let centre = ny as f64 / 2.0;
    let row_work = (0..ny)
        .map(|row| {
            let offset = (row as f64 - centre) / (ny as f64 / 16.0);
            (1.0e6 * (-offset * offset).exp()) as u64
        })
        .collect::<Vec<_>>();
    let total = row_work.iter().sum::<u64>();
    let largest = *row_work.iter().max().expect("rows");
    let share = |rows: &Range<usize>| row_work[rows.clone()].iter().sum::<u64>();
    let equal = rows_of(&Partition::regions(&operator, 3));
    assert!(
        share(&equal[1]) > total * 9 / 10,
        "the middle strip holds the work"
    );
    let balanced = Partition::regions_balanced(&operator, 3, &row_work);
    let rows = rows_of(&balanced);
    assert_eq!(rows.first().expect("a strip").start, 0);
    assert_eq!(rows.last().expect("a strip").end, ny);
    for pair in rows.windows(2) {
        assert_eq!(pair[0].end, pair[1].start);
    }
    for strip in &rows {
        assert!(!strip.is_empty());
        assert!(
            share(strip).abs_diff(total / 3) <= largest,
            "strip {strip:?} holds {} of {total}",
            share(strip)
        );
    }
    let Partition::Regions { regions, halo } = balanced else {
        panic!("regions");
    };
    assert_eq!(halo, 3);
    for region in &regions {
        assert_eq!(
            region.tile.origin[1],
            region.rows.start.saturating_sub(halo)
        );
        assert_eq!(
            region.tile.origin[1] + region.tile.shape[1],
            (region.rows.end + halo).min(ny)
        );
    }
}

/// #737: the widest strips hold the most tile rows of any cut into as
/// many strips, so a charge at them bounds the balanced strips a pass
/// cuts later. Strips shorter than the halo lose rows at the grid's
/// edges: there equal strips hold fewer than a balanced cut of
/// centre-heavy work.
#[test]
fn the_widest_regions_hold_the_most_rows_of_any_cut() {
    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    let rows = |partition: &Partition| {
        let Partition::Regions { regions, .. } = partition else {
            panic!("regions");
        };
        regions
            .iter()
            .map(|region| region.tile.shape[1])
            .sum::<usize>()
    };
    let most = (1..ny)
        .flat_map(|a| (a + 1..ny).map(move |b| [0, a, b, ny]))
        .map(|bounds| rows(&Partition::from_bounds(&operator, &bounds)))
        .max();
    assert_eq!(Some(rows(&Partition::regions_widest(&operator, 3))), most);

    let owners = ny / 2;
    let widest = rows(&Partition::regions_widest(&operator, owners));
    let centre = ny as f64 / 2.0;
    let centre_heavy = (0..ny)
        .map(|row| {
            let offset = (row as f64 - centre) / (ny as f64 / 16.0);
            (1.0e6 * (-offset * offset).exp()) as u64
        })
        .collect::<Vec<_>>();
    let balanced = rows(&Partition::regions_balanced(
        &operator,
        owners,
        &centre_heavy,
    ));
    assert!(rows(&Partition::regions(&operator, owners)) < balanced);
    assert!(balanced <= widest);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for _ in 0..64 {
        let work = (0..ny)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                state >> 40
            })
            .collect::<Vec<_>>();
        for owners in [1, 2, 3, 7, owners, ny] {
            let balanced = rows(&Partition::regions_balanced(&operator, owners, &work));
            assert!(balanced <= rows(&Partition::regions_widest(&operator, owners)));
        }
    }
}

/// Without usable work, or with work on one row, the strips stay valid:
/// equal strips for no work or the wrong length, and one row at least
/// per strip when all the work is on one row.
#[test]
fn balanced_regions_fall_back_and_keep_every_strip() {
    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    let equal = rows_of(&Partition::regions(&operator, 4));
    assert_eq!(
        rows_of(&Partition::regions_balanced(&operator, 4, &[])),
        equal
    );
    assert_eq!(
        rows_of(&Partition::regions_balanced(&operator, 4, &vec![0; ny])),
        equal
    );
    let mut one_row = vec![0; ny];
    one_row[ny / 2] = 100;
    let rows = rows_of(&Partition::regions_balanced(&operator, 4, &one_row));
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|strip| !strip.is_empty()));
    assert_eq!(rows.last().expect("a strip").end, ny);
    let mut last_row = vec![0; ny];
    last_row[ny - 1] = 100;
    let rows = rows_of(&Partition::regions_balanced(&operator, 4, &last_row));
    assert!(rows.iter().all(|strip| !strip.is_empty()));
}

#[test]
fn regions_cover_the_grid_once_with_the_kernel_halo() {
    let operator = spheroidal_operator();
    let Partition::Regions { regions, halo } = Partition::regions(&operator, 3) else {
        panic!("regions");
    };
    assert_eq!(halo, 3, "the spheroidal kernel's half support");
    let ny = operator.geometry().grid_shape()[1];
    assert_eq!(regions.first().unwrap().rows.start, 0);
    assert_eq!(regions.last().unwrap().rows.end, ny);
    for pair in regions.windows(2) {
        assert_eq!(pair[0].rows.end, pair[1].rows.start);
    }
    for region in &regions {
        assert!(region.tile.origin[1] + halo <= region.rows.start.max(halo));
        assert!(region.tile.origin[1] + region.tile.shape[1] <= ny);
        assert!(region.tile.origin[1] + region.tile.shape[1] >= region.rows.end.min(ny - halo));
    }
}

#[test]
fn waves_cover_the_planes_in_order() {
    assert_eq!(
        Residency::Waves { planes_per_wave: 3 }.waves(7),
        vec![
            PlaneRange::new(0, 3),
            PlaneRange::new(3, 6),
            PlaneRange::new(6, 7)
        ]
    );
    assert_eq!(Residency::All.waves(5), vec![PlaneRange::new(0, 5)]);
}

/// #774 review: scaling every row's work by one factor, as one kernel
/// size throughout does with or without [`PLACEMENT_WORK`], moves no
/// strip boundary, even with many owners over a sparse histogram (one
/// 7 × 7 placement on each of rows 16 to 66, the reviewer's case).
#[test]
fn scaled_work_cuts_the_same_strips() {
    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    assert!(ny > 66, "the sparse rows fit the grid");
    let sparse = |per: u64| {
        (0..ny)
            .map(|row| if (16..=66).contains(&row) { per } else { 0 })
            .collect::<Vec<_>>()
    };
    for owners in [2, 3, 7, 16, 32, 49, 50] {
        let taps = rows_of(&Partition::regions_balanced(&operator, owners, &sparse(49)));
        let worked = rows_of(&Partition::regions_balanced(
            &operator,
            owners,
            &sparse(49 + PLACEMENT_WORK),
        ));
        assert_eq!(taps, worked, "{owners} owners over {ny} rows");
    }
}

/// #449 decision 3: a pass that grids the weight image places every
/// sample's weight taps at the uv origin, which the centre row's owner
/// grids ([`Router::weight_owner`]). With that work on the centre row
/// ([`crate::pass::ModeWork::weighed`]), balanced strips narrow the
/// centre owner's to its share. Here, with as much weight work as data
/// and PSF work each, its strip is the centre row alone, and every
/// owner's work comes within one row's of an equal share. Equal data
/// strips would have left it twice the others'. A pass without the
/// weight mode, or without weight work, cuts the data's own strips.
#[test]
fn a_weight_pass_narrows_the_centre_owner_by_the_weight_image() {
    use casa_imaging_operator::ModeSet;

    use crate::pass::ModeWork;

    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    assert!(ny.is_multiple_of(2), "the centre row halves the grid");
    let rows = vec![10_u64; ny];
    let data = 10 * ny as u64;
    let work = ModeWork {
        data,
        psf: data,
        weight: data,
    };
    let first = ModeSet {
        data: true,
        psf: true,
        weight: true,
    };
    let weighed = work
        .weighed(&rows, first)
        .expect("a pass that grids the weight image");
    let partition = Partition::regions_balanced(&operator, 3, &weighed);
    let strips = rows_of(&partition);
    let router = Router::new(&partition, PlaneRange::single(0), false);
    assert_eq!(
        router.weight_owner(),
        Some(1),
        "the middle strip holds the centre row"
    );
    assert_eq!(strips[1], ny / 2..ny / 2 + 1, "the centre row alone");
    let total = weighed.iter().sum::<u64>();
    for (owner, strip) in strips.iter().enumerate() {
        let held = strip.clone().map(|row| weighed[row]).sum::<u64>();
        assert!(
            held.abs_diff(total / 3) <= 20,
            "owner {owner} holds {held} of {total}"
        );
    }
    // Equal data strips leave the centre owner its third and the weight.
    let equal = rows_of(&Partition::regions_balanced(&operator, 3, &rows));
    let centre = equal[1].len() as u64 * 20 + data;
    assert!(centre > 2 * equal[0].len() as u64 * 20, "twice the others'");
    // Without the weight mode or its work, the data's strips.
    let refresh = ModeSet {
        psf: false,
        weight: false,
        ..first
    };
    assert_eq!(work.weighed(&rows, refresh), None);
    let weightless = ModeWork { weight: 0, ..work };
    assert_eq!(weightless.weighed(&rows, first), None);
}

/// #449: a placement's work is its kernel's taps and [`PLACEMENT_WORK`],
/// at its anchor row; so of two rows with equal taps, the one with more
/// placements carries more work, and balanced strips give it fewer
/// rows. Plane owners carry no row work.
#[test]
fn a_placement_works_its_taps_and_its_own_cost() {
    let operator = spheroidal_operator();
    let ny = operator.geometry().grid_shape()[1];
    let partition = Partition::regions(&operator, 2);
    let router = Router::new(&partition, PlaneRange::single(0), false);
    let placement = Placement {
        u: 0.0,
        v: 0.0,
        w: 0.0,
        prediction_w_positive: false,
        phase: 0.0,
        plane: 0,
        spectral: 0.0,
        cf: casa_imaging_operator::CfKey::default(),
        gradient: [0.0, 0.0],
    };
    let (_, work) = router.owner_and_work(&operator, &placement);
    let oversampling = operator.cf().gridding_oversampling(placement.cf);
    let anchor = operator.geometry().locate(0.0, 0.0, oversampling).y as usize;
    assert_eq!(work, Some((anchor, 49 + PLACEMENT_WORK)));
    let planes = Router::new(
        &Partition::Planes { owners: 2 },
        PlaneRange::single(0),
        false,
    );
    assert_eq!(planes.owner_and_work(&operator, &placement).1, None);

    // Below the centre, rows of one large kernel's taps per placement;
    // above it, rows of as many taps over many small placements.
    let (large, small) = (49 * 40, 49);
    let row_work = (0..ny)
        .map(|row| {
            if row < ny / 2 {
                large + PLACEMENT_WORK
            } else {
                40 * (small + PLACEMENT_WORK)
            }
        })
        .collect::<Vec<_>>();
    let rows = rows_of(&Partition::regions_balanced(&operator, 2, &row_work));
    assert!(
        rows[0].len() > rows[1].len(),
        "the strip of many placements is the shorter: {rows:?}"
    );
}
