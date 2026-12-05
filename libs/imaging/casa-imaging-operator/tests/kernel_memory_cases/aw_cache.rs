// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;
use std::sync::mpsc;

use casa_coordinates::{
    CoordinateSystem, LinearCoordinate, SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::measures::frequency::FrequencyRef;
use casa_core::{RecordField, RecordValue, ScalarValue, Value};
use casa_images::PagedImage;

use super::*;

const WORKERS: usize = 4;
const GROUPS: usize = 2 * WORKERS + 1;
const WIDE_SUPPORT: usize = 95;

/// The two imaging Mueller planes are wide in complementary axes. The
/// catalog pads both to the group's largest support on each axis, so the
/// retained taps dominate the narrow input planes and weight partners.
fn write_axial_cell(path: &Path, w: usize, mueller: i32, support: [usize; 2]) {
    let [nx, ny] = support.map(|half| 2 * half + 2);
    let mut coordinates = CoordinateSystem::new();
    coordinates.add_coordinate(LinearCoordinate::new(
        2,
        vec!["UU".into(), "VV".into()],
        vec!["lambda".into(), "lambda".into()],
    ));
    let hand = if mueller == 0 {
        StokesType::RR
    } else {
        StokesType::LL
    };
    coordinates.add_coordinate(StokesCoordinate::new(vec![hand]));
    coordinates.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        1.5e9,
        1.0,
        0.0,
        1.5e9,
    ));
    let shape = vec![nx, ny, 1, 1];
    let mut image = PagedImage::<Complex32>::create(shape.clone(), coordinates, path)
        .expect("create tap image");
    let pixels = ndarray::ArrayD::from_elem(ndarray::IxDyn(&shape), Complex32::new(1.0, 0.0));
    image
        .put_slice(&pixels, &[0, 0, 0, 0])
        .expect("write tap pixels");
    let field = |name, value| RecordField::new(name, Value::Scalar(value));
    image
        .set_misc_info(RecordValue::new(vec![
            field("Sampling", ScalarValue::Float64(1.0)),
            field("Xsupport", ScalarValue::Int32(support[0] as i32)),
            field("Ysupport", ScalarValue::Int32(support[1] as i32)),
            field("MuellerElement", ScalarValue::Int32(mueller)),
            field("WValue", ScalarValue::Float64((w * w) as f64)),
            field("WIncr", ScalarValue::Float64(1.0)),
            field("ParallacticAngle", ScalarValue::Float64(0.0)),
        ]))
        .expect("write tap metadata");
    image.save().expect("publish tap image");
}

/// Three workers keep both cells while the fourth replaces its prediction
/// cell. Its previous group is still cached as the new group is loaded,
/// so the heap reaches nine groups before the old cache entry is evicted.
#[test]
fn aw_cache_charges_both_cells_per_holder_and_one_published_group() {
    if !alone("aw_cache::aw_cache_charges_both_cells_per_holder_and_one_published_group") {
        return;
    }
    let root = tempfile::tempdir().expect("AW cache");
    for group in 0..GROUPS {
        for (mueller, support) in [(0, [WIDE_SUPPORT, 1]), (15, [1, WIDE_SUPPORT])] {
            let suffix = format!("0_0_CF_0_{group}_{mueller}.im");
            write_axial_cell(
                &root.path().join(format!("CFS_{suffix}")),
                group,
                mueller,
                support,
            );
            write_axial_cell(
                &root.path().join(format!("WTCFS_{suffix}")),
                group,
                mueller,
                [1, 1],
            );
        }
    }

    // The separate table cache has its own charge. Warm it before the
    // measured run, as the other AW counting laws do.
    let warm = aw_open(root.path(), usize::MAX);
    assert_eq!(warm.groups(), GROUPS);
    warm.preload_cells().expect("warm the table cache");
    drop(warm);

    let (peak, _, (charge, group_bytes)) = measure(|| {
        let catalog = aw_open(root.path(), 1);
        let charge = catalog.charge_bytes(WORKERS);
        let group_bytes = catalog.cache_charge().every_bytes() / GROUPS as u64;
        std::thread::scope(|scope| {
            let (published, loaded) = mpsc::channel();
            let mut release = Vec::with_capacity(WORKERS - 1);
            for worker in 0..WORKERS - 1 {
                let (resume, wait) = mpsc::channel();
                release.push(resume);
                let (catalog, published) = (&catalog, published.clone());
                scope.spawn(move || {
                    let [mut imaging, mut prediction] = [CellHold::new(), CellHold::new()];
                    let key = CfKey::new((2 * worker) as u16, (2 * worker + 1) as u16);
                    assert_eq!(
                        catalog.taps(key, &mut imaging).half_support(),
                        [WIDE_SUPPORT as u16; 2]
                    );
                    assert_eq!(
                        catalog.prediction_taps(key, &mut prediction).half_support(),
                        [WIDE_SUPPORT as u16; 2]
                    );
                    published.send(()).expect("report the two cells");
                    drop(published);
                    wait.recv().expect("release the two cells");
                    std::hint::black_box((imaging, prediction));
                });
            }
            drop(published);
            let ready = loaded.iter().count();
            assert_eq!(ready, WORKERS - 1, "every other worker loaded two cells");

            // The caller is the fourth worker. Its preceding prediction is
            // the newest cache entry after groups 0 through 5 were evicted.
            let [mut imaging, mut prediction] = [CellHold::new(), CellHold::new()];
            let grid = (GROUPS - 3) as u16;
            let mut key = CfKey::new(grid, grid + 1);
            assert_eq!(
                catalog.taps(key, &mut imaging).half_support(),
                [WIDE_SUPPORT as u16; 2]
            );
            assert_eq!(
                catalog.prediction_taps(key, &mut prediction).half_support(),
                [WIDE_SUPPORT as u16; 2]
            );

            // Fetching this prediction releases the worker's old hold. The
            // catalog still owns that old group until it publishes the new
            // one, which the counting allocator sees before any eviction.
            key = CfKey::new(grid, grid + 2);
            assert_eq!(
                catalog.prediction_taps(key, &mut prediction).half_support(),
                [WIDE_SUPPORT as u16; 2]
            );
            for resume in release {
                resume.send(()).expect("release the worker");
            }
            std::hint::black_box((imaging, prediction));
        });
        assert_eq!(catalog.loads(), GROUPS as u64);
        assert_eq!(catalog.resident_bytes() as u64, group_bytes);
        (charge, group_bytes)
    });
    eprintln!("AW cache charged {charge}, peak {peak}, group {group_bytes}");
    assert!(peak <= charge, "AW cache held {peak}, charged {charge}");
    assert!(
        peak > charge - group_bytes,
        "the synchronized holders stayed below a one-group reduction: peak {peak}, charged {charge}, group {group_bytes}"
    );
}
