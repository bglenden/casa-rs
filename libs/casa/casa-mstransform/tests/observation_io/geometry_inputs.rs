// SPDX-License-Identifier: LGPL-3.0-or-later
//! Geometry's inputs on the boundary (#932, step 3a): what imaging's per-row
//! geometry reads from a MeasurementSet today, carried by both stores.

use std::path::Path;

use casa_core::measures::EpochRef;
use casa_core::measures::direction::DirectionRef;
use casa_core::{PrimitiveType, ScalarValue, Value};
use casa_measures::table_measures::{MeasureType, TableMeasDesc, default_direction_ref_map};
use casa_ms::observation_io::{OpenOptions, open};
use casa_ms::{MeasurementSet, SubtableId};
use casa_mstransform::convert::{Loss, LossKind};
use casa_observation::{
    AntennaId, ObservationError, PartitionId, PointingDirection, PointingRequest,
};
use casa_tables::ColumnSchema;

use super::fields::mosaic;

/// Give the MSv2 at `path` a variable `PHASE_DIR` reference, as ALMA's
/// `PhaseDir_Ref`: an integer column holding each field's casacore code.
fn variable_phase_references(path: &Path, frames: impl Fn(usize) -> DirectionRef) {
    let mut ms = MeasurementSet::open(path).expect("ms");
    let field = ms.subtable_mut(SubtableId::Field).expect("FIELD");
    field
        .add_column(
            ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::Int32),
            Some(Value::Scalar(ScalarValue::Int32(0))),
        )
        .expect("column");
    for row in 0..field.row_count() {
        let code = frames(row).casacore_code();
        field
            .fill_column_range(
                "PhaseDir_Ref",
                casa_tables::RowRange::new(row, row + 1),
                Value::Scalar(ScalarValue::Int32(code)),
            )
            .expect("code");
    }
    let (types, codes) = default_direction_ref_map();
    TableMeasDesc::new_variable_int(
        "PHASE_DIR",
        MeasureType::Direction,
        "PhaseDir_Ref",
        types,
        codes,
    )
    .expect("measure")
    .write(field)
    .expect("write");
    ms.save().expect("save");
}

/// Each field's phase centre keeps its stored angles and resolves its frame
/// per row from a variable reference column, and carries `FIELD.TIME` as
/// its reference epoch; fields in different frames are refused. An MSv4
/// field has no reference epoch: its frame is celestial.
#[test]
fn field_directions_resolve_variable_frames_and_carry_reference_epochs() {
    let root = tempfile::tempdir().expect("root");
    let variant = |name: &str| {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir).expect("dir");
        mosaic(&dir, 4)
    };
    let (fixed, v4) = variant("fixed");
    let stored = open(&fixed, &OpenOptions::default()).expect("open");
    let stored = stored.catalogue().fields.clone();
    assert_eq!(stored.len(), 3);
    let times: Vec<f64> = {
        let ms = MeasurementSet::open(&fixed).expect("ms");
        let field = ms.field().expect("FIELD");
        (0..field.row_count())
            .map(|row| field.time(row).expect("TIME"))
            .collect()
    };
    for ((field, time_s), expected_latitude) in stored.iter().zip(&times).zip([-0.45, -0.44, -0.43])
    {
        // Compare to the three input phase centers supplied to the mosaic simulator.
        let (longitude, latitude) = field.phase_centre.as_angles();
        assert!((longitude - 1.23).abs() < 1e-14, "longitude: {longitude}");
        assert!(
            (latitude - expected_latitude).abs() < 1e-14,
            "latitude: {latitude}"
        );
        let epoch = field.reference_epoch.as_ref().expect("FIELD.TIME");
        // As the imaging engine states it (`MEpoch::from_mjd(TIME / 86400)`).
        assert_eq!(epoch.value().as_mjd(), time_s / 86_400.0);
        assert_eq!(epoch.refer(), EpochRef::UTC);
    }

    let (path, _) = variant("variable");
    variable_phase_references(&path, |_| DirectionRef::J2000);
    let opened = open(&path, &OpenOptions::default()).expect("variable");
    let variable_fields = &opened.catalogue().fields;
    assert_eq!(variable_fields.len(), stored.len());
    for (read, field) in variable_fields.iter().zip(&stored) {
        assert_eq!(read.phase_centre.refer(), DirectionRef::J2000);
        assert_eq!(
            read.phase_centre.as_angles(),
            field.phase_centre.as_angles()
        );
    }

    let (path, _) = variant("mixed");
    variable_phase_references(&path, |row| {
        if row == 0 {
            DirectionRef::J2000
        } else {
            DirectionRef::ICRS
        }
    });
    assert!(matches!(
        open(&path, &OpenOptions::default()),
        Err(ObservationError::Unsupported { .. })
    ));

    let v4 = open(&v4, &OpenOptions::default()).expect("msv4");
    assert!(
        v4.catalogue()
            .fields
            .iter()
            .all(|field| field.reference_epoch.is_none())
    );
}

/// One `POINTING` row of the simulated mosaic (`NUM_POLY` 0).
#[derive(Clone, Copy, Debug)]
struct Row {
    antenna: u32,
    time_s: f64,
    interval_s: f64,
    direction: [f64; 2],
}

fn pointing_rows(path: &Path) -> Vec<Row> {
    let ms = MeasurementSet::open(path).expect("ms");
    let pointing = ms.pointing().expect("POINTING");
    (0..pointing.row_count())
        .map(|row| {
            let direction = match pointing.array(row, "DIRECTION").expect("DIRECTION") {
                casa_core::ArrayValue::Float64(values) => [values[[0, 0]], values[[1, 0]]],
                other => panic!("DIRECTION is {other:?}"),
            };
            Row {
                antenna: u32::try_from(pointing.i32(row, "ANTENNA_ID").expect("antenna"))
                    .expect("antenna"),
                time_s: pointing.f64(row, "TIME").expect("TIME"),
                interval_s: pointing.f64(row, "INTERVAL").expect("INTERVAL"),
                direction,
            }
        })
        .collect()
}

/// The rows today's casa-rs reader brackets `time_s` with for
/// `antenna`: the row whose interval holds it (nearest first), the last at
/// or before it and the first at or after it.
fn expected(rows: &[Row], antenna: u32, time_s: f64) -> [Option<Row>; 3] {
    let mut own: Vec<Row> = rows
        .iter()
        .copied()
        .filter(|row| row.antenna == antenna)
        .collect();
    own.sort_by(|a, b| a.time_s.total_cmp(&b.time_s));
    let covering = own
        .iter()
        .copied()
        .filter(|row| row.interval_s > 0.0 && (row.time_s - time_s).abs() <= 0.5 * row.interval_s)
        .min_by(|a, b| {
            (a.time_s - time_s)
                .abs()
                .total_cmp(&(b.time_s - time_s).abs())
        });
    let before = own.iter().copied().rev().find(|row| row.time_s <= time_s);
    let after = own.iter().copied().find(|row| row.time_s >= time_s);
    [covering, before, after]
}

fn series(observation: &dyn casa_observation::Observation) -> casa_observation::PointingSeries {
    let grid = observation.grid(PartitionId(0), "base").expect("grid");
    observation
        .pointing(&PointingRequest {
            partition: PartitionId(0),
            direction: PointingDirection::Beam,
            antennas: (0..3).map(AntennaId).collect(),
            times: grid.times_s[0]..=grid.times_s[grid.times_s.len() - 1],
            budget_bytes: observation.pointing_bytes().expect("pointing bound"),
        })
        .expect("pointing")
}

/// Each store's pointing brackets a time with its own samples, evaluated
/// there: an MSv2's are the `POINTING` rows today's casa-rs reader names
/// (the nearest row whose positive `INTERVAL` covers the time, the last
/// before and the first after; casacore's `pointingIndex` differs, #948);
/// its MSv4 conversion holds the same samples at the same instants, with no
/// intervals, so nothing covers; and converting back writes the same rows,
/// with `INTERVAL` 0.
#[test]
fn pointing_brackets_hold_each_stores_samples_and_survive_conversion() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 4);
    let rows = pointing_rows(&v2);
    assert!(!rows.is_empty());
    let msv2 = open(&v2, &OpenOptions::default()).expect("msv2");
    let msv4 = open(&v4, &OpenOptions::default()).expect("msv4");
    let (from_v2, from_v4) = (series(msv2.as_ref()), series(msv4.as_ref()));
    assert_eq!(from_v2.frame, DirectionRef::J2000);
    assert_eq!((from_v4.frame, from_v4.terms), (DirectionRef::J2000, 1));
    // Unix seconds from MJD seconds, as the MSv4 writer states its times.
    let unix = |mjd_s: f64| mjd_s - 40_587.0 * 86_400.0;
    let grid = msv2.grid(PartitionId(0), "base").expect("grid");
    let mut queries: Vec<f64> = grid
        .times_s
        .iter()
        .flat_map(|time| [time - 3.0, *time, time + 3.0])
        .collect();
    queries.extend([
        grid.times_s[0] - 20.0,
        grid.times_s[grid.times_s.len() - 1] + 20.0,
    ]);
    for antenna in 0..3 {
        for time in &queries {
            let bracket = from_v2.bracket(AntennaId(antenna), *time).expect("v2");
            let [covering, before, after] = expected(&rows, antenna, *time);
            let seen = [bracket.covering, bracket.before, bracket.after]
                .map(|candidate| candidate.map(|c| (c.time_s, c.direction_rad)));
            let wanted = [covering, before, after].map(|row| row.map(|r| (r.time_s, r.direction)));
            assert_eq!(seen, wanted, "MSv2 antenna {antenna} at {time}");

            let on_v4 = from_v4
                .bracket(AntennaId(antenna), unix(*time))
                .expect("v4");
            assert_eq!(on_v4.covering, None);
            for (v4, v2) in [(on_v4.before, bracket.before), (on_v4.after, bracket.after)] {
                assert_eq!(
                    v4.map(|c| (c.time_s, c.direction_rad)),
                    v2.map(|c| (unix(c.time_s), c.direction_rad)),
                    "MSv4 antenna {antenna} at {time}"
                );
            }
        }
    }

    let back = root.path().join("back.ms");
    casa_mstransform::convert::to_msv2(
        &v4,
        &back,
        &casa_mstransform::convert::ConversionOptions {
            data_groups: None,
            accept: vec![
                LossKind::Sigma,
                LossKind::Tables,
                LossKind::Columns,
                LossKind::Defaulted,
            ],
            batch_bytes: 1 << 20,
            workers: 1,
            chunks: [0, 0, 0, 0],
            codec: casa_ms::observation_io::Msv4Codec::None,
            padding: casa_mstransform::convert::PaddingRows::Flagged,
            creator: "casa-rs".to_string(),
            creation_date: "2026-10-27T00:00:00+00:00".to_string(),
        },
    )
    .expect("to msv2");
    let mut again = pointing_rows(&back);
    let mut first = rows.clone();
    for set in [&mut again, &mut first] {
        set.sort_by(|a, b| {
            (a.antenna, a.time_s)
                .partial_cmp(&(b.antenna, b.time_s))
                .expect("ordered")
        });
    }
    assert_eq!(again.len(), first.len());
    for (again, first) in again.iter().zip(&first) {
        assert_eq!(
            (
                again.antenna,
                again.time_s,
                again.direction,
                again.interval_s
            ),
            (first.antenna, first.time_s, first.direction, 0.0)
        );
    }
}

/// Give every `POINTING` row of the MSv2 at `path` a rate term:
/// `NUM_POLY` 1, direction `[ra + 1e-6 r, dec - 2e-6 r]` per second `r`
/// since its `TIME_ORIGIN` (the simulator's, half an integration before
/// its time).
fn rate_terms(path: &Path) {
    let mut ms = MeasurementSet::open(path).expect("ms");
    {
        let mut pointing = ms.pointing_mut().expect("POINTING");
        for row in 0..pointing.row_count() {
            let [ra, dec] = match pointing
                .as_ref()
                .array(row, "DIRECTION")
                .expect("DIRECTION")
            {
                casa_core::ArrayValue::Float64(values) => [values[[0, 0]], values[[1, 0]]],
                other => panic!("DIRECTION is {other:?}"),
            };
            let terms = ndarray::arr2(&[[ra, 1e-6], [dec, -2e-6]]).into_dyn();
            pointing.set_i32(row, "NUM_POLY", 1).expect("NUM_POLY");
            for column in ["DIRECTION", "TARGET"] {
                pointing
                    .set_array(row, column, casa_core::ArrayValue::Float64(terms.clone()))
                    .expect("terms");
            }
        }
    }
    ms.save().expect("save");
}

/// One partition's pointing for antennas 0 to 2 over `times`.
fn series_over(
    observation: &dyn casa_observation::Observation,
    times: std::ops::RangeInclusive<f64>,
) -> casa_observation::PointingSeries {
    observation
        .pointing(&PointingRequest {
            partition: PartitionId(0),
            direction: PointingDirection::Beam,
            antennas: (0..3).map(AntennaId).collect(),
            times,
            budget_bytes: observation.pointing_bytes().expect("pointing bound"),
        })
        .expect("pointing")
}

/// XRADIO labels the two beam components az and alt even in fk5.
/// A relabelled grid must permute both the in-span and nearest samples.
#[test]
fn msv4_pointing_follows_its_direction_labels_inside_and_outside_the_span() {
    use std::sync::Arc;
    use zarrs::array::Array;
    use zarrs::filesystem::FilesystemStore;

    let root = tempfile::tempdir().expect("root");
    let (_, path) = mosaic(root.path(), 4);
    let read = || open(&path, &OpenOptions::default()).expect("msv4");
    let original = series_over(read().as_ref(), f64::MIN..=f64::MAX);
    let antenna = AntennaId(0);
    let samples = &original.antennas[&antenna];
    let middle = samples.times_s()[1];
    let store = Arc::new(FilesystemStore::new(&path).expect("store"));
    let labels = Array::open(store, "/mosaic_0/pointing_xds/local_sky_dir_label").expect("axis");
    let set = |names: [&str; 2]| {
        let data = names.map(|name| name.chars().collect::<Vec<_>>());
        labels
            .store_array_subset(&labels.subset_all(), data.as_slice())
            .expect("labels");
    };
    set(["alt", "az"]);
    let permuted = series_over(read().as_ref(), middle..=middle);
    let actual = &permuted.antennas[&antenna];
    assert_eq!(actual.times_s(), &samples.times_s()[..3]);
    for (index, &time) in actual.times_s().iter().enumerate() {
        let [first, second] = samples.direction_at(index, time);
        assert_eq!(actual.direction_at(index, time), [second, first]);
    }
    set(["az", "az"]);
    let output = root.path().join("ambiguous.ms");
    let error = casa_mstransform::convert::to_msv2(&path, &output, &conversion())
        .expect_err("ambiguous axes");
    assert!(matches!(error, ObservationError::InvalidStore { reason }
        if reason.contains("local_sky_dir_label")));
    assert!(!output.exists());
}

/// An MSv4's pointing grid is the union of its antennas' sample times, NaN
/// where an antenna has none. Each antenna's nearest sample either side of
/// the requested times is its own, past however many of the others' times;
/// an antenna the pointing does not name has none. The MSv2 it came from
/// says the same.
#[test]
fn msv4_pointing_finds_each_antennas_own_nearest_samples() {
    let root = tempfile::tempdir().expect("root");
    let (v2, _) = mosaic(root.path(), 4);
    // Antenna 1 sampled 1 s after the others; antenna 2 not at all.
    {
        let mut ms = MeasurementSet::open(&v2).expect("ms");
        let mut gone = Vec::new();
        {
            let mut pointing = ms.pointing_mut().expect("POINTING");
            for row in 0..pointing.row_count() {
                match pointing.as_ref().i32(row, "ANTENNA_ID").expect("antenna") {
                    1 => {
                        for column in ["TIME", "TIME_ORIGIN"] {
                            let time = pointing.as_ref().f64(row, column).expect("time");
                            pointing.set_f64(row, column, time + 1.0).expect("later");
                        }
                    }
                    2 => gone.push(row),
                    _ => {}
                }
            }
        }
        ms.subtable_mut(SubtableId::Pointing)
            .expect("POINTING")
            .remove_rows(&gone)
            .expect("remove");
        ms.save().expect("save");
    }
    let v4 = root.path().join("staggered.ps.zarr");
    casa_mstransform::convert::to_msv4(&v2, &v4, &conversion()).expect("to msv4");
    let msv2 = open(&v2, &OpenOptions::default()).expect("msv2");
    let msv4 = open(&v4, &OpenOptions::default()).expect("msv4");
    let unix = |mjd_s: f64| mjd_s - 40_587.0 * 86_400.0;
    let grid = msv2.grid(PartitionId(0), "base").expect("grid");
    for time in &grid.times_s {
        // No antenna has a sample within these times.
        let (start, end) = (time + 0.2, time + 0.4);
        let on_v2 = series_over(msv2.as_ref(), start..=end);
        let on_v4 = series_over(msv4.as_ref(), unix(start)..=unix(end));
        assert!(!on_v4.antennas.contains_key(&AntennaId(2)));
        assert!(!on_v2.antennas.contains_key(&AntennaId(2)));
        for antenna in [AntennaId(0), AntennaId(1)] {
            let samples = &on_v4.antennas[&antenna];
            assert!(!samples.times_s().is_empty() && samples.times_s().len() <= 2);
            let query = time + 0.3;
            let v2 = on_v2.bracket(antenna, query).expect("v2");
            let v4 = on_v4.bracket(antenna, unix(query)).expect("v4");
            for (v4, v2) in [(v4.before, v2.before), (v4.after, v2.after)] {
                assert_eq!(
                    v4.map(|c| (c.time_s, c.direction_rad)),
                    v2.map(|c| (unix(c.time_s), c.direction_rad)),
                    "{antenna:?} at {query}"
                );
            }
            if antenna == AntennaId(1) {
                assert!(v4.after.is_some(), "antenna 1's next sample, a second on");
            }
        }
    }
}

/// The frame of the MSv2 at `path`'s `POINTING` directions.
fn pointing_frame(path: &Path) -> String {
    let ms = MeasurementSet::open(path).expect("ms");
    let table = ms.subtable(SubtableId::Pointing).expect("POINTING");
    match TableMeasDesc::reconstruct(table, "DIRECTION").map(|desc| desc.ref_desc().clone()) {
        Some(casa_measures::table_measures::MeasRefDesc::Fixed { refer }) => refer,
        other => panic!("DIRECTION's reference is {other:?}"),
    }
}

/// Edit the MSv2 at `path`'s `POINTING`: label its directions `frame`, and
/// add a copy of row 0 `later_s` later for each of `copies`.
fn edit_pointing(path: &Path, frame: Option<&str>, copies: &[f64]) {
    let mut ms = MeasurementSet::open(path).expect("ms");
    let table = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
    if let Some(frame) = frame {
        for column in ["DIRECTION", "TARGET"] {
            TableMeasDesc::new_fixed(column, MeasureType::Direction, frame)
                .write(table)
                .expect("frame");
        }
    }
    for later_s in copies {
        let mut copy = table.row_accessor().row(0).expect("row").clone();
        for column in ["TIME", "TIME_ORIGIN"] {
            let time = match copy.get(column) {
                Some(Value::Scalar(ScalarValue::Float64(time))) => *time,
                other => panic!("{column} is {other:?}"),
            };
            copy.upsert(column, Value::Scalar(ScalarValue::Float64(time + later_s)));
        }
        table.add_row(copy).expect("add");
    }
    ms.save().expect("save");
}

/// What the destination cannot hold of the pointing is found before
/// anything is written. Directions in a frame MSv4 names keep it both ways;
/// in one it does not name, the MSv4 conversion loses the pointing whole
/// (an MSv2 destination keeps it). A row at the antenna and time of another
/// is a loss into an MSv4, which holds one sample there, and kept into an
/// MSv2; rows beyond the partition's times and each antenna's nearest
/// either side are a counted loss; rows a read would refuse lose the
/// pointing whole. Partitions sharing an MSv2's rows write them once.
#[test]
fn pointing_the_destination_cannot_hold_is_reported_before_writing() {
    let root = tempfile::tempdir().expect("root");
    let variant = |name: &str| {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir).expect("dir");
        mosaic(&dir, 4).0
    };
    let losses = |path: &Path, to_v4: bool| {
        let out = path.with_extension(if to_v4 { "ps.zarr" } else { "copy.ms" });
        let report = if to_v4 {
            casa_mstransform::convert::to_msv4(path, &out, &conversion())
        } else {
            // The mosaic's OBSERVATION LOG, which an MSv2 written from the
            // catalogue does not carry.
            let mut accepting = conversion();
            accepting.accept.push(LossKind::Columns);
            casa_mstransform::convert::to_msv2(path, &out, &accepting)
        }
        .expect("convert");
        let pointing: Vec<String> = report
            .losses
            .iter()
            .filter_map(|loss| match loss {
                Loss::Table(table) if table.starts_with("POINTING") => Some(table.clone()),
                _ => None,
            })
            .collect();
        (out, pointing)
    };
    let columns = "POINTING INTERVAL, NAME, TARGET, TRACKING".to_string();

    let v2 = variant("azel");
    edit_pointing(&v2, Some("AZELGEO"), &[]);
    let (v4, lost) = losses(&v2, true);
    assert_eq!(lost, std::slice::from_ref(&columns));
    let (back, _) = losses(&v4, false);
    assert_eq!(pointing_frame(&back), "AZELGEO");
    assert_eq!(pointing_rows(&back).len(), pointing_rows(&v2).len());

    let v2 = variant("galactic");
    edit_pointing(&v2, Some("GALACTIC"), &[]);
    let (v4, lost) = losses(&v2, true);
    assert_eq!(
        lost,
        ["POINTING (directions in GALACTIC, which MSv4 does not name)"]
    );
    let dataset = std::fs::read_dir(&v4)
        .expect("datasets")
        .map(|entry| entry.expect("entry").path())
        .find(|path| path.join("zarr.json").is_file())
        .expect("a dataset");
    assert!(
        !dataset.join("pointing_xds").exists(),
        "no pointing written"
    );
    let (copy, lost) = losses(&v2, false);
    assert!(
        lost.is_empty(),
        "MSv2 copies now preserve all required POINTING columns: {lost:?}"
    );
    assert_eq!(pointing_frame(&copy), "GALACTIC");
    assert_eq!(pointing_rows(&copy).len(), pointing_rows(&v2).len());

    // Row 0 again at its time, and twice far before the observation: the
    // nearer of those is antenna 0's nearest sample before it.
    let v2 = variant("extra");
    edit_pointing(&v2, None, &[0.0, -1.0e5, -2.0e5]);
    let (_, lost) = losses(&v2, true);
    assert_eq!(
        lost,
        [
            columns,
            "POINTING rows at the antenna and time of an earlier one (1)".to_string(),
            "POINTING rows beyond every partition's times and each antenna's nearest either \
             side (1)"
                .to_string(),
        ]
    );
    let (copy, _) = losses(&v2, false);
    assert_eq!(pointing_rows(&copy).len(), pointing_rows(&v2).len());

    // A row whose times are not finite would refuse the reads, so the
    // pointing is lost whole.
    let v2 = variant("nan");
    edit_pointing(&v2, None, &[f64::NAN]);
    let (_, lost) = losses(&v2, true);
    assert_eq!(lost, ["POINTING (rows of non-finite times)"]);

    let dir = root.path().join("two");
    std::fs::create_dir(&dir).expect("dir");
    let v2 = two_windows(&dir);
    let (v4, _) = losses(&v2, true);
    let (back, _) = losses(&v4, false);
    assert_eq!(
        pointing_rows(&back).len(),
        pointing_rows(&v2).len(),
        "written once"
    );
    let (copy, _) = losses(&v2, false);
    assert_eq!(
        pointing_rows(&copy).len(),
        pointing_rows(&v2).len(),
        "each antenna read once"
    );
}

/// An antenna can be missing from the pointing grid, but two columns
/// naming it cannot be resolved by taking the first one.
#[test]
fn a_repeated_pointing_antenna_is_invalid_even_when_losses_are_accepted() {
    use std::sync::Arc;
    use zarrs::array::Array;
    use zarrs::filesystem::FilesystemStore;

    let root = tempfile::tempdir().expect("root");
    let (_, source) = mosaic(root.path(), 4);
    let store = Arc::new(FilesystemStore::new(&source).expect("store"));
    let names = Array::open(store, "/mosaic_0/pointing_xds/antenna_name").expect("names");
    let mut labels: Vec<Vec<char>> = names
        .retrieve_array_subset(&names.subset_all())
        .expect("read");
    labels[2] = labels[0].clone();
    names
        .store_array_subset(&names.subset_all(), labels.as_slice())
        .expect("duplicate");

    let copy = root.path().join("copy.ps.zarr");
    let error = casa_mstransform::convert::to_msv4(&source, &copy, &conversion())
        .expect_err("ambiguous pointing");
    assert!(matches!(error, ObservationError::InvalidStore { reason }
        if reason.contains("pointing_xds/antenna_name")));
    assert!(!copy.exists());
}

/// Repeated times on the MSv4 grid lose a sample only when the same
/// antenna supplies a beam twice. MSv2 can keep every sample.
#[test]
fn msv4_rewrite_reports_repeated_pointing_per_antenna() {
    use casa_mstransform::convert::{to_msv2, to_msv4};
    use std::sync::Arc;
    use zarrs::array::Array;
    use zarrs::filesystem::FilesystemStore;

    let root = tempfile::tempdir().expect("root");
    let (_, source) = mosaic(root.path(), 4);
    let store = Arc::new(FilesystemStore::new(&source).expect("store"));
    let write = |name: &str, shape, values: &[f64]| {
        let path = format!("/mosaic_0/pointing_xds/{name}");
        let mut array = Array::open(store.clone(), &path).expect("open");
        array
            .set_shape(shape)
            .expect("shape")
            .store_metadata()
            .expect("metadata");
        array
            .store_array_subset(&array.subset_all(), values)
            .expect("samples");
    };
    write("time_pointing", vec![3], &[1.5e9; 3]);
    // At first, each antenna occurs just once across the three rows.
    let mut directions = [[f64::NAN; 2]; 9];
    for index in [0, 4, 8] {
        directions[index] = [1.23, -0.45];
    }
    let mut strict = conversion();
    strict.accept.clear();
    write("POINTING_BEAM", vec![3, 3, 2], directions.as_flattened());
    let split = root.path().join("split.ps.zarr");
    assert!(
        to_msv4(&source, &split, &strict)
            .expect("disjoint")
            .losses
            .is_empty()
    );

    // Two later samples for antenna 0 and one for antenna 1.
    for index in [3, 6, 7] {
        directions[index] = [1.21, -0.43];
    }
    write("POINTING_BEAM", vec![3, 3, 2], directions.as_flattened());
    let copy = root.path().join("copy.ps.zarr");
    let loss = "POINTING rows at the antenna and time of an earlier one (3)";
    let error = to_msv4(&source, &copy, &strict).expect_err("unaccepted samples");
    assert!(error.to_string().contains(loss), "{error}");
    assert!(!copy.exists());
    let report = to_msv4(&source, &copy, &conversion()).expect("accepted");
    assert_eq!(report.losses, [Loss::Table(loss.into())]);
    let opened = open(&copy, &OpenOptions::default()).expect("copy");
    let kept = series_over(opened.as_ref(), f64::MIN..=f64::MAX);
    assert_eq!(kept.antennas.len(), 3);
    for samples in kept.antennas.values() {
        assert_eq!(samples.times_s(), &[1.5e9]);
        assert_eq!(samples.direction_at(0, 1.5e9), [1.23, -0.45]);
    }

    let back = root.path().join("back.ms");
    to_msv2(&source, &back, &conversion()).expect("back");
    assert_eq!(pointing_rows(&back).len(), 6);
}

/// A pointing polynomial in time is evaluated at the query time on the
/// MSv2, about its `TIME_ORIGIN`. MSv4 holds one term (XRADIO defines no
/// origin for more), so the conversion keeps each row's direction at its own
/// time and reports the terms as a loss; converting back writes rows of
/// `NUM_POLY` 0 at those directions.
#[test]
fn pointing_polynomials_keep_each_rows_direction_at_its_time_in_msv4() {
    let root = tempfile::tempdir().expect("root");
    let source = root.path().join("source");
    std::fs::create_dir(&source).expect("dir");
    let (v2, _) = mosaic(&source, 4);
    rate_terms(&v2);
    let rows = {
        let ms = MeasurementSet::open(&v2).expect("ms");
        let pointing = ms.pointing().expect("POINTING");
        (0..pointing.row_count())
            .map(|row| {
                (
                    pointing.i32(row, "ANTENNA_ID").expect("antenna"),
                    pointing.f64(row, "TIME").expect("TIME"),
                    pointing.f64(row, "TIME_ORIGIN").expect("TIME_ORIGIN"),
                    match pointing.array(row, "DIRECTION").expect("DIRECTION") {
                        casa_core::ArrayValue::Float64(values) => values.clone(),
                        other => panic!("DIRECTION is {other:?}"),
                    },
                )
            })
            .collect::<Vec<_>>()
    };
    // Row `antenna, time`'s direction at `at`.
    let direction = |antenna: u32, time: f64, at: f64| {
        let (_, _, origin, terms) = rows
            .iter()
            .find(|(id, row_time, _, _)| {
                *id == i32::try_from(antenna).expect("id") && *row_time == time
            })
            .expect("its row");
        let since = at - origin;
        [1e-6 * since + terms[[0, 0]], -2e-6 * since + terms[[1, 0]]]
    };
    let msv2 = open(&v2, &OpenOptions::default()).expect("msv2");
    let from_v2 = series(msv2.as_ref());
    assert_eq!(from_v2.terms, 2);
    let v4 = root.path().join("rates.ps.zarr");
    let report = casa_mstransform::convert::to_msv4(&v2, &v4, &conversion()).expect("to msv4");
    assert!(report.losses.contains(&Loss::Table(
        "POINTING polynomial terms (each row's direction at its own time is kept)".to_string()
    )));
    let from_v4 = series(open(&v4, &OpenOptions::default()).expect("msv4").as_ref());
    assert_eq!(from_v4.terms, 1);
    let back = root.path().join("rates-back.ms");
    casa_mstransform::convert::to_msv2(&v4, &back, &conversion()).expect("to msv2");
    let again = series(open(&back, &OpenOptions::default()).expect("back").as_ref());
    assert_eq!(again.terms, 1);
    let unix = |mjd_s: f64| mjd_s - 40_587.0 * 86_400.0;
    let grid = msv2.grid(PartitionId(0), "base").expect("grid");
    for antenna in 0..3_u32 {
        for time in grid.times_s.iter().map(|time| time + 2.5) {
            let before = from_v2
                .bracket(AntennaId(antenna), time)
                .expect("v2")
                .before
                .expect("a sample before");
            assert_eq!(
                before.direction_rad,
                direction(antenna, before.time_s, time)
            );
            let at_its_time = direction(antenna, before.time_s, before.time_s);
            let on_v4 = from_v4.bracket(AntennaId(antenna), unix(time)).expect("v4");
            let on_back = again.bracket(AntennaId(antenna), time).expect("back");
            for kept in [on_v4.before, on_back.before] {
                assert_eq!(kept.expect("a sample before").direction_rad, at_its_time);
            }
        }
    }
}

fn conversion() -> casa_mstransform::convert::ConversionOptions {
    casa_mstransform::convert::ConversionOptions {
        data_groups: None,
        accept: vec![LossKind::Sigma, LossKind::Tables, LossKind::Defaulted],
        batch_bytes: 1 << 20,
        workers: 1,
        chunks: [4, 0, 0, 0],
        codec: casa_ms::observation_io::Msv4Codec::None,
        padding: casa_mstransform::convert::PaddingRows::Flagged,
        creator: "casa-rs".to_string(),
        creation_date: "2026-10-27T00:00:00+00:00".to_string(),
    }
}

/// A two-window simulation of three antennas. The simulator writes each
/// antenna's `FEED` row for window 0 only (#943).
fn two_windows(root: &Path) -> std::path::PathBuf {
    let mut request = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
        root.join("unused.fits"),
        root.join("two.ms"),
        vec![
            casa_simulation::synthetic::Antenna::vla(
                "VLA01",
                "N01",
                [-1_601_185.4, -5_041_977.5, 3_554_875.9],
            ),
            casa_simulation::synthetic::Antenna::vla(
                "VLA02",
                "N02",
                [-1_601_085.4, -5_041_977.5, 3_554_875.9],
            ),
            casa_simulation::synthetic::Antenna::vla(
                "VLA03",
                "N03",
                [-1_601_185.4, -5_041_877.5, 3_554_875.9],
            ),
        ],
    );
    request.predict_model = false;
    request.duration_seconds = 40.0;
    request.integration_seconds = 10.0;
    request.spectral_windows = [44.0e9, 45.0e9]
        .iter()
        .enumerate()
        .map(|(index, start)| casa_simulation::synthetic::SpectralSetup {
            name: format!("band{index}"),
            start_frequency_hz: *start,
            channel_width_hz: 2.0e6,
            channel_count: 4,
        })
        .collect();
    casa_simulation::synthetic::generate_unflagged(&request).expect("simulate");
    // This fixture starts with window-0-only receptors; Simulator writes
    // valid wildcard FEED rows, so state the test's intended coverage.
    edit_feed(&request.output_ms, Some(0), &[]);
    // Separate observe calls for the windows create identical pointing rows.
    // This conversion fixture specifies one sample per antenna and time.
    let mut seen = std::collections::BTreeSet::new();
    let duplicate: Vec<_> = pointing_rows(&request.output_ms)
        .iter()
        .enumerate()
        .filter_map(|(index, row)| {
            (!seen.insert((row.antenna, row.time_s.to_bits()))).then_some(index)
        })
        .collect();
    let mut ms = MeasurementSet::open(&request.output_ms).unwrap();
    ms.subtable_mut(SubtableId::Pointing)
        .unwrap()
        .remove_rows(&duplicate)
        .unwrap();
    ms.save().unwrap();
    request.output_ms
}

/// Edit the MSv2's `FEED`: give every row window `every` when set, then
/// add a copy of each row `(row, window, angle, later_s)` names, in window
/// `window` with receptor angles `angle`, `later_s` after it.
fn edit_feed(path: &Path, every: Option<i32>, copies: &[(usize, i32, f64, f64)]) {
    let mut ms = MeasurementSet::open(path).expect("ms");
    if let Some(window) = every {
        let mut feed = ms.feed_mut().expect("FEED");
        for row in 0..feed.row_count() {
            feed.set_i32(row, "SPECTRAL_WINDOW_ID", window)
                .expect("window");
        }
    }
    let feed = ms.subtable_mut(SubtableId::Feed).expect("FEED");
    for (row, window, angle, later_s) in copies {
        let mut copy = feed.row_accessor().row(*row).expect("row").clone();
        let time = match copy.get("TIME") {
            Some(Value::Scalar(ScalarValue::Float64(time))) => *time,
            other => panic!("TIME is {other:?}"),
        };
        copy.upsert(
            "SPECTRAL_WINDOW_ID",
            Value::Scalar(ScalarValue::Int32(*window)),
        );
        copy.upsert("TIME", Value::Scalar(ScalarValue::Float64(time + later_s)));
        copy.upsert(
            "RECEPTOR_ANGLE",
            Value::Array(casa_core::ArrayValue::Float64(
                ndarray::arr1(&[*angle, *angle]).into_dyn(),
            )),
        );
        feed.add_row(copy).expect("add");
    }
    ms.save().expect("save");
}

/// Each partition's receptor angles, by antenna.
fn angles(observation: &dyn casa_observation::Observation) -> Vec<Vec<f64>> {
    observation
        .catalogue()
        .partitions
        .iter()
        .map(|entry| {
            entry
                .receptors
                .values()
                .flat_map(|own| own.angles.iter().map(|angle| angle.value()))
                .collect()
        })
        .collect()
}

/// The (antenna, window) of every `FEED` row of the MSv2 at `path`, sorted.
fn feed_rows(path: &Path) -> Vec<(i32, i32)> {
    let ms = MeasurementSet::open(path).expect("ms");
    let feed = ms.feed().expect("FEED");
    let mut rows: Vec<(i32, i32)> = (0..feed.row_count())
        .map(|row| {
            (
                feed.i32(row, "ANTENNA_ID").expect("antenna"),
                feed.i32(row, "SPECTRAL_WINDOW_ID").expect("window"),
            )
        })
        .collect();
    rows.sort_unstable();
    rows
}

/// Each partition states its antennas' receptors in its own window: an
/// antenna and feed's rows in that window, else its rows for every window
/// (-1), as the MeasurementSet definition gives them (casacore's `MSIter`
/// and XRADIO's converter ignore rows for every window beside rows that
/// name a window). A conversion carries them both ways; where one
/// antenna's windows differ, the MSv2 written has a row per window for
/// every antenna and none for every window, which casacore and XRADIO
/// read alike. Of rows of one antenna, feed and window that differ in
/// time, the last is taken, as casacore's `MSIter` takes it, and a
/// conversion reports the others as lost.
#[test]
fn receptors_are_each_partitions_own() {
    let root = tempfile::tempdir().expect("root");
    let variant = |name: &str| {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir).expect("dir");
        two_windows(&dir)
    };
    // Window 1 rows: antenna 0's angle differs from window 0's, the
    // others' agree.
    let v2 = variant("mixed");
    edit_feed(
        &v2,
        None,
        &[(0, 1, 0.25, 0.0), (1, 1, 0.0, 0.0), (2, 1, 0.0, 0.0)],
    );
    let msv2 = open(&v2, &OpenOptions::default()).expect("msv2");
    let mixed = [vec![0.0; 6], vec![0.25, 0.25, 0.0, 0.0, 0.0, 0.0]];
    assert_eq!(angles(msv2.as_ref()), mixed);
    let v4 = root.path().join("two.ps.zarr");
    casa_mstransform::convert::to_msv4(&v2, &v4, &conversion()).expect("to msv4");
    let msv4 = open(&v4, &OpenOptions::default()).expect("msv4");
    assert_eq!(angles(msv4.as_ref()), mixed);
    let back = root.path().join("back.ms");
    casa_mstransform::convert::to_msv2(&v4, &back, &conversion()).expect("to msv2");
    let again = open(&back, &OpenOptions::default()).expect("back");
    assert_eq!(angles(again.as_ref()), mixed);
    assert_eq!(
        feed_rows(&back),
        [(0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1)],
        "a row per window for every antenna, none for every window"
    );

    // Rows for every window serve both; a window-1 row beside them serves
    // its antenna in window 1, and they still serve the rest (casacore's
    // MSIter and XRADIO would ignore them in both windows). A conversion
    // carries that both ways, written back as a row per window.
    let v2 = variant("every");
    edit_feed(&v2, Some(-1), &[]);
    let every = open(&v2, &OpenOptions::default()).expect("every");
    assert_eq!(angles(every.as_ref()), [vec![0.0; 6], vec![0.0; 6]]);
    let v2 = variant("override");
    edit_feed(&v2, Some(-1), &[(0, 1, 0.25, 0.0)]);
    let overridden = open(&v2, &OpenOptions::default()).expect("override");
    assert_eq!(angles(overridden.as_ref()), mixed);
    let v4 = root.path().join("override.ps.zarr");
    casa_mstransform::convert::to_msv4(&v2, &v4, &conversion()).expect("to msv4");
    let back = root.path().join("override.ms");
    casa_mstransform::convert::to_msv2(&v4, &back, &conversion()).expect("to msv2");
    let again = open(&back, &OpenOptions::default()).expect("back");
    assert_eq!(angles(again.as_ref()), mixed);
    assert_eq!(
        feed_rows(&back),
        [(0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1)]
    );

    // Antenna 0's window-0 receptors change 10 s later: the later row,
    // last in the table, is the one read; a conversion refuses the change
    // until columns are accepted, then carries that row and reports it.
    let v2 = variant("varying");
    edit_feed(&v2, None, &[(0, 0, 0.5, 10.0)]);
    let varying = open(&v2, &OpenOptions::default()).expect("varying");
    let last = [vec![0.5, 0.5, 0.0, 0.0, 0.0, 0.0], vec![]];
    assert_eq!(angles(varying.as_ref()), last);
    let v4 = root.path().join("varying.ps.zarr");
    let refused = casa_mstransform::convert::to_msv4(&v2, &v4, &conversion());
    assert!(
        matches!(&refused, Err(ObservationError::InvalidRequest { reason }) if reason.contains("FEED")),
        "{refused:?}"
    );
    let mut accepting = conversion();
    accepting.accept.push(LossKind::Columns);
    let report = casa_mstransform::convert::to_msv4(&v2, &v4, &accepting).expect("to msv4");
    assert!(
        report.losses.iter().any(|loss| matches!(
            loss,
            Loss::Column(column) if column.starts_with("FEED receptors' time dependence")
        )),
        "{:?}",
        report.losses
    );
    let converted = open(&v4, &OpenOptions::default()).expect("msv4");
    assert_eq!(angles(converted.as_ref()), last);

    // Table order, not time, decides: a row 10 s earlier but last in the
    // table is still the one read, as casacore's MSIter reads it.
    let v2 = variant("earlier");
    edit_feed(&v2, None, &[(0, 0, 0.5, -10.0)]);
    let earlier = open(&v2, &OpenOptions::default()).expect("earlier");
    assert_eq!(angles(earlier.as_ref()), last);

    // An antenna's rows for every window are not read where it has a row
    // in every window, so their changing in time is no loss.
    let v2 = variant("unread");
    edit_feed(
        &v2,
        None,
        &[
            (0, 1, 0.0, 0.0),
            (1, 1, 0.0, 0.0),
            (2, 1, 0.0, 0.0),
            (0, -1, 0.5, 0.0),
            (0, -1, 0.75, 10.0),
        ],
    );
    let unread = open(&v2, &OpenOptions::default()).expect("unread");
    assert_eq!(angles(unread.as_ref()), [vec![0.0; 6], vec![0.0; 6]]);
    let v4 = root.path().join("unread.ps.zarr");
    casa_mstransform::convert::to_msv4(&v2, &v4, &conversion()).expect("no FEED loss to accept");

    // Where they serve a window without rows of its own they are read, the
    // last taken, and their changing in time is a loss.
    let v2 = variant("read");
    edit_feed(
        &v2,
        None,
        &[
            (0, -1, 0.0, 0.0),
            (1, -1, 0.0, 0.0),
            (2, -1, 0.0, 0.0),
            (0, -1, 0.75, 10.0),
        ],
    );
    let read = open(&v2, &OpenOptions::default()).expect("read");
    let served = [vec![0.0; 6], vec![0.75, 0.75, 0.0, 0.0, 0.0, 0.0]];
    assert_eq!(angles(read.as_ref()), served);
    let v4 = root.path().join("read.ps.zarr");
    let refused = casa_mstransform::convert::to_msv4(&v2, &v4, &conversion());
    assert!(
        matches!(&refused, Err(ObservationError::InvalidRequest { reason }) if reason.contains("FEED")),
        "{refused:?}"
    );
    casa_mstransform::convert::to_msv4(&v2, &v4, &accepting).expect("to msv4");
    let converted = open(&v4, &OpenOptions::default()).expect("msv4");
    assert_eq!(angles(converted.as_ref()), served);
}

/// #937: a store says whether it holds any pointing at all, whatever the
/// request's times, so that a single-dish gridder can tell a store without
/// pointing, which CASA images at the FIELD phase centre (`havePointings`),
/// from an acquisition no sample covers, which it does not grid. Shown for
/// usable samples, times outside the coverage, an emptied `POINTING`, an
/// MSv4 with `pointing_xds` and one without.
#[test]
fn a_store_says_whether_it_holds_pointing_whatever_the_times() {
    let root = tempfile::tempdir().expect("root");
    let (v2, v4) = mosaic(root.path(), 4);
    {
        let msv2 = open(&v2, &OpenOptions::default()).expect("msv2");
        let usable = series(msv2.as_ref());
        assert!(usable.store_has_pointing && !usable.antennas.is_empty());
        assert!(series_over(msv2.as_ref(), 1.0e12..=1.0e12 + 1.0).store_has_pointing);
        let msv4 = open(&v4, &OpenOptions::default()).expect("msv4");
        assert!(series(msv4.as_ref()).store_has_pointing);
    }
    {
        let mut ms = MeasurementSet::open(&v2).expect("ms");
        let pointing = ms.subtable_mut(SubtableId::Pointing).expect("POINTING");
        let rows: Vec<usize> = (0..pointing.row_count()).collect();
        pointing.remove_rows(&rows).expect("empty POINTING");
        ms.save().expect("save");
    }
    let emptied = open(&v2, &OpenOptions::default()).expect("msv2");
    let empty = series(emptied.as_ref());
    assert!(!empty.store_has_pointing && empty.antennas.is_empty());
    let trial = super::fixture(root.path(), "ms_trial.ps.zarr");
    let without = open(&trial, &OpenOptions::default()).expect("msv4");
    assert!(
        !series(without.as_ref()).store_has_pointing,
        "no pointing_xds"
    );
}

/// casacore's `phaseDirMeas(field)` at no time, which CASA's `tclean`
/// centres an image on when its phase centre is left empty (#987): for a
/// field that follows an ephemeris, the body's geocentric direction at the
/// FIELD row's `TIME`, read from the samples the boundary carries, offset
/// by `PHASE_DIR` in the ephemeris's frame; nothing for a fixed field.
#[test]
fn a_moving_field_at_no_time_is_its_body_at_the_field_time() {
    let root = tempfile::tempdir().expect("root");
    let (v2, _) = mosaic(root.path(), 4);
    super::follow_ephemerides(&v2, &[0, -1, -1]);
    let field_time_mjd = 59_000.25;
    let mut ms = MeasurementSet::open(&v2).expect("ms");
    ms.subtable_mut(SubtableId::Field)
        .expect("FIELD")
        .fill_column_range(
            "TIME",
            casa_tables::RowRange::new(0, 1),
            Value::Scalar(ScalarValue::Float64(field_time_mjd * 86_400.0)),
        )
        .expect("the field's time");
    ms.save().expect("save");
    drop(ms);

    let observation = open(&v2, &OpenOptions::default()).expect("v2 with an ephemeris");
    let moving = &observation.catalogue().fields[0];
    let series = moving
        .ephemeris
        .as_ref()
        .expect("field 0 follows the comet");
    let sample = series
        .sample(field_time_mjd)
        .expect("the comet at the field's time");
    let expected = casa_core::measures::ephemeris::offset_true_angle(
        &casa_core::measures::direction::MDirection::from_cosines(
            sample.position_m,
            series.frame(),
        ),
        <[f64; 2]>::from(moving.phase_centre.as_angles()),
    )
    .expect("the offset direction");

    let ms = MeasurementSet::open(&v2).expect("ms");
    let engine = casa_ms::derived::engine::MsCalEngine::with_measures(
        &ms,
        casa_test_support::deterministic_measures_provider(),
    )
    .and_then(|engine| engine.with_field_ephemerides(&ms))
    .expect("an engine");
    let at_no_time = |field| {
        engine
            // The MeasurementSet states each field's TIME, so no fallback
            // time is read.
            .moving_field_reference_direction(field, f64::NAN)
            .expect("a direction")
    };
    let actual = at_no_time(0).expect("field 0 moves");
    assert_eq!(actual.refer(), DirectionRef::ICRS);
    assert_eq!(actual.refer(), expected.refer());
    let [actual, expected] = [actual.cosines(), expected.cosines()];
    for axis in 0..3 {
        assert!(
            (actual[axis] - expected[axis]).abs() <= 1.0e-15,
            "axis {axis}: {} against {}",
            actual[axis],
            expected[axis]
        );
    }
    assert!(at_no_time(1).is_none(), "a fixed field has its PHASE_DIR");
}

/// A field that follows an ephemeris carries it (#942): the table its
/// `EPHEMERIS_ID` names, read once however many fields share it and equal
/// to the samples a phase centre naming the table reads from it, while its
/// phase centre keeps `PHASE_DIR`'s angles, the offset from the body. The catalogue
/// counts each shared ephemeris once. An `EPHEMERIS_ID` whose table is
/// missing refuses opening.
#[test]
fn fields_carry_the_ephemerides_they_follow() {
    let root = tempfile::tempdir().expect("root");
    let (v2, _) = mosaic(root.path(), 4);
    let stated = open(&v2, &OpenOptions::default())
        .expect("v2")
        .catalogue()
        .fields
        .clone();
    super::follow_ephemerides(&v2, &[0, 0, -1]);
    let observation = open(&v2, &OpenOptions::default()).expect("v2 with ephemerides");
    let catalogue = observation.catalogue();
    let table = v2.join("FIELD").join("EPHEM0_COMET0.tab");
    let reading =
        casa_ms::PhaseCentreEphemeris::external(&table, casa_ms::EphemerisBudget::new(1 << 20))
            .expect("the phase-centre reading");
    let expected = reading.external_series().expect("a table");
    let [first, second, fixed] = &catalogue.fields[..] else {
        panic!("three fields");
    };
    let (first_ephemeris, second_ephemeris) = (
        first.ephemeris.as_ref().expect("field 0 follows the comet"),
        second
            .ephemeris
            .as_ref()
            .expect("field 1 follows the comet"),
    );
    assert_eq!(**first_ephemeris, **expected);
    assert!(std::sync::Arc::ptr_eq(first_ephemeris, second_ephemeris));
    assert!(fixed.ephemeris.is_none());
    for (field, stated) in catalogue.fields.iter().zip(&stated) {
        assert_eq!(
            field.phase_centre.as_angles(),
            stated.phase_centre.as_angles()
        );
    }
    assert_eq!(
        catalogue.ephemeris_bytes(),
        2 * size_of::<usize>()
            + size_of::<casa_observation::FieldEphemeris>()
            + expected.held_bytes()
    );
    drop(observation);

    std::fs::remove_dir_all(&table).expect("remove the table");
    assert!(matches!(
        open(&v2, &OpenOptions::default()).err(),
        Some(ObservationError::InvalidStore { reason }) if reason.contains("ephemeris")
    ));

    // Today's imaging engine keeps casacore's leniency: it refuses
    // only the direction of a field whose table cannot be read.
    let ms = MeasurementSet::open(&v2).expect("ms");
    let engine = casa_ms::derived::engine::MsCalEngine::with_measures(
        &ms,
        casa_test_support::deterministic_measures_provider(),
    )
    .and_then(|engine| engine.with_field_ephemerides(&ms))
    .expect("an engine over a table it cannot read");
    let time_s = 59_000.25 * 86_400.0;
    assert!(engine.field_moves(0) && engine.field_moves(1) && !engine.field_moves(2));
    let refused = engine.observation_direction_j2000(time_s, 0).err();
    assert!(
        refused
            .as_ref()
            .is_some_and(|error| error.to_string().contains("cannot be read")),
        "{refused:?}"
    );
    engine
        .observation_direction_j2000(time_s, 2)
        .expect("the fixed field's direction");
}

/// Whether two directions are the same, bit for bit, and in one frame.
fn same_direction(
    a: &casa_core::measures::direction::MDirection,
    b: &casa_core::measures::direction::MDirection,
) -> bool {
    a.refer() == b.refer()
        && a.cosines()
            .iter()
            .zip(b.cosines())
            .all(|(a, b)| a.to_bits() == b.to_bits())
}

/// The largest angle between two J2000 directions, radians.
fn separation(
    a: &casa_core::measures::direction::MDirection,
    b: &casa_core::measures::direction::MDirection,
) -> f64 {
    let [a, b] = [a.cosines(), b.cosines()];
    let dot: f64 = a.iter().zip(b).map(|(a, b)| a * b).sum();
    let cross = [
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    ];
    cross.iter().map(|c| c * c).sum::<f64>().sqrt().atan2(dot)
}

/// The engine compile builds from an observation's catalogue is the one it
/// built from the MeasurementSet's subtables, field ephemerides attached:
/// the same antennas, observatory, time scale, field directions, motions
/// and reference epochs, so the same directions, frames and parallactic
/// angles at every time. Bit for bit for the MeasurementSet's catalogue,
/// fields in a frame that needs `FIELD.TIME` to convert and a field that
/// follows an ephemeris among them; to 1e-12 rad for its MSv4 conversion.
#[test]
fn the_catalogue_engine_is_the_measurement_set_engine() {
    use casa_ms::derived::engine::MsCalEngine;
    let root = tempfile::tempdir().expect("root");
    let variant = |name: &str| {
        let dir = root.path().join(name);
        std::fs::create_dir(&dir).expect("dir");
        mosaic(&dir, 4)
    };
    let measures = casa_test_support::deterministic_measures_provider;
    let engines = |path: &Path| {
        let ms = MeasurementSet::open(path).expect("ms");
        let from_ms = MsCalEngine::with_measures(&ms, measures())
            .and_then(|engine| engine.with_field_ephemerides(&ms))
            .expect("the MeasurementSet's engine");
        let observation = open(path, &OpenOptions::default()).expect("the observation");
        let from_catalogue = MsCalEngine::from_catalogue(observation.catalogue(), measures())
            .expect("the catalogue's engine");
        (from_ms, from_catalogue)
    };
    let times = [59_000.25 * 86_400.0, 59_000.25 * 86_400.0 + 60.0];

    let (icrs, _) = variant("icrs");
    variable_phase_references(&icrs, |_| DirectionRef::ICRS);
    let (moving, _) = variant("moving");
    super::follow_ephemerides(&moving, &[0, -1, -1]);
    for path in [&icrs, &moving] {
        let (from_ms, from_catalogue) = engines(path);
        assert_eq!(from_ms.num_antennas(), from_catalogue.num_antennas());
        assert_eq!(from_ms.num_fields(), from_catalogue.num_fields());
        assert_eq!(from_ms.time_reference(), from_catalogue.time_reference());
        assert_eq!(
            from_ms.observatory_position().values(),
            from_catalogue.observatory_position().values()
        );
        for field in 0..from_ms.num_fields() {
            assert_eq!(
                from_ms.field_moves(field),
                from_catalogue.field_moves(field)
            );
            assert!(same_direction(
                from_ms.field_direction_j2000(field).expect("ms"),
                from_catalogue
                    .field_direction_j2000(field)
                    .expect("catalogue"),
            ));
            let reference = |engine: &MsCalEngine| {
                engine
                    .moving_field_reference_direction(field, f64::NAN)
                    .expect("the reference direction")
            };
            match (reference(&from_ms), reference(&from_catalogue)) {
                (None, None) => {}
                (Some(a), Some(b)) => assert!(same_direction(&a, &b), "field {field}"),
                other => panic!("field {field}: {other:?}"),
            }
            for time in times {
                assert!(same_direction(
                    &from_ms
                        .observation_direction_j2000(time, field)
                        .expect("ms"),
                    &from_catalogue
                        .observation_direction_j2000(time, field)
                        .expect("catalogue"),
                ));
                for antenna in 0..from_ms.num_antennas() {
                    assert_eq!(
                        from_ms
                            .parallactic_angle(time, field, antenna)
                            .expect("ms")
                            .to_bits(),
                        from_catalogue
                            .parallactic_angle(time, field, antenna)
                            .expect("catalogue")
                            .to_bits(),
                    );
                }
            }
        }
    }

    // The conversion of a MeasurementSet of J2000 fields, none moving.
    let (plain, v4) = variant("plain");
    let (original, _) = engines(&plain);
    let msv4 = open(&v4, &OpenOptions::default()).expect("msv4");
    let converted = MsCalEngine::from_catalogue(msv4.catalogue(), measures()).expect("msv4");
    assert_eq!(original.num_fields(), converted.num_fields());
    assert_eq!(
        original.observatory_position().values(),
        converted.observatory_position().values()
    );
    for field in 0..converted.num_fields() {
        assert!(!converted.field_moves(field));
        let difference = separation(
            original.field_direction_j2000(field).expect("ms"),
            converted.field_direction_j2000(field).expect("msv4"),
        );
        assert!(difference <= 1.0e-12, "field {field}: {difference:e} rad");
    }
}
