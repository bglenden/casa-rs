// SPDX-License-Identifier: LGPL-3.0-or-later
//! MSv2 and MSv4 trial fixtures and sample comparisons for reader and converter tests.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{Msv2Observation, Msv4Observation, OpenOptions};
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, Grouping, Observation,
    ObservationError, PartitionId, ReadEvent, Roles, TimeSelection, Traversal, WeightRequest,
};
use flate2::read::GzDecoder;
use num_complex::Complex32;
use tar::Archive;

/// Unpack fixture `name` (`ms_trial.ms`, `ms_trial.ps.zarr` or the
/// ephemeris fixtures, `ms_trial_ephemeris*`).
pub(crate) fn fixture(root: &Path, name: &str) -> PathBuf {
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures/ms_trial")
        .join(format!("{name}.tgz"));
    Archive::new(GzDecoder::new(File::open(archive).expect("fixture")))
        .unpack(root)
        .expect("unpack");
    root.join(name)
}

/// Relabel the MSv2 fixture at `path`'s twelve times as scans 1, 2 and 3
/// of four times each (ten rows per time, in time order), so that
/// partitioning by scan splits it in three.
pub(crate) fn three_scans(path: &Path) {
    let mut ms = casa_ms::MeasurementSet::open(path).expect("ms");
    for (scan, rows) in [(2, 40..80), (3, 80..120)] {
        ms.main_table_mut()
            .fill_column_range(
                "SCAN_NUMBER",
                casa_tables::RowRange::new(rows.start, rows.end),
                casa_core::Value::Scalar(casa_core::ScalarValue::Int32(scan)),
            )
            .expect("scan");
    }
    ms.save().expect("save");
}

/// Put half the times of the MSv2 at `path` in a second observation.
pub(crate) fn split_sessions(path: &Path, early: bool) {
    let mut ms = casa_ms::MeasurementSet::open(path).expect("ms");
    let rows = ms.main_table().row_count();
    let times: Vec<f64> = (0..rows)
        .map(|row| {
            match ms
                .main_table()
                .cell_accessor(row, "TIME")
                .and_then(|cell| cell.scalar())
            {
                Ok(casa_core::ScalarValue::Float64(time)) => *time,
                other => panic!("TIME of row {row}: {other:?}"),
            }
        })
        .collect();
    let middle = 0.5
        * (times.iter().copied().fold(f64::INFINITY, f64::min)
            + times.iter().copied().fold(f64::NEG_INFINITY, f64::max));
    for (row, time) in times.iter().enumerate() {
        if (*time > middle) != early {
            ms.main_table_mut()
                .cell_accessor_mut(row, "OBSERVATION_ID")
                .and_then(|mut cell| {
                    cell.set(casa_core::Value::Scalar(casa_core::ScalarValue::Int32(1)))
                })
                .expect("second session");
        }
    }
    let string_array = |values: &[&str]| {
        casa_core::Value::Array(casa_core::ArrayValue::String(
            ndarray::ArrayD::from_shape_vec(
                vec![values.len()],
                values.iter().map(ToString::to_string).collect(),
            )
            .expect("shape"),
        ))
    };
    let scalar = |value: casa_core::ScalarValue| casa_core::Value::Scalar(value);
    let session = casa_core::RecordValue::new(vec![
        casa_core::RecordField::new("FLAG_ROW", scalar(casa_core::ScalarValue::Bool(false))),
        casa_core::RecordField::new("LOG", string_array(&[])),
        casa_core::RecordField::new(
            "OBSERVER",
            scalar(casa_core::ScalarValue::String("second".to_string())),
        ),
        casa_core::RecordField::new(
            "PROJECT",
            scalar(casa_core::ScalarValue::String("trial".to_string())),
        ),
        casa_core::RecordField::new("RELEASE_DATE", scalar(casa_core::ScalarValue::Float64(0.0))),
        casa_core::RecordField::new("SCHEDULE", string_array(&[])),
        casa_core::RecordField::new(
            "SCHEDULE_TYPE",
            scalar(casa_core::ScalarValue::String(String::new())),
        ),
        casa_core::RecordField::new(
            "TELESCOPE_NAME",
            scalar(casa_core::ScalarValue::String("VLA".to_string())),
        ),
        casa_core::RecordField::new(
            "TIME_RANGE",
            casa_core::Value::Array(casa_core::ArrayValue::Float64(
                ndarray::ArrayD::from_shape_vec(vec![2], vec![middle, middle]).expect("shape"),
            )),
        ),
    ]);
    ms.subtable_mut(casa_ms::SubtableId::Observation)
        .expect("OBSERVATION")
        .add_row(session)
        .expect("a second session");
    ms.save().expect("save");
}

/// Every sample of the partition and group with the requested weight policy.
pub(crate) fn read_weighted(
    path: &Path,
    id: PartitionId,
    group: &str,
    weights: WeightRequest,
) -> BTreeMap<Key, Sample> {
    let observation = casa_ms::observation_io::open(path, &OpenOptions::default()).expect("open");
    let channels = observation.catalogue().partition(id).frequencies_hz.len();
    let request = AccessRequest {
        partitions: vec![id],
        data_group: group.to_string(),
        weights,
        ..request(0..channels, usize::MAX)
    };
    samples(
        &mut observation.bind_read(&request).expect("bind"),
        observation.catalogue(),
    )
    .expect("read")
}

/// Every acquisition of `group` in partition `id`: the samples that are not
/// padding (a NaN weight).
pub(crate) fn acquisitions(path: &Path, id: PartitionId, group: &str) -> BTreeMap<Key, Sample> {
    read_weighted(path, id, group, WeightRequest::Stored)
        .into_iter()
        .filter(|(_, sample)| !sample.weights.iter().all(|weight| weight.is_nan()))
        .collect()
}

/// MAIN's row count and `SIGMA`, `WEIGHT` of the MSv2 at `path`.
pub(crate) fn rows_and_sigmas(path: &Path) -> (usize, Vec<(f32, f32)>) {
    let ms = casa_ms::MeasurementSet::open(path).expect("ms");
    let main = ms.main_table();
    let column = |name: &str| {
        main.column_accessor(name)
            .and_then(|column| column.array_cells_owned(&(0..main.row_count()).collect::<Vec<_>>()))
            .expect(name)
    };
    let weights = column("WEIGHT");
    let sigmas = column("SIGMA");
    assert_eq!(weights.len(), main.row_count(), "WEIGHT row count");
    assert_eq!(sigmas.len(), main.row_count(), "SIGMA row count");
    let pairs = weights
        .into_iter()
        .zip(sigmas)
        .flat_map(|(weight, sigma)| {
            let (
                Some(casa_core::ArrayValue::Float32(weight)),
                Some(casa_core::ArrayValue::Float32(sigma)),
            ) = (weight, sigma)
            else {
                panic!("float WEIGHT and SIGMA cells");
            };
            assert_eq!(weight.shape(), sigma.shape(), "WEIGHT and SIGMA cell shape");
            weight.into_iter().zip(sigma)
        })
        .collect();
    (main.row_count(), pairs)
}

/// Options that partition an MSv2 by scan as well.
pub(crate) fn by_scan() -> OpenOptions {
    OpenOptions {
        partition_scheme: casa_ms::observation_io::PartitionScheme {
            scans: true,
            ..Default::default()
        },
        ..OpenOptions::default()
    }
}

/// Every role of `channels` of the first partition, under `batch_bytes`.
pub(crate) fn request(channels: std::ops::Range<usize>, batch_bytes: usize) -> AccessRequest {
    AccessRequest {
        partitions: vec![PartitionId(0)],
        data_group: "base".to_string(),
        roles: Roles::ALL,
        channels,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    }
}

/// `request` budgeted for exactly `times` whole times per batch on
/// `observation`: the estimate's held bytes per time (the batch's and the
/// cursor's scratch), which costs no I/O.
pub(crate) fn per_times(
    observation: &dyn Observation,
    request: AccessRequest,
    times: usize,
) -> AccessRequest {
    let probe = AccessRequest {
        batch_bytes: usize::MAX,
        ..request.clone()
    };
    let estimate = observation.estimate(&probe).expect("estimate");
    let partition = &estimate.partitions[0];
    AccessRequest {
        batch_bytes: partition.held_bytes_per_time() * times,
        ..request
    }
}

/// One sample's payload and time auxiliaries, keyed by MJD seconds and
/// the two antennas' stations, so the formats' different antenna and field
/// naming does not decide the match.
#[derive(Debug, PartialEq)]
pub(crate) struct Sample {
    pub(super) values: Vec<Complex32>,
    pub(super) flags: Vec<bool>,
    pub(super) weights: Vec<f32>,
    pub(super) uvw: [f64; 3],
    /// MJD seconds of the time centroid.
    pub(super) centroid: f64,
    pub(super) interval: f64,
    pub(super) exposure: f64,
    pub(super) scan: String,
}

pub(crate) type Key = (u64, String, String);

/// Every sample a traversal delivers, keyed.
pub(crate) fn samples(
    traversal: &mut Traversal<'_>,
    catalogue: &Catalogue,
) -> Result<BTreeMap<Key, Sample>, ObservationError> {
    let stations = stations(catalogue);
    let mjd_zero = MjdHighPrec::new(0.0, 0.0);
    let mut buffers = BatchBuffers::default();
    let mut all = BTreeMap::new();
    while let Some(event) = traversal.next(&mut buffers)? {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let values = batch.group.values.expect("values");
        let flags = batch.group.flags.expect("flags");
        let weights = batch.group.weights.expect("weights");
        let uvw = batch.group.uvw.expect("uvw");
        let centroid = batch.timing.centroid.expect("centroid");
        let per_time = batch.samples_per_time();
        for sample in 0..batch.samples() {
            let coordinate = batch.sample(sample);
            let key = (
                batch
                    .time
                    .seconds_since(sample / per_time, mjd_zero)
                    .to_bits(),
                stations[coordinate.baseline.antenna1.0 as usize].clone(),
                stations[coordinate.baseline.antenna2.0 as usize].clone(),
            );
            let scan = batch.scan(sample).expect("scan");
            let cell = ndarray::s![sample, .., ..];
            let previous = all.insert(
                key,
                Sample {
                    values: values.slice(cell).iter().copied().collect(),
                    flags: flags.slice(cell).iter().copied().collect(),
                    weights: weights.slice(cell).iter().copied().collect(),
                    uvw: uvw.metres_at(sample),
                    centroid: centroid.seconds_since(sample, mjd_zero),
                    interval: batch.interval_s(sample).expect("interval"),
                    exposure: batch.exposure_s(sample).expect("exposure"),
                    scan: catalogue.scans[scan.0 as usize].name.clone(),
                },
            );
            assert!(previous.is_none(), "one acquisition per time and baseline");
        }
    }
    Ok(all)
}

pub(crate) fn stations(catalogue: &Catalogue) -> Vec<String> {
    catalogue
        .antennas
        .iter()
        .map(|antenna| antenna.station.clone())
        .collect()
}

pub(crate) fn open_both(root: &Path) -> (Msv2Observation, Msv4Observation) {
    (
        Msv2Observation::open(fixture(root, "ms_trial.ms")).expect("v2"),
        Msv4Observation::open(fixture(root, "ms_trial.ps.zarr")).expect("v4"),
    )
}
