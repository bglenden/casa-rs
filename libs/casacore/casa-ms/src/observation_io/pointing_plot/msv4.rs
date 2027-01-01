// SPDX-License-Identifier: LGPL-3.0-or-later
//! Held base-group acquisition and pointing reads for the PlotMS profile.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use casa_core::measures::epoch::EpochRef;
use casa_observation::{
    AccessRequest, AntennaId, BatchBuffers, CorrelationRequest, FieldSelection, Grouping,
    OrderedBaseline, PartitionId, PointingDirection, PointingRequest, ReadEvent, Roles,
    TimeSelection, WeightRequest,
};

use super::{Acquisition, PointingPlot, grant, grant_sum, single_track, unavailable};
use crate::observation_io::{
    Msv4Observation, ObservationError, has_finite_weight, update::storage,
};

pub(super) fn read(
    path: &Path,
    name: &str,
    budget: usize,
) -> Result<PointingPlot, ObservationError> {
    let root = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
    let physical = path.canonicalize().map_err(storage)?;
    let identity = root.metadata().map_err(storage)?;
    let verify = |path: &Path| {
        let current = path.metadata().map_err(storage)?;
        if (
            current.dev(),
            current.ino(),
            current.ctime(),
            current.ctime_nsec(),
        ) != (
            identity.dev(),
            identity.ino(),
            identity.ctime(),
            identity.ctime_nsec(),
        ) {
            return Err(ObservationError::InvalidStore {
                reason: "the MSv4 directory changed during the PlotMS pointing read".into(),
            });
        }
        Ok(())
    };
    verify(&physical)?;
    let observation =
        Msv4Observation::open_summary_base(&physical, &root, &mut |bytes| grant(bytes, budget))?;
    let catalogue = observation.catalogue();
    let [partition] = catalogue.partitions.as_slice() else {
        return Err(unavailable(
            "PlotMS antenna pointing across multiple MSv4 datasets",
        ));
    };
    let id = PartitionId(0);
    if partition.time_scale != EpochRef::UTC || partition.data_group("base").is_none() {
        return Err(unavailable(
            "PlotMS antenna pointing without an MSv4 base group in UTC",
        ));
    }
    let retained = observation.held_bytes();
    let telescopes = observation
        .declared_telescopes(&mut |bytes| grant_sum(retained, bytes, budget).map(|_| ()))?;
    if telescopes.is_empty()
        || !telescopes
            .iter()
            .all(|name| matches!(name.as_str(), "ALMA" | "ASTE" | "NRO"))
    {
        return Err(unavailable(
            "PlotMS antenna directions for the declared MSv4 observatory",
        ));
    }
    drop(telescopes);
    let mut matches = catalogue
        .antennas
        .iter()
        .enumerate()
        .filter(|(_, antenna)| antenna.name == name);
    let (antenna_id, antenna) = matches
        .next()
        .ok_or_else(|| unavailable("the requested stored MSv4 antenna name"))?;
    if matches.next().is_some() {
        return Err(unavailable("an ambiguous stored MSv4 antenna name"));
    }
    let antenna_id = AntennaId(
        u32::try_from(antenna_id)
            .map_err(|_| unavailable("an MSv4 antenna ID outside 32-bit range"))?,
    );
    let wanted = OrderedBaseline {
        antenna1: antenna_id,
        antenna2: antenna_id,
    };
    let baseline = partition
        .baselines
        .iter()
        .position(|&pair| pair == wanted)
        .ok_or_else(|| unavailable("an autocorrelation for the selected MSv4 antenna"))?;
    let frequency_hz = *partition
        .frequencies_hz
        .first()
        .ok_or_else(|| unavailable("a frequency axis for MSv4 antenna pointing"))?;
    let correlation = partition
        .correlations
        .first()
        .ok_or_else(|| unavailable("a polarization axis for MSv4 antenna pointing"))?
        .casacore_code();
    let time_origin_mjd_s =
        partition.time_origin.day() * 86_400.0 + partition.time_origin.frac() * 86_400.0;
    if !time_origin_mjd_s.is_finite() {
        return Err(unavailable(
            "an MSv4 partition without a finite time origin",
        ));
    }
    let track = observation.read_held_pointing(&PointingRequest {
        partition: id,
        antennas: vec![antenna_id],
        times: -f64::MAX..=f64::MAX,
        direction: PointingDirection::Beam,
        budget_bytes: budget.saturating_sub(retained),
    })?;
    let (pointing, pointing_bytes) = single_track(track, antenna_id).ok_or_else(|| {
        unavailable("PlotMS antenna pointing requires four distinct J2000 beam samples for the selected MSv4 antenna")
    })?;
    let antenna_label = format!("{}@{}", antenna.name, antenna.station);
    let times = observation.time_offsets_s(id)?.len();
    let retained = retained
        .saturating_add(antenna_label.capacity())
        .saturating_add(pointing_bytes)
        .saturating_add(times.saturating_mul(size_of::<Acquisition>()));
    let acquisitions = acquisitions(&observation, id, baseline, times, retained, budget)?;
    verify(&physical)?;
    verify(path)?;
    Ok(PointingPlot {
        antenna: antenna_id.0,
        antenna_label,
        window: partition.window.0,
        frequency_hz,
        correlation,
        observation: partition.observation.0,
        time_origin_mjd_s,
        pointing,
        acquisitions,
    })
}

fn acquisitions(
    observation: &Msv4Observation,
    id: PartitionId,
    baseline: usize,
    times: usize,
    retained: usize,
    budget: usize,
) -> Result<Vec<Acquisition>, ObservationError> {
    let catalogue = observation.catalogue();
    let partition = catalogue.partition(id);
    let mut request = AccessRequest {
        partitions: vec![id],
        data_group: "base".into(),
        roles: Roles {
            flags: true,
            weights: true,
            scan: true,
            values: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: false,
        },
        weights: WeightRequest::Stored,
        channels: 0..partition.frequencies_hz.len(),
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let estimate = observation.estimate(&request)?;
    let one_time = estimate.partitions[0].held_bytes_per_time();
    let fixed = grant_sum(
        retained,
        observation.summary_workspace_bytes(&request)?,
        budget,
    )?;
    grant_sum(fixed, one_time, budget)?;
    request.batch_bytes = (budget - fixed).min(crate::TARGET_BATCH_BYTES.max(one_time));
    let mut source = observation.bind_held_summary(&request, None)?;
    let mut buffers = BatchBuffers::with_envelope(source.estimate.peak_buffer_bytes());
    let mut result = Vec::with_capacity(times);
    while let Some(event) = source.next(&mut buffers)? {
        let ReadEvent::Batch(batch) = event else {
            continue;
        };
        let weights = batch.group.weights.expect("weights requested");
        let flags = batch.group.flags.expect("flags requested");
        for (index, &time_s) in batch.time.offsets_s().iter().enumerate() {
            let sample = index * batch.samples_per_time() + baseline;
            let weights = weights.index_axis(ndarray::Axis(0), sample);
            if !has_finite_weight(&weights) {
                continue;
            }
            let scan = batch.scan(sample).expect("scans requested");
            let scan = catalogue.scans[scan.0 as usize].number.ok_or_else(|| {
                unavailable("a nonnumeric MSv4 scan_name in the PlotMS pointing export")
            })?;
            if !time_s.is_finite() {
                return Err(unavailable(
                    "an acquired MSv4 autocorrelation without finite time",
                ));
            }
            let field = i32::try_from(batch.field[index].0)
                .map_err(|_| unavailable("an MSv4 field ID outside 32-bit range"))?;
            if flags
                .index_axis(ndarray::Axis(0), sample)
                .iter()
                .any(|flag| !flag)
            {
                result.push(Acquisition {
                    time_s,
                    scan,
                    field,
                });
            }
        }
    }
    result.sort_unstable_by(|left, right| {
        (left.scan, left.field)
            .cmp(&(right.scan, right.field))
            .then_with(|| left.time_s.total_cmp(&right.time_s))
    });
    Ok(result)
}
