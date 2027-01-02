// SPDX-License-Identifier: LGPL-3.0-or-later
//! Describe the observation a row producer has planned. The producer keeps
//! its native column metadata and supplies the grid directly, without
//! serializing MAIN or reopening a temporary MeasurementSet.

use casa_observation::{
    Catalogue, ObservationError, ObservationId, PartitionEntry, ScanEntry, TimeBaselineGrid,
    WindowId,
};

use super::{Msv2Observation, catalogue, data_groups, invalid, partition_receptors, storage};
use crate::{
    MeasurementSet,
    observation_io::{STATION_NAMED, distinct},
};

/// A producer's partition, whose subtables already state the observing
/// session, spectral window, polarization and feeds.
pub struct Msv2CreationPartition<'a> {
    /// Row of OBSERVATION.
    pub observation: ObservationId,
    /// Row of DATA_DESCRIPTION.
    pub data_description: usize,
    /// Feed IDs of the two antennas.
    pub feeds: [u32; 2],
    /// Coordinates to be produced.
    pub grid: &'a TimeBaselineGrid,
}

/// Build a catalogue from an unsaved producer's metadata and planned
/// grids. No MAIN rows or payload are read.
///
/// # Errors
/// If the column metadata or partition references are invalid.
pub fn catalogue_for_creation(
    ms: &MeasurementSet,
    scans: Vec<ScanEntry>,
    partitions: &[Msv2CreationPartition<'_>],
) -> Result<Catalogue, ObservationError> {
    let (mut output, uvw) = Msv2Observation::subtable_catalogue(ms)?;
    output.scans = scans;
    let setups = catalogue::spectral_setups(ms, false)?;
    let feeds = catalogue::read_feeds(ms)?;
    let fields = ms.field().map_err(storage)?;
    let groups = data_groups(ms.main_table(), false, uvw);
    let sources = (0..output.fields.len())
        .map(|row| fields.source_id(row).map_err(storage))
        .collect::<Result<Vec<_>, _>>()?;
    for spec in partitions {
        let setup = setups
            .get(spec.data_description)
            .ok_or_else(|| invalid("data description outside the creator's catalogue"))?;
        if usize::try_from(spec.observation.0)
            .ok()
            .is_none_or(|index| index >= output.observations.len())
        {
            return Err(invalid("observation outside the creator's catalogue"));
        }
        let window = setup.spectral_window_id;
        let window_i32 =
            i32::try_from(window).map_err(|_| invalid("spectral window exceeds MSv2 i32 range"))?;
        let feed_pair = [
            i32::try_from(spec.feeds[0]).map_err(|_| invalid("feed id exceeds MSv2 i32 range"))?,
            i32::try_from(spec.feeds[1]).map_err(|_| invalid("feed id exceeds MSv2 i32 range"))?,
        ];
        let grid = spec.grid;
        validate_creation_grid(grid, &output)?;
        let receptors = partition_receptors(&feeds, &grid.baselines, feed_pair, window_i32)?;
        output.partitions.push(PartitionEntry {
            spectral_window: setup.spectral_window.clone(),
            window: WindowId(window),
            frequencies_hz: setup.frequencies_hz.clone(),
            frequency_frame: setup.frequency_frame,
            channel_widths_hz: setup.channel_widths_hz.clone(),
            correlations: setup.correlations.clone(),
            intents: Vec::new(),
            observation: spec.observation,
            feeds: Some(spec.feeds),
            fields: distinct(&grid.field_per_time),
            scans: distinct(&grid.scan_per_time),
            baselines: grid.baselines.clone(),
            time_scale: grid.time_scale,
            time_origin: grid.time_origin,
            data_groups: groups.clone(),
            receptors,
            states: Vec::new(),
            processor: None,
        });
    }
    let windows: Vec<_> = output
        .partitions
        .iter()
        .map(|entry| entry.window.0)
        .collect();
    name_msv4_entities(&mut output, &windows, &sources);
    Ok(output)
}

fn validate_creation_grid(
    grid: &TimeBaselineGrid,
    catalogue: &Catalogue,
) -> Result<(), ObservationError> {
    if grid.field_per_time.len() != grid.times_s.len()
        || grid.scan_per_time.len() != grid.times_s.len()
    {
        return Err(invalid(
            "creation grid field_per_time and scan_per_time must match times_s length",
        ));
    }
    if !grid.interval_s.is_finite() || !grid.times_s.iter().all(|time| time.is_finite()) {
        return Err(invalid("creation grid has non-finite time or interval"));
    }
    for baseline in &grid.baselines {
        for antenna in [baseline.antenna1, baseline.antenna2] {
            if usize::try_from(antenna.0)
                .ok()
                .is_none_or(|index| index >= catalogue.antennas.len())
            {
                return Err(invalid(format!(
                    "creation grid antenna {} outside ANTENNA catalogue",
                    antenna.0
                )));
            }
        }
    }
    for field in &grid.field_per_time {
        if usize::try_from(field.0)
            .ok()
            .is_none_or(|index| index >= catalogue.fields.len())
        {
            return Err(invalid(format!(
                "creation grid field {} outside FIELD catalogue",
                field.0
            )));
        }
    }
    for scan in &grid.scan_per_time {
        if usize::try_from(scan.0)
            .ok()
            .is_none_or(|index| index >= catalogue.scans.len())
        {
            return Err(invalid(format!(
                "creation grid scan {} outside creator's scans",
                scan.0
            )));
        }
    }
    Ok(())
}

/// Apply XRADIO's names to `catalogue`, as its converter names an MSv2's:
/// antennas `NAME_STATION` for the telescopes it names so
/// ([`STATION_NAMED`]), fields `NAME_ID`, sources `NAME_SOURCEID` by each
/// field's `SOURCE_ID` (`sources`), and spectral windows `NAME_ID`
/// (`spw_ID` unnamed) by the `SPECTRAL_WINDOW` row of each partition
/// (`windows`).
pub fn name_msv4_entities(catalogue: &mut Catalogue, windows: &[u32], sources: &[i32]) {
    let telescope = catalogue
        .observations
        .first()
        .map_or("", |observation| observation.telescope.as_str());
    if STATION_NAMED.contains(&telescope) {
        for antenna in &mut catalogue.antennas {
            antenna.name = format!("{}_{}", antenna.name, antenna.station);
        }
    }
    for (index, field) in catalogue.fields.iter_mut().enumerate() {
        field.name = format!("{}_{index}", field.name);
        if let (Some(name), Some(&source)) = (&mut field.source_name, sources.get(index)) {
            *name = format!("{name}_{source}");
        }
    }
    for (index, partition) in catalogue.partitions.iter_mut().enumerate() {
        let window = windows.get(index).copied().unwrap_or(partition.window.0);
        partition.spectral_window = match partition.spectral_window.as_str() {
            "" | "none" => format!("spw_{window}"),
            name => format!("{name}_{window}"),
        };
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::{EpochRef, MEpoch, MjdHighPrec};
    use casa_observation::{
        AntennaId, Catalogue, FieldEntry, FieldId, ObservationEntry, ObservationId,
        OrderedBaseline, PartitionEntry, ScanEntry, ScanId, TimeBaselineGrid, WindowId,
    };
    use casa_simulation::synthetic::{Antenna, Field, ObservationRequest, generate_unflagged};

    use super::{Msv2CreationPartition, catalogue_for_creation, name_msv4_entities};
    use crate::MeasurementSet;

    fn sample_ms(root: &std::path::Path) -> MeasurementSet {
        let mut request = ObservationRequest::vla_ppdisk(
            root.join("unused.fits"),
            root.join("creation_meta.ms"),
            vec![
                Antenna::vla("VLA01", "N01", [-1_601_185.4, -5_041_977.5, 3_554_875.9]),
                Antenna::vla("VLA02", "N02", [-1_601_085.4, -5_041_977.5, 3_554_875.9]),
            ],
        );
        request.predict_model = false;
        request.duration_seconds = 10.0;
        request.integration_seconds = 10.0;
        request.fields = vec![Field {
            name: "target".to_string(),
            phase_center_rad: [0.5, -0.25],
        }];
        generate_unflagged(&request).expect("simulate");
        MeasurementSet::open(&request.output_ms).expect("open ms")
    }

    fn valid_grid() -> TimeBaselineGrid {
        TimeBaselineGrid {
            baselines: vec![OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            }],
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            times_s: vec![100.0],
            field_per_time: vec![FieldId(0)],
            scan_per_time: vec![ScanId(0)],
            interval_s: 10.0,
        }
    }

    fn one_scan() -> Vec<ScanEntry> {
        vec![ScanEntry {
            name: "1".to_string(),
            number: Some(1),
            intents: Vec::new(),
        }]
    }

    #[test]
    fn catalogue_for_creation_refuses_oob_refs_wrapped_feeds_and_bad_grids() {
        let root = tempfile::tempdir().expect("root");
        let ms = sample_ms(root.path());
        let base_grid = valid_grid();

        let bad_obs = Msv2CreationPartition {
            observation: ObservationId(9),
            data_description: 0,
            feeds: [0, 0],
            grid: &base_grid,
        };
        assert!(catalogue_for_creation(&ms, one_scan(), &[bad_obs]).is_err());

        let wrapped_feed = Msv2CreationPartition {
            observation: ObservationId(0),
            data_description: 0,
            feeds: [u32::MAX, 0],
            grid: &base_grid,
        };
        assert!(catalogue_for_creation(&ms, one_scan(), &[wrapped_feed]).is_err());

        let mut bad_ant_grid = valid_grid();
        bad_ant_grid.baselines[0].antenna2 = AntennaId(99);
        assert!(
            catalogue_for_creation(
                &ms,
                one_scan(),
                &[Msv2CreationPartition {
                    observation: ObservationId(0),
                    data_description: 0,
                    feeds: [0, 0],
                    grid: &bad_ant_grid,
                }],
            )
            .is_err()
        );

        let mut bad_field_grid = valid_grid();
        bad_field_grid.field_per_time = vec![FieldId(5)];
        assert!(
            catalogue_for_creation(
                &ms,
                one_scan(),
                &[Msv2CreationPartition {
                    observation: ObservationId(0),
                    data_description: 0,
                    feeds: [0, 0],
                    grid: &bad_field_grid,
                }],
            )
            .is_err()
        );

        let mut bad_scan_grid = valid_grid();
        bad_scan_grid.scan_per_time = vec![ScanId(3)];
        assert!(
            catalogue_for_creation(
                &ms,
                one_scan(),
                &[Msv2CreationPartition {
                    observation: ObservationId(0),
                    data_description: 0,
                    feeds: [0, 0],
                    grid: &bad_scan_grid,
                }],
            )
            .is_err()
        );

        let mut bad_len_grid = valid_grid();
        bad_len_grid.field_per_time.clear();
        assert!(
            catalogue_for_creation(
                &ms,
                one_scan(),
                &[Msv2CreationPartition {
                    observation: ObservationId(0),
                    data_description: 0,
                    feeds: [0, 0],
                    grid: &bad_len_grid,
                }],
            )
            .is_err()
        );

        let mut nan_grid = valid_grid();
        nan_grid.times_s[0] = f64::NAN;
        assert!(
            catalogue_for_creation(
                &ms,
                one_scan(),
                &[Msv2CreationPartition {
                    observation: ObservationId(0),
                    data_description: 0,
                    feeds: [0, 0],
                    grid: &nan_grid,
                }],
            )
            .is_err()
        );
    }

    #[test]
    fn name_msv4_entities_renames_trailing_entries_when_slices_are_short() {
        let field = |name: &str, source_name: Option<&str>| FieldEntry {
            name: name.to_string(),
            phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
            reference_epoch: Some(MEpoch::from_mjd_seconds(0.0, EpochRef::UTC)),
            source_name: source_name.map(str::to_string),
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: None,
        };
        let partition = |name: &str, window: u32| PartitionEntry {
            spectral_window: name.to_string(),
            window: WindowId(window),
            frequencies_hz: vec![1.0e9],
            frequency_frame: FrequencyRef::TOPO,
            channel_widths_hz: vec![1.0e6],
            correlations: Vec::new(),
            intents: Vec::new(),
            observation: ObservationId(0),
            feeds: None,
            fields: Vec::new(),
            scans: Vec::new(),
            baselines: Vec::new(),
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            states: Vec::new(),
            processor: None,
        };
        let mut catalogue = Catalogue {
            antennas: Vec::new(),
            fields: vec![field("f0", Some("src0")), field("f1", Some("src1"))],
            scans: Vec::new(),
            observations: vec![ObservationEntry {
                telescope: "VLA".to_string(),
                observers: Vec::new(),
                project: String::new(),
                execution_block: None,
                session_reference: None,
                scheduling_block: None,
                time_range: None,
                release_date: None,
                flagged: None,
            }],
            partitions: vec![partition("band", 2), partition("", 7)],
            windows: Vec::new(),
            sources: Vec::new(),
            states: Vec::new(),
            processors: Vec::new(),
        };
        name_msv4_entities(&mut catalogue, &[2], &[10]);
        assert_eq!(catalogue.fields[0].name, "f0_0");
        assert_eq!(catalogue.fields[0].source_name.as_deref(), Some("src0_10"));
        assert_eq!(catalogue.fields[1].name, "f1_1");
        assert_eq!(catalogue.fields[1].source_name.as_deref(), Some("src1"));
        assert_eq!(catalogue.partitions[0].spectral_window, "band_2");
        assert_eq!(catalogue.partitions[1].spectral_window, "spw_7");
    }
}
