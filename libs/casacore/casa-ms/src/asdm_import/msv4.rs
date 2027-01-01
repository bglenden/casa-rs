// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct ASDM acquisition batches in the shared XRADIO staging writer.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::Arc;

use casa_core::{
    Complex32,
    measures::{EpochRef, MjdHighPrec},
    quanta::time::utc_now_iso8601,
};
use casa_observation::{
    AntennaId, BatchBuffers, BatchHeader, Catalogue, CorrelationAxis, FieldId, ObservationId,
    OrderedBaseline, PartitionEntry, PartitionId, PointingSeries, Roles, ScanEntry, ScanId,
    Sharing, TimeBaselineGrid, WeightRule,
};

use super::archive::{Integration, Plan, over_budget};
use super::flags::OnlineFlags;
use super::metadata::{ArchiveMetadata, CorrelationMode, MainEntry};
use super::{ImportOptions, Result, invalid, msv2, storage, unsupported};
use crate::observation_io::creation::{
    Loss, Msv2CreationPartition, catalogue_for_creation, losses::msv4_subtable_losses,
};
use crate::observation_io::{
    Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions, Msv4WriteScratch, Msv4Writer,
};
use crate::{
    MeasurementSet, PointingDirectionColumn, PointingReadPlan, SelectedPointingQueryDomain,
    TARGET_BATCH_BYTES,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    observation: usize,
    scan: u32,
    description: usize,
    interval: u64,
}

impl Key {
    fn new(entry: &MainEntry, description: usize, interval_s: f64) -> Self {
        Self {
            observation: entry.observation,
            scan: entry.scan,
            description,
            interval: interval_s.to_bits(),
        }
    }
}

#[derive(Default)]
struct GridInputs {
    baselines: BTreeSet<OrderedBaseline>,
    times: Vec<(f64, FieldId)>,
    last_file: Option<usize>,
}

struct GridBudget {
    limit: usize,
    used: usize,
}

impl GridBudget {
    fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        let Some(required) = self.used.checked_add(bytes) else {
            return Err(over_budget(
                "ASDM MSv4 grids and catalogue",
                usize::MAX,
                self.limit,
            ));
        };
        if required > self.limit {
            return Err(over_budget(
                "ASDM MSv4 grids and catalogue",
                required,
                self.limit,
            ));
        }
        self.used = required;
        Ok(())
    }

    fn remaining(&self) -> usize {
        self.limit - self.used
    }
}

type Grids = Vec<(Key, TimeBaselineGrid)>;
type ScanIds = BTreeMap<(usize, u32), ScanId>;

pub(super) fn write(
    options: &ImportOptions,
    mut metadata: ArchiveMetadata,
    archive: &Plan,
    flags: &OnlineFlags,
) -> Result<Vec<Loss>> {
    let mut budget = GridBudget::new(archive.writer_budget());
    // Reserve the temporary metadata derived by the shared catalogue builder.
    // Individual partitions' spectral and coordinate copies are charged below.
    budget.charge(metadata.retained_bytes())?;
    let mut ms = MeasurementSet::create_memory(msv2::builder(&metadata)).map_err(storage)?;
    let extras = msv2::populate(&mut ms, &mut metadata, flags, options.apply_flags)?;
    let (scans, scan_lookup) = scans(&ms, &metadata)?;
    let grids = grids(archive, &metadata, &scan_lookup, &mut budget)?;
    let layout = grids
        .iter()
        .map(|(key, grid)| Msv2CreationPartition {
            observation: ObservationId(key.observation as u32),
            data_description: key.description,
            feeds: [0, 0],
            grid,
        })
        .collect::<Vec<_>>();
    let mut catalogue = catalogue_for_creation(&ms, scans, &layout)?;
    // ASDM groups a dataset within one scan. Give that dataset the
    // scan's recorded intents before handing it to the shared writer.
    for (entry, (key, _)) in catalogue.partitions.iter_mut().zip(&grids) {
        let scan = scan_lookup[&(key.observation, key.scan)];
        let intents = &catalogue.scans[scan.0 as usize].intents;
        budget.charge(
            intents
                .iter()
                .map(|intent| size_of::<String>() + intent.len())
                .sum::<usize>()
                .saturating_mul(2),
        )?;
        entry.intents.clone_from(intents);
    }
    let catalogue = Arc::new(catalogue);
    let chunks = plan_chunks(budget.remaining(), &catalogue, &grids)?;
    let mut losses = msv4_subtable_losses(&ms)?;
    losses.extend(
        extras
            .into_iter()
            .filter_map(|(name, table)| (table.row_count() > 0).then_some(Loss::Table(name))),
    );
    losses.push(Loss::Sigma);

    let set = Msv4ProcessingSetWriter::create(&options.output)?;
    let mut writers = start_datasets(&set, &catalogue, &grids, &chunks, options)?;
    if options.process_pointing && ms.pointing().map_err(storage)?.row_count() > 0 {
        for ((_, grid), writer) in grids.iter().zip(&writers) {
            let pointing = pointing(&ms, grid, budget.remaining())?;
            writer.write_pointing(&catalogue, &pointing)?;
        }
        losses.push(Loss::Column(
            "POINTING columns other than the sampled beam direction".into(),
        ));
    }

    let mut buffers = Buffers::default();
    let lookup: BTreeMap<Key, usize> = grids
        .iter()
        .enumerate()
        .map(|(i, (key, _))| (*key, i))
        .collect();
    archive.replay(
        &metadata,
        options.apply_flags.then_some(flags),
        |integration| {
            let key = Key::new(
                integration.entry,
                integration.description,
                integration.interval_s,
            );
            let index = lookup[&key];
            buffers.write(
                &mut writers[index],
                &catalogue,
                PartitionId(index as u32),
                &integration,
                scan_lookup[&(key.observation, key.scan)],
            )
        },
    )?;
    if buffers.had_row_flags {
        losses.push(Loss::RowFlags);
    }
    for writer in writers {
        writer.finish()?;
    }
    set.finish()?;
    losses.sort();
    losses.dedup();
    Ok(losses)
}

fn scans(ms: &MeasurementSet, metadata: &ArchiveMetadata) -> Result<(Vec<ScanEntry>, ScanIds)> {
    let table = ms.state().map_err(storage)?;
    let mut found = BTreeMap::<(usize, u32), BTreeSet<String>>::new();
    for entry in &metadata.main {
        let mode = table.string(entry.state, "OBS_MODE").map_err(storage)?;
        found
            .entry((entry.observation, entry.scan))
            .or_default()
            .extend(
                mode.split(',')
                    .filter(|mode| !mode.is_empty())
                    .map(str::to_owned),
            );
    }
    let (scans, ids) = found
        .into_iter()
        .enumerate()
        .map(|(index, (key, intents))| {
            let number = key.1;
            (
                ScanEntry {
                    name: number.to_string(),
                    number: Some(number as i32),
                    intents: intents.into_iter().collect(),
                },
                (key, ScanId(index as u32)),
            )
        })
        .unzip();
    Ok((scans, ids))
}

fn grids(
    archive: &Plan,
    metadata: &ArchiveMetadata,
    scans: &ScanIds,
    budget: &mut GridBudget,
) -> Result<Grids> {
    // Cover tree nodes, geometrically growing vectors, their conversion to
    // the final grid and catalogue, and the writer's coordinate copies.
    const BASELINE_BYTES: usize = 5 * size_of::<OrderedBaseline>() + 3 * size_of::<usize>();
    const TIME_BYTES: usize = 2 * size_of::<(f64, FieldId)>()
        + 3 * (size_of::<f64>() + size_of::<FieldId>() + size_of::<ScanId>())
        + size_of::<bool>();
    const PARTITION_BYTES: usize = 4 * size_of::<(Key, GridInputs)>()
        + 2 * size_of::<(Key, TimeBaselineGrid)>()
        + 2 * size_of::<PartitionEntry>()
        + 2 * size_of::<Msv4Writer>();

    let mut planned = BTreeMap::<Key, GridInputs>::new();
    for (file_index, (entry, file)) in metadata.main.iter().zip(&archive.files).enumerate() {
        if entry.feeds.iter().any(|&id| id != 0) {
            return Err(unsupported(
                "writing an ASDM with more than one feed per antenna into MSv4",
            ));
        }
        for integration in &file.integrations {
            let (time_s, interval_s) = super::archive::integration_time(integration);
            for &description in &entry.descriptions {
                let key = Key::new(entry, description, interval_s);
                let plan = match planned.entry(key) {
                    Entry::Vacant(slot) => {
                        let window = &metadata.windows[metadata.descriptions[description].window];
                        let vectors = 6 * size_of::<f64>();
                        let bytes = window
                            .frequencies
                            .len()
                            .checked_mul(vectors)
                            .and_then(|v| PARTITION_BYTES.checked_add(v))
                            .ok_or_else(|| {
                                over_budget(
                                    "ASDM MSv4 grids and catalogue",
                                    usize::MAX,
                                    budget.limit,
                                )
                            })?;
                        budget.charge(bytes)?;
                        slot.insert(GridInputs::default())
                    }
                    Entry::Occupied(slot) => slot.into_mut(),
                };
                if plan.last_file != Some(file_index) {
                    for (index, &first) in entry.antennas.iter().enumerate() {
                        let seconds = match entry.correlation_mode {
                            CorrelationMode::AutoOnly => &entry.antennas[index..=index],
                            CorrelationMode::CrossAndAuto => &entry.antennas[index..],
                        };
                        for &second in seconds {
                            let baseline = baseline([first, second]);
                            if !plan.baselines.contains(&baseline) {
                                budget.charge(BASELINE_BYTES)?;
                                plan.baselines.insert(baseline);
                            }
                        }
                    }
                    plan.last_file = Some(file_index);
                }
                budget.charge(TIME_BYTES)?;
                plan.times.push((time_s, FieldId(entry.field as u32)));
            }
        }
    }
    planned
        .into_iter()
        .map(|(key, mut plan)| {
            plan.times
                .sort_by(|first, second| first.0.total_cmp(&second.0));
            if plan.times.windows(2).any(|times| times[0].0 == times[1].0) {
                return Err(invalid("an ASDM MSv4 partition has repeated integrations"));
            }
            let (times_s, field_per_time): (Vec<_>, Vec<_>) = plan.times.into_iter().unzip();
            Ok((
                key,
                TimeBaselineGrid {
                    baselines: plan.baselines.into_iter().collect(),
                    time_scale: EpochRef::UTC,
                    time_origin: MjdHighPrec::new(0., 0.),
                    scan_per_time: vec![scans[&(key.observation, key.scan)]; times_s.len()],
                    times_s,
                    field_per_time,
                    interval_s: f64::from_bits(key.interval),
                },
            ))
        })
        .collect()
}

fn plan_chunks(budget: usize, catalogue: &Catalogue, grids: &Grids) -> Result<Vec<u64>> {
    let mut per_time = Vec::with_capacity(grids.len());
    for (index, (_, grid)) in grids.iter().enumerate() {
        let partition = catalogue.partition(PartitionId(index as u32));
        let baselines = grid.baselines.len();
        let cells = baselines
            .checked_mul(partition.frequencies_hz.len())
            .and_then(|v| v.checked_mul(partition.correlations.len()))
            .ok_or_else(|| over_budget("ASDM MSv4 writer", usize::MAX, budget))?;
        // The writer materializes weights on disk over all channels. The
        // auxiliary scalars are UVW, time centroid and exposure per baseline.
        let payload = cells
            .checked_mul(size_of::<Complex32>() + size_of::<f32>() + size_of::<bool>())
            .ok_or_else(|| over_budget("ASDM MSv4 writer", usize::MAX, budget))?;
        let aux = baselines
            .checked_mul(5 * size_of::<f64>())
            .ok_or_else(|| over_budget("ASDM MSv4 writer", usize::MAX, budget))?;
        per_time.push(
            payload
                .checked_add(aux)
                .ok_or_else(|| over_budget("ASDM MSv4 writer", usize::MAX, budget))?,
        );
    }
    // Native, packed and compression buffers can coexist while writing one
    // complete chunk. Each interleaved dataset may also hold one unfinished
    // chunk. Reserve enough for one integration first so a large single
    // integration can use one-time chunks without reserving a held copy.
    const WRITING_BUFFERS: usize = 3;
    let largest = per_time.iter().copied().max().unwrap_or(0);
    let minimum = largest
        .checked_mul(WRITING_BUFFERS)
        .ok_or_else(|| over_budget("ASDM MSv4 writer", usize::MAX, budget))?;
    let remaining = budget
        .checked_sub(minimum)
        .ok_or_else(|| over_budget("ASDM MSv4 writer", minimum, budget))?;
    let share = TARGET_BATCH_BYTES.min(remaining / (grids.len() + WRITING_BUFFERS));
    Ok(grids
        .iter()
        .zip(per_time)
        .map(|((_, grid), bytes)| (share / bytes.max(1)).clamp(1, grid.times_s.len()) as u64)
        .collect())
}

fn start_datasets(
    set: &Msv4ProcessingSetWriter,
    catalogue: &Catalogue,
    grids: &Grids,
    chunks: &[u64],
    options: &ImportOptions,
) -> Result<Vec<Msv4Writer>> {
    let stem = options
        .output
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid("MSv4 output needs a UTF-8 file name"))?;
    let stem = stem.strip_suffix(".ps.zarr").unwrap_or(stem);
    let date = utc_now_iso8601();
    grids
        .iter()
        .enumerate()
        .map(|(index, (_, grid))| {
            let id = PartitionId(index as u32);
            let entry = catalogue.partition(id);
            set.dataset(
                catalogue,
                id,
                &["base"],
                grid,
                &Msv4StorageOptions {
                    dataset_name: format!("{stem}_{index}"),
                    creator: "casa-rs".into(),
                    creation_date: date.clone(),
                    chunks: [
                        chunks[index],
                        grid.baselines.len() as u64,
                        entry.frequencies_hz.len() as u64,
                        entry.correlations.len() as u64,
                    ],
                    codec: Msv4Codec::BloscLz4,
                },
            )
        })
        .collect()
}

fn pointing(ms: &MeasurementSet, grid: &TimeBaselineGrid, budget: usize) -> Result<PointingSeries> {
    let mut domain = SelectedPointingQueryDomain::builder();
    for baseline in &grid.baselines {
        for time in [grid.times_s[0], grid.times_s[grid.times_s.len() - 1]] {
            domain
                .observe_row(baseline.antenna1.0 as i32, baseline.antenna2.0 as i32, time)
                .map_err(storage)?;
        }
    }
    let domain = domain
        .finish()
        .map_err(storage)?
        .expect("declared grid has antennas and times");
    let scan = crate::observation_io::scan_rows(budget);
    let plan = PointingReadPlan::new(scan, crate::observation_io::POLYNOMIAL_TERMS, budget)
        .map_err(storage)?;
    let catalog = ms
        .prepare_selected_pointing_catalog(PointingDirectionColumn::Direction, &domain, plan)
        .map_err(storage)?;
    catalog.series(false, [1.; 2])
}

fn baseline([first, second]: [usize; 2]) -> OrderedBaseline {
    OrderedBaseline {
        antenna1: AntennaId(first as u32),
        antenna2: AntennaId(second as u32),
    }
}

fn fill_sample_flags(dst: &mut [bool], products: usize, mask: super::flags::Mask) {
    if mask.row {
        dst.fill(true);
        return;
    }
    if mask.products == 0 || products == 0 {
        dst.fill(false);
        return;
    }
    let pattern: [bool; 8] = std::array::from_fn(|product| mask.products & (1 << product) != 0);
    let width = products.min(pattern.len());
    for channel in dst.chunks_exact_mut(products) {
        channel[..width].copy_from_slice(&pattern[..width]);
        channel[width..].fill(false);
    }
}

#[derive(Default)]
struct Buffers {
    cell: Vec<Complex32>,
    storage: BatchBuffers,
    packing: Msv4WriteScratch,
    had_row_flags: bool,
}

impl Buffers {
    fn write(
        &mut self,
        writer: &mut Msv4Writer,
        catalogue: &Arc<Catalogue>,
        id: PartitionId,
        frame: &Integration<'_, '_>,
        scan: ScanId,
    ) -> Result<()> {
        let entry = catalogue.partition(id);
        let samples = entry.baselines.len();
        let products = frame.products;
        let cell_count = frame.channels * products;
        let mut fill = self.storage.begin(
            BatchHeader {
                partition: id,
                data_group: 0,
                times: 1,
                first_channel: 0,
                channels: frame.channels,
                correlations: CorrelationAxis::All,
                roles: Roles::ALL,
                weights_per_channel: false,
                weight_rule: WeightRule::Stored,
                interval: Sharing::Constant(frame.interval_s),
                exposure: Sharing::PerSample,
            },
            catalogue,
        )?;
        let arrays = fill.arrays();
        arrays.field.push(FieldId(frame.entry.field as u32));
        arrays.scan.push(scan);
        arrays.time_offsets_s.push(frame.time_s);
        arrays
            .values
            .resize(samples * cell_count, Complex32::new(f32::NAN, f32::NAN));
        arrays.flags.resize(samples * cell_count, true);
        arrays.weights.resize(samples * products, f32::NAN);
        arrays.uvw.resize(samples * 3, f64::NAN);
        arrays.centroid_offsets_s.resize(samples, frame.time_s);
        arrays.exposure_s.resize(samples, 0.);
        frame.visit(&mut self.cell, |row| {
            let sample = entry
                .baselines
                .binary_search(&baseline(row.antennas))
                .map_err(|_| invalid("an ASDM replayed baseline is outside its grid"))?;
            let start = sample * cell_count;
            arrays.values[start..start + cell_count].copy_from_slice(row.values);
            fill_sample_flags(
                &mut arrays.flags[start..start + cell_count],
                products,
                row.mask,
            );
            self.had_row_flags |= row.mask.row;
            arrays.weights[sample * products..(sample + 1) * products].fill(row.weight);
            arrays.uvw[sample * 3..(sample + 1) * 3].copy_from_slice(&row.uvw);
            arrays.exposure_s[sample] = frame.interval_s;
            Ok(())
        })?;
        fill.finish()?;
        let batch = self
            .storage
            .batch()
            .expect("finished ASDM integration batch");
        writer.write_groups_reusing(&[batch], &mut self.packing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asdm_import::{OutputFormat, flags::Mask, metadata, pipeline_tests};

    #[test]
    fn fill_sample_flags_handles_more_than_eight_products_and_clears_padding() {
        let mut flags = vec![true; 20];
        fill_sample_flags(
            &mut flags,
            10,
            Mask {
                products: 0b1000_0001,
                row: false,
            },
        );
        assert!(flags[0] && flags[7] && flags[10] && flags[17]);
        for i in [1, 2, 3, 4, 5, 6, 8, 9, 11, 12, 13, 14, 15, 16, 18, 19] {
            assert!(!flags[i], "expected product index {i} unflagged");
        }

        fill_sample_flags(
            &mut flags,
            10,
            Mask {
                products: 0,
                row: true,
            },
        );
        assert!(flags.iter().all(|&f| f));

        fill_sample_flags(&mut flags, 10, Mask::default());
        assert!(flags.iter().all(|&f| !f));
    }

    #[test]
    fn grid_budget_rejects_usize_overflow_even_at_max_limit() {
        let mut budget = GridBudget::new(usize::MAX);
        budget.charge(usize::MAX - 10).unwrap();
        let err = budget.charge(11).unwrap_err();
        assert!(matches!(
            err,
            casa_observation::ObservationError::OverBudget { .. }
        ));
    }

    #[test]
    #[ignore = "requires the public EVLA ASDM fixture"]
    fn admitted_decoder_can_outgrow_the_msv4_grid_budget() {
        let archive_path =
            std::path::PathBuf::from(std::env::var_os("CASARS_IMPORTASDM_FIXTURES").unwrap())
                .join("X_osro_013.55979.93803716435");
        let workspace = tempfile::tempdir().unwrap();
        let options = pipeline_tests::options(
            &archive_path,
            &workspace.path().join("observation.ps.zarr"),
            OutputFormat::Msv4,
        );
        let metadata = metadata::read_metadata(&archive_path, &[(1, 1)], &options).unwrap();
        let mut archive = Plan::new(&metadata, options.memory_bytes, false).unwrap();
        let scans = ScanIds::from([((metadata.main[0].observation, 1), ScanId(0))]);

        let mut full_budget = GridBudget::new(archive.writer_budget());
        let full = grids(&archive, &metadata, &scans, &mut full_budget).unwrap();
        assert_eq!(
            full.iter()
                .map(|(_, grid)| grid.times_s.len() * grid.baselines.len())
                .sum::<usize>(),
            12_000
        );
        let cap = full_budget.used - 1;
        let mut tight = GridBudget::new(cap);
        assert!(matches!(
            grids(&archive, &metadata, &scans, &mut tight),
            Err(casa_observation::ObservationError::OverBudget { .. })
        ));
        for file in &mut archive.files {
            file.integrations.truncate(1);
        }
        let mut tight = GridBudget::new(cap);
        let short = grids(&archive, &metadata, &scans, &mut tight).unwrap();
        assert!(short.iter().all(|(_, grid)| grid.times_s.len() == 1));
        assert_eq!(std::fs::read_dir(workspace.path()).unwrap().count(), 0);
    }
}
