// SPDX-License-Identifier: LGPL-3.0-or-later
//! Freeze the stored-weight source of each selected integration before
//! payload admission. Keep the physical grid intact for row identity and
//! writeback. Only a traversal requesting stored weights sees the mask.

use std::ops::Range;
use std::sync::Arc;

use casa_observation::{ObservationError, PartitionId};
use casa_tables::SelectedReadFootprint;

use super::{Grid, Msv2Observation, SpectrumProbe, has_content, index::NO_ROW, invalid};

const SPECTRUM: &str = "WEIGHT_SPECTRUM";
const PROBES: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    Excluded,
    Scalar,
    Spectrum,
}

/// The time and optional baseline selection of one surveyed MSv2 grid.
/// The survey includes rows before inspecting flags or visibility values.
#[derive(Debug)]
pub struct Msv2WeightSelection {
    id: PartitionId,
    times: Vec<Source>,
    masks: Vec<u64>,
    baselines: usize,
    rows: usize,
    arrays: Option<Box<SeveralArrays>>,
    pub(super) mixed: bool,
}

/// A grid may combine rows of different arrays even at the same time.
/// Only that case needs row identities from the survey and a per-cell
/// source. Drop the physical row keys before retaining the plan.
#[derive(Debug)]
struct SeveralArrays {
    keys: Vec<(u32, i32)>,
    sources: Vec<Source>,
}

impl Msv2Observation {
    /// As [`Self::open_granted`], deferring the stored-weight probe until
    /// [`Self::bind_selected_weights`]. Survey requests must omit weights.
    ///
    /// # Errors
    /// As [`Self::open_granted`].
    #[cfg(unix)]
    pub fn open_for_selection(
        path: impl AsRef<std::path::Path>,
        options: &super::OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        let described = super::held::opening_bytes(path.as_ref());
        grant(described)?;
        let ms = super::MeasurementSet::open_retained_read(path).map_err(super::storage)?;
        Self::open_described(ms, options, described, false, true, Some(grant))
    }

    /// Survey storage including the worst case of a change every time,
    /// and a bit per baseline only for within-time predicates. No plan
    /// is needed when MAIN lacks the spectrum column.
    ///
    /// # Panics
    /// If `id` is not a partition of this observation.
    #[must_use]
    pub fn weight_selection_bytes(&self, id: PartitionId, within_time: bool) -> usize {
        if !self
            .ms
            .main_table()
            .schema()
            .is_some_and(|s| s.contains_column(SPECTRUM))
        {
            return 0;
        }
        let grid = &self.partitions[id.0 as usize].grid;
        let masks = if within_time {
            grid.baselines.len().div_ceil(64)
        } else {
            0
        };
        // A scalar catalogue label may grow when the selected rows are spectral.
        2 * size_of::<Msv2WeightSelection>()
            + grid.times_s.len() * (1 + masks * 8)
            + self.catalogue.partition(id).data_groups.len() * SPECTRUM.len()
            + if grid.array.is_none() {
                size_of::<SeveralArrays>() + grid.rows * size_of::<(u32, i32)>() + grid.cells.len()
            } else {
                0
            }
    }

    /// Begin a selection after admitting [`Self::weight_selection_bytes`].
    ///
    /// # Panics
    /// If `id` is not a partition of this observation.
    #[must_use]
    pub fn weight_selection(
        &self,
        id: PartitionId,
        within_time: bool,
    ) -> Option<Msv2WeightSelection> {
        if self.weight_selection_bytes(id, within_time) == 0 {
            return None;
        }
        let grid = &self.partitions[id.0 as usize].grid;
        let baselines = grid.baselines.len();
        let times = grid.times_s.len();
        Some(Msv2WeightSelection {
            id,
            times: vec![Source::Excluded; times],
            masks: if within_time {
                vec![0; times * baselines.div_ceil(64)]
            } else {
                Vec::new()
            },
            baselines,
            rows: 0,
            arrays: grid.array.is_none().then(|| {
                Box::new(SeveralArrays {
                    keys: Vec::with_capacity(grid.rows),
                    sources: vec![Source::Excluded; grid.cells.len()],
                })
            }),
            mixed: false,
        })
    }

    /// Bind the surveyed rows before sharing the catalogue. Return the
    /// survey bytes to retain with the observation. `grant` admits reusable
    /// shape scratch, including any bounded virtual-column fallback.
    ///
    /// # Errors
    /// If the catalogue is shared, a selection does not fit its grid, or
    /// the grant or a bounded probe refuses the request.
    pub fn bind_selected_weights(
        &mut self,
        mut selections: Vec<Msv2WeightSelection>,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<usize, ObservationError> {
        if selections.is_empty() {
            return Ok(0);
        }
        let catalogue = Arc::get_mut(&mut self.catalogue)
            .ok_or_else(|| invalid("bind selected weights before sharing the MSv2 catalogue"))?;
        for selection in &selections {
            let i = selection.id.0 as usize;
            let grid = &self
                .partitions
                .get(i)
                .ok_or_else(|| invalid("unknown weight partition"))?
                .grid;
            if selection.times.len() != grid.times_s.len()
                || selection.baselines != grid.baselines.len()
            {
                return Err(invalid("selected weights do not match the MSv2 grid"));
            }
        }
        let partitions = &self.partitions;
        resolve(self.ms.main_table(), partitions, &mut selections, grant)?;
        let mut retained = 0;
        for mut selection in selections {
            let i = selection.id.0 as usize;
            let partition = &mut self.partitions[i];
            // A successful rebind replaces even an old sparse or mixed
            // mask. An explicitly empty selection remains all padding.
            partition.selected_weights = None;
            let sources = if let Some(arrays) = &mut selection.arrays {
                arrays.keys = Vec::new();
                &arrays.sources
            } else {
                &selection.times
            };
            let spectral = sources.contains(&Source::Spectrum);
            selection.mixed = spectral && sources.contains(&Source::Scalar);
            partition.spectral_weights = Some(spectral);
            let column = if spectral { SPECTRUM } else { "WEIGHT" };
            for group in &mut catalogue.partitions[i].data_groups {
                if group.weights != column {
                    retained += column.len().saturating_sub(group.weights.capacity());
                    group.weights = column.to_owned();
                }
            }
            if selection.mixed || selection.rows != partition.grid.rows {
                retained += selection.held_bytes();
                partition.selected_weights = Some(Box::new(selection));
            }
        }
        Ok(retained)
    }
}

fn resolve(
    main: &casa_tables::Table,
    partitions: &[super::Partition],
    selections: &mut [Msv2WeightSelection],
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
) -> Result<(), ObservationError> {
    let interleaved = selections.iter().any(|s| {
        let grid = &partitions[s.id.0 as usize].grid;
        s.arrays.is_some()
            || grid
                .field_per_time
                .iter()
                .any(|f| *f != grid.field_per_time[0])
    });
    if interleaved {
        return resolve_chunk(main, partitions, selections, true, &mut None, grant);
    }
    // As for imaging's first visibility, CASA groups by array, field
    // and DATA_DESC_ID before time. A scan or processor split of a
    // single integration must not introduce another probe.
    let key = |s: &Msv2WeightSelection| {
        let p = &partitions[s.id.0 as usize];
        (
            p.grid.array,
            p.grid.field_per_time[0].0,
            p.data_description_id,
        )
    };
    selections.sort_unstable_by_key(key);
    let mut previous = None;
    for chunk in selections.chunk_by_mut(|a, b| key(a) == key(b)) {
        resolve_chunk(main, partitions, chunk, false, &mut previous, grant)?;
    }
    Ok(())
}

/// A single-array grid needs a location per time. Only combined grids
/// require one per physical row to distinguish simultaneous arrays.
struct Probe {
    partition: usize,
    slot: usize,
    row: u32,
    array: i32,
}

impl Probe {
    fn identity(
        &self,
        partitions: &[super::Partition],
        chunk: &[Msv2WeightSelection],
    ) -> ((i32, u32, u32), f64) {
        let selection = &chunk[self.partition];
        let p = &partitions[selection.id.0 as usize];
        let time = if selection.arrays.is_some() {
            self.slot / selection.baselines
        } else {
            self.slot
        };
        (
            (
                self.array,
                p.grid.field_per_time[time].0,
                p.data_description_id,
            ),
            p.grid.times_s[time],
        )
    }
}

fn resolve_chunk(
    main: &casa_tables::Table,
    partitions: &[super::Partition],
    chunk: &mut [Msv2WeightSelection],
    interleaved: bool,
    previous: &mut Option<(u32, Source)>,
    grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
) -> Result<(), ObservationError> {
    let grid = |s: &Msv2WeightSelection| &partitions[s.id.0 as usize].grid;
    let cells = main.column_accessor(SPECTRUM).map_err(super::table_error)?;
    let times = chunk.iter().map(|s| s.times.len()).sum::<usize>();
    let capacity = if interleaved {
        chunk
            .iter()
            .map(|s| {
                if s.arrays.is_some() {
                    grid(s).rows
                } else {
                    s.times.len()
                }
            })
            .sum()
    } else if chunk.len() == 1 {
        times.min(PROBES)
    } else {
        times
    };
    let slots = capacity.saturating_mul(size_of::<Probe>());
    // Use the table reader's owned-cell header and row-slot allowance
    // for a shape, plus its fixed reader workspace or the manager's
    // larger workspace. No numerical arrays are held by this probe.
    let footprint = SelectedReadFootprint::WholeCells;
    let fixed = footprint.staging_fixed_bytes(0).unwrap_or(usize::MAX);
    let per_probe = footprint.staging_bytes_per_row(0).unwrap_or(usize::MAX);
    let workspace = cells
        .checked_array_workspace_bytes()
        .unwrap_or(fixed)
        .max(fixed);
    grant(
        slots
            .saturating_add(workspace)
            .saturating_add(PROBES.saturating_mul(per_probe)),
    )?;
    let mut probes = Vec::with_capacity(capacity);
    // Only an already ordered, single-key grid is streamed across slabs.
    let mut last = None;
    let mut prior = None;
    let mut carry = None;
    for start in (0..times).step_by(if interleaved { times } else { capacity }) {
        probes.clear();
        for (partition, selection) in chunk.iter_mut().enumerate() {
            let grid = grid(selection);
            let end = if interleaved {
                selection.times.len()
            } else {
                (start + capacity).min(selection.times.len())
            };
            collect_probes(grid, selection, partition, start..end, &mut probes)?;
        }
        if interleaved || chunk.len() > 1 {
            probes.sort_unstable_by(|a, b| {
                let (ka, ta) = a.identity(partitions, chunk);
                let (kb, tb) = b.identity(partitions, chunk);
                ka.cmp(&kb)
                    .then_with(|| ta.total_cmp(&tb))
                    .then(a.row.cmp(&b.row))
            });
        }
        for batch in probes.chunks(PROBES) {
            let mut rows = [0; PROBES];
            let mut count = 0;
            let mut seen = prior;
            for probe in batch {
                let id = probe.identity(partitions, chunk);
                if seen != Some(id) {
                    rows[count] = probe.row as usize;
                    count += 1;
                    seen = Some(id);
                }
            }
            let shapes = (count != 0).then(|| cells.array_shapes_uncached(&rows[..count]));
            let mut k = 0;
            for probe in batch {
                let id = probe.identity(partitions, chunk);
                let selection = &mut chunk[probe.partition];
                if prior != Some(id) {
                    let spw = partitions[selection.id.0 as usize].spectral_window_id;
                    if prior.is_none_or(|(key, _)| key != id.0) {
                        // VI2 refreshes at each integration of a new window.
                        // A new chunk in the same window keeps the last source.
                        carry = previous
                            .filter(|(window, _)| *window == spw)
                            .map(|(_, s)| s);
                    }
                    let choice = if let Some(source) = carry {
                        source
                    } else {
                        match &shapes {
                            Some(Ok(shapes)) => source(
                                shapes[k]
                                    .as_ref()
                                    .is_some_and(|s| !s.is_empty() && !s.contains(&0)),
                            ),
                            _ => source(has_content(
                                main,
                                SPECTRUM,
                                rows[k],
                                SpectrumProbe::Bounded,
                                &mut |scratch| grant(slots.saturating_add(scratch)),
                            )?),
                        }
                    };
                    k += 1;
                    last = Some(choice);
                    *previous = Some((spw, choice));
                    prior = Some(id);
                }
                let destination = match &mut selection.arrays {
                    Some(arrays) => &mut arrays.sources,
                    None => &mut selection.times,
                };
                destination[probe.slot] = last.expect("a selected time has a probe");
            }
        }
    }
    Ok(())
}

fn collect_probes(
    grid: &Grid,
    selection: &mut Msv2WeightSelection,
    partition: usize,
    times: Range<usize>,
    probes: &mut Vec<Probe>,
) -> Result<(), ObservationError> {
    for time in times {
        if selection.times[time] == Source::Excluded {
            continue;
        }
        let mut first = NO_ROW;
        for (baseline, &row) in grid.cells(time..time + 1).iter().enumerate() {
            if row == NO_ROW || !selection.includes(time, baseline) {
                continue;
            }
            if let Some(arrays) = &selection.arrays {
                let &(actual, array) = arrays
                    .keys
                    .get(selection.rows)
                    .ok_or_else(|| invalid("missing selected ARRAY_ID"))?;
                if actual != row {
                    return Err(invalid("ARRAY_ID and surveyed row order disagree"));
                }
                probes.push(Probe {
                    partition,
                    slot: time * selection.baselines + baseline,
                    row,
                    array,
                });
            }
            first = first.min(row);
            selection.rows += 1;
        }
        if first == NO_ROW {
            selection.times[time] = Source::Excluded;
        } else if let Some(array) = grid.array {
            probes.push(Probe {
                partition,
                slot: time,
                row: first,
                array,
            });
        }
    }
    if let Some(arrays) = &selection.arrays
        && selection.rows != arrays.keys.len()
    {
        return Err(invalid("extra selected ARRAY_ID values"));
    }
    Ok(())
}

fn source(present: bool) -> Source {
    if present {
        Source::Spectrum
    } else {
        Source::Scalar
    }
}

impl Msv2WeightSelection {
    /// Include a surveyed time, returning its baseline mask for the survey
    /// to fill in grid order if it tests individual samples.
    ///
    /// # Errors
    /// If the time does not belong to this grid.
    pub fn include_time(
        &mut self,
        ms: &Msv2Observation,
        time_s: f64,
    ) -> Result<Msv2SelectedBaselines<'_>, ObservationError> {
        let grid = &ms.partitions[self.id.0 as usize].grid;
        let time = grid
            .times_s
            .binary_search_by(|stored| stored.total_cmp(&time_s))
            .map_err(|_| invalid("selected time missing from MSv2 grid"))?;
        self.times[time] = Source::Scalar;
        let stride = self.masks.len() / self.times.len();
        Ok(Msv2SelectedBaselines(
            &mut self.masks[time * stride..(time + 1) * stride],
        ))
    }

    /// On a combined grid, record the survey's selected physical MAIN rows
    /// and their ARRAY_IDs in grid order, once for each selected time.
    ///
    /// # Errors
    /// If the grid or dimensions do not match the selected array rows.
    pub fn record_arrays(
        &mut self,
        rows: &[usize],
        arrays: &[i32],
    ) -> Result<(), ObservationError> {
        let Some(plan) = &mut self.arrays else {
            return Err(invalid("expected a combined array grid"));
        };
        if rows.len() != arrays.len() || rows.len() > plan.keys.capacity() - plan.keys.len() {
            return Err(invalid("invalid selected ARRAY_ID count"));
        }
        for (&row, &array) in rows.iter().zip(arrays) {
            plan.keys.push((
                u32::try_from(row).map_err(|_| invalid("invalid selected MAIN row"))?,
                array,
            ));
        }
        Ok(())
    }

    pub(super) fn held_bytes(&self) -> usize {
        size_of::<Self>()
            + self.times.capacity()
            + self.masks.capacity() * 8
            + self
                .arrays
                .as_ref()
                .map_or(0, |a| size_of::<SeveralArrays>() + a.sources.capacity())
    }

    fn includes(&self, time: usize, baseline: usize) -> bool {
        self.masks.is_empty()
            || self.masks[time * self.baselines.div_ceil(64) + baseline / 64]
                & (1 << (baseline % 64))
                != 0
    }

    pub(super) fn present(&self, start: usize, sample: usize) -> bool {
        let time = start + sample / self.baselines;
        self.times[time] != Source::Excluded && self.includes(time, sample % self.baselines)
    }

    pub(super) fn spectral(&self, start: usize, sample: usize) -> bool {
        if let Some(arrays) = &self.arrays {
            arrays.sources[start * self.baselines + sample] == Source::Spectrum
        } else {
            self.times[start + sample / self.baselines] == Source::Spectrum
        }
    }

    pub(super) fn count(&self, grid: &Grid, times: Range<usize>) -> usize {
        if times.len() == self.times.len() {
            return self.rows;
        }
        grid.cells(times.clone())
            .iter()
            .enumerate()
            .filter(|&(sample, &row)| row != NO_ROW && self.present(times.start, sample))
            .count()
    }
}

/// Baselines admitted at one surveyed time. The empty mask needs no
/// per-sample work when the selection applies to the whole integration.
#[derive(Default)]
pub struct Msv2SelectedBaselines<'a>(&'a mut [u64]);

impl Msv2SelectedBaselines<'_> {
    /// Include the ordinal of a baseline in this partition's grid.
    ///
    /// # Panics
    /// If the ordinal exceeds the allocated baseline mask.
    pub fn include(&mut self, ordinal: usize) {
        if !self.0.is_empty() {
            self.0[ordinal / 64] |= 1 << (ordinal % 64);
        }
    }
}
