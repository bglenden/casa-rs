// SPDX-License-Identifier: LGPL-3.0-or-later
//! Freeze the stored-weight source of each selected integration before
//! payload admission. Keep the physical grid intact for row identity and
//! writeback. Only a traversal requesting stored weights sees the mask.

use std::collections::BTreeSet;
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
        let per_time = size_of::<Source>().saturating_add(masks.saturating_mul(size_of::<u64>()));
        let combined = if grid.array.is_none() {
            size_of::<SeveralArrays>()
                .saturating_add(grid.rows.saturating_mul(size_of::<(u32, i32)>()))
                .saturating_add(grid.cells.len().saturating_mul(size_of::<Source>()))
        } else {
            0
        };
        // A scalar catalogue label may grow when the selected rows are spectral.
        size_of::<Msv2WeightSelection>()
            .saturating_mul(2)
            .saturating_add(grid.times_s.len().saturating_mul(per_time))
            .saturating_add(
                self.catalogue
                    .partition(id)
                    .data_groups
                    .len()
                    .saturating_mul(SPECTRUM.len()),
            )
            .saturating_add(combined)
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
                vec![0; times.saturating_mul(baselines.div_ceil(64))]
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
        if !self
            .ms
            .main_table()
            .schema()
            .is_some_and(|s| s.contains_column(SPECTRUM))
        {
            return Err(invalid("MAIN has no WEIGHT_SPECTRUM column to bind"));
        }
        let mut seen_partitions = BTreeSet::new();
        for selection in &selections {
            let i = selection.id.0 as usize;
            if !seen_partitions.insert(selection.id) {
                return Err(invalid("duplicate weight partition selection"));
            }
            let grid = &self
                .partitions
                .get(i)
                .ok_or_else(|| invalid("unknown weight partition"))?
                .grid;
            let expected_mask = grid
                .times_s
                .len()
                .checked_mul(grid.baselines.len().div_ceil(64))
                .ok_or_else(|| invalid("selected weight mask size overflow"))?;
            if selection.times.len() != grid.times_s.len()
                || selection.baselines != grid.baselines.len()
                || selection.arrays.is_some() != grid.array.is_none()
                || selection
                    .arrays
                    .as_ref()
                    .is_some_and(|a| a.sources.len() != grid.cells.len())
                || (!selection.masks.is_empty() && selection.masks.len() != expected_mask)
            {
                return Err(invalid("selected weights do not match the MSv2 grid"));
            }
        }
        let partitions = &self.partitions;
        resolve(self.ms.main_table(), partitions, &mut selections, grant)?;
        let mut retained = 0usize;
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
                    retained = retained
                        .saturating_add(column.len().saturating_sub(group.weights.capacity()));
                    group.weights = column.to_owned();
                }
            }
            if selection.mixed || selection.rows != partition.grid.rows {
                retained = retained.saturating_add(selection.held_bytes());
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
                .first()
                .is_some_and(|first| grid.field_per_time.iter().any(|f| f != first))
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
            p.grid.field_per_time.first().map_or(0, |f| f.0),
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
    /// Integration identity `((array, field, data_desc_id), time_bits)` using
    /// exact IEEE bit identity to stay consistent with `Index::build` and
    /// `f64::total_cmp` on `-0.0` and `NaN`.
    fn identity(
        &self,
        partitions: &[super::Partition],
        chunk: &[Msv2WeightSelection],
    ) -> ((i32, u32, u32), u64) {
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
            p.grid.times_s[time].to_bits(),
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
    if times == 0 {
        return Ok(());
    }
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
    let step = if interleaved { times } else { capacity }.max(1);
    for start in (0..times).step_by(step) {
        probes.clear();
        for (partition, selection) in chunk.iter_mut().enumerate() {
            let grid = grid(selection);
            let end = if interleaved {
                selection.times.len()
            } else {
                start.saturating_add(capacity).min(selection.times.len())
            };
            collect_probes(grid, selection, partition, start..end, &mut probes)?;
        }
        if interleaved || chunk.len() > 1 {
            probes.sort_unstable_by(|a, b| {
                let (ka, ta) = a.identity(partitions, chunk);
                let (kb, tb) = b.identity(partitions, chunk);
                ka.cmp(&kb)
                    .then_with(|| f64::from_bits(ta).total_cmp(&f64::from_bits(tb)))
                    .then(a.row.cmp(&b.row))
            });
        }
        for batch in probes.chunks(PROBES) {
            let mut rows = [0; PROBES];
            let mut count = 0;
            let mut sim_prior = prior;
            let mut sim_prev_spw = previous.map(|(window, _)| window);
            let mut sim_carry = carry.is_some();
            for probe in batch {
                let id = probe.identity(partitions, chunk);
                if sim_prior != Some(id) {
                    let spw = partitions[chunk[probe.partition].id.0 as usize].spectral_window_id;
                    if sim_prior.is_none_or(|(key, _)| key != id.0) {
                        sim_carry = sim_prev_spw == Some(spw);
                    }
                    if !sim_carry {
                        rows[count] = probe.row as usize;
                        count += 1;
                    }
                    sim_prev_spw = Some(spw);
                    sim_prior = Some(id);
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
                        let choice = match &shapes {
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
                        };
                        k += 1;
                        choice
                    };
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
    /// If the time does not belong to this grid, or `ms` does not match this
    /// selection's partition grid.
    pub fn include_time(
        &mut self,
        ms: &Msv2Observation,
        time_s: f64,
    ) -> Result<Msv2SelectedBaselines<'_>, ObservationError> {
        let grid = &ms
            .partitions
            .get(self.id.0 as usize)
            .ok_or_else(|| invalid("unknown weight partition"))?
            .grid;
        if grid.times_s.len() != self.times.len() || grid.baselines.len() != self.baselines {
            return Err(invalid("selected weights do not match the MSv2 grid"));
        }
        let time = grid
            .times_s
            .binary_search_by(|stored| stored.total_cmp(&time_s))
            .map_err(|_| invalid("selected time missing from MSv2 grid"))?;
        self.times[time] = Source::Scalar;
        let stride = if self.masks.is_empty() {
            0
        } else {
            self.baselines.div_ceil(64)
        };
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
        for &row in rows {
            let valid = u32::try_from(row).ok().filter(|&id| id != NO_ROW);
            if valid.is_none() {
                return Err(invalid("invalid selected MAIN row"));
            }
        }
        for (&row, &array) in rows.iter().zip(arrays) {
            plan.keys.push((row as u32, array));
        }
        Ok(())
    }

    pub(super) fn held_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(self.times.capacity().saturating_mul(size_of::<Source>()))
            .saturating_add(self.masks.capacity().saturating_mul(size_of::<u64>()))
            .saturating_add(self.arrays.as_ref().map_or(0, |a| {
                size_of::<SeveralArrays>()
                    .saturating_add(a.keys.capacity().saturating_mul(size_of::<(u32, i32)>()))
                    .saturating_add(a.sources.capacity().saturating_mul(size_of::<Source>()))
            }))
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

#[cfg(all(test, unix))]
mod tests {
    use std::fs::File;
    use std::path::Path;

    use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions};
    use ndarray::{ArrayD, IxDyn};

    use super::*;

    fn build_two_time_ms(root: &Path, times: [f64; 2], spectral: [bool; 2]) -> std::path::PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            File::open(archive).expect("archive"),
        ))
        .unpack(root)
        .expect("unpack");
        let path = root.join("ms_trial.ms");
        let mut main = Table::open(TableOptions::new(&path)).expect("open MAIN");
        let template = main.rows().expect("rows")[0].clone();
        if !main.schema().is_some_and(|s| s.contains_column(SPECTRUM)) {
            main.add_column(
                ColumnSchema::array_variable(SPECTRUM, PrimitiveType::Float32, Some(2)),
                None,
            )
            .expect("add WEIGHT_SPECTRUM");
        }
        let existing: Vec<usize> = (0..main.row_count()).collect();
        main.remove_rows(&existing).expect("clear");
        for (idx, (&t, &has_ws)) in times.iter().zip(&spectral).enumerate() {
            let mut row = template.clone();
            row.upsert("TIME", Value::Scalar(ScalarValue::Float64(t)));
            row.upsert("ANTENNA1", Value::Scalar(ScalarValue::Int32(0)));
            row.upsert("ANTENNA2", Value::Scalar(ScalarValue::Int32(1)));
            row.upsert("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0)));
            if has_ws {
                row.upsert(
                    SPECTRUM,
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[4, 8]), 2.0))),
                );
            }
            main.add_row(row).expect("add row");
            let _ = idx;
        }
        main.save(TableOptions::new(&path)).expect("save");
        path
    }

    #[test]
    fn signed_zero_times_probe_distinct_weight_sources() {
        let root = tempfile::tempdir().expect("tempdir");
        // -0.0 has WEIGHT_SPECTRUM; +0.0 does not. Index::build treats them as two distinct
        // times via to_bits(), so +0.0 must be probed rather than colliding with -0.0.
        let path = build_two_time_ms(root.path(), [-0.0, 0.0], [true, false]);
        let mut obs =
            Msv2Observation::open_for_selection(&path, &Default::default(), &mut |_| Ok(()))
                .expect("open");
        let id = PartitionId(0);
        let mut sel = obs.weight_selection(id, false).expect("selection");
        sel.include_time(&obs, -0.0).expect("-0.0");
        sel.include_time(&obs, 0.0).expect("+0.0");
        obs.bind_selected_weights(vec![sel], &mut |_| Ok(()))
            .expect("bind");
        let bound = obs.partitions[0]
            .selected_weights
            .as_ref()
            .expect("mixed selection retained");
        assert!(bound.mixed, "-0.0 spectral + +0.0 scalar must be mixed");
        assert!(bound.spectral(0, 0));
        assert!(!bound.spectral(1, 0));
    }

    #[test]
    fn bind_selected_weights_rejects_duplicates_and_record_arrays_is_atomic() {
        let root = tempfile::tempdir().expect("tempdir");
        let path = build_two_time_ms(root.path(), [10.0, 20.0], [true, false]);
        let mut obs =
            Msv2Observation::open_for_selection(&path, &Default::default(), &mut |_| Ok(()))
                .expect("open");
        let id = PartitionId(0);
        let s1 = obs.weight_selection(id, false).expect("s1");
        let s2 = obs.weight_selection(id, false).expect("s2");
        let err = obs
            .bind_selected_weights(vec![s1, s2], &mut |_| Ok(()))
            .expect_err("duplicate partition must be rejected");
        assert!(matches!(err, ObservationError::InvalidStore { .. }));

        // Mismatched mask length must be rejected before probing.
        let mut bad_mask = obs.weight_selection(id, true).expect("mask");
        bad_mask.masks.pop();
        assert!(
            obs.bind_selected_weights(vec![bad_mask], &mut |_| Ok(()))
                .is_err()
        );

        // `record_arrays` must reject NO_ROW (u32::MAX) atomically without partial push.
        let mut combined = obs.weight_selection(id, false).expect("sel");
        combined.arrays = Some(Box::new(SeveralArrays {
            keys: Vec::with_capacity(2),
            sources: vec![Source::Excluded; 2],
        }));
        assert!(
            combined
                .record_arrays(&[0, NO_ROW as usize], &[0, 1])
                .is_err()
        );
        assert!(
            combined.arrays.as_ref().unwrap().keys.is_empty(),
            "failed record_arrays must not leave partial entries"
        );
    }
}
