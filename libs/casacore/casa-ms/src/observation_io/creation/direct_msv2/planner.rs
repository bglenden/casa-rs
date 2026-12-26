// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical-order row planner and static input specification for direct
//! MSv2-to-MSv2 streaming ([`super::stream_input`]).
//!
//! Reads MAIN's scalar key columns in bounded contiguous chunks (`KeyChunk`),
//! classifies each physical row `0..N` in `O(1)` amortized time using the
//! opening [`RowClassifier`], and packs physical rows into [`DirectBatch`]es.
//! When an input interleaves multiple compatible cell shapes (same `ncorr`,
//! correlation template, and feed pair) and the admitted budget holds multiple
//! shape slots, rows are grouped per shape for batched `TileReadSession` reads
//! (preventing read-ahead thrashing across TSM hypercubes) while preserving
//! exact physical [`ShapeRun`] order for streamed output writes.

use casa_core::measures::MjdHighPrec;
use casa_observation::{AntennaId, Correlation, ObservationError, OrderedBaseline, PartitionId};
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, Table};

use super::super::msv2_rows::{BaselineOrder, ColumnSource, MainRows, RowMap, StateIds};
use super::{DirectBatch, MAX_MULTI_SHAPE_SLOTS, ShapeRun};
use crate::observation_io::msv2::{Msv2Observation, RowClassifier, RowKey};
use crate::observation_io::update::{request_error, storage};

/// Maximum physical rows read per contiguous scalar-key chunk.
pub(super) const MAX_KEY_CHUNK_ROWS: usize = 8192;

/// Key governing whether rows share one TSM hypercube shape and correlation/spectrum layout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in super::super) struct RunCompatKey {
    pub(in super::super) shape: [usize; 2],
    /// Index into [`InputSpec::corr_templates`] and [`InputSpec::reverse_orders`].
    pub(super) corr_signature: u16,
    /// Bitmask of definedness for present spectrum columns (bit `i` = column `i`).
    pub(super) spectra_mask: u8,
    /// Feed pair (`FEED1`, `FEED2`), constant across a compatible batch.
    pub(in super::super) feeds: [i32; 2],
}

/// Static per-partition metadata resolved once per input (`O(P)` memory).
#[derive(Clone, Copy, Debug)]
pub(super) struct PartitionMeta {
    pub(super) compat: RunCompatKey,
    pub(super) cell: usize,
    pub(super) data_description: i32,
    pub(super) observation: i32,
    pub(super) processor: i32,
    pub(super) scan_offset: i32,
    /// Constant mapped `STATE_ID` for this partition, or `None` for per-row lookup.
    pub(super) fixed_state: Option<i32>,
}

/// Static column, scaling, and partition metadata for one MSv2 input.
pub(super) struct InputSpec<'a> {
    pub(super) main: &'a Table,
    pub(super) classifier: &'a RowClassifier,
    pub(super) map: &'a RowMap,
    pub(super) total_rows: usize,
    pub(super) partitions: Vec<PartitionMeta>,
    pub(super) single_partition: bool,
    pub(super) corr_templates: Vec<&'a [Correlation]>,
    pub(super) reverse_orders: Vec<Option<[u8; Correlation::ALL.len()]>>,
    pub(super) columns: Vec<ColumnSource>,
    pub(super) group_columns: Vec<&'a str>,
    pub(super) flag_column: &'a str,
    pub(super) uvw_column: &'a str,
    pub(super) any_float_data: bool,
    pub(super) has_sigma: bool,
    pub(super) has_initial_model: bool,
    pub(super) spectra_names: Vec<&'static str>,
    pub(super) spectra_present: Vec<bool>,
    pub(super) canonicalize: bool,
    pub(super) any_per_row_state: bool,
    pub(super) weight_scale: f32,
    pub(super) inv_sqrt_scale: f32,
    pub(super) max_corr: usize,
    pub(super) min_cell: usize,
    pub(super) max_cell: usize,
    pub(super) total_cells: usize,
    /// Number of different layouts, capped by the number a batch can use.
    pub(super) distinct_compat_count: usize,
}

impl<'a> InputSpec<'a> {
    pub(super) fn new(
        source: &'a Msv2Observation,
        map: &'a RowMap,
        main_rows: &MainRows,
    ) -> Result<Self, ObservationError> {
        let catalogue = source.catalogue();
        let partition_count = catalogue.partitions.len();
        let main = source.measurement_set().main_table();
        let total_rows = main.row_count();
        let schema = main.schema();
        let has_column = |name: &str| schema.is_some_and(|s| s.contains_column(name));
        let spectra_names = main_rows.spectra_names().to_vec();
        let spectra_present: Vec<bool> = spectra_names.iter().map(|&n| has_column(n)).collect();
        let single_partition = partition_count == 1;
        let probe_spectra = !single_partition && spectra_present.iter().any(|&p| p);

        let mut corr_templates: Vec<&'a [Correlation]> = Vec::new();
        let mut reverse_orders: Vec<Option<[u8; Correlation::ALL.len()]>> = Vec::new();
        let mut partitions = Vec::with_capacity(partition_count);
        let mut first_groups: Option<(Vec<&'a str>, Vec<ColumnSource>, &'a str, &'a str)> = None;
        let mut any_per_row_state = false;
        let mut max_corr = 0usize;
        let mut min_cell = usize::MAX;
        let mut max_cell = 0usize;
        let mut total_cells = 0usize;
        // Cap the slot count here. Each partition still keeps its own
        // layout for row routing.
        let mut slot_keys = [RunCompatKey::default(); MAX_MULTI_SHAPE_SLOTS];
        let mut distinct_compat_count = 0;

        for id in catalogue.partition_ids() {
            let entry = catalogue.partition(id);
            debug_assert_eq!(entry.time_origin, MjdHighPrec::new(0.0, 0.0));
            let placement = &map.partitions[id.0 as usize];
            let shape = [entry.correlations.len(), entry.frequencies_hz.len()];
            let cell = shape[0].saturating_mul(shape[1]);
            let part_rows = source.grid_view(id).rows;
            max_corr = max_corr.max(shape[0]);
            if cell > 0 {
                min_cell = min_cell.min(cell);
                max_cell = max_cell.max(cell);
            }
            total_cells = total_cells.saturating_add(part_rows.saturating_mul(cell));

            let mut group_columns = Vec::with_capacity(placement.groups.len());
            for name in &placement.groups {
                let (_, group) = entry
                    .data_group(name)
                    .ok_or_else(|| request_error(format!("partition lacks data group {name}")))?;
                group_columns.push(group.visibilities.as_str());
            }
            let (_, first_group) = entry
                .data_group(&placement.groups[0])
                .ok_or_else(|| request_error("partition lacks its first data group"))?;
            let flag_col = first_group.flags.as_str();
            let uvw_col = first_group.uvw.as_str();
            match &first_groups {
                None => {
                    first_groups =
                        Some((group_columns, placement.columns.clone(), flag_col, uvw_col));
                }
                Some((gc, cols, fc, uc)) => {
                    if *gc != group_columns
                        || *cols != placement.columns
                        || *fc != flag_col
                        || *uc != uvw_col
                    {
                        return Err(request_error(
                            "partitions of one MSv2 input have incompatible column mappings",
                        ));
                    }
                }
            }

            let corr_sig = match corr_templates
                .iter()
                .position(|&existing| existing == entry.correlations.as_slice())
            {
                Some(idx) => {
                    if reverse_orders[idx].is_none() && placement.reversed.is_some() {
                        reverse_orders[idx] = placement.reversed;
                    }
                    idx
                }
                None => {
                    let idx = corr_templates.len();
                    corr_templates.push(entry.correlations.as_slice());
                    reverse_orders.push(placement.reversed);
                    idx
                }
            };
            let corr_signature = u16::try_from(corr_sig)
                .map_err(|_| request_error("too many distinct correlation layouts in one input"))?;

            let mut spectra_mask = 0u8;
            if probe_spectra && let Some(first_row) = source.first_row(id) {
                for (bit, (&name, &present)) in
                    spectra_names.iter().zip(&spectra_present).enumerate()
                {
                    if present && bit < 8 {
                        let defined = main
                            .column_accessor(name)
                            .map_err(storage)?
                            .array_shapes_uncached(&[first_row as usize])
                            .map_err(storage)?
                            .first()
                            .is_some_and(Option::is_some);
                        if defined {
                            spectra_mask |= 1u8 << bit;
                        }
                    }
                }
            }

            let fixed_state = match placement.state {
                StateIds::One(state) => Some(state),
                StateIds::Intents => Some(
                    main_rows
                        .output_intent_state(placement.output)
                        .unwrap_or(-1),
                ),
                StateIds::PerRow(_) => {
                    any_per_row_state = true;
                    None
                }
            };
            let feeds = main_rows.output_feeds(placement.output);
            let compat = RunCompatKey {
                shape,
                corr_signature,
                spectra_mask,
                feeds,
            };
            if distinct_compat_count < MAX_MULTI_SHAPE_SLOTS
                && !slot_keys[..distinct_compat_count].contains(&compat)
            {
                slot_keys[distinct_compat_count] = compat;
                distinct_compat_count += 1;
            }
            partitions.push(PartitionMeta {
                compat,
                cell,
                data_description: main_rows.output_data_description(placement.output),
                observation: main_rows.output_observation(placement.output),
                processor: placement.processor,
                scan_offset: placement.scan_offset,
                fixed_state,
            });
        }

        let (group_columns, columns, flag_column, uvw_column) = first_groups
            .ok_or_else(|| request_error("MSv2 input holds no partitions to stream"))?;
        let any_float_data = group_columns.contains(&"FLOAT_DATA");
        let has_initial_model = columns.contains(&ColumnSource::InitialModel);
        if min_cell == usize::MAX {
            min_cell = 0;
        }
        Ok(Self {
            main,
            classifier: source.row_classifier(),
            map,
            total_rows,
            partitions,
            single_partition,
            corr_templates,
            reverse_orders,
            columns,
            group_columns,
            flag_column,
            uvw_column,
            any_float_data,
            has_sigma: has_column("SIGMA"),
            has_initial_model,
            spectra_names,
            spectra_present,
            canonicalize: map.baseline_order == BaselineOrder::Canonicalize,
            any_per_row_state,
            weight_scale: map.weight_scale,
            inv_sqrt_scale: 1.0 / map.weight_scale.sqrt(),
            max_corr,
            min_cell,
            max_cell,
            total_cells,
            distinct_compat_count,
        })
    }

    /// Approximate heap bytes retained by this static metadata struct (`O(P)`).
    pub(super) fn held_bytes(&self) -> usize {
        self.partitions.capacity() * size_of::<PartitionMeta>()
            + self.corr_templates.capacity() * size_of::<&[Correlation]>()
            + self.reverse_orders.capacity() * size_of::<Option<[u8; Correlation::ALL.len()]>>()
            + self.columns.capacity() * size_of::<ColumnSource>()
            + self.group_columns.capacity() * size_of::<&str>()
            + self.spectra_names.capacity() * size_of::<&str>()
            + self.spectra_present.capacity() * size_of::<bool>()
    }

    /// Bytes per row of scalar, small-array, and optional multi-slot routing
    /// storage in one [`DirectBatch`] with `slots` concurrent shape slots.
    pub(super) fn scalar_and_small_bytes_per_row(&self, slots: usize) -> usize {
        let multi = usize::from(!self.single_partition);
        let state_col = usize::from(!self.single_partition || self.any_per_row_state);
        let scalars = size_of::<usize>()
            + (4 + 3 * multi + state_col) * size_of::<i32>()
            + 4 * size_of::<f64>()
            + size_of::<bool>()
            + usize::from(self.canonicalize) * size_of::<bool>();
        let small_arrays = 3 * size_of::<f64>() + 2 * self.max_corr * size_of::<f32>();
        let routing = if slots > 1 {
            size_of::<ShapeRun>()
                + slots * (size_of::<usize>() + usize::from(self.canonicalize) * size_of::<bool>())
        } else {
            0
        };
        scalars + small_arrays + routing
    }

    /// Bytes per visibility/flag/spectrum element in one [`DirectBatch`].
    pub(super) fn elem_bytes(&self) -> usize {
        let vis_bytes = self.group_columns.len() * size_of::<num_complex::Complex32>();
        let flag_bytes = size_of::<bool>();
        let float_bytes = usize::from(self.any_float_data) * size_of::<f32>();
        let spectra_count = self.spectra_present.iter().filter(|&&p| p).count();
        let spectra_bytes = spectra_count * size_of::<f32>();
        (vis_bytes + flag_bytes + float_bytes + spectra_bytes).max(1)
    }

    /// Worst-case per-row bytes for the widest cell shape in this input.
    pub(super) fn max_row_bytes(&self) -> usize {
        self.scalar_and_small_bytes_per_row(1)
            .saturating_add(self.max_cell.saturating_mul(self.elem_bytes()))
            .max(1)
    }

    /// Bytes per row of [`KeyChunk`] for this input.
    pub(super) fn key_chunk_row_bytes(&self) -> usize {
        let int_cols = if self.single_partition {
            4 + usize::from(self.any_per_row_state)
        } else {
            10
        };
        size_of::<usize>() + int_cols * size_of::<i32>() + 4 * size_of::<f64>() + size_of::<bool>()
    }

    /// Reverse correlation permutation for `corr_signature`, or `&[]` if unused.
    pub(super) fn reverse_order(&self, corr_signature: u16, ncorr: usize) -> &[u8] {
        self.reverse_orders[corr_signature as usize]
            .as_ref()
            .map_or(&[][..], |order| &order[..ncorr])
    }

    /// Total estimated payload bytes across the entire input.
    pub(super) fn total_payload_bytes(&self) -> usize {
        self.total_rows
            .saturating_mul(self.scalar_and_small_bytes_per_row(1))
            .saturating_add(self.total_cells.saturating_mul(self.elem_bytes()))
    }
}

/// Reusable contiguous chunk of MAIN's scalar columns, sized strictly within
/// the admitted streaming budget so it never reallocates.
struct KeyChunk {
    cap: usize,
    read_partition_keys: bool,
    read_state: bool,
    rows: Vec<usize>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    field: Vec<i32>,
    scan_number: Vec<i32>,
    state: Vec<i32>,
    data_description: Vec<i32>,
    observation: Vec<i32>,
    feed1: Vec<i32>,
    feed2: Vec<i32>,
    processor: Vec<i32>,
    time: Vec<f64>,
    centroid: Vec<f64>,
    interval: Vec<f64>,
    exposure: Vec<f64>,
    row_flag: Vec<bool>,
}

impl KeyChunk {
    fn with_capacity(cap: usize, read_partition_keys: bool, read_state: bool) -> Self {
        let p_cap = if read_partition_keys { cap } else { 0 };
        let s_cap = if read_partition_keys || read_state {
            cap
        } else {
            0
        };
        Self {
            cap,
            read_partition_keys,
            read_state: read_partition_keys || read_state,
            rows: Vec::with_capacity(cap),
            antenna1: Vec::with_capacity(cap),
            antenna2: Vec::with_capacity(cap),
            field: Vec::with_capacity(cap),
            scan_number: Vec::with_capacity(cap),
            state: Vec::with_capacity(s_cap),
            data_description: Vec::with_capacity(p_cap),
            observation: Vec::with_capacity(p_cap),
            feed1: Vec::with_capacity(p_cap),
            feed2: Vec::with_capacity(p_cap),
            processor: Vec::with_capacity(p_cap),
            time: Vec::with_capacity(cap),
            centroid: Vec::with_capacity(cap),
            interval: Vec::with_capacity(cap),
            exposure: Vec::with_capacity(cap),
            row_flag: Vec::with_capacity(cap),
        }
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    fn read(&mut self, main: &Table, start: usize, end: usize) -> Result<(), ObservationError> {
        let count = end - start;
        debug_assert!(count <= self.cap);
        self.rows.clear();
        self.rows.extend(start..end);
        self.antenna1.clear();
        self.antenna2.clear();
        self.field.clear();
        self.scan_number.clear();
        self.state.clear();
        self.data_description.clear();
        self.observation.clear();
        self.feed1.clear();
        self.feed2.clear();
        self.processor.clear();
        self.time.clear();
        self.centroid.clear();
        self.interval.clear();
        self.exposure.clear();
        self.row_flag.clear();

        let mut destinations = Vec::with_capacity(15);
        destinations.push(RequiredScalarColumnDestination::new(
            "ANTENNA1",
            RequiredScalarColumnValuesMut::Int32(&mut self.antenna1),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "ANTENNA2",
            RequiredScalarColumnValuesMut::Int32(&mut self.antenna2),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "FIELD_ID",
            RequiredScalarColumnValuesMut::Int32(&mut self.field),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "SCAN_NUMBER",
            RequiredScalarColumnValuesMut::Int32(&mut self.scan_number),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "TIME",
            RequiredScalarColumnValuesMut::Float64(&mut self.time),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "TIME_CENTROID",
            RequiredScalarColumnValuesMut::Float64(&mut self.centroid),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "INTERVAL",
            RequiredScalarColumnValuesMut::Float64(&mut self.interval),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "EXPOSURE",
            RequiredScalarColumnValuesMut::Float64(&mut self.exposure),
        ));
        destinations.push(RequiredScalarColumnDestination::new(
            "FLAG_ROW",
            RequiredScalarColumnValuesMut::Bool(&mut self.row_flag),
        ));
        if self.read_state {
            destinations.push(RequiredScalarColumnDestination::new(
                "STATE_ID",
                RequiredScalarColumnValuesMut::Int32(&mut self.state),
            ));
        }
        if self.read_partition_keys {
            destinations.push(RequiredScalarColumnDestination::new(
                "DATA_DESC_ID",
                RequiredScalarColumnValuesMut::Int32(&mut self.data_description),
            ));
            destinations.push(RequiredScalarColumnDestination::new(
                "OBSERVATION_ID",
                RequiredScalarColumnValuesMut::Int32(&mut self.observation),
            ));
            destinations.push(RequiredScalarColumnDestination::new(
                "FEED1",
                RequiredScalarColumnValuesMut::Int32(&mut self.feed1),
            ));
            destinations.push(RequiredScalarColumnDestination::new(
                "FEED2",
                RequiredScalarColumnValuesMut::Int32(&mut self.feed2),
            ));
            destinations.push(RequiredScalarColumnDestination::new(
                "PROCESSOR_ID",
                RequiredScalarColumnValuesMut::Int32(&mut self.processor),
            ));
        }
        main.required_scalar_columns_for_rows_into(&self.rows, &mut destinations)
            .map_err(storage)?;
        if self.antenna1.len() != count
            || self.antenna2.len() != count
            || self.field.len() != count
            || self.scan_number.len() != count
            || self.time.len() != count
            || self.centroid.len() != count
            || self.interval.len() != count
            || self.exposure.len() != count
            || self.row_flag.len() != count
            || (self.read_state && self.state.len() != count)
            || (self.read_partition_keys
                && (self.data_description.len() != count
                    || self.observation.len() != count
                    || self.feed1.len() != count
                    || self.feed2.len() != count
                    || self.processor.len() != count))
        {
            return Err(request_error(
                "stored scalar columns do not match the chunk's row count",
            ));
        }
        Ok(())
    }
}

/// Scans physical MAIN rows `0..total_rows` sequentially, grouping rows into
/// bounded [`DirectBatch`]es in exact input row order while coalescing
/// interleaved shapes into per-shape read slots to avoid `TileReadSession`
/// read-ahead thrashing.
pub(super) struct PhysicalRowPlanner<'a> {
    spec: &'a InputSpec<'a>,
    row_cap: usize,
    slot_elem_cap: usize,
    max_slots: usize,
    next_row: usize,
    chunk: KeyChunk,
    chunk_pos: usize,
    last_classify: Option<(RowKey, PartitionId)>,
}

impl<'a> PhysicalRowPlanner<'a> {
    pub(super) fn new(
        spec: &'a InputSpec<'a>,
        (row_cap, slot_elem_cap, max_slots, key_chunk_cap): (usize, usize, usize, usize),
    ) -> Self {
        Self {
            spec,
            row_cap,
            slot_elem_cap,
            max_slots,
            next_row: 0,
            chunk: KeyChunk::with_capacity(
                key_chunk_cap,
                !spec.single_partition,
                spec.any_per_row_state,
            ),
            chunk_pos: 0,
            last_classify: None,
        }
    }

    pub(super) fn fill_next(&mut self, batch: &mut DirectBatch) -> Result<usize, ObservationError> {
        batch.clear();
        while self.next_row < self.spec.total_rows {
            if batch.rows.len() >= self.row_cap {
                break;
            }
            if self.chunk_pos >= self.chunk.len() {
                let end = (self.next_row + self.chunk.cap).min(self.spec.total_rows);
                self.chunk.read(self.spec.main, self.next_row, end)?;
                self.chunk_pos = 0;
            }
            let i = self.chunk_pos;
            let pid = if self.spec.single_partition {
                PartitionId(0)
            } else {
                self.spec.classifier.classify(
                    self.chunk.data_description[i],
                    self.chunk.state[i],
                    self.chunk.observation[i],
                    self.chunk.field[i],
                    [self.chunk.feed1[i], self.chunk.feed2[i]],
                    self.chunk.scan_number[i],
                    self.chunk.processor[i],
                    &mut self.last_classify,
                )?
            };
            let meta = &self.spec.partitions[pid.0 as usize];
            let Some(slot_idx) = self.select_slot(batch, meta) else {
                break;
            };
            let row = self.next_row;
            let a1 = u32::try_from(self.chunk.antenna1[i])
                .map(AntennaId)
                .map_err(|_| request_error(format!("row {row} has negative ANTENNA1")))?;
            let a2 = u32::try_from(self.chunk.antenna2[i])
                .map(AntennaId)
                .map_err(|_| request_error(format!("row {row} has negative ANTENNA2")))?;
            let (baseline, reversed) = self.spec.map.baseline(OrderedBaseline {
                antenna1: a1,
                antenna2: a2,
            });
            let field = usize::try_from(self.chunk.field[i])
                .ok()
                .and_then(|idx| self.spec.map.fields.get(idx))
                .copied()
                .ok_or_else(|| request_error(format!("row {row} has out-of-range FIELD_ID")))?;
            let state = match meta.fixed_state {
                Some(fixed) => fixed,
                None => usize::try_from(self.chunk.state[i])
                    .ok()
                    .and_then(|idx| self.spec.map.states.get(idx))
                    .copied()
                    .unwrap_or(-1),
            };
            let first = batch.rows.is_empty();
            batch.rows.push(row);
            batch.antenna1.push(baseline.antenna1.0 as i32);
            batch.antenna2.push(baseline.antenna2.0 as i32);
            batch.field.push(field);
            batch
                .scan
                .push(self.chunk.scan_number[i] + meta.scan_offset);
            batch.time.push(self.chunk.time[i]);
            batch.centroid.push(self.chunk.centroid[i]);
            batch.interval.push(self.chunk.interval[i]);
            batch.exposure.push(self.chunk.exposure[i]);
            batch.row_flag.push(self.chunk.row_flag[i]);
            if self.spec.canonicalize {
                batch.reversed.push(reversed);
                batch.any_reversed |= reversed;
            }
            if self.max_slots > 1 {
                let slot = &mut batch.slots[slot_idx];
                slot.rows.push(row);
                if self.spec.canonicalize {
                    slot.reversed.push(reversed);
                    slot.any_reversed |= reversed;
                }
            }
            batch.slots[slot_idx].row_count += 1;
            if let Some(last_run) = batch.runs.last_mut()
                && last_run.slot == slot_idx
            {
                last_run.len += 1;
            } else {
                batch.runs.push(ShapeRun {
                    slot: slot_idx,
                    len: 1,
                });
            }
            update_constant(
                &mut batch.constant_data_description,
                meta.data_description,
                first,
            );
            update_constant(&mut batch.constant_observation, meta.observation, first);
            update_constant(&mut batch.constant_processor, meta.processor, first);
            update_constant(&mut batch.constant_state, state, first);
            if !self.spec.single_partition {
                batch.data_description.push(meta.data_description);
                batch.observation.push(meta.observation);
                batch.processor.push(meta.processor);
                batch.state.push(state);
            } else if self.spec.any_per_row_state {
                batch.state.push(state);
            }
            self.chunk_pos += 1;
            self.next_row += 1;
        }
        Ok(batch.rows.len())
    }

    fn select_slot(&self, batch: &mut DirectBatch, meta: &PartitionMeta) -> Option<usize> {
        let cell = meta.cell.max(1);
        if batch.rows.is_empty() {
            batch.compat = meta.compat;
            batch.active_slots = 1;
            batch.slots[0].compat = meta.compat;
            return Some(0);
        }
        if self.max_slots == 1 {
            if meta.compat != batch.compat {
                return None;
            }
            let next_rows = batch.slots[0].row_count + 1;
            return (next_rows.saturating_mul(cell) <= self.slot_elem_cap).then_some(0);
        }
        if meta.compat.shape[0] != batch.compat.shape[0]
            || meta.compat.corr_signature != batch.compat.corr_signature
            || meta.compat.feeds != batch.compat.feeds
        {
            return None;
        }
        for (idx, slot) in batch.slots.iter().enumerate().take(batch.active_slots) {
            if slot.compat == meta.compat {
                let next_rows = slot.row_count + 1;
                return (next_rows.saturating_mul(cell) <= self.slot_elem_cap).then_some(idx);
            }
        }
        if batch.active_slots < self.max_slots && cell <= self.slot_elem_cap {
            let idx = batch.active_slots;
            batch.active_slots += 1;
            batch.slots[idx].compat = meta.compat;
            return Some(idx);
        }
        None
    }
}

#[inline]
fn update_constant(slot: &mut Option<i32>, value: i32, first: bool) {
    if first {
        *slot = Some(value);
    } else if *slot != Some(value) {
        *slot = None;
    }
}
