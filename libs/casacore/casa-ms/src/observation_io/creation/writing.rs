// SPDX-License-Identifier: LGPL-3.0-or-later
//! What writing a plan holds, admitted when the plan is made: beside what
//! the plan keeps, the resident subtables and `HISTORY` until the save,
//! plus the largest of the pointing gather/openings (each input's in turn),
//! the MAIN writers with one batch of every selected group, retained
//! `POINTING` stream sources, and streamed `POINTING` save workspace, and
//! the largest ephemeris table, written once they are done. Every input
//! partition's batch must hold one integration; the MAIN writers assemble
//! their tile bands in memory when the budget holds them, and otherwise
//! write each tile row in place.

use std::collections::BTreeSet;

use casa_observation::{ObservationError, Roles};

use super::combine::Combined;
use super::inputs::Input;
use super::lockstep::Sizing;
use super::memory::{Ledger, MemoryCharges, history_table_bytes, subtables_bytes};
use super::msv2_ephemeris;
use super::msv2_rows::{self, Occupancy};
use super::pointing_plan::PointingPlan;
use super::{HistoryRow, PaddingRows};
use crate::observation_io::update::storage;
use crate::write_session::MeasurementSetWritePlan;

/// Bytes allowed the created MeasurementSet's tables beside their rows,
/// from creation through the save: their descriptions and storage managers
/// and the save's encoding (about 2 MB for an MSv2's subtables).
const CREATED_TABLES_BYTES: usize = 3 << 20;

/// MAIN's write plan, and what the plan admitted.
pub(super) struct Writing {
    pub(super) plan: MeasurementSetWritePlan,
    pub(super) charges: MemoryCharges,
    /// Admitted pipeline buffer bytes (`batch + rows`) available to direct MSv2 streaming.
    pub(super) direct_buffer_bytes: usize,
}

/// The batches writing reads.
struct Batches {
    /// The largest, of `batch_bytes` at most.
    bytes: usize,
    /// Concurrent cursor read-session staging held during `lockstep::read`.
    staging: usize,
    /// The most samples one holds.
    samples: usize,
    /// The largest integration, one time of every group a partition reads.
    integration: usize,
}

/// The batches writing reads, of `batch_bytes` at most; refused where an
/// input partition's integration exceeds `batch_bytes`.
fn batches(
    inputs: &[Input],
    combined: &Combined,
    batch_bytes: usize,
) -> Result<Batches, ObservationError> {
    let mut batches = Batches {
        bytes: 0,
        staging: 0,
        samples: 0,
        integration: 0,
    };
    for (input, map) in inputs.iter().zip(&combined.rows) {
        let observation = input.observation();
        for id in observation.catalogue().partition_ids() {
            let placement = &map.partitions[id.0 as usize];
            let sizing = Sizing::of(observation, id, &placement.groups, Roles::ALL)?;
            batches.integration = batches.integration.max(sizing.integration());
            batches.staging = batches.staging.max(sizing.staging());
            let times = sizing.times_per_batch(batch_bytes, None);
            batches.bytes = batches.bytes.max(times * sizing.integration());
            batches.samples = batches.samples.max(times * sizing.samples_per_time);
        }
    }
    if batches.integration > batch_bytes {
        return Err(ObservationError::OverBudget {
            what: "a batch of one integration of every selected group",
            required: batches.integration,
            budget: batch_bytes,
        });
    }
    Ok(batches)
}

/// Admit to `ledger` what writing `combined`'s `occupancy` from `inputs`
/// (with their `pointing`), `data_columns` and the `history` rows holds, in
/// batches of `batch_bytes`; MAIN's write plan, and the plan's charges.
///
/// # Errors
///
/// [`ObservationError::OverBudget`] when a batch cannot hold one
/// integration, or writing beside what the plan keeps exceeds the budget
/// with the MAIN writers at their least.
pub(super) fn admit(
    ledger: &mut Ledger,
    (inputs, combined, pointing): (&[Input], &Combined, &[PointingPlan]),
    (data_columns, occupancy, history, padding): (
        &[&'static str],
        &Occupancy,
        &[HistoryRow],
        PaddingRows,
    ),
    batch_bytes: usize,
) -> Result<Writing, ObservationError> {
    let (planning, kept) = (ledger.peak(), ledger.held());
    let Batches {
        bytes: batch,
        staging,
        samples,
        integration,
    } = batches(inputs, combined, batch_bytes)?;
    let catalogue = &combined.catalogue;
    let columns = msv2_rows::array_columns(catalogue, data_columns, occupancy)?;
    // Physical-order MSv2 streaming with padding omitted writes contiguous
    // runs of compatible shapes: an input with one shape and no spectrum
    // columns emits at most one run; multi-shape or spectrum-bearing inputs
    // emit at most `partition_runs()` runs (bounded above by row count).
    // Partition-wise paths (MSv4 or flagged padding) emit at most one run per
    // input partition, plus one for undefined cells.
    let has_spectra = data_columns.iter().any(|name| name.ends_with("_SPECTRUM"));
    let runs = 1 + inputs
        .iter()
        .map(|input| match input.msv2() {
            Some(msv2) if padding == PaddingRows::Omitted => {
                let parts = &msv2.catalogue().partitions;
                let distinct_shapes = parts
                    .iter()
                    .map(|p| (p.correlations.len(), p.frequencies_hz.len()))
                    .collect::<BTreeSet<_>>()
                    .len();
                if distinct_shapes <= 1 && !has_spectra {
                    usize::from(!parts.is_empty())
                } else {
                    msv2.partition_runs()
                }
            }
            _ => input.observation().catalogue().partitions.len(),
        })
        .sum::<usize>();
    let (least, buffered) =
        MeasurementSetWritePlan::variable_array_column_bytes(&columns, runs).map_err(storage)?;
    let cell = catalogue
        .partitions
        .iter()
        .map(|entry| entry.frequencies_hz.len() * entry.correlations.len())
        .max()
        .unwrap_or(0);
    let rows = msv2_rows::held_bytes(samples, cell);
    let held = CREATED_TABLES_BYTES + subtables_bytes(catalogue) + history_table_bytes(history);
    // The ephemeris tables are written once MAIN's writers are done.
    let ephemerides = msv2_ephemeris::tables_bytes(catalogue);
    let empty_pointing_schema: usize = pointing.iter().map(PointingPlan::empty_schema_bytes).sum();
    let mut retained_pointing = 0usize;
    let mut pointing_gather_peak = 0usize;
    for plan in pointing {
        pointing_gather_peak =
            pointing_gather_peak.max(retained_pointing.saturating_add(plan.gather_peak()));
        retained_pointing = retained_pointing.saturating_add(plan.retained_bytes());
    }
    pointing_gather_peak = pointing_gather_peak.max(retained_pointing);
    let pointing_save_workspace = pointing
        .iter()
        .map(PointingPlan::save_workspace_bytes)
        .max()
        .unwrap_or(0);
    let writing = |plan: &MeasurementSetWritePlan| {
        let writer = plan.maximum_resident_bytes() + rows;
        (
            writer,
            held + empty_pointing_schema
                + pointing_gather_peak
                    .max(
                        writer
                            + retained_pointing
                            + batch.saturating_add(staging).max(pointing_save_workspace),
                    )
                    .max(ephemerides),
        )
    };
    let least_plan = msv2_rows::write_plan(columns.clone(), occupancy, least)?;
    let buffered_plan = msv2_rows::write_plan(columns, occupancy, buffered)?;
    let least_writing = writing(&least_plan).1;
    let plan = if kept + writing(&buffered_plan).1 <= ledger.budget() {
        buffered_plan
    } else {
        least_plan
    };
    let (writer, total) = writing(&plan);
    ledger.admit("writing the MeasurementSet", total)?;
    Ok(Writing {
        plan,
        charges: MemoryCharges {
            kept,
            planning,
            writing: total,
            writer,
            batch,
            least: planning.max(kept + least_writing),
            integration,
        },
        direct_buffer_bytes: batch.saturating_add(rows),
    })
}
