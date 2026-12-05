// SPDX-License-Identifier: LGPL-3.0-or-later
//! What writing a plan holds, admitted when the plan is made: beside what
//! the plan keeps, the resident subtables and `HISTORY` until the save,
//! plus the largest of the pointing gather (each input's in turn), the MAIN
//! writers with one batch of every selected group and generated `POINTING`
//! columns, and the largest ephemeris table, written once they are done.
//! Every input
//! partition's batch must hold one integration; the MAIN writers assemble
//! their tile bands in memory when the budget holds them, and otherwise
//! write each tile row in place.

use casa_observation::{ObservationError, Roles};

use super::HistoryRow;
use super::combine::Combined;
use super::inputs::Input;
use super::lockstep::Sizing;
use super::memory::{Ledger, MemoryCharges, history_table_bytes, subtables_bytes};
use super::msv2_ephemeris;
use super::msv2_rows::{self, Occupancy};
use super::pointing_plan::PointingPlan;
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
}

/// The batches writing reads.
struct Batches {
    /// The largest, of `batch_bytes` at most.
    bytes: usize,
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
        samples: 0,
        integration: 0,
    };
    for (input, map) in inputs.iter().zip(&combined.rows) {
        let observation = input.observation();
        for id in observation.catalogue().partition_ids() {
            let placement = &map.partitions[id.0 as usize];
            let sizing = Sizing::of(observation, id, &placement.groups, Roles::ALL)?;
            batches.integration = batches.integration.max(sizing.integration());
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
    (data_columns, occupancy, history): (&[&'static str], &Occupancy, &[HistoryRow]),
    batch_bytes: usize,
) -> Result<Writing, ObservationError> {
    let (planning, kept) = (ledger.peak(), ledger.held());
    let Batches {
        bytes: batch,
        samples,
        integration,
    } = batches(inputs, combined, batch_bytes)?;
    let catalogue = &combined.catalogue;
    let columns = msv2_rows::array_columns(catalogue, data_columns, occupancy)?;
    // Each input partition's rows are written together, in one cell shape,
    // so a column's rows come as at most a run per input partition and one
    // of undefined cells.
    let runs = 1 + inputs
        .iter()
        .map(|input| input.observation().catalogue().partitions.len())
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
    let reads = pointing.iter().map(PointingPlan::peak).max().unwrap_or(0);
    // The ephemeris tables are written once MAIN's writers are done.
    let ephemerides = msv2_ephemeris::tables_bytes(catalogue);
    let (materialized_pointing, generated_pointing) = match pointing {
        [plan] if !plan.preserved() => {
            // Gathering's peak already includes the compact rows that
            // subsequently move into the column generators.
            (0, plan.generated_table_bytes())
        }
        _ => (
            pointing
                .iter()
                .map(PointingPlan::table_bytes)
                .sum::<usize>(),
            0,
        ),
    };
    let writing = |plan: &MeasurementSetWritePlan| {
        let writer = plan.maximum_resident_bytes() + rows;
        (
            writer,
            held + materialized_pointing
                + reads
                    .max(writer + batch + generated_pointing)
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
    })
}
