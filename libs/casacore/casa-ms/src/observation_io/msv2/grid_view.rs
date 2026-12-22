// SPDX-License-Identifier: LGPL-3.0-or-later
//! Borrowed read-only view of one partition's opening time × baseline grid.

use casa_observation::{FieldId, OrderedBaseline, PartitionId, ScanId};

use super::{Msv2Observation, index};

/// Sentinel in [`GridView::cells`] marking a padded cell with no MAIN row.
pub(in crate::observation_io) const NO_GRID_ROW: u32 = index::NO_ROW;

/// Borrowed view of one partition's opening time × baseline grid.
pub(in crate::observation_io) struct GridView<'a> {
    pub(in crate::observation_io) times_s: &'a [f64],
    pub(in crate::observation_io) field_per_time: &'a [FieldId],
    pub(in crate::observation_io) scan_per_time: &'a [ScanId],
    pub(in crate::observation_io) baselines: &'a [OrderedBaseline],
    pub(in crate::observation_io) cells: &'a [u32],
    pub(in crate::observation_io) rows: usize,
}

impl Msv2Observation {
    /// Borrow partition `id`'s opening grid without allocating or binary searching.
    ///
    /// # Panics
    ///
    /// If `id` is not a partition of the observation.
    #[must_use]
    pub(in crate::observation_io) fn grid_view(&self, id: PartitionId) -> GridView<'_> {
        let grid = &self.partitions[id.0 as usize].grid;
        GridView {
            times_s: &grid.times_s,
            field_per_time: &grid.field_per_time,
            scan_per_time: &grid.scan_per_time,
            baselines: &grid.baselines,
            cells: &grid.cells,
            rows: grid.rows,
        }
    }
}
