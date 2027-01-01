// SPDX-License-Identifier: LGPL-3.0-or-later
//! Borrowed read-only view of one partition's opening time × baseline grid.

use casa_observation::{FieldId, OrderedBaseline, PartitionId, ScanId};

use super::{Msv2Observation, index};

pub(in crate::observation_io) use index::{RowClassifier, RowKey};

/// Sentinel in [`GridView::cells`] marking a padded cell with no MAIN row.
pub(in crate::observation_io) const NO_GRID_ROW: u32 = index::NO_ROW;

/// Borrowed view of one partition's opening time × baseline grid.
pub(in crate::observation_io) struct GridView<'a> {
    pub(in crate::observation_io) times_s: &'a [f64],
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
            baselines: &grid.baselines,
            cells: &grid.cells,
            rows: grid.rows,
        }
    }

    /// Borrow the opening row-to-partition classifier (`O(P + fields + states)`).
    #[must_use]
    pub(in crate::observation_io) fn row_classifier(&self) -> &RowClassifier {
        &self.classifier
    }

    /// Contiguous same-partition run count in physical MAIN row order.
    #[must_use]
    pub(in crate::observation_io) fn partition_runs(&self) -> usize {
        self.classifier.partition_runs()
    }

    /// Bytes the opening's index holds while the observation is open: each
    /// partition's grid (a MAIN row number per cell with its time and baseline
    /// tables) plus the compact row-to-partition classifier.
    #[must_use]
    pub fn index_bytes(&self) -> usize {
        let grids: usize = self
            .partitions
            .iter()
            .map(|partition| {
                let grid = &partition.grid;
                grid.cells
                    .capacity()
                    .saturating_mul(size_of::<u32>())
                    .saturating_add(grid.times_s.capacity().saturating_mul(size_of::<f64>()))
                    .saturating_add(
                        grid.field_per_time
                            .capacity()
                            .saturating_mul(size_of::<FieldId>()),
                    )
                    .saturating_add(
                        grid.scan_per_time
                            .capacity()
                            .saturating_mul(size_of::<ScanId>()),
                    )
                    .saturating_add(
                        grid.baselines
                            .capacity()
                            .saturating_mul(size_of::<OrderedBaseline>()),
                    )
            })
            .fold(0usize, usize::saturating_add);
        grids.saturating_add(self.classifier.held_bytes())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs::File;
    use std::path::Path;

    use super::*;

    #[test]
    fn grid_view_and_index_bytes_match_opened_partitions() {
        let root = tempfile::tempdir().expect("tempdir");
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            File::open(archive).expect("archive"),
        ))
        .unpack(root.path())
        .expect("unpack");
        let obs = Msv2Observation::open(root.path().join("ms_trial.ms")).expect("open");
        let view = obs.grid_view(PartitionId(0));
        assert_eq!(view.cells.len(), view.times_s.len() * view.baselines.len());
        assert!(view.rows > 0 && view.rows <= view.cells.len());
        assert!(obs.partition_runs() >= 1);
        assert!(obs.index_bytes() >= size_of_val(view.cells));
        assert!(obs.retained_bytes() >= obs.index_bytes());
    }
}
