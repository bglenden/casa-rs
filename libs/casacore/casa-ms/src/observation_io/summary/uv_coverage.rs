// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed base-group coordinates for the whole-window UV coverage export.

use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;
use std::path::Path;

use casa_tables::{
    RequiredScalarColumnDestination as Scalar, RequiredScalarColumnValuesMut as Column,
    SelectedArray2DCellsMut, TableError,
};

use super::{ListObsOptions, ListObsSummary, ObservationError, PlainSummaryError};
use crate::MeasurementSet;
use crate::observation_io::creation::default_memory_bytes;
use crate::observation_io::geometry::msv2_uvw_batches;
use crate::observation_io::update::storage;
use crate::observation_io::{Msv2Observation, is_msv4_store};

/// One visible acquisition in the base group's whole-window UV coverage.
/// Identities are logical within the source; native row locations do not
/// leave the adapter. The ordered antenna pair determines the sign of UV.
#[derive(Clone, Copy)]
pub struct UvCoverageSample {
    /// Field ID, as displayed by the unselected observation summary.
    pub field: i32,
    /// Stored scan number.
    pub scan: i32,
    /// ID grouping acquisitions of the same spectral window.
    pub window: u32,
    /// Ordered endpoints, in the observation's antenna catalogue.
    pub baseline: [i32; 2],
    /// Time in seconds from MJD zero on the observation's time scale.
    pub time_s: f64,
    /// The stored U and V coordinates in metres.
    pub uv_m: [f64; 2],
}

pub(super) struct UvRead<'a> {
    pub(super) channel_bin: usize,
    pub(super) retained_per_sample: usize,
    pub(super) visit: &'a mut dyn FnMut(UvCoverageSample),
}

/// Read the unselected summary and visit base-group acquisitions usable for
/// a whole-window UV coverage plot. A flagged row or an acquisition with no
/// unflagged product does not contribute. No visibility values are read.
/// `retained_per_sample` bounds the reader caller's retained output and
/// reduction workspace per possible visit. `None` is returned only for a
/// native channel bin narrower than a used window, which belongs to the
/// general plotting profile.
/// # Errors
/// A required column or identity cannot be read, the operation exceeds its
/// memory admission, or the MSv4 store cannot support the requested profile.
pub fn summarize_uv_coverage(
    path: &Path,
    options: &ListObsOptions,
    channel_bin: usize,
    retained_per_sample: usize,
    visit: &mut dyn FnMut(UvCoverageSample),
) -> Result<Option<ListObsSummary>, PlainSummaryError> {
    if options.has_selection() || options.listunfl || options.cachesize_mb.is_some() {
        return Err(ObservationError::Unsupported {
            what: "row selections or nondefault summary counts in whole-window UV coverage",
        }
        .into());
    }
    let request = UvRead {
        channel_bin,
        retained_per_sample,
        visit,
    };
    if is_msv4_store(path) {
        #[cfg(feature = "msv4")]
        return super::msv4::summarize_uv(path, options, request).map(Some);
        #[cfg(not(feature = "msv4"))]
        return Err(ObservationError::Unsupported {
            what: "MSv4 UV coverage in this build",
        }
        .into());
    }
    native(path, options, request)
}

type WindowLayouts = BTreeMap<i32, (u32, [usize; 2])>;

fn native(
    path: &Path,
    options: &ListObsOptions,
    request: UvRead<'_>,
) -> Result<Option<ListObsSummary>, PlainSummaryError> {
    let budget = default_memory_bytes()?;
    let opening = Msv2Observation::opening_table_bytes(path);
    let mut grant = |required| {
        if required > budget {
            return Err(ObservationError::OverBudget {
                what: "the UV coverage observation",
                required,
                budget,
            });
        }
        Ok(())
    };
    grant(opening)?;
    let ms = MeasurementSet::open_retained_read(path).map_err(PlainSummaryError::Open)?;
    let main = ms.main_table();
    let opened = opening.saturating_add(crate::observation_io::msv2::held::read_bytes(&ms));
    // The summary collects native scan rows and sort scratch before the
    // UV reader starts retaining any coordinates.
    let summary_workspace = main
        .row_count()
        .saturating_mul(3 * size_of::<super::ScanRow>());
    grant(opened.saturating_add(summary_workspace))?;
    let summary = ListObsSummary::from_ms_with_options(&ms, options)?;
    let mut layouts = WindowLayouts::new();
    let windows: HashMap<_, _> = summary
        .spectral_windows
        .iter()
        .map(|window| (window.spectral_window_id, window.num_channels))
        .collect();
    let polarizations: HashMap<_, _> = summary
        .polarization_setups
        .iter()
        .map(|setup| (setup.polarization_id, setup.num_correlations))
        .collect();
    for description in &summary.data_descriptions {
        let window = u32::try_from(description.spectral_window_id)
            .map_err(|_| invalid("a negative spectral window in UV coverage"))?;
        let channels = windows
            .get(&(window as usize))
            .and_then(|&count| usize::try_from(count).ok())
            .ok_or_else(|| invalid("an unavailable channel axis in UV coverage"))?;
        if channels > request.channel_bin {
            return Ok(None);
        }
        let correlations = polarizations
            .get(&(description.polarization_id as usize))
            .and_then(|&count| usize::try_from(count).ok())
            .ok_or_else(|| invalid("an unavailable correlation axis in UV coverage"))?;
        if channels == 0 || correlations == 0 {
            return Err(invalid("an empty channel or correlation axis in UV coverage").into());
        }
        layouts.insert(
            description.data_description_id as i32,
            (window, [channels, correlations]),
        );
    }
    let held = opened.saturating_add(main.row_count().saturating_mul(request.retained_per_sample));
    if main.row_count() != 0 {
        let mut rows = NativeRows::default();
        let flags = main.column_accessor("FLAG").map_err(table_error)?;
        let max_cell = layouts
            .values()
            .map(|(_, [channels, correlations])| channels.saturating_mul(*correlations))
            .max()
            .unwrap_or(0);
        let footprint = main.selected_cell_read_footprint("FLAG");
        let fixed = held
            .saturating_add(flags.array_cell_read_buffer_bytes().map_err(table_error)?)
            .saturating_add(
                footprint
                    .staging_fixed_bytes(max_cell)
                    .unwrap_or(usize::MAX),
            );
        let per_row = max_cell
            .saturating_add(
                footprint
                    .staging_bytes_per_row(max_cell)
                    .unwrap_or(usize::MAX),
            )
            .saturating_add(size_of::<f64>() + 5 * size_of::<i32>() + 4 * size_of::<usize>() + 2);
        msv2_uvw_batches(main, budget, fixed, per_row, &mut grant, |ids, uvw| {
            rows.read(main, ids, &flags, &layouts)?;
            for (index, &[u, v, _]) in uvw.iter().enumerate() {
                if rows.usable[index] && u.is_finite() && v.is_finite() {
                    (request.visit)(UvCoverageSample {
                        field: rows.field[index],
                        scan: rows.scan[index],
                        window: layouts[&rows.description[index]].0,
                        baseline: [rows.antenna1[index], rows.antenna2[index]],
                        time_s: rows.times[index],
                        uv_m: [u, v],
                    });
                }
            }
            Ok(ControlFlow::Continue(()))
        })?;
    }
    Ok(Some(summary))
}

#[derive(Default)]
struct NativeRows {
    field: Vec<i32>,
    scan: Vec<i32>,
    description: Vec<i32>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    times: Vec<f64>,
    row_flags: Vec<bool>,
    usable: Vec<bool>,
    packed: Vec<bool>,
    flag_rows: Vec<usize>,
    flag_slots: Vec<usize>,
}

impl NativeRows {
    fn read(
        &mut self,
        main: &casa_tables::Table,
        ids: &[usize],
        flags: &casa_tables::TableColumn<'_>,
        layouts: &WindowLayouts,
    ) -> Result<(), ObservationError> {
        main.required_scalar_columns_for_rows_into(
            ids,
            &mut [
                Scalar::new("FIELD_ID", Column::Int32(&mut self.field)),
                Scalar::new("SCAN_NUMBER", Column::Int32(&mut self.scan)),
                Scalar::new("DATA_DESC_ID", Column::Int32(&mut self.description)),
                Scalar::new("ANTENNA1", Column::Int32(&mut self.antenna1)),
                Scalar::new("ANTENNA2", Column::Int32(&mut self.antenna2)),
                Scalar::new("TIME", Column::Float64(&mut self.times)),
                Scalar::new("FLAG_ROW", Column::Bool(&mut self.row_flags)),
            ],
        )
        .map_err(table_error)?;
        self.usable.clear();
        self.usable.resize(ids.len(), false);
        for (&description, &(_, [channels, correlations])) in layouts {
            self.flag_rows.clear();
            self.flag_slots.clear();
            for (slot, &row) in ids.iter().enumerate() {
                if self.description[slot] == description && !self.row_flags[slot] {
                    self.flag_rows.push(row);
                    self.flag_slots.push(slot);
                }
            }
            if self.flag_rows.is_empty() {
                continue;
            }
            self.packed.clear();
            let shape = flags
                .fill_array_cells_2d_channel_range_typed_uncached(
                    &self.flag_rows,
                    0,
                    channels,
                    SelectedArray2DCellsMut::RowChannelBool(&mut self.packed),
                )
                .map_err(table_error)?;
            if shape.is_none_or(|shape| {
                shape.axis0_count != correlations
                    || shape.channel_count != channels
                    || shape.row_count != self.flag_rows.len()
            }) {
                return Err(invalid("a FLAG cell does not match its UV coverage window"));
            }
            for (&slot, cell) in self
                .flag_slots
                .iter()
                .zip(self.packed.chunks_exact(channels * correlations))
            {
                self.usable[slot] = cell.iter().any(|flag| !flag);
            }
        }
        Ok(())
    }
}

fn invalid(reason: &str) -> ObservationError {
    ObservationError::InvalidStore {
        reason: reason.into(),
    }
}

fn table_error(error: TableError) -> ObservationError {
    storage(error)
}
