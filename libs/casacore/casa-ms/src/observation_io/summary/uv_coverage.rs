// SPDX-License-Identifier: LGPL-3.0-or-later
//! Packed base-group coordinates for the whole-window UV coverage export.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::ops::ControlFlow;
use std::path::Path;

use casa_core::PrimitiveType;
use casa_tables::{
    ArrayShapeContract, ColumnType, RequiredScalarColumnDestination as Scalar,
    RequiredScalarColumnValuesMut as Column, SelectedArray2DCellsMut,
};

use super::{ListObsOptions, ListObsSummary, ObservationError, PlainSummaryError};
use crate::MeasurementSet;
use crate::observation_io::Msv2Observation;
use crate::observation_io::creation::default_memory_bytes;
use crate::observation_io::geometry::msv2_uvw_batches;
use crate::observation_io::update::storage;

/// One stored acquisition in the base group's whole-window UV coverage.
/// Identities are logical within the source; native row locations do not
/// leave the adapter. The ordered antenna pair determines the sign of UV.
#[derive(Clone, Copy)]
pub struct UvCoverageSample {
    /// Field ID, as displayed by the unselected observation summary.
    pub field: i32,
    /// Stored scan number.
    pub scan: i32,
    /// The observing session containing this scan.
    pub observation: i32,
    /// ID grouping acquisitions of the same spectral window.
    pub window: u32,
    /// Ordered endpoints, in the observation's antenna catalogue.
    pub baseline: [i32; 2],
    /// Time in seconds from MJD zero on the observation's time scale.
    pub time_s: f64,
    /// The contributing U and V coordinates in metres, absent when the
    /// acquisition is flagged or lacks finite U/V. Its time still anchors
    /// the average.
    pub uv_m: Option<[f64; 2]>,
}

pub(super) struct UvRead<'a> {
    pub(super) channel_bin: usize,
    pub(super) retained_per_sample: usize,
    pub(super) visit: &'a mut dyn FnMut(UvCoverageSample),
}

/// The inputs shared with the ordinary stored observation summary.
pub enum UvCoverageSource<'a> {
    /// An ordinary, already opened native MS and its unselected summary.
    Native {
        /// The same handle used for metadata and any general plot fallback.
        ms: &'a MeasurementSet,
        /// The unselected summary already read from this handle.
        summary: &'a ListObsSummary,
    },
    /// A processing set whose summary and UV coordinates share one traversal.
    Msv4 {
        /// The processing set to read.
        path: &'a Path,
        /// Unselected summary options.
        options: &'a ListObsOptions,
    },
}

/// Read the unselected summary and visit stored base-group acquisitions for
/// a whole-window UV coverage plot. A flagged row or an acquisition with no
/// unflagged product supplies time but no UV contribution. No visibility
/// values are read.
/// `retained_per_sample` bounds the reader caller's retained output and
/// reduction workspace per possible visit. `None` is returned only for a
/// native channel bin narrower than a used window, which belongs to the
/// general plotting profile.
/// # Errors
/// A required column or identity cannot be read, the operation exceeds its
/// memory admission, or the MSv4 store cannot support the requested profile.
pub fn summarize_uv_coverage<'a>(
    source: UvCoverageSource<'a>,
    channel_bin: usize,
    retained_per_sample: usize,
    visit: &mut dyn FnMut(UvCoverageSample),
) -> Result<Option<Cow<'a, ListObsSummary>>, PlainSummaryError> {
    let request = UvRead {
        channel_bin,
        retained_per_sample,
        visit,
    };
    match source {
        UvCoverageSource::Native { ms, summary } => {
            Ok(visit_native(ms, summary, request)?.then_some(Cow::Borrowed(summary)))
        }
        #[cfg(feature = "msv4")]
        UvCoverageSource::Msv4 { path, options } => {
            if options.has_selection() || options.listunfl || options.cachesize_mb.is_some() {
                return Err(ObservationError::Unsupported {
                    what: "row selections or nondefault summary counts in whole-window UV coverage",
                }
                .into());
            }
            super::msv4::summarize_uv(path, options, request)
                .map(|summary| Some(Cow::Owned(summary)))
        }
        #[cfg(not(feature = "msv4"))]
        UvCoverageSource::Msv4 { .. } => Err(ObservationError::Unsupported {
            what: "MSv4 UV coverage in this build",
        }
        .into()),
    }
}

type WindowLayouts = BTreeMap<i32, (u32, [usize; 2])>;

fn visit_native(
    ms: &MeasurementSet,
    summary: &ListObsSummary,
    request: UvRead<'_>,
) -> Result<bool, ObservationError> {
    if summary.spectral_windows.iter().any(|window| {
        usize::try_from(window.num_channels).is_ok_and(|channels| channels > request.channel_bin)
    }) {
        return Ok(false);
    }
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
        let correlations = usize::try_from(description.polarization_id)
            .ok()
            .and_then(|id| polarizations.get(&id))
            .and_then(|&count| usize::try_from(count).ok())
            .ok_or_else(|| invalid("an unavailable correlation axis in UV coverage"))?;
        if channels == 0 || correlations == 0 {
            return Err(invalid(
                "an empty channel or correlation axis in UV coverage",
            ));
        }
        let dd_id = i32::try_from(description.data_description_id)
            .map_err(|_| invalid("a data description ID outside 32-bit range in UV coverage"))?;
        layouts.insert(dd_id, (window, [channels, correlations]));
    }
    let main = ms.main_table();
    let budget = default_memory_bytes()?;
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
    let opening = ms.path().map_or(0, Msv2Observation::opening_table_bytes);
    let opened = opening.saturating_add(crate::observation_io::msv2::held::read_bytes(ms));
    let held = opened.saturating_add(main.row_count().saturating_mul(request.retained_per_sample));
    grant(held)?;
    if main.row_count() != 0 {
        let mut rows = NativeRows::default();
        let flags = main.column_accessor("FLAG").map_err(storage)?;
        let fixed_shape = match main
            .schema()
            .and_then(|schema| schema.column("FLAG"))
            .filter(|column| column.data_type() == Some(PrimitiveType::Bool))
            .map(|column| column.column_type())
        {
            Some(ColumnType::Array(ArrayShapeContract::Fixed { shape })) => Some(shape.as_slice()),
            Some(ColumnType::Array(ArrayShapeContract::Variable {
                ndim: Some(2) | None,
            })) => None,
            _ => {
                return Err(invalid(
                    "UV coverage requires a two-dimensional boolean FLAG column",
                ));
            }
        };
        let max_cell = layouts
            .values()
            .map(|(_, [channels, correlations])| channels.saturating_mul(*correlations))
            .max()
            .unwrap_or(0);
        let footprint = main.selected_cell_read_footprint("FLAG");
        let fixed = held
            .saturating_add(flags.array_cell_read_buffer_bytes().map_err(storage)?)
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
            .saturating_add(size_of::<f64>() + 6 * size_of::<i32>() + 4 * size_of::<usize>() + 2)
            .saturating_add(if fixed_shape.is_none() {
                size_of::<Option<Vec<usize>>>() + 2 * size_of::<usize>()
            } else {
                0
            });
        msv2_uvw_batches(main, budget, fixed, per_row, &mut grant, |ids, uvw| {
            rows.read(main, ids, &flags, fixed_shape, &layouts)?;
            for (index, &[u, v, _]) in uvw.iter().enumerate() {
                if let Some(&(window, _)) = layouts.get(&rows.description[index]) {
                    let time_s = rows.times[index];
                    if !time_s.is_finite() {
                        return Err(invalid("a nonfinite TIME value in UV coverage"));
                    }
                    (request.visit)(UvCoverageSample {
                        field: rows.field[index],
                        scan: rows.scan[index],
                        observation: rows.observation[index],
                        window,
                        baseline: [rows.antenna1[index], rows.antenna2[index]],
                        time_s,
                        uv_m: (rows.usable[index] && u.is_finite() && v.is_finite())
                            .then_some([u, v]),
                    });
                }
            }
            Ok(ControlFlow::Continue(()))
        })?;
    }
    Ok(true)
}

#[derive(Default)]
struct NativeRows {
    field: Vec<i32>,
    scan: Vec<i32>,
    observation: Vec<i32>,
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
        fixed_shape: Option<&[usize]>,
        layouts: &WindowLayouts,
    ) -> Result<(), ObservationError> {
        main.required_scalar_columns_for_rows_into(
            ids,
            &mut [
                Scalar::new("FIELD_ID", Column::Int32(&mut self.field)),
                Scalar::new("SCAN_NUMBER", Column::Int32(&mut self.scan)),
                Scalar::new("OBSERVATION_ID", Column::Int32(&mut self.observation)),
                Scalar::new("DATA_DESC_ID", Column::Int32(&mut self.description)),
                Scalar::new("ANTENNA1", Column::Int32(&mut self.antenna1)),
                Scalar::new("ANTENNA2", Column::Int32(&mut self.antenna2)),
                Scalar::new("TIME", Column::Float64(&mut self.times)),
                Scalar::new("FLAG_ROW", Column::Bool(&mut self.row_flags)),
            ],
        )
        .map_err(storage)?;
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
            let expected = [correlations, channels];
            let matches = if let Some(shape) = fixed_shape {
                shape == expected
            } else {
                let shapes = flags
                    .array_shapes_uncached(&self.flag_rows)
                    .map_err(storage)?;
                shapes.len() == self.flag_rows.len()
                    && shapes
                        .iter()
                        .all(|shape| shape.as_deref() == Some(expected.as_slice()))
            };
            if !matches {
                return Err(invalid(
                    "a stored FLAG cell does not match its UV coverage window",
                ));
            }
            self.packed.clear();
            let shape = flags
                .fill_array_cells_2d_channel_range_typed_uncached(
                    &self.flag_rows,
                    0,
                    channels,
                    SelectedArray2DCellsMut::RowChannelBool(&mut self.packed),
                )
                .map_err(storage)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ScalarValue, Value};
    use flate2::read::GzDecoder;

    #[test]
    fn visit_native_rejects_nonfinite_time_values() {
        let dir = tempfile::tempdir().expect("scratch");
        let archive = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ms.tgz");
        tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .unpack(dir.path())
            .expect("unpack ms_trial.ms");
        let path = dir.path().join("ms_trial.ms");
        for bad_time in [f64::NAN, f64::NEG_INFINITY, f64::INFINITY] {
            {
                let mut ms = MeasurementSet::open(&path).expect("open MS");
                ms.main_table_mut()
                    .cell_accessor_mut(0, "TIME")
                    .expect("TIME cell")
                    .set(Value::Scalar(ScalarValue::Float64(bad_time)))
                    .expect("write bad TIME");
                ms.main_table_mut().flush().expect("flush main");
            }
            let ms = MeasurementSet::open(&path).expect("reopen MS");
            let summary = ListObsSummary::from_ms(&ms).expect("summary");
            let mut seen = Vec::new();
            let err = summarize_uv_coverage(
                UvCoverageSource::Native {
                    ms: &ms,
                    summary: &summary,
                },
                16,
                size_of::<UvCoverageSample>(),
                &mut |sample| seen.push(sample),
            )
            .expect_err("nonfinite TIME must be rejected");
            assert!(matches!(
                err,
                PlainSummaryError::Observation(ObservationError::InvalidStore { .. })
            ));
            assert!(seen.is_empty());
        }
    }
}
