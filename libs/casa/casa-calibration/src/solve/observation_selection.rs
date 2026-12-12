// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary `field`, `scan`, and `spw` selection for
//! calibration solves.

use casa_core::memory::btree_node_bytes;
use casa_ms::{ChannelSelection, ChannelSelectionSegment};
use std::collections::BTreeMap;

use casa_ms::MsSelection;
use casa_ms::observation_io::CalibrationObservation;
use casa_ms::selection::syntax::parse_numeric_row_id_ranges;
use casa_ms::selection::{
    FieldSelectorRow, field_selector_workspace_bytes, resolve_field_selector_rows,
};
use casa_observation::{
    Catalogue, FieldId, FieldSelection, ObservationError, PartitionEntry, ScanId,
};

use super::GainSolveError;

#[derive(Default)]
pub(crate) struct GainObservationSelection {
    pub(crate) fields: FieldSelection,
    pub(crate) scans: Option<Vec<ScanId>>,
    pub(crate) ddids: Option<Vec<u32>>,
    // Only non-channelized G solves may narrow the input channel axis.
    pub(crate) channels: BTreeMap<i32, ChannelSelection>,
}

impl GainObservationSelection {
    pub(crate) fn resolve_for_store(
        input: &CalibrationObservation<'_>,
        request: &MsSelection,
        is_msv4: bool,
    ) -> Result<Option<Self>, GainSolveError> {
        if !is_msv4
            && request
                .field
                .as_deref()
                .is_some_and(|text| !text.trim().is_empty())
            && input
                .observation
                .catalogue()
                .fields
                .iter()
                .any(|field| field.flagged.is_none())
        {
            // CASA's legacy MSv2 selector requires a defined FIELD.FLAG_ROW.
            return Ok(None);
        }
        match Self::resolve(input, request) {
            Err(
                GainSolveError::ObservationSelector { .. }
                | GainSolveError::Observation(ObservationError::Unsupported { .. }),
            ) if !is_msv4 => Ok(None),
            result => result.map(Some),
        }
    }

    pub(crate) fn resolve(
        input: &CalibrationObservation<'_>,
        request: &MsSelection,
    ) -> Result<Self, GainSolveError> {
        Self::resolve_windows(input, request, false)
    }

    pub(super) fn resolve_windows(
        input: &CalibrationObservation<'_>,
        request: &MsSelection,
        allow_channels: bool,
    ) -> Result<Self, GainSolveError> {
        let catalogue = input.observation.catalogue();
        let field = request
            .field
            .as_deref()
            .filter(|text| !text.trim().is_empty());
        let scan = request.scan.as_deref().filter(|text| !text.is_empty());
        let spw = request.spw.as_deref().filter(|text| !text.is_empty());
        let required = selector_bytes(input, catalogue, field, scan, spw);
        if required > input.available_bytes {
            return Err(ObservationError::OverBudget {
                what: "calibration field, scan, and spw selectors",
                required,
                budget: input.available_bytes,
            }
            .into());
        }
        let mut selection = Self::default();
        if let Some(field) = field {
            let rows = catalogue
                .fields
                .iter()
                .map(|entry| FieldSelectorRow {
                    name: &entry.name,
                    code: entry.code.as_deref(),
                    flagged: entry.flagged.unwrap_or(false),
                })
                .collect::<Vec<_>>();
            let ids = resolve_field_selector_rows(&rows, field)
                .map_err(|error| selector_error("field", error))?;
            selection.fields =
                FieldSelection::Only(ids.into_iter().map(|id| FieldId(id as u32)).collect());
        }
        if let Some(scan) = scan {
            let ranges = parse_numeric_row_id_ranges(scan, "scan")
                .map_err(|error| selector_error("scan", error))?;
            let ids = catalogue
                .scans
                .iter()
                .enumerate()
                .filter_map(|(id, entry)| {
                    let number = entry.number?;
                    let index = ranges.partition_point(|&(_, end)| end < number);
                    ranges
                        .get(index)
                        .filter(|&&(start, _)| start <= number)
                        .map(|_| ScanId(id as u32))
                })
                .collect::<Vec<_>>();
            if ids.is_empty() {
                return Err(selector_error(
                    "scan",
                    format!("{scan:?} matches no observation scan"),
                ));
            }
            selection.scans = Some(ids);
        }
        if let Some(spw) = spw {
            let remaining = input
                .available_bytes
                .saturating_sub(selection.retained_bytes());
            selection.ddids = Some(window_ddids(
                input,
                spw,
                remaining,
                allow_channels,
                &mut selection.channels,
            )?);
        }
        Ok(selection)
    }

    pub(crate) fn has_any(&self) -> bool {
        !matches!(self.fields, FieldSelection::All) || self.scans.is_some() || self.ddids.is_some()
    }

    pub(crate) fn resolve_msv4_field_scan_spw(
        input: &CalibrationObservation<'_>,
        request: &MsSelection,
        surface: &'static str,
    ) -> Result<Self, ObservationError> {
        if request.selectdata {
            let unsupported = [
                !request.timerange.as_deref().unwrap_or("").trim().is_empty(),
                !request.uvrange.as_deref().unwrap_or("").trim().is_empty(),
                !request.antenna.as_deref().unwrap_or("").trim().is_empty(),
                !request
                    .correlation
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .is_empty(),
                !request.array.as_deref().unwrap_or("").trim().is_empty(),
                !request
                    .observation
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .is_empty(),
                !request.intent.as_deref().unwrap_or("").trim().is_empty(),
                !request.feed.as_deref().unwrap_or("").trim().is_empty(),
                !request
                    .data_description
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .is_empty(),
                !request.state.as_deref().unwrap_or("").trim().is_empty(),
                !request.msselect.as_deref().unwrap_or("").trim().is_empty(),
            ];
            if unsupported.into_iter().any(|bad| bad) {
                return Err(ObservationError::Unsupported { what: surface });
            }
        }
        Self::resolve(input, request).map_err(|err| match err {
            GainSolveError::Observation(obs) => obs,
            GainSolveError::ObservationSelector { parameter, reason } => {
                ObservationError::InvalidRequest {
                    reason: format!("{parameter}: {reason}"),
                }
            }
            other => ObservationError::InvalidRequest {
                reason: other.to_string(),
            },
        })
    }

    pub(crate) fn holds_scan(&self, scan: Option<ScanId>) -> bool {
        self.scans
            .as_ref()
            .is_none_or(|ids| scan.is_some_and(|id| ids.binary_search(&id).is_ok()))
    }

    pub(crate) fn holds_partition(
        &self,
        partition: &PartitionEntry,
        persisted: &casa_ms::observation_io::CalibrationPartition<'_>,
    ) -> bool {
        if self
            .ddids
            .as_ref()
            .is_some_and(|ids| ids.binary_search(&persisted.data_description).is_err())
        {
            return false;
        }
        let scans_are_selected = self.scans.is_some();
        if scans_are_selected && !partition.scans.iter().any(|&id| self.holds_scan(Some(id))) {
            return false;
        }
        matches!(self.fields, FieldSelection::All)
            || persisted.base_fields.is_some_and(|base| {
                match (scans_are_selected, persisted.scans) {
                    (true, Some(scans)) => base.iter().zip(scans).any(|(&field, &scan)| {
                        self.fields.holds(field) && self.holds_scan(Some(scan))
                    }),
                    _ => base.iter().any(|&id| self.fields.holds(id)),
                }
            })
    }

    pub(crate) fn batch_budget(
        &self,
        persisted: &casa_ms::observation_io::CalibrationPartition<'_>,
        budget: usize,
    ) -> Result<usize, ObservationError> {
        if matches!(self.fields, FieldSelection::All) {
            return Ok(budget);
        }
        let mut runs = 0usize;
        let mut selected = false;
        for &field in persisted.base_fields.unwrap_or_default() {
            let holds = self.fields.holds(field);
            runs += usize::from(holds && !selected);
            selected = holds;
        }
        // The resolved TimeRuns grows by pushing one range per run. The
        // cursor and the traversal's estimates each keep an exact clone.
        let bytes = runs
            .saturating_mul(2)
            .max(4)
            .saturating_add(runs.saturating_mul(2))
            .saturating_mul(size_of::<std::ops::Range<usize>>());
        budget
            .checked_sub(bytes)
            .ok_or(ObservationError::OverBudget {
                what: "calibration selected time ranges",
                required: bytes,
                budget,
            })
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        let fields = match &self.fields {
            // The active reader also receives its own copy of the field list.
            FieldSelection::Only(ids) => 2 * ids.capacity() * size_of::<FieldId>(),
            FieldSelection::All => 0,
        };
        let scans = self
            .scans
            .as_ref()
            .map_or(0, |scans| scans.capacity() * size_of::<ScanId>());
        let ddids = self
            .ddids
            .as_ref()
            .map_or(0, |ddids| ddids.capacity() * size_of::<u32>());
        fields
            .saturating_add(scans)
            .saturating_add(ddids)
            .saturating_add(channel_bytes(self.channels.len()))
    }
}

// The writer takes this same map after the read. One segment per
// selected window keeps the physical channel coordinates for its metadata.
fn channel_bytes(count: usize) -> usize {
    btree_node_bytes::<i32, ChannelSelection>(count)
        .saturating_add(count.saturating_mul(size_of::<ChannelSelectionSegment>()))
}

fn window_ddids(
    input: &CalibrationObservation<'_>,
    spw: &str,
    remaining_budget: usize,
    allow_channels: bool,
    channels: &mut BTreeMap<i32, ChannelSelection>,
) -> Result<Vec<u32>, GainSolveError> {
    let resolved = input
        .subtables
        .resolve_spw_selector(spw)
        .map_err(|error| selector_error("spw", error))?;
    let ddid_slice = resolved
        .row_data_descriptions()
        .ok_or(GainSolveError::from(ObservationError::Unsupported {
            what: "parenthesized spw selection in MSv4 calibration (#1055)",
        }))?;
    let range_count = if allow_channels {
        resolved.channel_list().len()
    } else {
        0
    };
    let required = resolved
        .allocated_bytes()
        .saturating_add(channel_bytes(range_count))
        .saturating_add(ddid_slice.len().saturating_mul(size_of::<u32>()));
    if required > remaining_budget {
        return Err(ObservationError::OverBudget {
            what: "calibration spw selection",
            required,
            budget: remaining_budget,
        }
        .into());
    }
    let spw_table = input
        .subtables
        .spectral_window()
        .map_err(|error| selector_error("spw", error))?;
    let mut expected = BTreeMap::<usize, (i32, bool)>::new();
    for &spw_id in resolved.spw_ids() {
        if expected.contains_key(&spw_id) {
            continue;
        }
        let num_chan = spw_table
            .num_chan(spw_id)
            .map_err(|error| selector_error("spw", error))?;
        if num_chan <= 0 {
            return Err(selector_error(
                "spw",
                format!("spectral window {spw_id} has invalid channel count {num_chan}"),
            ));
        }
        expected.insert(spw_id, (num_chan, false));
    }
    for range in resolved.channel_list() {
        let Some((num_chan, saw_range)) = expected.get_mut(&range.spw_id) else {
            continue;
        };
        let whole = range.start == 0 && range.stop == *num_chan - 1 && range.step == 1;
        if (!whole
            && (!allow_channels
                || range.step != 1
                || range.start < 0
                || range.stop < range.start
                || range.stop >= *num_chan))
            || (*saw_range && (!whole || channels.contains_key(&(range.spw_id as i32))))
        {
            return Err(ObservationError::Unsupported {
                what: "channel sub-selection in MSv4 calibration (#1055)",
            }
            .into());
        }
        if !whole {
            channels.insert(
                range.spw_id as i32,
                ChannelSelection {
                    segments: vec![ChannelSelectionSegment {
                        start: range.start,
                        end: range.stop,
                        stride: 1,
                    }],
                },
            );
        }
        *saw_range = true;
    }
    if expected.values().any(|&(_, saw_range)| !saw_range) {
        return Err(ObservationError::Unsupported {
            what: "channel sub-selection in MSv4 calibration (#1055)",
        }
        .into());
    }
    ddid_slice
        .iter()
        .map(|&ddid| {
            u32::try_from(ddid).map_err(|_| {
                selector_error("spw", format!("data description id {ddid} exceeds u32"))
            })
        })
        .collect()
}

fn selector_error(parameter: &'static str, reason: impl std::fmt::Display) -> GainSolveError {
    GainSolveError::ObservationSelector {
        parameter,
        reason: reason.to_string(),
    }
}

pub(crate) fn selector_bytes(
    input: &CalibrationObservation<'_>,
    catalogue: &Catalogue,
    field: Option<&str>,
    scan: Option<&str>,
    spw: Option<&str>,
) -> usize {
    let fields = field.map_or(0, |selector| {
        let fields = catalogue.fields.len();
        let input_rows =
            fields.saturating_mul(size_of::<FieldSelectorRow<'_>>() + size_of::<FieldId>());
        input_rows.saturating_add(field_selector_workspace_bytes(fields, selector))
    });
    let scans = scan.map_or(0, |selector| {
        selector
            .split(',')
            .count()
            .saturating_mul(2)
            .max(4)
            .saturating_mul(size_of::<(i32, i32)>())
            .saturating_add(
                catalogue
                    .scans
                    .len()
                    .saturating_mul(2)
                    .max(4)
                    .saturating_mul(size_of::<ScanId>()),
            )
    });
    let spws = spw.map_or(0, |selector| spw_selector_bytes(input, catalogue, selector));
    fields.saturating_add(scans).saturating_add(spws)
}

fn spw_selector_bytes(
    input: &CalibrationObservation<'_>,
    catalogue: &Catalogue,
    selector: &str,
) -> usize {
    let spw_table = input.subtables.spectral_window().ok();
    let spw_rows = spw_table
        .as_ref()
        .map_or(catalogue.windows.len(), |table| table.row_count());
    let window_meta = match &spw_table {
        Some(table) => (0..table.row_count())
            .map(|row| {
                let channels = table.num_chan(row).ok().unwrap_or(0).max(0) as usize;
                let name_len = table.name(row).map_or(0, |name| name.len());
                96usize
                    .saturating_add(channels.saturating_mul(16))
                    .saturating_add(name_len)
            })
            .fold(0usize, usize::saturating_add),
        None => {
            let partition_meta = catalogue
                .partitions
                .iter()
                .map(|partition| partition.frequencies_hz.len().saturating_mul(16))
                .fold(0usize, usize::saturating_add);
            catalogue
                .windows
                .iter()
                .map(|window| 96usize.saturating_add(window.name.len()))
                .fold(0usize, usize::saturating_add)
                .saturating_add(partition_meta)
        }
    };
    let dd_rows = input
        .subtables
        .data_description()
        .ok()
        .map_or_else(|| input.partitions.len().max(spw_rows), |t| t.row_count());
    let ddid_meta = dd_rows.saturating_mul(size_of::<casa_ms::DataDescriptionRow>());

    let mut parsed_workspace = selector.len();
    for clause in selector.split(',') {
        let (win_part, chan_part) = clause.split_once(':').unwrap_or((clause, ""));
        let win_terms = win_part.split(';').count().max(1);
        let chan_terms = if chan_part.is_empty() {
            1
        } else {
            chan_part.split(';').count().max(1)
        };
        let has_freq = win_part.to_ascii_lowercase().contains("hz");
        let mixed_bytes = if has_freq && win_terms > 1 {
            estimate_mixed_window_bytes(win_part)
        } else {
            0
        };
        let range_count = spw_rows.max(1).saturating_mul(chan_terms);
        let clause_bytes = win_terms
            .saturating_add(chan_terms)
            .saturating_mul(64)
            .saturating_add(range_count.saturating_mul(64))
            .saturating_add(mixed_bytes);
        parsed_workspace = parsed_workspace.saturating_add(clause_bytes);
    }

    window_meta
        .saturating_add(ddid_meta)
        .saturating_add(parsed_workspace)
}

fn estimate_mixed_window_bytes(win_part: &str) -> usize {
    const MIXED_LIMIT: u64 = 1 << 24;
    let mut elements = 0u64;
    for term in win_part.split(';') {
        let trimmed = term.trim();
        if trimmed.is_empty() || trimmed.to_ascii_lowercase().contains("hz") {
            continue;
        }
        let (range_part, step_part) = trimmed.split_once('^').unwrap_or((trimmed, "1"));
        let step = step_part.trim().parse::<u64>().unwrap_or(1).max(1);
        if let Some((start, stop)) = range_part.split_once('~') {
            if let (Ok(start), Ok(stop)) = (start.trim().parse::<u64>(), stop.trim().parse::<u64>())
                && stop >= start
            {
                elements = elements.saturating_add((stop - start) / step + 1);
            }
        } else {
            elements = elements.saturating_add(1);
        }
        if elements > MIXED_LIMIT {
            elements = MIXED_LIMIT;
            break;
        }
    }
    usize::try_from(elements)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<i64>())
}

#[cfg(test)]
mod tests {
    use casa_ms::observation_io::{CalibrationPartition, with_calibration_observation};

    use super::*;
    use crate::solve::observation_gain::{admit_msv2, tests::trial_ms};

    #[test]
    fn field_selector_admission_charges_many_terms_independently_of_field_count() {
        let root = trial_ms();
        with_calibration_observation(&root.path().join("ms_trial.ms"), admit_msv2, |mut input| {
            let repeated = vec!["0"; 1_025].join(",");
            input.available_bytes = 12 * 1_024;
            let request = MsSelection {
                field: Some(repeated),
                ..MsSelection::default()
            };
            assert!(matches!(
                GainObservationSelection::resolve(&input, &request),
                Err(GainSolveError::Observation(ObservationError::OverBudget {
                    what: "calibration field, scan, and spw selectors",
                    required,
                    budget: 12_288,
                })) if required >= 2_048 * size_of::<(i32, i32)>()
            ));

            let mut catalogue = Catalogue::clone(input.observation.catalogue());
            catalogue.fields.resize(10_000, catalogue.fields[0].clone());
            let many_ids = (0..10_000)
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            assert!(
                selector_bytes(&input, &catalogue, Some(&many_ids), None, None) <= 2 * 1024 * 1024
            );
            let fields = vec![
                FieldSelectorRow {
                    name: "example",
                    code: None,
                    flagged: false
                };
                catalogue.fields.len()
            ];
            assert_eq!(
                resolve_field_selector_rows(&fields, &many_ids).unwrap(),
                (0..10_000).collect::<Vec<_>>()
            );
        })
        .unwrap();
    }

    #[test]
    fn spw_selector_admits_whole_window_refuses_channels_and_reports_parameter() {
        let root = trial_ms();
        with_calibration_observation(&root.path().join("ms_trial.ms"), admit_msv2, |mut input| {
            let whole = GainObservationSelection::resolve(
                &input,
                &MsSelection {
                    spw: Some("0:0~7".to_owned()),
                    ..MsSelection::default()
                },
            )
            .unwrap();
            assert_eq!(whole.ddids, Some(vec![0]));
            assert!(whole.retained_bytes() >= size_of::<u32>());

            for spw in ["0:1~4^2", "0:1~2;4~5"] {
                let request = MsSelection {
                    spw: Some(spw.into()),
                    ..Default::default()
                };
                assert!(
                    matches!(
                        GainObservationSelection::resolve_windows(&input, &request, true),
                        Err(GainSolveError::Observation(
                            ObservationError::Unsupported { .. }
                        ))
                    ),
                    "{spw}"
                );
            }
            let partial = GainObservationSelection::resolve(
                &input,
                &MsSelection {
                    spw: Some("0:1~4".to_owned()),
                    ..MsSelection::default()
                },
            );
            assert!(matches!(
                partial,
                Err(GainSolveError::Observation(ObservationError::Unsupported {
                    what: "channel sub-selection in MSv4 calibration (#1055)"
                }))
            ));

            let parenthesized = GainObservationSelection::resolve(
                &input,
                &MsSelection {
                    spw: Some("(0)".to_owned()),
                    ..MsSelection::default()
                },
            );
            assert!(matches!(
                parenthesized,
                Err(GainSolveError::Observation(ObservationError::Unsupported {
                    what: "parenthesized spw selection in MSv4 calibration (#1055)"
                }))
            ));

            let missing = GainObservationSelection::resolve(
                &input,
                &MsSelection {
                    spw: Some("99".to_owned()),
                    ..MsSelection::default()
                },
            );
            assert!(matches!(
                missing,
                Err(GainSolveError::ObservationSelector {
                    parameter: "spw",
                    ..
                })
            ));

            // MSv2 falls back on channel sub-selection while MSv4 refuses cleanly.
            let fallback = GainObservationSelection::resolve_for_store(
                &input,
                &MsSelection {
                    spw: Some("0:1~4".to_owned()),
                    ..MsSelection::default()
                },
                false,
            )
            .unwrap();
            assert!(fallback.is_none());

            input.available_bytes = 64;
            let over_budget = GainObservationSelection::resolve(
                &input,
                &MsSelection {
                    spw: Some("0".to_owned()),
                    ..MsSelection::default()
                },
            );
            assert!(matches!(
                over_budget,
                Err(GainSolveError::Observation(
                    ObservationError::OverBudget { .. }
                ))
            ));

            // Semicolon window/channel lists and mixed frequency+range lists are bounded
            // before calling `resolve_spw_selector`.
            input.available_bytes = 12 * 1_024;
            let semi_win = vec!["0"; 1_025].join(";");
            assert!(matches!(
                GainObservationSelection::resolve(
                    &input,
                    &MsSelection {
                        spw: Some(semi_win),
                        ..MsSelection::default()
                    },
                ),
                Err(GainSolveError::Observation(
                    ObservationError::OverBudget { required, budget: 12_288, .. }
                )) if required >= 60 * 1_024
            ));
            let semi_chan = format!("*:{}", vec!["0"; 1_025].join(";"));
            assert!(matches!(
                GainObservationSelection::resolve(
                    &input,
                    &MsSelection {
                        spw: Some(semi_chan),
                        ..MsSelection::default()
                    },
                ),
                Err(GainSolveError::Observation(
                    ObservationError::OverBudget { required, budget: 12_288, .. }
                )) if required >= 60 * 1_024
            ));
            assert!(matches!(
                GainObservationSelection::resolve(
                    &input,
                    &MsSelection {
                        spw: Some("1GHz~2GHz;0~16777215".to_owned()),
                        ..MsSelection::default()
                    },
                ),
                Err(GainSolveError::Observation(
                    ObservationError::OverBudget { required, budget: 12_288, .. }
                )) if required >= (1 << 24) * size_of::<i64>()
            ));
        })
        .unwrap();
    }

    #[test]
    fn spw_selector_charges_unreferenced_spw_and_ddid_rows_on_msv2() {
        use casa_tables::{Table, TableOptions};

        let root = trial_ms();
        let ms_path = root.path().join("ms_trial.ms");
        {
            let spw_path = ms_path.join("SPECTRAL_WINDOW");
            let mut tbl = Table::open(TableOptions::new(&spw_path)).unwrap();
            let row = tbl.rows().unwrap()[0].clone();
            for _ in 0..400 {
                tbl.add_row(row.clone()).unwrap();
            }
            tbl.save(TableOptions::new(&spw_path)).unwrap();
        }
        with_calibration_observation(&ms_path, admit_msv2, |mut input| {
            let catalogue = input.observation.catalogue();
            // Even though MAIN only references 1 partition, subtables hold 401 SPW rows.
            let charged = selector_bytes(&input, catalogue, None, None, Some("0"));
            assert!(charged > 400 * 96);
            input.available_bytes = 32 * 1_024;
            assert!(matches!(
                GainObservationSelection::resolve(
                    &input,
                    &MsSelection {
                        spw: Some("0".to_owned()),
                        ..MsSelection::default()
                    },
                ),
                Err(GainSolveError::Observation(
                    ObservationError::OverBudget { .. }
                ))
            ));
        })
        .unwrap();
    }

    #[test]
    fn sparse_selected_runs_are_charged_before_binding() {
        let fields: Vec<_> = (0..100_000).map(|time| FieldId(time % 2)).collect();
        let mut persisted = CalibrationPartition {
            window: 0,
            data_description: 0,
            array: Some(0),
            base_fields: Some(&fields),
            scans: None,
        };
        let selection = GainObservationSelection {
            fields: FieldSelection::Only(vec![FieldId(0)]),
            scans: None,
            ddids: None,
            channels: BTreeMap::new(),
        };
        assert!(matches!(
            selection.batch_budget(&persisted, 4_096),
            Err(ObservationError::OverBudget {
                what: "calibration selected time ranges",
                required,
                budget: 4_096,
            }) if required >= 3 * 50_000 * size_of::<std::ops::Range<usize>>()
        ));
        let contiguous = vec![FieldId(0); fields.len()];
        persisted.base_fields = Some(&contiguous);
        let budget = selection.batch_budget(&persisted, 4_096).unwrap();
        assert!((4_000..4_096).contains(&budget));
    }
}
