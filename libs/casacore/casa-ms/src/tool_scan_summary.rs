// SPDX-License-Identifier: LGPL-3.0-or-later
//! Integration runs returned by CASA's MeasurementSet scan-summary tool.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use casa_tables::RequiredScalarColumnValues;

use crate::{MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget};

/// One subscan in the public `ms.getscansummary()` report.
#[derive(Debug, PartialEq)]
pub struct ToolScanSummary {
    /// The first integration center, as MJD days.
    pub begin_day: f64,
    /// The last integration center, as MJD days.
    pub end_day: f64,
    /// Field ID of the first visibility row at the start of the run.
    pub field_id: i32,
    /// State ID of the first visibility row at the start of the run.
    pub state_id: i32,
    /// Count of visibility rows in the run, including repeated view rows.
    pub row_count: usize,
    /// Mean MAIN.EXPOSURE, in seconds.
    pub mean_exposure: f64,
    /// DATA_DESC_IDs in order of first occurrence within an integration.
    pub data_description_ids: Vec<i32>,
    /// One SPECTRAL_WINDOW_ID per data description, in the same order.
    pub spectral_window_ids: Vec<i32>,
}

#[derive(Clone, Copy, PartialEq)]
struct IntegrationTime(f64);

// Only finite TIME values are admitted. Use ordinary equality so +0 and -0
// describe the same integration, as they do in the C++ table iterator.
impl Eq for IntegrationTime {}

impl PartialOrd for IntegrationTime {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for IntegrationTime {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .partial_cmp(&other.0)
            .expect("finite integration times")
    }
}

#[derive(Default, PartialEq, Eq)]
struct IntegrationIds {
    fields: Vec<i32>,
    data_descriptions: Vec<i32>,
    states: Vec<i32>,
}

#[derive(Default)]
struct Integration {
    ids: IntegrationIds,
    row_count: usize,
    exposure_sum: f64,
}

impl Integration {
    fn add_row(&mut self, field: i32, description: i32, state: i32, exposure: f64) {
        push_unique(&mut self.ids.fields, field);
        push_unique(&mut self.ids.data_descriptions, description);
        push_unique(&mut self.ids.states, state);
        self.row_count += 1;
        self.exposure_sum += exposure;
    }
}

fn push_unique(ids: &mut Vec<i32>, id: i32) {
    if !ids.contains(&id) {
        ids.push(id);
    }
}

type ScanKey = (i32, i32, i32);
type Integrations = BTreeMap<IntegrationTime, Integration>;

/// Report the consecutive integration runs within each observation, array
/// and scan of the supplied MeasurementSet view. A change to an integration's
/// ordered field, data description or state IDs starts a new run.
/// A supplied selection is an ordered list of row indices into the view;
/// otherwise all of MAIN is used.
///
/// Keys are scan numbers. The vector is indexed by the subscan number in
/// CASA's record. When a scan number recurs in another observation or array,
/// the later group's subscan records replace any with the same index.
///
/// # Errors
/// Returns an error for unreadable MAIN cells, nonfinite integration times
/// or an invalid DATA_DESCRIPTION reference.
pub fn tool_scan_summary(
    ms: &MeasurementSet,
    selected_rows: Option<&[usize]>,
) -> MsResult<BTreeMap<i32, Vec<ToolScanSummary>>> {
    let row_count = selected_rows.map_or_else(|| ms.row_count(), <[usize]>::len);
    if row_count == 0 {
        return Ok(BTreeMap::new());
    }
    let scans = read_integrations(ms, selected_rows, row_count)?;
    let description = ms.data_description()?;
    let spectral_windows = (0..description.row_count())
        .map(|row| description.spectral_window_id(row))
        .collect::<MsResult<Vec<_>>>()?;
    let mut by_scan = BTreeMap::<_, Vec<_>>::new();
    for ((_, _, number), integrations) in scans {
        let summaries = by_scan.entry(number).or_default();
        let mut integrations = integrations.into_iter().peekable();
        let mut index = 0;
        while let Some((begin, first)) = integrations.next() {
            let mut end = begin;
            let mut row_count = first.row_count;
            let mut exposure_sum = first.exposure_sum;
            while let Some((time, same)) = integrations.next_if(|(_, next)| next.ids == first.ids) {
                end = time;
                row_count += same.row_count;
                exposure_sum += same.exposure_sum;
            }
            let data_description_ids = first.ids.data_descriptions;
            let spectral_window_ids = data_description_ids
                .iter()
                .map(|&id| {
                    usize::try_from(id)
                        .ok()
                        .and_then(|idx| spectral_windows.get(idx).copied())
                        .ok_or_else(|| {
                            MsError::InvalidInput(format!("invalid MAIN.DATA_DESC_ID {id}"))
                        })
                })
                .collect::<MsResult<Vec<_>>>()?;
            let summary = ToolScanSummary {
                begin_day: begin.0 / 86_400.0,
                end_day: end.0 / 86_400.0,
                field_id: first.ids.fields[0],
                state_id: first.ids.states[0],
                row_count,
                mean_exposure: exposure_sum / row_count as f64,
                data_description_ids,
                spectral_window_ids,
            };
            if let Some(previous) = summaries.get_mut(index) {
                *previous = summary;
            } else {
                summaries.push(summary);
            }
            index += 1;
        }
    }
    Ok(by_scan)
}

fn read_integrations(
    ms: &MeasurementSet,
    selected_rows: Option<&[usize]>,
    row_count: usize,
) -> MsResult<BTreeMap<ScanKey, Integrations>> {
    const COLUMNS: [&str; 8] = [
        "OBSERVATION_ID",
        "ARRAY_ID",
        "SCAN_NUMBER",
        "FIELD_ID",
        "DATA_DESC_ID",
        "STATE_ID",
        "TIME",
        "EXPOSURE",
    ];
    let bytes_per_row = 6 * std::mem::size_of::<i32>()
        + 2 * std::mem::size_of::<f64>()
        + std::mem::size_of::<usize>();
    let plan = MsSelectionIoBudget::from_system_memory(1, bytes_per_row, None)
        .and_then(|budget| MsReadPlan::new(row_count, budget))
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let table = ms.main_table();
    let mut scans = BTreeMap::<ScanKey, Integrations>::new();
    let mut row_buffer = Vec::new();
    for start in (0..row_count).step_by(plan.rows_per_block) {
        let end = start.saturating_add(plan.rows_per_block).min(row_count);
        let rows = if let Some(selected) = selected_rows {
            &selected[start..end]
        } else {
            row_buffer.clear();
            row_buffer.extend(start..end);
            &row_buffer
        };
        let mut columns = table.required_scalar_columns_owned_for_rows(&COLUMNS, rows)?;
        let [
            observation,
            array,
            scan,
            field,
            description,
            state,
            time,
            exposure,
        ] = COLUMNS;
        let observation = take_integer(&mut columns, observation)?;
        let array = take_integer(&mut columns, array)?;
        let scan = take_integer(&mut columns, scan)?;
        let field = take_integer(&mut columns, field)?;
        let description = take_integer(&mut columns, description)?;
        let state = take_integer(&mut columns, state)?;
        let times = take_double(&mut columns, time)?;
        let exposures = take_double(&mut columns, exposure)?;
        let expected_len = rows.len();
        if observation.len() != expected_len
            || array.len() != expected_len
            || scan.len() != expected_len
            || field.len() != expected_len
            || description.len() != expected_len
            || state.len() != expected_len
            || times.len() != expected_len
            || exposures.len() != expected_len
        {
            return Err(MsError::InvalidInput(
                "MAIN scan summary columns have mismatched lengths".into(),
            ));
        }
        for (row, time) in times.into_iter().enumerate() {
            if !time.is_finite() {
                return Err(MsError::InvalidInput("MAIN.TIME must be finite".into()));
            }
            scans
                .entry((observation[row], array[row], scan[row]))
                .or_default()
                .entry(IntegrationTime(time))
                .or_default()
                .add_row(field[row], description[row], state[row], exposures[row]);
        }
    }
    Ok(scans)
}

pub(crate) fn take_integer(
    columns: &mut HashMap<String, RequiredScalarColumnValues>,
    name: &str,
) -> MsResult<Vec<i32>> {
    match columns.remove(name) {
        Some(RequiredScalarColumnValues::Int32(values)) => Ok(values),
        _ => Err(MsError::InvalidInput(format!(
            "MAIN.{name} must contain Int32 scalars"
        ))),
    }
}

pub(crate) fn take_double(
    columns: &mut HashMap<String, RequiredScalarColumnValues>,
    name: &str,
) -> MsResult<Vec<f64>> {
    match columns.remove(name) {
        Some(RequiredScalarColumnValues::Float64(values)) => Ok(values),
        _ => Err(MsError::InvalidInput(format!(
            "MAIN.{name} must contain Float64 scalars"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema::{SubtableId, required_columns};
    use crate::subtable_rows::{i, row_from_defs};
    use crate::test_helpers::default_value;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    fn make_ms(spw_for_ddid: &[i32]) -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let ddid_defs = required_columns(SubtableId::DataDescription);
        for &spw in spw_for_ddid {
            let row = row_from_defs(ddid_defs, &[("SPECTRAL_WINDOW_ID", i(spw))]);
            ms.subtable_mut(SubtableId::DataDescription)
                .unwrap()
                .add_row(row)
                .unwrap();
        }
        ms
    }

    #[allow(clippy::too_many_arguments)]
    fn add_main_row(
        ms: &mut MeasurementSet,
        obs: i32,
        array: i32,
        scan: i32,
        field: i32,
        ddid: i32,
        state: i32,
        time: f64,
        exposure: f64,
    ) {
        let overrides = [
            ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(obs))),
            ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(array))),
            ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(scan))),
            ("FIELD_ID", Value::Scalar(ScalarValue::Int32(field))),
            ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(ddid))),
            ("STATE_ID", Value::Scalar(ScalarValue::Int32(state))),
            ("TIME", Value::Scalar(ScalarValue::Float64(time))),
            ("EXPOSURE", Value::Scalar(ScalarValue::Float64(exposure))),
        ];
        let schema = ms.main_table().schema().unwrap().clone();
        let fields = schema
            .columns()
            .iter()
            .map(|col| {
                let value = overrides
                    .iter()
                    .find(|(name, _)| *name == col.name())
                    .map_or_else(|| default_value(col.name()), |(_, val)| val.clone());
                RecordField::new(col.name(), value)
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }

    #[test]
    fn empty_ms_and_empty_selection_return_empty_map() {
        let ms = make_ms(&[0]);
        assert!(tool_scan_summary(&ms, None).unwrap().is_empty());
        assert!(tool_scan_summary(&ms, Some(&[])).unwrap().is_empty());
    }

    #[test]
    fn subscans_split_on_id_order_merge_signed_zero_and_overwrite_reused_scans() {
        let mut ms = make_ms(&[10, 20]);
        // Array 0, scan 7: t=0 (+0.0/-0.0 merged) and t=86400 share [ddid 1, 0],
        // then t=172800 reverses to [ddid 0, 1] starting subscan 1.
        add_main_row(&mut ms, 0, 0, 7, 1, 1, 2, -0.0, 2.0);
        add_main_row(&mut ms, 0, 0, 7, 0, 0, -1, 0.0, 4.0);
        add_main_row(&mut ms, 0, 0, 7, 1, 1, 2, 86_400.0, 6.0);
        add_main_row(&mut ms, 0, 0, 7, 0, 0, -1, 86_400.0, 8.0);
        add_main_row(&mut ms, 0, 0, 7, 0, 0, -1, 172_800.0, 10.0);
        add_main_row(&mut ms, 0, 0, 7, 1, 1, 2, 172_800.0, 14.0);
        // Array 1 reuses scan 7 with 1 subscan: overwrites subscan 0, leaves subscan 1.
        add_main_row(&mut ms, 0, 1, 7, 0, 0, -1, 259_200.0, 24.0);

        let summary = tool_scan_summary(&ms, None).unwrap();
        let scan7 = &summary[&7];
        assert_eq!(scan7.len(), 2);
        assert_eq!(
            scan7[0],
            ToolScanSummary {
                begin_day: 3.0,
                end_day: 3.0,
                field_id: 0,
                state_id: -1,
                row_count: 1,
                mean_exposure: 24.0,
                data_description_ids: vec![0],
                spectral_window_ids: vec![10],
            }
        );
        assert_eq!(
            scan7[1],
            ToolScanSummary {
                begin_day: 2.0,
                end_day: 2.0,
                field_id: 0,
                state_id: -1,
                row_count: 2,
                mean_exposure: 12.0,
                data_description_ids: vec![0, 1],
                spectral_window_ids: vec![10, 20],
            }
        );

        // Selecting only array-0 rows with a repeated index counts repeated rows.
        let selected = tool_scan_summary(&ms, Some(&[0, 1, 0])).unwrap();
        let sub0 = &selected[&7][0];
        assert_eq!(sub0.begin_day, 0.0);
        assert_eq!(sub0.end_day, 0.0);
        assert_eq!(sub0.row_count, 3);
        assert!((sub0.mean_exposure - 8.0 / 3.0).abs() < 1e-12);
        assert_eq!(sub0.data_description_ids, vec![1, 0]);
        assert_eq!(sub0.spectral_window_ids, vec![20, 10]);
    }

    #[test]
    fn rejects_nonfinite_time_and_invalid_ddid_while_propagating_nan_exposure() {
        let mut bad_time = make_ms(&[0]);
        add_main_row(&mut bad_time, 0, 0, 1, 0, 0, 0, f64::NAN, 1.0);
        let err = tool_scan_summary(&bad_time, None).unwrap_err();
        assert!(err.to_string().contains("MAIN.TIME must be finite"));

        let mut neg_ddid = make_ms(&[0]);
        add_main_row(&mut neg_ddid, 0, 0, 1, 0, -1, 0, 100.0, 1.0);
        let err = tool_scan_summary(&neg_ddid, None).unwrap_err();
        assert!(err.to_string().contains("invalid MAIN.DATA_DESC_ID -1"));

        let mut oob_ddid = make_ms(&[0]);
        add_main_row(&mut oob_ddid, 0, 0, 1, 0, 5, 0, 100.0, 1.0);
        let err = tool_scan_summary(&oob_ddid, None).unwrap_err();
        assert!(err.to_string().contains("invalid MAIN.DATA_DESC_ID 5"));

        let mut nan_exp = make_ms(&[0]);
        add_main_row(&mut nan_exp, 0, 0, 1, 0, 0, 0, 86_400.0, f64::NAN);
        let summary = tool_scan_summary(&nan_exp, None).unwrap();
        assert!(summary[&1][0].mean_exposure.is_nan());
    }
}
