// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::{BTreeMap, BTreeSet};

use casa_ms::observation_io::visit_msv2_main_rows;
use casa_ms::{MeasurementSet, MsError, MsResult};
use pyo3::prelude::*;

use super::PyMsMetadata;
use super::scan_index::{ScanKey, Time};
use super::scan_queries::int_array;
use crate::convert::value::CasaValue;

#[derive(Default)]
struct TimeRows {
    count: usize,
    data_descriptions: BTreeSet<i32>,
}

#[derive(Default)]
struct SubScan {
    times: BTreeMap<Time, TimeRows>,
    antennas: BTreeSet<i32>,
    data_descriptions: BTreeSet<i32>,
    states: BTreeSet<i32>,
    rows: usize,
}

impl SubScan {
    fn record(self) -> CasaValue {
        let begin = self.times.first_key_value().expect("nonempty subscan").0.0;
        let end = self.times.last_key_value().expect("nonempty subscan").0.0;
        let mut fields = vec![
            ("antennas".into(), int_array(self.antennas)),
            ("begin time".into(), CasaValue::Float(begin)),
            (
                "data description IDs".into(),
                int_array(self.data_descriptions),
            ),
            ("end time".into(), CasaValue::Float(end)),
            ("nrows".into(), CasaValue::Int(self.rows as i64)),
            ("state IDs".into(), int_array(self.states)),
        ];
        fields.extend(
            self.times
                .into_iter()
                .enumerate()
                .map(|(index, (time, rows))| {
                    (
                        index.to_string(),
                        CasaValue::record([
                            ("data description IDs", int_array(rows.data_descriptions)),
                            ("nrows", CasaValue::Int(rows.count as i64)),
                            ("time", CasaValue::Float(time.0)),
                        ]),
                    )
                }),
        );
        CasaValue::record(fields)
    }
}

#[derive(Default)]
struct Scan {
    fields: BTreeMap<i32, SubScan>,
}

impl Scan {
    fn record(self) -> CasaValue {
        let antennas = self
            .fields
            .values()
            .flat_map(|field| field.antennas.iter().copied())
            .collect::<BTreeSet<_>>();
        let rows = self.fields.values().map(|field| field.rows).sum::<usize>();
        let mut result = vec![
            ("antennas".into(), int_array(antennas)),
            ("nrows".into(), CasaValue::Int(rows as i64)),
        ];
        result.extend(
            self.fields
                .into_iter()
                .map(|(id, field)| (format!("fieldID={id}"), field.record())),
        );
        CasaValue::record(result)
    }
}

fn text_array(values: Vec<String>) -> CasaValue {
    CasaValue::TextArray {
        shape: vec![values.len()],
        values,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Sample {
    scan: ScanKey,
    field: i32,
    time: Time,
    description: i32,
    state: i32,
}

impl Sample {
    fn subscan(self, scans: &mut BTreeMap<ScanKey, Scan>) -> &mut SubScan {
        scans
            .entry(self.scan)
            .or_default()
            .fields
            .entry(self.field)
            .or_default()
    }
}

struct Run {
    sample: Sample,
    antennas: [i32; 2],
    count: usize,
}

impl Run {
    fn finish(self, scans: &mut BTreeMap<ScanKey, Scan>) {
        let subscan = self.sample.subscan(scans);
        subscan.antennas.extend(self.antennas);
        subscan.rows += self.count;
        subscan.data_descriptions.insert(self.sample.description);
        subscan.states.insert(self.sample.state);
        let timestamp = subscan.times.entry(self.sample.time).or_default();
        timestamp.count += self.count;
        timestamp.data_descriptions.insert(self.sample.description);
    }
}

fn summary(ms: &MeasurementSet) -> MsResult<CasaValue> {
    let windows = ms.spectral_window()?;
    let names = (0..windows.row_count())
        .map(|id| windows.name(id))
        .collect::<MsResult<Vec<_>>>()?;
    let fields = ms.field()?;
    let field_names = (0..fields.row_count())
        .map(|id| fields.name(id))
        .collect::<MsResult<Vec<_>>>()?;
    let pol = ms.polarization()?;
    let correlations = (0..pol.row_count())
        .map(|id| pol.num_corr(id))
        .collect::<MsResult<Vec<_>>>()?;
    let descriptions = ms.data_description()?;
    let windows_per_description = (0..descriptions.row_count())
        .map(|id| descriptions.spectral_window_id(id))
        .collect::<MsResult<Vec<_>>>()?;
    let pols = (0..descriptions.row_count())
        .map(|id| descriptions.polarization_id(id))
        .collect::<MsResult<Vec<_>>>()?;

    let mut scan_data = BTreeMap::<ScanKey, Scan>::new();
    let mut time_min = f64::INFINITY;
    let mut time_max = f64::NEG_INFINITY;
    let mut pending: Option<Run> = None;
    visit_msv2_main_rows(ms, |row| {
        let time = row.time_s;
        if !time.is_finite() {
            return Err(MsError::InvalidInput("MAIN.TIME must be finite".into()));
        }
        time_min = time_min.min(time);
        time_max = time_max.max(time);
        let key = ScanKey {
            observation: row.observation,
            array: row.array,
            number: row.scan,
        };
        let sample = Sample {
            scan: key,
            field: row.field,
            time: Time(time),
            description: row.data_description,
            state: row.state,
        };
        // Keep the last antenna pair for the same lookup as the run totals.
        // Even when MAIN is shuffled we visit the subscan just once per row.
        let antennas = [row.antenna1, row.antenna2];
        if let Some(run) = &mut pending
            && run.sample == sample
        {
            let previous = std::mem::replace(&mut run.antennas, antennas);
            sample.subscan(&mut scan_data).antennas.extend(previous);
            run.count += 1;
        } else if let Some(previous) = pending.replace(Run {
            sample,
            antennas,
            count: 1,
        }) {
            previous.finish(&mut scan_data);
        }
        Ok(())
    })?;
    if let Some(run) = pending {
        run.finish(&mut scan_data);
    }

    if ms.row_count() == 0 {
        return Err(MsError::InvalidInput(
            "Cannot summarize a MeasurementSet with no MAIN rows".into(),
        ));
    }
    let mut by_observation =
        vec![BTreeMap::<i32, Vec<(String, CasaValue)>>::new(); ms.observation()?.row_count()];
    for (key, value) in scan_data {
        by_observation
            .get_mut(key.observation as usize)
            .ok_or_else(|| {
                MsError::InvalidInput(format!("Unknown observation ID {}", key.observation))
            })?
            .entry(key.array)
            .or_default()
            .push((format!("scan={}", key.number), value.record()));
    }

    let mut record = vec![
        (
            "spectral windows".into(),
            CasaValue::record([("names", text_array(names))]),
        ),
        (
            "polarizations".into(),
            CasaValue::record([("n correlations", int_array(correlations))]),
        ),
        (
            "data descriptions".into(),
            CasaValue::record([
                ("spectral windows", int_array(windows_per_description)),
                ("polarization ids", int_array(pols)),
            ]),
        ),
        ("fields".into(), text_array(field_names)),
        ("nrows".into(), CasaValue::Int(ms.row_count() as i64)),
        ("begin time".into(), CasaValue::Float(time_min)),
        ("end time".into(), CasaValue::Float(time_max)),
    ];
    record.extend(by_observation.into_iter().enumerate().map(|(id, arrays)| {
        (
            format!("observationID={id}"),
            CasaValue::record(
                arrays
                    .into_iter()
                    .map(|(array, scans)| (format!("arrayID={array}"), CasaValue::record(scans))),
            ),
        )
    }));
    Ok(CasaValue::record(record))
}

#[pymethods]
impl PyMsMetadata {
    #[pyo3(signature = (), text_signature = "($self)")]
    fn summary(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.with_ms(py, summary)?.into_python(py)
    }
}
