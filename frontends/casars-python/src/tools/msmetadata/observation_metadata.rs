// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::ArrayValue;
use casa_core::measures::{EpochRef, MEpoch, MPosition};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_ms::{MeasurementSet, MsError, MsObservation, MsResult, open_measures_runtime};
use pyo3::prelude::*;

use super::PyMsMetadata;
use super::column_units::column_unit_factor;
use super::names::checked_row;
use crate::convert::holder::{CasaMeasure, Measure};
use crate::convert::value::CasaValue;

pub(super) fn observatory_position(ms: &MeasurementSet, which: i64) -> MsResult<MPosition> {
    let observation = ms.observation()?;
    let row = checked_row(which, observation.row_count(), "Observation ID")?;
    observation.observatory_position(row, open_measures_runtime()?.as_ref())
}

fn time_range(observation: &MsObservation<'_>, row: usize) -> MsResult<CasaValue> {
    let table = observation.table();
    let description = TableMeasDesc::reconstruct(table, "TIME_RANGE").ok_or_else(|| {
        MsError::InvalidInput("OBSERVATION.TIME_RANGE has no epoch descriptor".into())
    })?;
    let MeasRefDesc::Fixed { refer } = description.ref_desc() else {
        return Err(MsError::InvalidInput(
            "OBSERVATION.TIME_RANGE requires a fixed epoch reference".into(),
        ));
    };
    let refer = refer.parse::<EpochRef>()?;
    let ArrayValue::Float64(range) = observation.array(row, "TIME_RANGE")? else {
        return Err(MsError::InvalidInput(
            "OBSERVATION.TIME_RANGE must be a floating array".into(),
        ));
    };
    let [begin, end] = range.as_slice().unwrap_or_default() else {
        return Err(MsError::InvalidInput(
            "OBSERVATION.TIME_RANGE requires two values".into(),
        ));
    };
    let seconds_per_unit = column_unit_factor(table, "TIME_RANGE", 0, "s")?;
    let measure = |seconds| {
        Measure::from_casa(&CasaMeasure::Epoch(MEpoch::from_mjd_seconds(
            seconds, refer,
        )))
        .to_value()
    };
    Ok(CasaValue::record([
        ("begin", measure(*begin * seconds_per_unit)),
        ("end", measure(*end * seconds_per_unit)),
    ]))
}

#[pymethods]
impl PyMsMetadata {
    #[pyo3(signature = (obsid = -1), text_signature = "($self, obsid=-1)")]
    fn schedule(&self, py: Python<'_>, obsid: i64) -> PyResult<Vec<String>> {
        self.with_ms(py, |ms| {
            let observation = ms.observation()?;
            let row = checked_row(obsid, observation.row_count(), "Observation ID")?;
            let ArrayValue::String(schedule) = observation.array(row, "SCHEDULE")? else {
                return Err(MsError::InvalidInput(
                    "OBSERVATION.SCHEDULE must be a string array".into(),
                ));
            };
            Ok(schedule.iter().cloned().collect())
        })
    }

    #[pyo3(signature = (obsid = -1), text_signature = "($self, obsid=-1)")]
    fn timerangeforobs(&self, py: Python<'_>, obsid: i64) -> PyResult<Py<PyAny>> {
        self.query_catalogue(
            py,
            obsid,
            |ms, obsid| {
                let observation = ms.observation()?;
                time_range(
                    &observation,
                    checked_row(obsid, observation.row_count(), "Observation ID")?,
                )
            },
            |source, obsid| {
                let observations = &source.catalogue().map_err(super::msv4_error)?.observations;
                let row = checked_row(obsid, observations.len(), "Observation ID")
                    .map_err(super::runtime_error)?;
                let [begin, end] = observations[row]
                    .time_range
                    .as_ref()
                    .ok_or_else(|| super::unsupported_msv4("an observation without time_range"))?;
                let measure = |epoch: &MEpoch| {
                    Measure::from_casa(&CasaMeasure::Epoch(epoch.clone())).to_value()
                };
                Ok(CasaValue::record([
                    ("begin", measure(begin)),
                    ("end", measure(end)),
                ]))
            },
        )?
        .into_python(py)
    }

    #[pyo3(signature = (which = 0), text_signature = "($self, which=0)")]
    fn observatoryposition(&self, py: Python<'_>, which: i64) -> PyResult<Py<PyAny>> {
        self.with_ms(py, |ms| {
            Ok(
                Measure::from_casa(&CasaMeasure::Position(observatory_position(ms, which)?))
                    .to_value(),
            )
        })?
        .into_python(py)
    }
}
