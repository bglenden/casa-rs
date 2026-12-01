// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::{BTreeMap, BTreeSet};

use casa_ms::observation_io::{Msv4CatalogueSource, Msv4TimeSelection};
use casa_ms::{MeasurementSet, MsError, MsResult};
use numpy::{IntoPyArray, PyArrayDescrMethods, PyUntypedArray, PyUntypedArrayMethods};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList, PyTuple};

use super::catalogue_scans::stored_scans;
use super::names::selector_text;
use super::scan_queries::{FieldSelector, int_array, matching_scan};
use super::spectral::{spectral_window_index, spw_row};
use super::{PyMsMetadata, msv4_error, runtime_error};
use crate::convert::{nested_sequence_items, value::CasaValue};

pub(super) fn checked_spw(ms: &MeasurementSet, id: i64) -> MsResult<i32> {
    spw_row(&ms.spectral_window()?, id).map(|id| id as i32)
}

fn unsigned_group_dict(
    py: Python<'_>,
    groups: BTreeMap<String, BTreeSet<i32>>,
) -> PyResult<Py<PyAny>> {
    let result = PyDict::new(py);
    for (key, ids) in groups {
        let values: Vec<u64> = ids.into_iter().map(|id| id as u64).collect();
        result.set_item(key, values.into_pyarray(py))?;
    }
    Ok(result.into_any().unbind())
}

fn window_names(spwids: Option<&Bound<'_, PyAny>>) -> PyResult<Option<BTreeSet<String>>> {
    let invalid = || {
        pyo3::exceptions::PyRuntimeError::new_err(
            "Spectral window names must be a string or an array of strings",
        )
    };
    let Some(spwids) = spwids.filter(|value| !value.is_none()) else {
        return Ok(None);
    };
    if let Some(name) = selector_text(spwids)? {
        return Ok((!name.is_empty()).then(|| BTreeSet::from([name])));
    }
    let items = if let Ok(array) = spwids.cast::<PyUntypedArray>() {
        let kind = array.dtype().kind();
        if kind == b'b' {
            return Ok(None);
        }
        if array.len() == 0 {
            return Ok(Some(BTreeSet::new()));
        }
        if !matches!(kind, b'S' | b'U') {
            return Err(invalid());
        }
        array
            .call_method1("ravel", ("F",))?
            .call_method0("tolist")?
            .try_iter()?
            .collect::<PyResult<Vec<_>>>()?
    } else if spwids.is_instance_of::<PyList>() || spwids.is_instance_of::<PyTuple>() {
        let items = if let Some((_, items)) = nested_sequence_items(spwids)? {
            items
        } else {
            spwids.try_iter()?.collect::<PyResult<Vec<_>>>()?
        };
        if items.iter().all(|item| item.is_instance_of::<PyBool>()) {
            return Ok(None);
        }
        items
    } else {
        return Err(invalid());
    };
    items
        .iter()
        .map(|item| selector_text(item)?.ok_or_else(invalid))
        .collect::<PyResult<BTreeSet<_>>>()
        .map(Some)
}

fn fields_for_window(source: &Msv4CatalogueSource, spw: i64, asnames: bool) -> PyResult<CasaValue> {
    let catalogue = source.catalogue().map_err(msv4_error)?;
    let window = spectral_window_index(catalogue.windows.len(), spw).map_err(runtime_error)?;
    let members = source
        .field_window_membership(Msv4TimeSelection::Windows(&[window]), asnames)
        .map_err(msv4_error)?;
    let fields = members.into_iter().map(|(field, _)| field);
    if asnames {
        let values: Vec<_> = fields
            .map(|field| catalogue.fields[field as usize].name.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(str::to_owned)
            .collect();
        Ok(CasaValue::TextArray {
            shape: vec![values.len()],
            values,
        })
    } else {
        Ok(int_array(fields))
    }
}

fn windows_for_field(source: &Msv4CatalogueSource, field: &FieldSelector) -> PyResult<CasaValue> {
    let catalogue = source.catalogue().map_err(msv4_error)?;
    let ids: Vec<_> = match field {
        FieldSelector::Name(name) => catalogue
            .fields
            .iter()
            .enumerate()
            .filter_map(|(id, field)| (field.name == *name).then_some(id))
            .collect(),
        FieldSelector::Id(id) if *id < 0 => return Ok(int_array([])),
        FieldSelector::Id(id) if *id < catalogue.fields.len() as i64 => vec![*id as usize],
        FieldSelector::Id(id) => {
            return Err(runtime_error(format!("Field ID {id} is out of range")));
        }
        FieldSelector::Unsupported => {
            return Err(runtime_error("Unacceptable type for field parameter"));
        }
    };
    let pairs = source
        .field_window_membership(Msv4TimeSelection::Fields(&ids), false)
        .map_err(msv4_error)?;
    if pairs.is_empty()
        && let FieldSelector::Name(name) = field
    {
        return Err(runtime_error(format!("Unknown field {name}")));
    }
    let windows: BTreeSet<_> = pairs.into_iter().map(|(_, window)| window).collect();
    Ok(int_array(windows))
}

fn group_window_names<N: AsRef<str> + Into<String>>(
    names: impl Iterator<Item = MsResult<N>>,
    selection: Option<&BTreeSet<String>>,
) -> MsResult<BTreeMap<String, Vec<i64>>> {
    let mut matching = BTreeMap::<String, Vec<i64>>::new();
    for (row, name) in names.enumerate() {
        let name = name?;
        if selection.is_none_or(|selected| selected.contains(name.as_ref())) {
            matching.entry(name.into()).or_default().push(row as i64);
        }
    }
    Ok(matching)
}

#[pymethods]
impl PyMsMetadata {
    #[pyo3(signature = (spw = -1, asnames = false), text_signature = "($self, spw=-1, asnames=False)")]
    fn fieldsforspw(&self, py: Python<'_>, spw: i64, asnames: bool) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                let spw = checked_spw(ms, spw)?;
                let ids = index
                    .samples()
                    .filter(|sample| sample.spw == spw)
                    .map(|sample| sample.field)
                    .collect::<BTreeSet<_>>();
                if asnames {
                    let fields = ms.field()?;
                    let values: Vec<String> = ids
                        .into_iter()
                        .map(|id| fields.name(id as usize))
                        .collect::<MsResult<BTreeSet<_>>>()?
                        .into_iter()
                        .collect();
                    Ok(CasaValue::TextArray {
                        shape: vec![values.len()],
                        values,
                    })
                } else {
                    Ok(int_array(ids))
                }
            },
            |source| fields_for_window(source, spw, asnames),
        )?
        .into_python(py)
    }

    #[pyo3(signature = (field = FieldSelector::Name(String::new())), text_signature = "($self, field='')")]
    fn spwsforfield(&self, py: Python<'_>, field: FieldSelector) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                let fields = ms.field()?;
                let (ids, name) = match &field {
                    FieldSelector::Name(name) => {
                        let mut ids = BTreeSet::new();
                        for row in 0..fields.row_count() {
                            if fields.name(row)? == *name {
                                ids.insert(row as i32);
                            }
                        }
                        (ids, Some(name))
                    }
                    FieldSelector::Id(id) if *id < 0 => return Ok(int_array([])),
                    FieldSelector::Id(id) if *id < fields.row_count() as i64 => {
                        (BTreeSet::from([*id as i32]), None)
                    }
                    FieldSelector::Id(id) => {
                        return Err(MsError::InvalidInput(format!(
                            "Field ID {id} is out of range"
                        )));
                    }
                    FieldSelector::Unsupported => {
                        return Err(MsError::InvalidInput(
                            "Unacceptable type for field parameter".into(),
                        ));
                    }
                };
                let windows: BTreeSet<_> = index
                    .samples()
                    .filter(|sample| ids.contains(&sample.field))
                    .map(|sample| sample.spw)
                    .collect();
                if let Some(name) = name.filter(|_| windows.is_empty()) {
                    return Err(MsError::InvalidInput(format!("Unknown field {name}")));
                }
                Ok(int_array(windows))
            },
            |source| windows_for_field(source, &field),
        )?
        .into_python(py)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn spwsforfields(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let result = self.query_scan_catalogue(
            py,
            |_, index| {
                let mut windows = BTreeMap::<i32, BTreeSet<i32>>::new();
                for sample in index.samples() {
                    windows.entry(sample.field).or_default().insert(sample.spw);
                }
                Ok(windows
                    .into_iter()
                    .map(|(field, windows)| (field.to_string(), windows))
                    .collect())
            },
            |source| {
                let pairs = source
                    .field_window_membership(Msv4TimeSelection::All, false)
                    .map_err(msv4_error)?;
                let mut groups = BTreeMap::<String, BTreeSet<i32>>::new();
                for (field, window) in pairs {
                    groups.entry(field.to_string()).or_default().insert(window);
                }
                Ok(groups)
            },
        )?;
        unsigned_group_dict(py, result)
    }

    #[pyo3(signature = (spwids = None), text_signature = "($self, spwids='')")]
    fn spwsfornames(
        &self,
        py: Python<'_>,
        spwids: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let selection = window_names(spwids)?;
        let windows = self.query_catalogue(
            py,
            selection,
            |ms, selection| {
                let windows = ms.spectral_window()?;
                group_window_names(
                    (0..windows.row_count()).map(|row| windows.name(row)),
                    selection.as_ref(),
                )
            },
            |source, selection| {
                let windows = &source.catalogue().map_err(msv4_error)?.windows;
                group_window_names(
                    windows.iter().map(|window| Ok(window.name.as_str())),
                    selection.as_ref(),
                )
                .map_err(runtime_error)
            },
        )?;
        let result = PyDict::new(py);
        for (name, ids) in windows {
            if ids.len() == 1 {
                result.set_item(name, vec![ids[0] as u64].into_pyarray(py))?;
            } else {
                result.set_item(name, ids.into_pyarray(py))?;
            }
        }
        Ok(result.into_any().unbind())
    }

    #[pyo3(signature = (scan = -1, obsid = -1, arrayid = -1), text_signature = "($self, scan=-1, obsid=-1, arrayid=-1)")]
    fn spwsforscan(
        &self,
        py: Python<'_>,
        scan: i64,
        obsid: i64,
        arrayid: i64,
    ) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                if scan < 0 {
                    return Err(MsError::InvalidInput("Scan must be nonnegative".into()));
                }
                let windows: BTreeSet<_> = matching_scan(index, ms, scan, obsid, arrayid)?
                    .flat_map(|scan| scan.samples.iter())
                    .map(|sample| sample.spw)
                    .collect();
                Ok(int_array(windows))
            },
            |source| {
                if scan < 0 {
                    return Err(runtime_error("Scan must be nonnegative"));
                }
                let scans = stored_scans(source, obsid, arrayid)?;
                let mut windows = BTreeSet::new();
                let mut identities = BTreeMap::new();
                for row in scans.filter(|row| row.number.map(i64::from) == Some(scan)) {
                    row.check_number(&mut identities)?;
                    windows.insert(row.window as i32);
                }
                if identities.is_empty() {
                    return Err(runtime_error("No matching scans found"));
                }
                Ok(int_array(windows))
            },
        )?
        .into_python(py)
    }

    #[pyo3(signature = (obsid = 0, arrayid = 0), text_signature = "($self, obsid=0, arrayid=0)")]
    fn spwsforscans(&self, py: Python<'_>, obsid: i64, arrayid: i64) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                index.check_scope(ms, obsid, arrayid, true)?;
                Ok(CasaValue::record(index.matching(obsid, arrayid).map(
                    |(key, scan)| {
                        let windows: BTreeSet<_> =
                            scan.samples.iter().map(|sample| sample.spw).collect();
                        (key.number.to_string(), int_array(windows))
                    },
                )))
            },
            |source| {
                let msv4_array = if arrayid <= 0 { -1 } else { arrayid };
                let scans = stored_scans(source, obsid, msv4_array)?;
                let mut groups = BTreeMap::<i32, BTreeSet<i32>>::new();
                let mut identities = BTreeMap::new();
                for row in scans {
                    let number = row.check_number(&mut identities)?;
                    groups.entry(number).or_default().insert(row.window as i32);
                }
                Ok(CasaValue::record(groups.into_iter().map(
                    |(number, windows)| (number.to_string(), int_array(windows)),
                )))
            },
        )?
        .into_python(py)
    }

    #[pyo3(signature = (spw = -1, obsid = -1, arrayid = -1), text_signature = "($self, spw=-1, obsid=-1, arrayid=-1)")]
    fn scansforspw(
        &self,
        py: Python<'_>,
        spw: i64,
        obsid: i64,
        arrayid: i64,
    ) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                let spw = checked_spw(ms, spw)?;
                index.check_scope(ms, obsid, arrayid, false)?;
                let scans: BTreeSet<_> = index
                    .matching(obsid, arrayid)
                    .filter(|(_, scan)| scan.samples.iter().any(|sample| sample.spw == spw))
                    .map(|(key, _)| key.number)
                    .collect();
                Ok(int_array(scans))
            },
            |source| {
                let count = source.catalogue().map_err(msv4_error)?.windows.len();
                let spw_idx = spectral_window_index(count, spw).map_err(runtime_error)?;
                let scans = stored_scans(source, obsid, arrayid)?;
                let mut numbers = BTreeSet::new();
                let mut identities = BTreeMap::new();
                for row in scans {
                    let number = row.check_number(&mut identities)?;
                    if row.window as usize == spw_idx {
                        numbers.insert(number);
                    }
                }
                Ok(int_array(numbers))
            },
        )?
        .into_python(py)
    }

    #[pyo3(signature = (obsid = 0, arrayid = 0), text_signature = "($self, obsid=0, arrayid=0)")]
    fn scansforspws(&self, py: Python<'_>, obsid: i64, arrayid: i64) -> PyResult<Py<PyAny>> {
        self.query_scan_catalogue(
            py,
            |ms, index| {
                index.check_scope(ms, obsid, arrayid, true)?;
                let count = ms.spectral_window()?.row_count();
                let mut scans = vec![BTreeSet::new(); count];
                for (key, scan) in index.matching(obsid, arrayid) {
                    for sample in &scan.samples {
                        let set = scans.get_mut(sample.spw as usize).ok_or_else(|| {
                            MsError::InvalidInput(format!(
                                "Unknown spectral window ID {}",
                                sample.spw
                            ))
                        })?;
                        set.insert(key.number);
                    }
                }
                Ok(CasaValue::record(
                    scans
                        .into_iter()
                        .enumerate()
                        .map(|(spw, scans)| (spw.to_string(), int_array(scans))),
                ))
            },
            |source| {
                let count = source.catalogue().map_err(msv4_error)?.windows.len();
                let msv4_array = if arrayid <= 0 { -1 } else { arrayid };
                let rows = stored_scans(source, obsid, msv4_array)?;
                let mut scans = vec![BTreeSet::new(); count];
                let mut identities = BTreeMap::new();
                for row in rows {
                    let number = row.check_number(&mut identities)?;
                    scans[row.window as usize].insert(number);
                }
                Ok(CasaValue::record(
                    scans
                        .into_iter()
                        .enumerate()
                        .map(|(spw, scans)| (spw.to_string(), int_array(scans))),
                ))
            },
        )?
        .into_python(py)
    }
}
