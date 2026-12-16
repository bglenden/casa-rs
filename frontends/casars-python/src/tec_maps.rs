// SPDX-License-Identifier: LGPL-3.0-or-later
//! Thin PyO3 bridge to native IONEX TEC parsing and 3D CASA image persistence.

use std::path::PathBuf;

use casa_calibration::gencal::ionex::{
    IonexError, create_tec_images_from_ionex, ms_tec_observation_window, parse_ionex_file,
    write_tec_image,
};
use ndarray::{Array3, ShapeBuilder};
use numpy::{IntoPyArray, PyReadonlyArray3};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

fn ionex_err(error: IonexError) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

#[pyfunction]
pub(crate) fn _tec_maps_observation_window(
    py: Python<'_>,
    vis: PathBuf,
) -> PyResult<Py<PyAny>> {
    let window = py
        .detach(move || ms_tec_observation_window(&vis))
        .map_err(ionex_err)?;
    let dict = PyDict::new(py);
    dict.set_item("t_min_s", window.t_min_s)?;
    dict.set_item("t_max_s", window.t_max_s)?;
    dict.set_item("ref_time_s", window.ref_time_s)?;
    dict.set_item("ref_start_s", window.ref_start_s)?;
    dict.set_item("ref_end_s", window.ref_end_s)?;
    let days: Vec<(i32, u32, u32, u32, i64)> = window
        .utc_days
        .into_iter()
        .map(|d| (d.year, d.month, d.day, d.day_of_year, d.gps_week))
        .collect();
    dict.set_item("utc_days", days)?;
    Ok(dict.into_any().unbind())
}

#[pyfunction]
pub(crate) fn _tec_maps_create_from_ionex(
    py: Python<'_>,
    vis: PathBuf,
    ionex_paths: Vec<PathBuf>,
    tec_type: String,
    prefix: PathBuf,
    site_lon: f64,
    site_lat: f64,
) -> PyResult<Py<PyAny>> {
    let result = py
        .detach(move || {
            create_tec_images_from_ionex(
                &vis,
                &ionex_paths,
                &tec_type,
                &prefix,
                site_lon,
                site_lat,
            )
        })
        .map_err(ionex_err)?;
    let dict = PyDict::new(py);
    dict.set_item("tec_image", result.tec_image.display().to_string())?;
    dict.set_item("rms_image", result.rms_image.display().to_string())?;
    dict.set_item("ref_start_s", result.ref_start_s)?;
    dict.set_item("ref_end_s", result.ref_end_s)?;
    dict.set_item("incr_time_min", result.incr_time_min)?;
    dict.set_item("num_maps", result.num_maps)?;
    dict.set_item("site_tec", result.site_tec)?;
    dict.set_item("site_rms", result.site_rms)?;
    Ok(dict.into_any().unbind())
}

#[pyfunction]
pub(crate) fn _tec_maps_parse_ionex(py: Python<'_>, ionex_path: PathBuf) -> PyResult<Py<PyAny>> {
    let grid = py
        .detach(move || parse_ionex_file(&ionex_path))
        .map_err(ionex_err)?;
    let dict = PyDict::new(py);
    dict.set_item("points_long", grid.points_lon)?;
    dict.set_item("points_lat", grid.points_lat)?;
    dict.set_item("num_maps", grid.num_maps)?;
    dict.set_item("ref_long", grid.ref_lon_deg)?;
    dict.set_item("ref_lat", grid.ref_lat_deg)?;
    dict.set_item("incr_long", grid.incr_lon_deg)?;
    dict.set_item("incr_lat", grid.incr_lat_deg)?;
    dict.set_item("incr_time", grid.incr_time_min)?;
    dict.set_item("ionosphere_height_km", grid.ionosphere_height_km)?;
    dict.set_item("tec", grid.tec.into_pyarray(py))?;
    dict.set_item("rms", grid.rms.into_pyarray(py))?;
    Ok(dict.into_any().unbind())
}

#[pyfunction]
#[expect(clippy::too_many_arguments, reason = "Matches CASA make_image arguments")]
pub(crate) fn _tec_maps_write_image(
    py: Python<'_>,
    path: PathBuf,
    ref_long: f64,
    ref_lat: f64,
    ref_time: f64,
    incr_long: f64,
    incr_lat: f64,
    incr_time_s: f64,
    values: PyReadonlyArray3<'_, f32>,
    tec_type: String,
) -> PyResult<()> {
    let view = values.as_array();
    let shape = view.raw_dim();
    let mut fortran = Array3::zeros((shape[0], shape[1], shape[2]).f());
    for ((i, j, k), &v) in view.indexed_iter() {
        fortran[[i, j, k]] = v;
    }
    py.detach(move || {
        write_tec_image(
            &path,
            ref_long,
            ref_lat,
            ref_time,
            incr_long,
            incr_lat,
            incr_time_s,
            &fortran,
            &tec_type,
        )
    })
    .map_err(ionex_err)
}
