// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{Complex32, ScalarValue};
use casa_ms::MeasurementSet;
use std::path::Path;

pub(super) fn prepare(path: &Path) {
    crate::existing_ms::prepare(
        path,
        &["DATA", "MODEL_DATA", "CORRECTED_DATA", "FLAG", "FLAG_ROW"],
    );
}

/// Both oracle and native inputs use the same constant receptor gain to isolate selection.
pub(super) fn fixed_gains(path: &Path, output: &Path, gain: f32) {
    use casa_calibration::table::{
        SimulatedJones, SimulatedSolution, SolutionValues, write_simulated_jones_table,
    };
    let ms = MeasurementSet::open(path).unwrap();
    let time = match ms
        .main_table()
        .cell_accessor(0, "TIME")
        .unwrap()
        .scalar()
        .unwrap()
    {
        ScalarValue::Float64(time) => *time,
        _ => panic!("TIME type"),
    };
    let antennas = ms.antenna().unwrap().row_count() as i32;
    let windows = ms.spectral_window().unwrap().row_count() as i32;
    let rows = (0..windows).flat_map(|spw| {
        (0..antennas).map(move |antenna| SimulatedSolution {
            time_s: time,
            field_id: 0,
            spectral_window_id: spw,
            antenna,
            values: SolutionValues::Receptors([Complex32::new(gain, 0.0); 2]),
        })
    });
    write_simulated_jones_table(&ms, output, SimulatedJones::Gain, rows, None).unwrap();
}
