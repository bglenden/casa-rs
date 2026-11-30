// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn row(spw_id: i32, time_seconds: f64, gains: [f32; 2], flags: [bool; 2]) -> kernel::SolutionRow {
    kernel::SolutionRow {
        time_seconds,
        field_id: 0,
        spw_id,
        antenna_id: 0,
        scan_number: 1,
        observation_id: 0,
        refant_id: 0,
        gains: gains
            .iter()
            .map(|&gain| Complex32::new(gain, 0.0))
            .collect(),
        flags: flags.to_vec(),
        param_errors: vec![0.0; 2],
        snrs: vec![0.0; 2],
        weights: vec![1.0; 2],
    }
}

#[test]
fn reference_checks_the_legacy_physical_slots_without_relaxing_dual_receptor_solves() {
    let mut rows = [
        row(0, 0.0, [1.0, 2.0], [true, false]),
        row(1, 0.0, [1.0, 2.0], [true, false]),
    ];
    let slots = LegacyRefantSlots::from([(0, [false, true]), (1, [true, true])]);
    apply_reference_antenna(&mut rows, 0, &[], true, &slots);
    assert_eq!(rows[0].flags, [true, false]);
    assert_eq!(rows[0].refant_id, 0);
    assert_eq!(rows[1].flags, [true, true]);
    assert_eq!(rows[1].refant_id, -1);
}

/// CASA 6.7.6.14 normalizes a window's gains by one factor, the root
/// mean power of its unflagged solutions over every interval and both
/// receptors (probed: XX and YY solutions of mean power 0.43 and 1.51,
/// together 1.00), not each interval or receptor by its own.
#[test]
fn solnorm_divides_each_window_by_one_factor_over_its_intervals_and_receptors() {
    let mut rows = vec![
        row(0, 0.0, [1.0, 3.0], [false, false]),
        row(0, 10.0, [2.0, 3.0], [false, false]),
        // A flagged solution is divided but does not count.
        row(0, 20.0, [100.0, 3.0], [true, false]),
        row(1, 0.0, [4.0, 4.0], [false, false]),
        // One unflagged solution is not normalized (normSolnArray).
        row(2, 0.0, [4.0, 5.0], [false, true]),
    ];
    normalize_gain_solution_amplitudes(&mut rows, GainNormalization::Mean);
    let factor = ((1.0_f32 + 9.0 + 4.0 + 9.0 + 9.0) / 5.0).sqrt();
    let amplitudes = |row: &kernel::SolutionRow| -> Vec<f32> {
        row.gains.iter().map(|gain| gain.norm()).collect()
    };
    let close = |left: &[f32], right: &[f32]| {
        left.iter()
            .zip(right)
            .all(|(left, right)| (left - right).abs() < 1e-5)
    };
    assert!(close(&amplitudes(&rows[0]), &[1.0 / factor, 3.0 / factor]));
    assert!(close(&amplitudes(&rows[1]), &[2.0 / factor, 3.0 / factor]));
    assert!(close(
        &amplitudes(&rows[2]),
        &[100.0 / factor, 3.0 / factor]
    ));
    assert!(close(&amplitudes(&rows[3]), &[1.0, 1.0]));
    assert!(close(&amplitudes(&rows[4]), &[4.0, 5.0]));
}
