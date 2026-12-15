// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn raw_major_preserves_grid_amplitudes_even_when_psf_peak_differs_from_sumwt() {
    let problem = continuum_problem(85, &CONTINUUM_PRODUCTS);
    let scene = continuum_scene(&problem).with_psf_scale(0, 0.5);
    let join = two_cycle_round(&problem, &scene, vec![model_term(0, CENTRE, 0.75)]);
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &join);
    let controls = ContinuumProductControls::default().raw_major_cycle();
    let output = generate_for(&planned_for(&inputs, &controls), &inputs);
    let normal = join.normal_state().read_window(0..1).unwrap();
    for (name, values) in [
        (".psf", normal.normal_approximation()),
        (".residual", normal.residual()),
    ] {
        let expected: Vec<_> = values.iter().map(|v| v.re as f32).collect();
        let member = output.members().iter().find(|m| m.name() == name).unwrap();
        assert_eq!(member.payload(), expected);
    }
}
