// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::solve::grouping::CollapsedVisibility;

fn add_edge(graph: &mut SolveGraph, antenna1: i32, antenna2: i32, weight: f32, value: Complex32) {
    graph.accumulate(
        (antenna1, antenna2),
        weight,
        value * Complex32::new(weight, 0.0),
        SolveEdgeStats {
            weighted_sample_power: f64::from(weight) * f64::from(value.norm_sqr()),
            raw_weighted_sample_power: f64::from(weight) * f64::from(value.norm_sqr()),
            sample_count: 1,
            collapsed_count: 1,
            single_sample: Some(CollapsedVisibility {
                value,
                weight,
                model: 1.0,
            }),
        },
    );
}

#[test]
fn singleton_error_uses_the_input_sample_before_weighting() {
    let observed = Complex32::new(1.45, 0.0);
    let mut graph = SolveGraph::default();
    add_edge(&mut graph, 0, 1, 3.0, observed);
    let mut gains = HashMap::from([(0, observed), (1, Complex32::new(1.0, 0.0))]);
    assert_eq!(chi_square_for_errors(&graph, &gains), 0.0);

    let next = f32::from_bits(observed.re.to_bits() + 1);
    gains.insert(0, Complex32::new(next, 0.0));
    let residual = f64::from(next - observed.re);
    assert_eq!(
        chi_square_for_errors(&graph, &gains),
        3.0 * residual * residual
    );
}

fn options(min_baselines_per_antenna: usize) -> SolveGraphOptions<'static> {
    SolveGraphOptions {
        refant_id: 0,
        min_baselines_per_antenna,
        group_seed: None,
        correlation_dependent_flags: false,
        independent_input_flags: false,
        defer_reference: false,
        robustness: None,
        control: Default::default(),
    }
}

/// Visibilities g_i conj(g_j) of four antennas, plus `outlier` on 0-1.
fn four_antenna_graph(gains: &[Complex32; 4], outlier: Complex32) -> SolveGraph {
    let mut graph = SolveGraph::default();
    for antenna1 in 0..4 {
        for antenna2 in antenna1 + 1..4 {
            let mut value = gains[antenna1 as usize] * gains[antenna2 as usize].conj();
            if (antenna1, antenna2) == (0, 1) {
                value *= outlier;
            }
            add_edge(&mut graph, antenna1, antenna2, 1.0, value);
        }
    }
    graph
}

#[test]
fn phase_solve_errors_use_pre_phase_only_gain_amplitudes() {
    let mut graph = SolveGraph::default();
    let value = Complex32::new(0.5, 0.0);
    add_edge(&mut graph, 0, 1, 1.0, value);
    add_edge(&mut graph, 0, 2, 1.0, value);
    add_edge(&mut graph, 1, 2, 1.0, value);

    let solved = solve_graphs(
        &[graph],
        GainType::T,
        GainSolveMode::Phase,
        options(0),
        SolveStart::Guess,
    )
    .expect("solve phase graph");
    let receptor = &solved.receptors[0];

    for gain in receptor.gains.values() {
        assert!((gain.norm() - 1.0).abs() < 1.0e-5);
    }
    assert!(
        receptor.hessian.values().any(|value| *value < 1.9),
        "phase-only diagnostics should use pre-normalization amplitudes, not unit gains"
    );
    assert!(receptor.param_error.values().all(|value| value.is_finite()));
}

const TRUTH: [Complex32; 4] = [
    Complex32::new(1.0, 0.0),
    Complex32::new(1.105_445_3, 0.467_302_7),
    Complex32::new(0.611_872_9, -0.515_386_2),
    Complex32::new(-0.355_853_6, 1.040_83),
];

fn solve_amplitude_phase(graph: &SolveGraph) -> HashMap<i32, Complex64> {
    let solved = solve_graphs(
        std::slice::from_ref(graph),
        GainType::G,
        GainSolveMode::AmplitudePhase,
        options(0),
        SolveStart::Guess,
    )
    .expect("solve amplitude-phase graph");
    solved.receptors[0]
        .gains
        .iter()
        .map(|(antenna_id, gain)| (*antenna_id, complex32_to_64(*gain)))
        .collect()
}

#[test]
fn amplitude_phase_solve_recovers_closing_gains() {
    let gains = solve_amplitude_phase(&four_antenna_graph(&TRUTH, Complex32::new(1.0, 0.0)));
    for (antenna_id, truth) in TRUTH.iter().enumerate() {
        let solved = complex64_to_32(gains[&(antenna_id as i32)]);
        assert!(
            (solved - truth).norm() < 1.0e-4,
            "antenna {antenna_id}: {solved} != {truth}"
        );
    }
}

#[test]
fn amplitude_phase_solve_approaches_the_complex_least_squares_minimum() {
    // A non-closing outlier on baseline 0-1. The minimum of
    // Σ w |V - g_i conj(g_j)|² comes from coordinate descent run to
    // convergence. CASA's convergence test stops while chi-square still
    // falls by under 10% an iteration, here 3% above the minimum;
    // separate phase and log-amplitude fits end 2.8 times above it.
    let graph = four_antenna_graph(&TRUTH, Complex32::from_polar(3.0, 0.6));
    let solved = solve_amplitude_phase(&graph);
    let mut minimum = solved.clone();
    for _ in 0..20_000 {
        for antenna_id in 0..4 {
            let mut numerator = Complex64::new(0.0, 0.0);
            let mut denominator = 0.0;
            for other_id in (0..4).filter(|other_id| *other_id != antenna_id) {
                let weight = f64::from(graph.weight((antenna_id, other_id)));
                numerator +=
                    complex32_to_64(graph.edges[&(antenna_id, other_id)]) * minimum[&other_id];
                denominator += weight * minimum[&other_id].norm_sqr();
            }
            minimum.insert(antenna_id, numerator / denominator);
        }
    }
    let solved_chi_square = chi_square_complex64(&graph, &solved);
    let minimum_chi_square = chi_square_complex64(&graph, &minimum);
    assert!(
        solved_chi_square <= minimum_chi_square * 1.05,
        "chi-square {solved_chi_square} is not within 5% of the minimum {minimum_chi_square}"
    );
}

#[test]
fn solve_fails_when_no_antenna_keeps_enough_baselines() {
    // A chain 0-1-2-3: with two baselines required, pruning the ends in
    // turn removes every antenna, as `verifyConstraints` does.
    let mut graph = SolveGraph::default();
    for (antenna1, antenna2) in [(0, 1), (1, 2), (2, 3)] {
        add_edge(
            &mut graph,
            antenna1,
            antenna2,
            1.0,
            Complex32::new(1.0, 0.0),
        );
    }
    assert!(
        solve_graphs(
            &[graph.clone()],
            GainType::T,
            GainSolveMode::Phase,
            options(2),
            SolveStart::Guess
        )
        .is_none()
    );
    assert!(
        solve_graphs(
            &[graph],
            GainType::T,
            GainSolveMode::Phase,
            options(1),
            SolveStart::Guess
        )
        .is_some()
    );
}

#[test]
fn solve_refers_to_another_antenna_when_the_refant_is_pruned() {
    // Antenna 0 has one baseline; antennas 1-3 form a triangle.
    let mut graph = SolveGraph::default();
    for (antenna1, antenna2) in [(0, 1), (1, 2), (1, 3), (2, 3)] {
        add_edge(
            &mut graph,
            antenna1,
            antenna2,
            1.0,
            Complex32::new(1.0, 0.0),
        );
    }
    let solved = solve_graphs(
        &[graph],
        GainType::T,
        GainSolveMode::Phase,
        options(2),
        SolveStart::Guess,
    )
    .expect("antennas 1-3 solve");
    assert_eq!(solved.refant_id, 1);
    assert_eq!(solved.receptors[0].solved, BTreeSet::from([1, 2, 3]));
}

#[test]
fn solve_group_flags_disconnected_antennas_instead_of_failing() {
    let mut graph = SolveGraph::default();
    add_edge(&mut graph, 0, 1, 1.0, Complex32::new(1.0, 0.0));
    add_edge(&mut graph, 2, 3, 1.0, Complex32::new(1.0, 0.0));

    let mut group = SolveAccumulator::new(12, 0, 0);
    group.solution_time = 1.0;
    group.scan_numbers.insert(9);
    group.antenna_ids.extend([0, 1, 2, 3]);
    group.channel_graphs = vec![vec![graph]];

    let rows = solve_group(
        &group,
        &BTreeSet::from([0, 1, 2, 3]),
        GainType::T,
        GainSolveMode::Phase,
        0.0,
        options(0),
    )
    .expect("solve should emit flagged rows for the disconnected component");

    let row_for = |antenna_id| {
        rows.iter()
            .find(|row| row.antenna_id == antenna_id)
            .expect("solution row")
    };
    assert!(!row_for(0).flags[0]);
    assert!(!row_for(1).flags[0]);
    assert!(row_for(2).flags[0]);
    assert!(row_for(3).flags[0]);
}

#[test]
fn guess_par_seeds_from_unconstrained_refant_below_minblperant() {
    // Antenna 0 has 2 baselines (< minblperant=3), while antennas 1..=4 form
    // K_4 (3 baselines each). With unconstrained guessPar, seed=0 and its
    // (0,1), (0,2) visibilities determine the initial guess rather than seed=1.
    let mut g0 = SolveGraph::default();
    let mut g1 = SolveGraph::default();
    // Make baselines to 0 have small amplitude 0.25 and phase shifts, while
    // baselines among 1..=4 have amplitude 2.0 and large non-closing noise.
    for &(a, b, v) in &[
        (0, 1, Complex32::from_polar(0.25, 1.2)),
        (0, 2, Complex32::from_polar(0.25, -0.7)),
        (1, 2, Complex32::from_polar(2.0, 0.3)),
        (1, 3, Complex32::from_polar(2.0, -0.9)),
        (1, 4, Complex32::from_polar(2.0, 1.4)),
        (2, 3, Complex32::from_polar(2.0, -1.5)),
        (2, 4, Complex32::from_polar(2.0, 0.8)),
        (3, 4, Complex32::from_polar(2.0, -0.4)),
    ] {
        add_edge(&mut g0, a, b, 1.0, v);
        add_edge(&mut g1, a, b, 1.0, v);
    }
    let solved = solve_graphs(
        &[g0.clone(), g1.clone()],
        GainType::G,
        GainSolveMode::Phase,
        options(3),
        SolveStart::Guess,
    )
    .expect("K4 should solve");
    assert_eq!(solved.refant_id, 1);

    let constrained = baseline_constrained_antennas(&[g0.clone(), g1.clone()], 3);
    let targets = vec![constrained.clone(); 2];
    let guess = g_first_guess(&[g0, g1], &targets, 0, false);
    // All 0-baselines were included in guess_ref=0: |scale| = sqrt(0.25) = 0.5,
    // not sqrt(2.0) = 1.414 from fallback antenna 1.
    let expected_scale = 0.25_f64.sqrt();
    assert!((guess[0][&3].re - expected_scale).abs() < 1e-6);
    assert!((guess[0][&3].im).abs() < 1e-6);
}

#[test]
fn single_hand_gains_use_the_observed_hand_for_the_initial_guess() {
    // Like ngc4826.ms in the upstream gaincal suite, only YY was recorded.
    // The second table parameter exists but has no visibility graph.
    let graph = four_antenna_graph(&TRUTH, Complex32::new(0.97, 0.0));
    let antennas = graph.antennas();
    let solve = |padded| {
        let mut group = SolveAccumulator::new(0, 0, 0);
        group.single_parallel_hand = true;
        let mut graphs = vec![graph.clone()];
        if padded {
            graphs.push(SolveGraph::default());
        }
        group.channel_graphs.push(graphs);
        solve_group(
            &group,
            &antennas,
            GainType::G,
            GainSolveMode::AmplitudePhase,
            0.0,
            options(3),
        )
        .expect("single-hand solve")
    };
    let scalar = solve(false);
    let padded = solve(true);
    assert_eq!(padded.len(), 4);
    for (actual, expected) in padded.iter().zip(&scalar) {
        assert_eq!(actual.flags, [false, true]);
        assert_eq!(actual.gains[1], Complex32::default());
        assert_eq!(actual.gains[0], expected.gains[0]);
    }
}

#[test]
fn legacy_single_hand_append_uses_the_measured_hand_for_the_gain_seed() {
    let graph = four_antenna_graph(&TRUTH, Complex32::new(0.97, 0.0));
    let antennas = graph.antennas();
    let solve = |slot: Option<usize>| {
        let mut group = SolveAccumulator::new(0, 0, 0);
        let mut graphs = vec![graph.clone()];
        if let Some(hand) = slot {
            group.legacy_parallel_hands[hand] = true;
            graphs.insert(1 - hand, SolveGraph::default());
        } else {
            group.single_parallel_hand = true;
        }
        group.channel_graphs.push(graphs);
        solve_group(
            &group,
            &antennas,
            GainType::G,
            GainSolveMode::AmplitudePhase,
            0.0,
            SolveGraphOptions {
                refant_id: -1,
                ..options(3)
            },
        )
        .expect("single-hand gain solve")
    };
    let scalar = solve(None);
    assert_eq!(scalar.len(), 4);
    for hand in 0..2 {
        let legacy = solve(Some(hand));
        assert_eq!(legacy.len(), scalar.len());
        for (got, expected) in legacy.iter().zip(&scalar) {
            assert_eq!(got.antenna_id, expected.antenna_id);
            assert!(got.flags[1 - hand]);
            assert!(!got.flags[hand]);
            assert_eq!(got.gains[hand], expected.gains[0]);
            assert_eq!(got.snrs[hand], expected.snrs[0]);
            assert_eq!(got.param_errors[hand], expected.param_errors[0]);
        }
    }
}

#[test]
fn guess_par_filters_joint_hand_baselines_when_corrdepflags_false() {
    // Baseline (0, 2) only has receptor 1 unflagged (receptor 0 flagged).
    // With independent_input_flags=false (!corrdepflags), GJones::guessPar
    // must exclude (0, 2) from receptor 1's initial guess and mean scale.
    let mut g0 = SolveGraph::default();
    let mut g1 = SolveGraph::default();
    add_edge(&mut g0, 0, 1, 1.0, Complex32::new(4.0, 0.0));
    add_edge(&mut g1, 0, 1, 1.0, Complex32::new(4.0, 0.0));
    add_edge(&mut g1, 0, 2, 1.0, Complex32::new(16.0, 0.0));

    let targets = vec![BTreeSet::from([0, 1, 2]); 2];
    let g_joint = g_first_guess(&[g0.clone(), g1.clone()], &targets, 0, false);
    // Only baseline (0,1) is joint: mean amp = 4.0 -> scale = 2.0, ant 2 gets (2.0, 0.0).
    assert!((g_joint[1][&0].re - 2.0).abs() < 1e-6);
    assert!((g_joint[1][&2].re - 2.0).abs() < 1e-6);

    let g_indep = g_first_guess(&[g0, g1], &targets, 0, true);
    // Both (0,1) (2 amps of 4) and (0,2) (1 amp of 16) enter: mean = 24/3 = 8 -> scale = sqrt(8).
    let expected = 8.0_f64.sqrt();
    assert!((g_indep[1][&0].re - expected).abs() < 1e-6);
    assert!((g_indep[1][&2].re - 16.0 / expected).abs() < 1e-6);
}

#[test]
fn solve_recovers_from_tiny_previous_channel_seed_gains() {
    let mut graph = SolveGraph::default();
    for &(a, b) in &[(0, 1), (0, 2), (1, 2)] {
        add_edge(&mut graph, a, b, 1.0, Complex32::new(1.0, 0.0));
    }
    let mut previous = solve_graphs(
        &[graph.clone()],
        GainType::G,
        GainSolveMode::AmplitudePhase,
        options(1),
        SolveStart::Guess,
    )
    .expect("initial unit graph solve");
    for gain in previous.receptors[0].gains.values_mut() {
        *gain = Complex32::new(1.0e-10, 0.0);
    }

    let solved = solve_graphs(
        &[graph],
        GainType::G,
        GainSolveMode::AmplitudePhase,
        options(1),
        SolveStart::PreviousChannel(Some(&previous)),
    )
    .expect("solve from sub-epsilon previous-channel gains");
    let receptor = &solved.receptors[0];
    assert_eq!(receptor.solved, BTreeSet::from([0, 1, 2]));
    for ant in [0, 1, 2] {
        let diff = (receptor.gains[&ant] - Complex32::new(1.0, 0.0)).norm();
        assert!(
            diff < 1.0e-4,
            "ant {ant} gain {:?} diff {diff}",
            receptor.gains[&ant]
        );
    }
}

#[test]
fn zero_residual_requires_a_constrained_visibility_signal() {
    // 3C129 SPW 14, 2015-02-27 23:02:27 UTC. Positive weights but
    // zero data in both parallel hands cannot determine antenna gains.
    let unity = Complex32::new(1.0, 0.0);
    let solve = |data| {
        let graph = four_antenna_graph(&[data; 4], unity);
        solve_graphs(
            &[graph.clone(), graph],
            GainType::G,
            GainSolveMode::AmplitudePhase,
            options(3),
            SolveStart::Guess,
        )
    };
    assert!(solve(Complex32::default()).is_none());
    // A perfect, nonzero calibration signal can also give zero chi-square.
    let fit = solve(unity).expect("valid exact fit");
    for receptor in fit.receptors {
        assert_eq!(receptor.solved.len(), 4);
        assert!(receptor.gains.values().all(|&g| g == unity));
    }
}

#[test]
fn solve_graphs_workspace_matches_unpooled_across_channels() {
    let mut ch0 = SolveGraph::default();
    let mut ch1 = SolveGraph::default();
    let mut ch2 = SolveGraph::default();
    for (a, b, v) in [
        (0, 1, Complex32::from_polar(1.1, 0.2)),
        (0, 2, Complex32::from_polar(0.9, -0.3)),
        (0, 3, Complex32::from_polar(1.3, 0.5)),
        (1, 2, Complex32::from_polar(1.0, 0.1)),
        (1, 3, Complex32::from_polar(1.2, -0.2)),
        (2, 3, Complex32::from_polar(0.8, 0.4)),
    ] {
        add_edge(&mut ch0, a, b, 2.0, v);
        add_edge(&mut ch2, a, b, 1.5, v * Complex32::from_polar(1.0, 0.15));
    }
    // Channel 1 drops antenna 0 below min_baselines_per_antenna=2, exercising copy_restricted_into.
    for (a, b, v) in [
        (0, 1, Complex32::from_polar(0.7, 0.6)),
        (1, 2, Complex32::from_polar(1.1, -0.1)),
        (1, 3, Complex32::from_polar(1.0, 0.2)),
        (2, 3, Complex32::from_polar(0.95, 0.3)),
    ] {
        add_edge(&mut ch1, a, b, 1.0, v);
    }
    let mut workspace = SolveWorkspace::default();
    for (idx, graph) in [ch0, ch1, ch2].iter().enumerate() {
        let graphs = [graph.clone(), graph.clone()];
        let expected = solve_graphs(
            &graphs,
            GainType::G,
            GainSolveMode::AmplitudePhase,
            options(2),
            SolveStart::Guess,
        )
        .expect("unpooled solve");
        let actual = solve_graphs_with_workspace(
            &graphs,
            GainType::G,
            GainSolveMode::AmplitudePhase,
            options(2),
            SolveStart::Guess,
            &mut workspace,
        )
        .expect("workspace solve");
        assert_eq!(actual.refant_id, expected.refant_id, "ch {idx}");
        assert_eq!(actual.receptors.len(), expected.receptors.len());
        for (a, b) in actual.receptors.iter().zip(&expected.receptors) {
            assert_eq!(a.solved, b.solved, "ch {idx}");
            assert_eq!(a.gains.len(), b.gains.len());
            for (&ant, &ga) in &a.gains {
                let gb = b.gains[&ant];
                assert_eq!(ga.re.to_bits(), gb.re.to_bits(), "ch {idx} ant {ant} re");
                assert_eq!(ga.im.to_bits(), gb.im.to_bits(), "ch {idx} ant {ant} im");
                assert_eq!(a.hessian[&ant].to_bits(), b.hessian[&ant].to_bits());
                assert_eq!(a.param_error[&ant].to_bits(), b.param_error[&ant].to_bits());
                assert_eq!(a.snr[&ant].to_bits(), b.snr[&ant].to_bits());
            }
        }
    }
}
