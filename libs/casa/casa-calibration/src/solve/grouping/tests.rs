// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn accumulator(receptors: usize) -> SolveAccumulator {
    let mut group = SolveAccumulator::new(0, 0, 0);
    group
        .receptor_accumulations
        .resize_with(receptors, HashMap::new);
    group
}

fn add(group: &mut SolveAccumulator, correlation_index: usize, sample: Complex32) {
    let accumulation = group.receptor_accumulations[0]
        .entry(SolveAccumulationKey {
            baseline: unaveraged_baseline((0, 1)),
            correlation_index,
            parallel_hand: true,
        })
        .or_insert_with(|| vec![SolveEdgeAccumulation::default()]);
    let accumulation = &mut accumulation[0];
    accumulation.weighted_sum += sample;
    accumulation.weight += 1.0;
    accumulation.model_weight += 1.0;
    accumulation.weighted_sample_power += f64::from(sample.norm_sqr());
    accumulation.sample_count += 1;
}

fn unaveraged_baseline(antennas: (i32, i32)) -> AveragedBaseline {
    AveragedBaseline {
        antennas,
        field_id: 0,
        data_desc_id: 0,
        start_bits: 0,
    }
}

#[test]
fn finalize_for_phase_solve_collapses_before_unit_amplitude_normalization() {
    let mut group = accumulator(1);
    add(&mut group, 0, Complex32::new(2.0, 0.0));
    add(&mut group, 0, Complex32::new(0.0, 2.0));

    group.finalize_for_solve(GainSolveMode::Phase, false);

    let graph = &group.channel_graphs[0][0];
    assert!((graph.weights[&(0, 1)] - 4.0).abs() < 1.0e-6);
    let edge = graph.edges[&(0, 1)];
    let expected = 4.0_f32 / 2.0_f32.sqrt();
    assert!((edge.re - expected).abs() < 1.0e-6);
    assert!((edge.im - expected).abs() < 1.0e-6);
    assert_eq!(graph.stats[&(0, 1)].sample_count, 2);
}

#[test]
fn finalize_for_phase_solve_keeps_correlations_separate_for_scalar_t() {
    let mut group = accumulator(1);
    add(&mut group, 0, Complex32::new(2.0, 0.0));
    add(&mut group, 3, Complex32::new(0.0, 2.0));

    group.finalize_for_solve(GainSolveMode::Phase, false);

    let graph = &group.channel_graphs[0][0];
    assert!((graph.weights[&(0, 1)] - 8.0).abs() < 1.0e-6);
    let edge = graph.edges[&(0, 1)];
    assert!((edge.re - 4.0).abs() < 1.0e-6);
    assert!((edge.im - 4.0).abs() < 1.0e-6);
    assert_eq!(graph.stats[&(0, 1)].sample_count, 2);
}

#[test]
fn solution_time_weights_baseline_centroids_by_solve_weight() {
    // Baseline 0-1 (rows at 10 s and 12 s) carries three times the
    // weight of 0-2 (one row at 20 s).
    let mut group = accumulator(1);
    for (baseline, weight) in [((0, 1), 3.0_f32), ((0, 2), 1.0)] {
        group.receptor_accumulations[0].insert(
            SolveAccumulationKey {
                baseline: unaveraged_baseline(baseline),
                correlation_index: 0,
                parallel_hand: true,
            },
            vec![SolveEdgeAccumulation {
                weighted_sum: Complex32::new(weight, 0.0),
                weight,
                model_weight: weight,
                weighted_sample_power: f64::from(weight),
                sample_count: 1,
            }],
        );
    }
    let mut first = WeightedTime::default();
    first.observe(10.0, 1.0);
    first.observe(12.0, 1.0);
    group
        .baseline_centroids
        .insert(unaveraged_baseline((0, 1)), first);
    let mut second = WeightedTime::default();
    second.observe(20.0, 1.0);
    group
        .baseline_centroids
        .insert(unaveraged_baseline((0, 2)), second);

    group.finalize_for_solve(GainSolveMode::AmplitudePhase, false);

    assert!((group.solution_time - (3.0 * 11.0 + 20.0) / 4.0).abs() < 1.0e-12);
}

/// A cross-correlation row of field `field_id`, scan `scan_number` and
/// data description `data_desc_id` (on window 0) at `time_seconds`.
fn row(
    row_index: usize,
    field_id: i32,
    scan_number: i32,
    data_desc_id: i32,
    time_seconds: f64,
) -> SelectedSolveRow {
    SelectedSolveRow {
        row_index,
        array_id: 0,
        field_id,
        observation_id: 0,
        data_desc_id,
        data_spw_id: 0,
        channel_selection: None,
        antenna1: 0,
        antenna2: 1,
        time_seconds,
        time_centroid_seconds: time_seconds,
        interval_seconds: 1.0,
        scan_number,
        flag_row: false,
    }
}

#[test]
fn one_time_origin_only_splits_early_integrations_for_finite_intervals() {
    // In the upstream ACCOR intent selection, DD 1 starts 2.016 s before
    // the first physical row of scan 2 (DD 0). CASA keeps both integrations
    // of DD 1 together for 'inf' but splits them even for '3600s'.
    let rows = [
        row(0, 1, 2, 0, 235.056),
        row(1, 1, 2, 1, 233.040),
        row(2, 1, 2, 1, 235.056),
        row(3, 2, 3, 0, 378.144),
    ];
    let buckets = |count, interval| {
        bucketed_rows(
            &rows[..count],
            interval,
            GainSolveCombine::default(),
            false,
            false,
            false,
        )
        .into_iter()
        .filter(|(row, ..)| row.data_desc_id == 1)
        .map(|(.., bucket)| bucket)
        .collect::<Vec<_>>()
    };
    let first = SolveBucketKey::Infinite(0);
    assert_eq!(buckets(3, GainSolveInterval::Infinite), [first, first]);
    let finite = buckets(3, GainSolveInterval::Seconds(3600.0));
    assert_ne!(finite[0], finite[1]);
    // With several time origins MSIter2 enforces the first boundary too.
    assert_eq!(
        buckets(4, GainSolveInterval::Infinite),
        [first, SolveBucketKey::Infinite(1)]
    );
}

#[test]
fn infinite_solve_splits_at_the_next_selected_scan_start() {
    // In the 3C391 guide MS, two scans share this integration time. CASA
    // makes a second scan-2 solution from the final integration alone.
    let end = 4_778_813_365.0;
    let first_scan = [row(0, 0, 2, 0, end - 10.0), row(1, 0, 2, 0, end)];
    let buckets = |rows: &[SelectedSolveRow], combine, legacy| {
        bucketed_rows(
            rows,
            GainSolveInterval::Infinite,
            combine,
            false,
            legacy,
            false,
        )
        .into_iter()
        .map(|(row, _, bucket)| (row.scan_number, bucket))
        .collect::<Vec<_>>()
    };
    let first = SolveBucketKey::Infinite(0);
    let tail = SolveBucketKey::Infinite(1);
    let kept_apart = GainSolveCombine::default();
    assert_eq!(buckets(&first_scan, kept_apart, false), [(2, first); 2]);

    let [first_row, last_row] = first_scan;
    let mut both_scans = [first_row, last_row, row(2, 0, 3, 0, end)];
    assert_eq!(
        buckets(&both_scans, kept_apart, false),
        [(2, first), (2, tail), (3, first)]
    );
    assert_eq!(
        buckets(&both_scans, kept_apart, true),
        [(2, first), (2, first), (3, first)]
    );
    let combined = GainSolveCombine {
        scans: true,
        ..kept_apart
    };
    assert_eq!(
        buckets(&both_scans, combined, false),
        [(2, first), (2, first), (3, first)]
    );

    // CASA splits with a gap of 9 ms, but the previous time falls in the
    // earlier interval when the next scan starts exactly 10 ms later.
    both_scans[2].time_seconds = end + 0.009;
    assert_eq!(
        buckets(&both_scans, kept_apart, false),
        [(2, first), (2, tail), (3, first)]
    );
    both_scans[2].time_seconds = end + 0.01;
    assert_eq!(
        buckets(&both_scans, kept_apart, false),
        [(2, first), (2, first), (3, first)]
    );
}

#[test]
fn finite_solve_restarts_at_an_enforced_boundary_inside_a_scan() {
    let rows = [
        row(0, 0, 5, 0, 100.0),
        row(1, 0, 5, 0, 130.0),
        row(2, 0, 5, 0, 140.0),
        row(3, 0, 5, 0, 160.0),
        row(4, 1, 5, 0, 140.0),
    ];
    let bins = |rows: &[SelectedSolveRow]| {
        bucketed_rows(
            rows,
            GainSolveInterval::Seconds(30.0),
            GainSolveCombine::default(),
            false,
            false,
            false,
        )
        .into_iter()
        .filter(|(row, _, _)| row.field_id == 0)
        .map(|(_, _, bucket)| bucket)
        .collect::<Vec<_>>()
    };
    assert_eq!(
        bins(&rows[..4]),
        [
            SolveBucketKey::Seconds(0),
            SolveBucketKey::Seconds(1),
            SolveBucketKey::Seconds(1),
            SolveBucketKey::Seconds(2),
        ]
    );
    // Both tail integrations fall in the new 139.99--169.99 s bin.
    let tail = SolveBucketKey::SecondsAfterBoundary {
        region: 1,
        index: 0,
    };
    assert_eq!(
        bins(&rows),
        [
            SolveBucketKey::Seconds(0),
            SolveBucketKey::Seconds(1),
            tail,
            tail
        ]
    );

    // The guide's scan 5 has three 10 s integrations in its final bin.
    // Scan 6 starts at the last of those three timestamps.
    let scan_pair = [
        row(0, 0, 5, 0, 100.0),
        row(1, 0, 5, 0, 130.0),
        row(2, 0, 5, 0, 140.0),
        row(3, 0, 5, 0, 150.0),
        row(4, 1, 6, 0, 150.0),
    ];
    let unsplit = SolveBucketKey::Seconds(1);
    assert_eq!(
        bins(&scan_pair[..4]),
        [SolveBucketKey::Seconds(0), unsplit, unsplit, unsplit]
    );
    assert_eq!(
        bins(&scan_pair),
        [SolveBucketKey::Seconds(0), unsplit, unsplit, tail]
    );
}

#[test]
fn combined_intervals_start_at_the_earliest_row_whatever_the_field_order() {
    // Field 1 is observed first, in scan 1; field 0 thirty seconds
    // later, in scan 2. Sorting by field first would start the 20 s
    // intervals at field 0's scan and fold field 1's into its first.
    let rows = [130.0, 131.0, 132.0]
        .map(|time| (0, 2, time))
        .into_iter()
        .chain([100.0, 101.0, 102.0].map(|time| (1, 1, time)))
        .enumerate()
        .map(|(index, (field, scan, time))| row(index, field, scan, 0, time))
        .collect::<Vec<_>>();
    let buckets = |combine| {
        bucketed_rows(
            &rows,
            GainSolveInterval::Seconds(20.0),
            combine,
            false,
            false,
            false,
        )
        .into_iter()
        .map(|(row, base, bucket)| (row.time_seconds, base.field_id, bucket))
        .collect::<Vec<_>>()
    };
    let combined = buckets(GainSolveCombine {
        scans: true,
        fields: true,
        ..GainSolveCombine::default()
    });
    let times = combined.iter().map(|(time, ..)| *time).collect::<Vec<_>>();
    assert_eq!(times, [100.0, 101.0, 102.0, 130.0, 131.0, 132.0]);
    let intervals = combined
        .iter()
        .map(|(.., bucket)| *bucket)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        intervals,
        BTreeSet::from([SolveBucketKey::Seconds(0), SolveBucketKey::Seconds(1)])
    );
    // Kept apart, each field's intervals start at its own first row.
    for (time, field, bucket) in buckets(GainSolveCombine::default()) {
        assert_eq!(bucket, SolveBucketKey::Seconds(0), "{time} {field}");
    }
}

#[test]
fn bandpass_still_rejects_data_descriptions_sharing_a_window() {
    use crate::session::refuse_shared_spectral_windows;
    // Two descriptions on window 0, as a duplicated description or one
    // holding the cross hands would give.
    let rows = [row(0, 0, 1, 0, 100.0), row(1, 0, 1, 1, 100.0)];
    let error = refuse_shared_spectral_windows(&rows).unwrap_err();
    assert!(
        matches!(
            &error,
            GainSolveError::SharedSpectralWindow { spw_id: 0, data_desc_ids }
                if data_desc_ids == &[0, 1]
        ),
        "{error}"
    );
    assert!(error.to_string().contains("#979"), "{error}");
    assert!(refuse_shared_spectral_windows(&rows[..1]).is_ok());
}

#[test]
fn median_with_even_mean_matches_casacore_partial_medians() {
    assert_eq!(median_with_even_mean(&mut []), 0.0);
    assert_eq!(median_with_even_mean(&mut [3.0, 0.0, 1.0]), 1.0);
    assert_eq!(median_with_even_mean(&mut [4.0, 0.0, 4.0, 4.0]), 4.0);
    assert_eq!(median_with_even_mean(&mut [2.0, 0.0]), 1.0);
}

#[test]
fn overlap_inputs_respects_worker_limit_and_row_threshold() {
    assert!(!overlap_inputs(256, Some(2)));
    assert!(!overlap_inputs(512, Some(1)));
}

#[test]
fn delay_solve_keeps_spw_with_cross_hand_data() {
    let mut group = accumulator(0);
    let options = SolveGroupOptions {
        input_rows: SolveInputRows::GainTool,
        gain_type: GainType::K,
        model_source: GainSolveModelSource::PointSource,
        point_stokes: [1.0, 0.0, 0.0, 0.0],
        rotate_model: false,
        solve_interval: GainSolveInterval::Infinite,
        combine: GainSolveCombine::default(),
        preaverage_max_span: None,
        correlation_dependent_flags: true,
        robust_seed: false,
        legacy_g_receptors: false,
        channelized: true,
        polynomial_bandpass: false,
    };
    let sample_row = SolveSampleRow {
        field_id: 0,
        data_desc_id: 0,
        antenna1: 0,
        antenna2: 1,
        time_seconds: 100.0,
        time_centroid_seconds: 100.0,
        interval_seconds: 1.0,
        scan_number: 1,
    };
    let data = ndarray::Array2::from_elem((4, 2), Complex32::new(1.0, 0.0));
    let mut flags = ndarray::Array2::from_elem((4, 2), true);
    flags[[1, 0]] = false;
    flags[[1, 1]] = false;
    let weights = ndarray::Array2::from_elem((4, 2), 1.0_f32);
    let samples = SolveSamples {
        data: data.view(),
        flags: flags.view(),
        weights: weights.view(),
        model: None,
        point_model: None,
    };

    group
        .observe_samples(&sample_row, &samples, &[9, 10, 11, 12], &[0, 1], &options)
        .expect("observe cross-hand-only delay row");

    assert!(group.attempted);
    assert!(
        group
            .delay_spectra()
            .filter(|spectrum| spectrum.parallel_hand)
            .all(|spectrum| spectrum.channels().all(|(_, weight)| weight <= 0.0))
    );
}

fn scalar_point_solve(input_rows: SolveInputRows) -> SolveGroupOptions {
    SolveGroupOptions {
        input_rows,
        gain_type: GainType::G,
        model_source: GainSolveModelSource::PointSource,
        point_stokes: [1.0, 0.0, 0.0, 0.0],
        rotate_model: false,
        solve_interval: GainSolveInterval::Infinite,
        combine: GainSolveCombine::default(),
        preaverage_max_span: None,
        correlation_dependent_flags: true,
        robust_seed: false,
        legacy_g_receptors: false,
        channelized: false,
        polynomial_bandpass: false,
    }
}

fn scalar_row(antenna2: i32) -> SolveSampleRow {
    SolveSampleRow {
        field_id: 0,
        data_desc_id: 0,
        antenna1: 0,
        antenna2,
        time_seconds: 100.0,
        time_centroid_seconds: 100.0,
        interval_seconds: 1.0,
        scan_number: 1,
    }
}

#[test]
fn accor_averages_frequency_before_time() {
    let options = scalar_point_solve(SolveInputRows::Autocorrelations);
    let mut group = accumulator(2);
    let flags = ndarray::Array2::from_elem((2, 2), false);
    let weights = ndarray::Array2::from_elem((2, 2), 1.0_f32);
    // Two unit samples survive as one row sum at this scale. Added
    // individually to the previous row, both round down in binary32.
    let large = 16_777_216.0_f32;
    for (time, values) in [(100.0, [large, 0.0]), (101.0, [1.0, 1.0])] {
        let row = SolveSampleRow {
            time_seconds: time,
            time_centroid_seconds: time,
            ..scalar_row(0)
        };
        let data = ndarray::Array2::from_shape_fn((2, 2), |(_, i)| Complex32::new(values[i], 0.0));
        let samples = SolveSamples {
            data: data.view(),
            flags: flags.view(),
            weights: weights.view(),
            model: None,
            point_model: None,
        };
        group
            .observe_samples(&row, &samples, &[5, 8], &[0, 1], &options)
            .unwrap();
    }
    for sums in &group.receptor_accumulations {
        let sum = &sums.values().next().unwrap()[0];
        assert_eq!(sum.sample_count, 4);
        assert_eq!(sum.weight, 4.0);
        assert_eq!(sum.weighted_sum.re, large + 2.0);
    }
}

#[test]
fn solve_accumulation_retains_unflagged_zero_visibilities() {
    let mut group = accumulator(2);
    let options = scalar_point_solve(SolveInputRows::GainTool);
    let sample_row = scalar_row(1);
    let flags = ndarray::Array2::from_elem((2, 2), false);
    let weights = ndarray::Array2::from_elem((2, 2), 1.0_f32);
    for amp in [0.0_f32, 1.0_f32] {
        let data = ndarray::Array2::from_elem((2, 2), Complex32::new(amp, 0.0));
        let samples = SolveSamples {
            data: data.view(),
            flags: flags.view(),
            weights: weights.view(),
            model: None,
            point_model: None,
        };
        group
            .observe_samples(&sample_row, &samples, &[5, 8], &[0, 1], &options)
            .expect("observe sample");
    }

    assert!(group.attempted);
    group.finalize_for_solve(GainSolveMode::AmplitudePhase, false);
    let graph = &group.channel_graphs[0][0];
    // Per receptor (2 channels * 2 rows): total weight = 4 (vs 2 if zero sample were dropped),
    // weighted sum = 0 + 2 * 1 = 2, so effective visibility amplitude = 0.5.
    assert!((graph.weights[&(0, 1)] - 4.0).abs() < 1.0e-6);
    assert!((graph.edges[&(0, 1)].re - 2.0).abs() < 1.0e-6);
}

#[test]
fn combined_scan_solve_restarts_after_scan_gap_once_interval_expires() {
    let mut rows = Vec::new();
    let obs0_t0 = 4_813_268_976.77;
    let obs1_t0 = 4_813_858_463.66;
    for (idx, (obs, scan, time)) in [
        (0, 9, obs0_t0),
        (0, 17, obs0_t0 + 1_514.59),
        (0, 25, obs0_t0 + 3_050.54),
        (1, 26, obs1_t0),
        (1, 34, obs1_t0 + 1_531.92),
        (1, 42, obs1_t0 + 3_085.78),
    ]
    .into_iter()
    .enumerate()
    {
        let mut r = row(idx, 7, scan, 0, time);
        r.observation_id = obs;
        rows.push(r);
    }
    let combine = GainSolveCombine {
        scans: true,
        ..GainSolveCombine::default()
    };
    let finite = bucketed_rows(
        &rows,
        GainSolveInterval::Seconds(3600.0),
        combine,
        false,
        false,
        false,
    );
    let obs0_buckets: BTreeSet<_> = finite
        .iter()
        .filter(|(r, ..)| r.observation_id == 0)
        .map(|(.., b)| *b)
        .collect();
    assert_eq!(obs0_buckets.len(), 1);
    let obs1_scans_and_buckets: Vec<_> = finite
        .iter()
        .filter(|(r, ..)| r.observation_id == 1)
        .map(|(r, _, b)| (r.scan_number, *b))
        .collect();
    assert_eq!(obs1_scans_and_buckets.len(), 3);
    assert_ne!(obs1_scans_and_buckets[0].1, obs1_scans_and_buckets[1].1);
    assert_eq!(obs1_scans_and_buckets[1].1, obs1_scans_and_buckets[2].1);

    let infinite = bucketed_rows(
        &rows,
        GainSolveInterval::Infinite,
        combine,
        false,
        false,
        false,
    );
    let obs1_inf: BTreeSet<_> = infinite
        .iter()
        .filter(|(r, ..)| r.observation_id == 1)
        .map(|(.., b)| *b)
        .collect();
    assert_eq!(obs1_inf.len(), 1);
}

#[test]
fn channelized_centroid_keeps_first_time_for_zero_median_baselines() {
    // The first baseline has two live samples, but never a positive median
    // row weight. The second has three samples and a positive median.
    for direct in [false, true] {
        let mut options = scalar_point_solve(SolveInputRows::GainTool);
        options.channelized = true;
        let mut group = accumulator(2);
        let data = ndarray::Array2::from_elem((2, 3), Complex32::new(1.0, 0.0));
        let weights = ndarray::Array2::from_elem((2, 3), 1.0_f32);
        for (antenna, time, live) in [(1, 10.0, 1), (1, 12.0, 1), (2, 18.0, 3)] {
            let mut row = scalar_row(antenna);
            row.time_seconds = time;
            row.time_centroid_seconds = time + 0.5;
            let flags = ndarray::Array2::from_shape_fn((2, 3), |(_, chan)| chan >= live);
            let samples = SolveSamples {
                data: data.view(),
                flags: flags.view(),
                weights: weights.view(),
                model: None,
                point_model: None,
            };
            group
                .observe_samples(&row, &samples, &[5, 8], &[0, 1, 2], &options)
                .unwrap();
        }
        group
            .finalize(
                GainSolveMode::AmplitudePhase,
                false,
                direct,
                Default::default(),
            )
            .unwrap();
        assert_eq!(group.solution_time, (2.0 * 10.0 + 3.0 * 18.5) / 5.0);
    }
}

#[test]
fn point_model_fortran_preserves_rotated_point_visibilities() {
    let correlations = [5, 6, 7, 8];
    let stokes = [1.0, 0.0, 0.0, 0.0];
    let rotated = [
        Complex32::new(0.8, 0.6),
        Complex32::new(0.0, 0.0),
        Complex32::new(0.0, 0.0),
        Complex32::new(0.8, -0.6),
    ];
    let model =
        super::parallel::point_model_fortran(&[4, 3], &correlations, stokes, Some(&rotated));
    assert_eq!(model.shape(), &[4, 3]);
    assert_eq!(model.strides(), &[1, 4]);
    for chan in 0..3 {
        for (corr, &expected) in rotated.iter().enumerate() {
            assert_eq!(model[[corr, chan]], expected);
        }
    }
    let unrotated = super::parallel::point_model_fortran(&[4, 3], &correlations, stokes, None);
    assert_eq!(unrotated[[0, 0]], Complex32::new(1.0, 0.0));
    assert_eq!(unrotated[[3, 2]], Complex32::new(1.0, 0.0));
}
