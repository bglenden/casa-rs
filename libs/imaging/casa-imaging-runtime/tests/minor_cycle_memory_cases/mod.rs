// SPDX-License-Identifier: LGPL-3.0-or-later

//! Counting laws for mixed sparse/dense minor-cycle updates and static-mask
//! bounded solve/result admissions (#779).

use super::*;
use casa_imaging_deconvolution::{MaskBox, PlaneShape, ReconstructionMaskPlan};
use casa_imaging_model::{ModelCell, ModelDeltaTerm, ModelValue};
use casa_imaging_runtime::dense_plane_bytes;

fn measure_prepare_final_updates(
    lifecycle: &casa_imaging_deconvolution::ModelLifecycle,
    base: casa_imaging_deconvolution::ModelGeneration,
    outcome: casa_imaging_runtime::MinorCycleOutcome,
) -> (casa_imaging_deconvolution::PreparedFinalModel, u64) {
    let results_budget = outcome.results.memory();
    let payload_live = (outcome.terms.capacity() * size_of::<ModelDeltaTerm>()) as u64
        + outcome
            .dense
            .iter()
            .map(|plane| dense_plane_bytes(PlaneShape::new(plane.values().len(), 1)))
            .sum::<u64>();
    let before = LIVE.load(Ordering::Relaxed);
    ADMITTED.store(held(), Ordering::Relaxed);
    BASELINE.store(before, Ordering::Relaxed);
    EXCESS.store(i64::MIN, Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let updated = lifecycle
        .prepare_final_updates(base, outcome.terms, outcome.dense)
        .expect("apply mixed updates");
    MEASURING.store(false, Ordering::Relaxed);
    let apply_peak = EXCESS.load(Ordering::Relaxed).max(0) as u64;
    drop(outcome.results);
    assert!(
        payload_live + apply_peak <= results_budget,
        "held payload ({payload_live}) + prepare_final_updates peak ({apply_peak}) exceeded outcome.results ({results_budget})"
    );
    (updated, apply_peak)
}

#[test]
fn mixed_sparse_and_dense_cube_updates_fit_admission_and_match_sparse() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let width = 64;
    let channels = 2;
    let algorithm = ReconstructionAlgorithm::Multiscale {
        scales_px: vec![0.0, 5.0, 12.0],
        small_scale_bias: 0.6,
    };
    let problem = reconstruction_problem(
        31,
        width,
        channels,
        ReconstructionBasis::ChannelLocal { channels },
        algorithm.clone(),
        ReconstructionControls::new(40, 0.0, 0.0),
    );
    let scene = Scene::new(&problem);
    let lifecycle = model_lifecycle(&problem);
    let mut cycle = MajorCycle::initial(
        &problem,
        empty_final_model(&lifecycle),
        scene.resident_storage(),
    )
    .expect("major cycle");
    let (model, mut pass) = cycle.parts();
    let mut images = scene.pass_images(model, true);
    let len = width * width;
    // Channel 0: broad centered emission -> cleans on extended scale 12 (> 195 nonzeros -> dense).
    // Channel 1: single sharp spike -> cleans sparsely once (< 195 nonzeros -> sparse).
    let mut residual = vec![0.0_f32; channels * len];
    for x in 0..width {
        for y in 0..width {
            let dx = x as f64 - 32.0;
            let dy = y as f64 - 32.0;
            residual[x * width + y] = (-(dx * dx + dy * dy) / (2.0 * 10.0 * 10.0)).exp() as f32;
        }
    }
    residual[len + 4 * width + 4] = 0.25;
    images.residual = residual;
    images.sum_weights = vec![1.0; channels];
    images.published_sum_weights = vec![1.0; channels];
    pass.append(images).expect("images");
    let completion = cycle.finish(SAMPLES, BLOCKS).expect("completion");
    let setup = test_solver_setup(algorithm);
    let masks = full_plane_mask(&problem);
    let controls = CycleControls {
        iterations: 1,
        threshold: 0.0,
        threshold_reached: true,
        gain: 0.1,
        nsigma: 0.0,
    };
    let team = WorkerTeam::new(1).expect("team");
    let mut cache = PsfCache::default();
    let prepared =
        prepare_minor_cycle(&completion, &masks, &setup, &mut cache, &team).expect("prepare");
    let planned_results = MinorLayout::of(completion.normal_state()).result_bytes(
        &setup,
        &masks,
        controls.iterations,
    );

    ADMITTED.store(held(), Ordering::Relaxed);
    let solving = admit(
        &HOST,
        &POLICY,
        &Demand {
            phase: "minor cycle mixed",
            memory: run_bytes(&completion, &masks, &setup, &controls, &cache, 1),
        },
    )
    .expect("admitted");
    EXCESS.store(i64::MIN, Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let outcome = run_minor_cycle(
        prepared,
        &completion,
        &setup,
        &controls,
        &mut cache,
        &team,
        (&HOST, &POLICY),
    )
    .expect("minor cycle");
    MEASURING.store(false, Ordering::Relaxed);
    drop(solving);

    let excess = EXCESS.load(Ordering::Relaxed);
    assert!(
        excess <= 0,
        "mixed minor cycle exceeded admission by {excess} bytes"
    );
    assert!(
        !outcome.terms.is_empty(),
        "sparse channel must emit ModelDeltaTerms"
    );
    assert!(
        !outcome.dense.is_empty(),
        "dense channel must emit DenseModelPlane"
    );
    assert!(
        outcome.results.memory() <= planned_results,
        "actual result admission {} must fit planned {}",
        outcome.results.memory(),
        planned_results
    );

    // Reconstruct an all-sparse reference before consuming `outcome.terms`/`outcome.dense`.
    let shape = PlaneShape::new(width, width);
    let mut all_sparse = outcome.terms.clone();
    for plane in &outcome.dense {
        for (idx, &val) in plane.values().iter().enumerate() {
            if val != 0.0 {
                let cell = ModelCell::new(
                    plane.domain(),
                    plane.coefficient(),
                    plane.polarization(),
                    shape.pixel(idx),
                );
                let value = ModelValue::new(val).expect("valid model value");
                all_sparse.push(ModelDeltaTerm::new(cell, value));
            }
        }
    }
    let model_shape = completion.final_model().shape().clone();
    all_sparse.sort_by_key(|term| model_shape.flat_index(term.cell()).expect("in shape"));

    let empty = lifecycle.initial_empty().expect("empty");
    let (updated, _) = measure_prepare_final_updates(&lifecycle, empty, outcome);

    let reference = lifecycle
        .prepare_final_model(lifecycle.initial_empty().expect("empty"), all_sparse)
        .expect("apply sparse reference");
    let count = updated.generation().sample_count();
    assert_eq!(
        updated
            .generation()
            .read_samples(0..count)
            .expect("read mixed"),
        reference
            .generation()
            .read_samples(0..count)
            .expect("read sparse")
    );
}

#[test]
fn masked_multiscale_and_mtmfs_fit_tight_admission() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let width = 256;
    for (label, basis, algorithm, bx, center, fluxes) in [
        (
            "masked multiscale interior",
            ReconstructionBasis::ChannelLocal { channels: 1 },
            ReconstructionAlgorithm::Multiscale {
                scales_px: vec![0.0, 5.0, 12.0],
                small_scale_bias: 0.6,
            },
            MaskBox::new([125, 125], [129, 129]).expect("box"),
            [127, 127],
            vec![1.0],
        ),
        (
            "masked mtmfs wrapped-scale0 edge",
            ReconstructionBasis::Taylor { terms: 2 },
            ReconstructionAlgorithm::Mtmfs {
                scales_px: vec![5.0, 12.0],
                small_scale_bias: 0.6,
            },
            MaskBox::new([0, 0], [4, 4]).expect("edge box"),
            [2, 2],
            vec![1.0, -0.4],
        ),
    ] {
        let controls = CycleControls {
            iterations: 300,
            threshold: 0.0,
            threshold_reached: true,
            gain: 0.1,
            nsigma: 0.0,
        };
        let problem = reconstruction_problem(
            31,
            width,
            1,
            basis,
            algorithm.clone(),
            ReconstructionControls::new(controls.iterations, 0.0, 0.0),
        );
        let scene = Scene::new(&problem).with_point(center, &fluxes);
        let lifecycle = model_lifecycle(&problem);
        let mut cycle = MajorCycle::initial(
            &problem,
            empty_final_model(&lifecycle),
            scene.resident_storage(),
        )
        .expect("major cycle");
        let (model, mut pass) = cycle.parts();
        pass.append(scene.pass_images(model, true)).expect("images");
        let completion = cycle.finish(SAMPLES, BLOCKS).expect("completion");
        let setup = test_solver_setup(algorithm);
        let full = full_plane_mask(&problem);
        let boxed = ImageDomainReconstructionMaskPlans::new([ReconstructionMaskPlan::Boxes {
            coordinate: problem.geometry().domains()[0].direction(),
            boxes: vec![bx],
        }])
        .expect("boxed plan");

        let full_run = run_bytes(
            &completion,
            &full,
            &setup,
            &controls,
            &PsfCache::default(),
            1,
        );
        let mut cache = PsfCache::default();
        let boxed_run = run_bytes(&completion, &boxed, &setup, &controls, &cache, 1);
        assert!(
            boxed_run < full_run,
            "{label}: boxed run_bytes {boxed_run} must be < full {full_run}"
        );
        let layout = MinorLayout::of(completion.normal_state());
        let full_res = layout.result_bytes(&setup, &full, controls.iterations);
        let boxed_res = layout.result_bytes(&setup, &boxed, controls.iterations);
        assert!(
            boxed_res < full_res,
            "{label}: boxed result_bytes {boxed_res} must be < full {full_res}"
        );

        let team = WorkerTeam::new(1).expect("team");
        let prepared =
            prepare_minor_cycle(&completion, &boxed, &setup, &mut cache, &team).expect("prepare");
        ADMITTED.store(held(), Ordering::Relaxed);
        let solving = admit(
            &HOST,
            &POLICY,
            &Demand {
                phase: "minor cycle masked",
                memory: boxed_run,
            },
        )
        .expect("admit");
        EXCESS.store(i64::MIN, Ordering::Relaxed);
        BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let outcome = run_minor_cycle(
            prepared,
            &completion,
            &setup,
            &controls,
            &mut cache,
            &team,
            (&HOST, &POLICY),
        )
        .expect("minor cycle");
        MEASURING.store(false, Ordering::Relaxed);
        drop(solving);
        drop(cache);

        let excess = EXCESS.load(Ordering::Relaxed);
        assert!(
            excess <= 0,
            "{label}: exceeded tight admission by {excess} bytes"
        );
        assert!(outcome.summary.components > 0, "{label}: should clean");
        assert!(
            outcome.results.memory() <= boxed_res,
            "{label}: actual results {} must fit boxed planned {boxed_res}",
            outcome.results.memory()
        );
        let empty = lifecycle.initial_empty().expect("empty");
        let _ = measure_prepare_final_updates(&lifecycle, empty, outcome);
    }
}

#[test]
fn multiscale_and_mtmfs_on_four_workers_fit_admission() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let width = 128;
    let six_scales = ReconstructionAlgorithm::Multiscale {
        scales_px: vec![0.0, 2.0, 4.0, 8.0, 16.0, 32.0],
        small_scale_bias: 0.6,
    };
    for (label, basis, algorithm, fluxes) in [
        (
            "lone multiscale",
            ReconstructionBasis::ChannelLocal { channels: 1 },
            ReconstructionAlgorithm::Multiscale {
                scales_px: vec![0.0, 4.0, 8.0, 16.0],
                small_scale_bias: 0.6,
            },
            vec![1.0],
        ),
        (
            "six-scale multiscale",
            ReconstructionBasis::ChannelLocal { channels: 1 },
            six_scales.clone(),
            vec![1.0],
        ),
        (
            "four-plane multiscale",
            ReconstructionBasis::ChannelLocal { channels: 4 },
            six_scales,
            vec![1.0, 0.8, 0.6, 0.4],
        ),
        (
            "two-term mtmfs",
            ReconstructionBasis::Taylor { terms: 2 },
            ReconstructionAlgorithm::Mtmfs {
                scales_px: vec![0.0, 5.0, 12.0],
                small_scale_bias: 0.6,
            },
            vec![1.0, -0.4],
        ),
    ] {
        let controls = CycleControls {
            iterations: 80,
            threshold: 0.0,
            threshold_reached: true,
            gain: 0.1,
            nsigma: 0.0,
        };
        let channels = match basis {
            ReconstructionBasis::ChannelLocal { channels } => channels,
            _ => 1,
        };
        let problem = reconstruction_problem(
            31,
            width,
            channels,
            basis,
            algorithm.clone(),
            ReconstructionControls::new(controls.iterations, 0.0, 0.0),
        );
        let scene = Scene::new(&problem).with_point([64, 64], &fluxes);
        let lifecycle = model_lifecycle(&problem);
        let mut cycle = MajorCycle::initial(
            &problem,
            empty_final_model(&lifecycle),
            scene.resident_storage(),
        )
        .expect("major cycle");
        let (model, mut pass) = cycle.parts();
        pass.append(scene.pass_images(model, true)).expect("images");
        let completion = cycle.finish(SAMPLES, BLOCKS).expect("completion");
        let setup = test_solver_setup(algorithm);
        let full = full_plane_mask(&problem);

        let serial_team = WorkerTeam::new(1).expect("1-worker team");
        let mut serial_cache = PsfCache::default();
        let serial_prepared =
            prepare_minor_cycle(&completion, &full, &setup, &mut serial_cache, &serial_team)
                .expect("prepare 1");
        let serial_outcome = run_minor_cycle(
            serial_prepared,
            &completion,
            &setup,
            &controls,
            &mut serial_cache,
            &serial_team,
            (&HOST, &POLICY),
        )
        .expect("run 1");

        let parallel_team = WorkerTeam::new(4).expect("4-worker team");
        let mut parallel_cache = PsfCache::default();
        for cycle_idx in 0..2 {
            let prepared = prepare_minor_cycle(
                &completion,
                &full,
                &setup,
                &mut parallel_cache,
                &parallel_team,
            )
            .expect("prepare 4");
            let cached_before = parallel_cache.solver_cache_bytes();
            let admitted_bytes =
                run_bytes(&completion, &full, &setup, &controls, &parallel_cache, 4);
            assert_eq!(
                cached_before > 0,
                cycle_idx > 0 && channels == 1,
                "{label} cycle {cycle_idx}: unexpected cache state"
            );
            ADMITTED.store(held(), Ordering::Relaxed);
            let solving = admit(
                &HOST,
                &POLICY,
                &Demand {
                    phase: "minor cycle 4w",
                    memory: admitted_bytes,
                },
            )
            .expect("admit 4w");
            EXCESS.store(i64::MIN, Ordering::Relaxed);
            BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
            MEASURING.store(true, Ordering::Relaxed);
            let outcome = run_minor_cycle(
                prepared,
                &completion,
                &setup,
                &controls,
                &mut parallel_cache,
                &parallel_team,
                (&HOST, &POLICY),
            );
            MEASURING.store(false, Ordering::Relaxed);
            drop(solving);
            let measured = outcome.expect("run 4").summary;
            let excess = EXCESS.load(Ordering::Relaxed);
            eprintln!(
                "{label} cycle {cycle_idx}: admitted={admitted_bytes} B, peak excess={excess} B, iterations={}, components={}",
                measured.iterations, measured.components
            );
            assert_ne!(excess, i64::MIN, "{label}: no measured allocations");
            assert!(
                excess <= 0,
                "{label} cycle {cycle_idx}: exceeded 4-worker admission by {excess} bytes"
            );
            assert_eq!(measured.planes.len(), channels, "{label}");
            assert!(measured.planes.iter().all(|p| p.iterations > 0), "{label}");
            assert!(measured.components > 0, "{label}");
            let reference = &serial_outcome.summary;
            assert_eq!(measured.iterations, reference.iterations, "{label}");
            assert_eq!(measured.components, reference.components, "{label}");
            assert!(
                (measured.peak - reference.peak).abs() <= 1e-10,
                "{label}: peak {} vs {}",
                measured.peak,
                reference.peak
            );
        }
    }
}
