// SPDX-License-Identifier: LGPL-3.0-or-later
//! Laws of [`AwPlan::deploy`] (#735): a native cache generated for a wider
//! SPW selection names the subset's cells and holds different ones, so
//! only an explicit `regenerate` may replace it (#450).

use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
};
use casa_imaging_operator::{AwCatalog, AwIndexing, NativeManifest};

use super::{AwPlan, NativeAwCachePolicy, PrepareError};
use crate::{HostResources, ResourcePolicy};

const CELL_RAD: f64 = 1.0e-4;
const SIZE: usize = 64;
const OVERSAMPLING: usize = 4;
const REFERENCE_HZ: f64 = 1.5e9;

/// A host whose memory no deployment here reaches.
const HOST: HostResources = HostResources {
    threads: 1,
    performance_cores: 1,
    available_memory: 1 << 40,
    metal: false,
};
/// One worker and all of [`HOST`]'s memory.
const POLICY: ResourcePolicy = ResourcePolicy::Explicit {
    workers: 1,
    memory: 1 << 40,
};
const AMPLE: (&HostResources, &ResourcePolicy) = (&HOST, &POLICY);

/// Two frequency groups about the reference, conjugate beams on: each
/// group's conjugate beam is the other group.
fn wide() -> NativeAwRequestInput {
    let working = CELL_RAD * OVERSAMPLING as f64;
    NativeAwRequestInput {
        surface: EvlaDishSurface::new(
            (0..=125)
                .map(|i| {
                    let r = f64::from(i) / 10.0;
                    [r, r * r / 36.0, r / 18.0]
                })
                .collect(),
        )
        .expect("surface"),
        antenna_diameter_m: 25.0,
        frequencies: [1.4e9, 1.6e9]
            .iter()
            .enumerate()
            .map(|(window, frequency)| NativeAwFrequencyGroup {
                spectral_window: window as u32,
                channel_frequencies_hz: vec![*frequency],
                cf_frequency_hz: *frequency,
            })
            .collect(),
        w_values: vec![0.0],
        w_increment: 1.0,
        pa_values: vec![0.31],
        mueller_elements: vec![0, 15],
        reference_frequency_hz: REFERENCE_HZ,
        grid: NativeAwGrid {
            size: SIZE,
            sky_increment_rad: [-working, working],
            oversampling: OVERSAMPLING,
        },
        terms: NativeAwTerms {
            aperture: true,
            w_term: true,
            prolate_spheroidal: false,
            wideband: true,
            conjugate_beams: true,
        },
        maximum_cells: 16,
    }
}

/// The first group alone: a subset selection whose 1.4 GHz cell has itself
/// as conjugate beam.
fn subset() -> NativeAwRequestInput {
    let mut subset = wide();
    subset.frequencies.truncate(1);
    subset
}

fn plan(root: &std::path::Path, policy: NativeAwCachePolicy) -> AwPlan {
    plan_for(root, policy, subset())
}

fn plan_for(
    root: &std::path::Path,
    policy: NativeAwCachePolicy,
    input: NativeAwRequestInput,
) -> AwPlan {
    AwPlan {
        root: root.to_path_buf(),
        native: Some((policy, input)),
        indexing: AwIndexing {
            conjugate_beams: true,
            image_reference_hz: REFERENCE_HZ,
            pa_tolerance_rad: 360.0_f32.to_radians(),
            feed_zero_angles_rad: None,
            rotation: None,
        },
        resident_bytes: 1 << 20,
        automatic: false,
    }
}

/// A cache directory generated for [`wide`].
fn wide_cache() -> tempfile::TempDir {
    let root = tempfile::tempdir().expect("cache directory");
    AwCatalog::generate_native(root.path(), &wide(), false, 1).expect("generate");
    root
}

#[test]
fn only_explicit_regeneration_replaces_a_cache_of_another_selection() {
    let root = wide_cache();
    for policy in [
        NativeAwCachePolicy::GenerateMissing,
        NativeAwCachePolicy::ReuseOnly,
    ] {
        let Err(PrepareError::AwCacheNotReusable { state }) =
            plan(root.path(), policy).deploy(AMPLE)
        else {
            panic!("{policy:?} accepted a cache of another selection");
        };
        assert_eq!(state.manifest, NativeManifest::Differs);
        assert_eq!(state.present, state.expected);
        assert!(state.foreign > 0);
        assert!(
            AwCatalog::native_cache_state(root.path(), &wide())
                .unwrap()
                .reusable()
        );
    }
    plan(root.path(), NativeAwCachePolicy::Regenerate)
        .deploy(AMPLE)
        .expect("explicit replacement");
    assert!(
        AwCatalog::native_cache_state(root.path(), &subset())
            .unwrap()
            .reusable()
    );
}

#[test]
fn generate_missing_keeps_a_cache_of_this_request() {
    let root = tempfile::tempdir().expect("cache directory");
    AwCatalog::generate_native(root.path(), &subset(), false, 1).expect("generate");
    let cell = root.path().join("CFS_0_0_CF_0_0_0.im/table.dat");
    let written = std::fs::metadata(&cell)
        .expect("cell")
        .modified()
        .expect("mtime");
    plan(root.path(), NativeAwCachePolicy::GenerateMissing)
        .deploy(AMPLE)
        .expect("deploy");
    let kept = std::fs::metadata(&cell)
        .expect("cell")
        .modified()
        .expect("mtime");
    assert_eq!(written, kept, "a reusable cache is not regenerated");
}

/// #739 review: a run's deployment holds the cache's shared lock for as
/// long as it lives, since its catalog reads cells lazily. Another
/// request's generate-missing, or a regenerate, is then refused rather than
/// replacing the cells under it, and the cache stays the first run's. Once
/// that run ends the cache is regenerated for the other request.
#[test]
fn a_cache_in_use_is_not_regenerated_under_its_run() {
    let root = tempfile::tempdir().expect("cache directory");
    let running = plan_for(root.path(), NativeAwCachePolicy::GenerateMissing, wide())
        .deploy(AMPLE)
        .expect("the first run deploys");
    assert!(matches!(
        plan(root.path(), NativeAwCachePolicy::GenerateMissing).deploy(AMPLE),
        Err(PrepareError::AwCacheNotReusable { .. })
    ));
    let Err(PrepareError::AwCatalog(error)) =
        plan(root.path(), NativeAwCachePolicy::Regenerate).deploy(AMPLE)
    else {
        panic!("replaced a cache in use");
    };
    assert!(error.to_string().contains("another run"), "{error}");
    assert!(
        AwCatalog::native_cache_state(root.path(), &wide())
            .unwrap()
            .reusable()
    );
    // Another reader of the same request shares it.
    let sharing = plan_for(root.path(), NativeAwCachePolicy::ReuseOnly, wide())
        .deploy(AMPLE)
        .expect("a second reader shares the cache");
    drop((running, sharing));
    plan(root.path(), NativeAwCachePolicy::Regenerate)
        .deploy(AMPLE)
        .expect("regenerated once the runs end");
    assert!(
        AwCatalog::native_cache_state(root.path(), &subset())
            .expect("state")
            .reusable()
    );
}

/// Run the calling test's `body` in a process of its own (#1082).
///
/// Admission charges one process-wide ledger: another test's run holds its
/// reservations while it lasts, and the first run admitted holds the
/// process caches' charge until the process ends. A law about exactly what
/// a policy fits holds only with nothing else charged, so under a
/// single-process `cargo test` the parent re-runs just the calling test in
/// a child process, which runs `body`, and checks that it did.
fn in_own_process(body: impl FnOnce()) {
    const ALONE: &str = "CASA_RS_AW_PLAN_TEST_ALONE";
    // libtest names each test's thread after the test.
    let name = std::thread::current()
        .name()
        .expect("libtest names the test's thread")
        .to_owned();
    let ran = format!("{name} ran alone");
    if std::env::var_os(ALONE).is_some_and(|alone| alone == name.as_str()) {
        body();
        println!("{ran}");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([name.as_str(), "--exact", "--test-threads=1", "--nocapture"])
        .env(ALONE, &name)
        .output()
        .expect("the test's own process runs");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{name} alone: {}\n{stdout}",
        output.status
    );
    assert!(stdout.contains(&ran), "{name} did not run alone:\n{stdout}");
}

/// #708, #747 review: generation runs on the most workers whose workspaces
/// fit the policy, and on no more than there are cells to generate. Of
/// eight cells, under a policy of four workers that holds two workspaces,
/// it runs on two, where three would be refused; a fill of one missing cell
/// runs on one, however many fit; and a complete cache is reused. The
/// policy fits exactly, so the law runs in a process of its own.
#[test]
fn native_generation_takes_the_workers_its_policy_fits() {
    in_own_process(native_generation_fits_its_policy);
}

fn native_generation_fits_its_policy() {
    let root = tempfile::tempdir().expect("cache directory");
    let host = HostResources {
        threads: 4,
        performance_cores: 4,
        ..HOST
    };
    let mut input = subset();
    input.w_values = vec![0.0, 10.0, 20.0, 30.0];
    input.maximum_cells = 8;
    let two = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes(&input, 2),
    };
    assert!(AwCatalog::generation_bytes(&input, 3) > two.memory(&host));
    let workers = |policy: &ResourcePolicy| {
        plan_for(
            root.path(),
            NativeAwCachePolicy::GenerateMissing,
            input.clone(),
        )
        .deploy((&host, policy))
        .expect("deployed")
        .generation_workers
    };
    assert_eq!(workers(&two), Some(2));
    let state = AwCatalog::native_cache_state(root.path(), &input).expect("state");
    assert!(state.reusable(), "{state}");

    for prefix in ["CFS_", "WTCFS_"] {
        std::fs::remove_dir_all(root.path().join(format!("{prefix}0_0_CF_0_2_1.im")))
            .expect("remove a cell");
    }
    let four = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes(&input, 4),
    };
    assert_eq!(workers(&four), Some(1), "one cell to generate");
    assert_eq!(workers(&four), None, "a complete cache");
}

/// #708: when workspace memory or remaining cell count caps `generation_workers`
/// below `resources.workers(host)`, `bring_native` assigns leftover cores as
/// `fft_threads = (available_workers / generation_workers).max(1)` without
/// oversubscription (`generation_workers * fft_threads <= available_workers`)
/// while respecting free memory for the owned threaded FFTW plans. When all
/// cores are used by workers, `fft_threads` stays 1.
#[test]
fn native_generation_assigns_leftover_cores_to_fft_threads() {
    in_own_process(native_generation_leftover_cores);
}

fn native_generation_leftover_cores() {
    let root = tempfile::tempdir().expect("cache directory");
    let host = HostResources {
        threads: 8,
        performance_cores: 8,
        ..HOST
    };
    let mut input = subset();
    // 512² working grid: one workspace (~19.6 MiB) dominates the 3–5 MiB owned
    // FFTW plan pair, separating memory-capped worker counts cleanly.
    let working = CELL_RAD * OVERSAMPLING as f64 * SIZE as f64 / 512.0;
    input.grid.size = 512;
    input.grid.sky_increment_rad = [-working, working];
    input.w_values = vec![0.0, 10.0];
    input.maximum_cells = 4;

    let deploy_threading = |policy: &ResourcePolicy, cache_policy: NativeAwCachePolicy| {
        let deployed = plan_for(root.path(), cache_policy, input.clone())
            .deploy((&host, policy))
            .expect("deployed");
        (deployed.generation_workers, deployed.generation_fft_threads)
    };

    // Memory-capped to 1 worker under 4 cores -> 1 worker × 4 FFT threads.
    let one_worker_budget = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes(&input, 2) - 1,
    };
    assert!(
        AwCatalog::generation_bytes_with_fft_threads(&input, 1, 4)
            <= one_worker_budget.memory(&host)
    );
    assert_eq!(
        deploy_threading(&one_worker_budget, NativeAwCachePolicy::GenerateMissing),
        (Some(1), Some(4)),
        "memory-capped to 1 worker assigns leftover cores to 4 FFT threads"
    );

    // Memory-capped to 2 workers under 4 cores -> 2 workers × 2 FFT threads.
    let two_worker_budget = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes(&input, 3) - 1,
    };
    assert!(
        AwCatalog::generation_bytes_with_fft_threads(&input, 2, 2)
            <= two_worker_budget.memory(&host)
    );
    assert_eq!(
        deploy_threading(&two_worker_budget, NativeAwCachePolicy::Regenerate),
        (Some(2), Some(2)),
        "memory-capped to 2 workers assigns leftover cores to 2 FFT threads"
    );

    // Tight headroom between (1, 2) and (1, 4) fits 2 FFT threads without failing admission.
    let tight_two_fft = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes_with_fft_threads(&input, 1, 2),
    };
    assert!(
        AwCatalog::generation_bytes_with_fft_threads(&input, 1, 4) > tight_two_fft.memory(&host)
    );
    assert_eq!(
        deploy_threading(&tight_two_fft, NativeAwCachePolicy::Regenerate),
        (Some(1), Some(2)),
        "tight headroom chooses largest admitted fft_threads"
    );

    // Exact 1-worker 1-thread budget stays at fft_threads == 1 without failing admission.
    let exact_one_thread = ResourcePolicy::Explicit {
        workers: 4,
        memory: AwCatalog::generation_bytes(&input, 1),
    };
    assert_eq!(
        deploy_threading(&exact_one_thread, NativeAwCachePolicy::Regenerate),
        (Some(1), Some(1)),
        "exact single-thread budget keeps fft_threads == 1"
    );

    // Uncapped: 4 cells on 4 cores -> 4 workers × 1 FFT thread.
    let four_cores_ample = ResourcePolicy::Explicit {
        workers: 4,
        memory: 1 << 40,
    };
    assert_eq!(
        deploy_threading(&four_cores_ample, NativeAwCachePolicy::Regenerate),
        (Some(4), Some(1)),
        "uncapped workers keep fft_threads == 1"
    );

    // Small-cell partial fills with ample memory:
    // 1 missing cell on 4 cores -> 1 worker × 4 FFT threads.
    for prefix in ["CFS_", "WTCFS_"] {
        std::fs::remove_dir_all(root.path().join(format!("{prefix}0_0_CF_0_1_1.im")))
            .expect("remove one cell");
    }
    assert_eq!(
        deploy_threading(&four_cores_ample, NativeAwCachePolicy::GenerateMissing),
        (Some(1), Some(4)),
        "1-cell partial fill uses all 4 cores via FFT threads"
    );

    // 2 missing cells on 4 cores -> 2 workers × 2 FFT threads.
    for suffix in ["0_0_CF_0_0_0.im", "0_0_CF_0_1_0.im"] {
        for prefix in ["CFS_", "WTCFS_"] {
            std::fs::remove_dir_all(root.path().join(format!("{prefix}{suffix}")))
                .expect("remove cell");
        }
    }
    assert_eq!(
        deploy_threading(&four_cores_ample, NativeAwCachePolicy::GenerateMissing),
        (Some(2), Some(2)),
        "2-cell partial fill uses 2 workers × 2 FFT threads"
    );

    // 3 missing cells on 8 cores -> 3 workers × 2 FFT threads (3 * 2 <= 8, no oversubscription).
    for suffix in ["0_0_CF_0_0_0.im", "0_0_CF_0_0_1.im", "0_0_CF_0_1_0.im"] {
        for prefix in ["CFS_", "WTCFS_"] {
            std::fs::remove_dir_all(root.path().join(format!("{prefix}{suffix}")))
                .expect("remove cell");
        }
    }
    let eight_cores_ample = ResourcePolicy::Explicit {
        workers: 8,
        memory: 1 << 40,
    };
    assert_eq!(
        deploy_threading(&eight_cores_ample, NativeAwCachePolicy::GenerateMissing),
        (Some(3), Some(2)),
        "3-cell partial fill on 8 cores uses 3 workers × 2 FFT threads without oversubscription"
    );

    // Complete cache generates nothing.
    assert_eq!(
        deploy_threading(&eight_cores_ample, NativeAwCachePolicy::GenerateMissing),
        (None, None),
        "complete cache spawns no generation"
    );
}

/// #738: native generation is admitted before it starts. Under a policy
/// that cannot hold [`AwCatalog::generation_bytes`] it is refused, typed,
/// and writes no cell.
#[test]
fn native_generation_is_admitted_before_it_writes_a_cell() {
    let root = tempfile::tempdir().expect("cache directory");
    let tight = ResourcePolicy::Explicit {
        workers: 1,
        memory: AwCatalog::generation_bytes(&subset(), 1) - 1,
    };
    let Err(PrepareError::Admission(admission)) =
        plan(root.path(), NativeAwCachePolicy::GenerateMissing).deploy((&HOST, &tight))
    else {
        panic!("generation ran beyond its policy");
    };
    assert_eq!(admission.phase, "native AW generation");
    let cells = std::fs::read_dir(root.path())
        .expect("cache directory")
        .filter(|entry| {
            entry
                .as_ref()
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .contains("CFS_")
        })
        .count();
    assert_eq!(cells, 0, "no cell was written");
}
