// SPDX-License-Identifier: LGPL-3.0-or-later
//! The bounded worker team every parallel imaging stage runs on.

use rayon::prelude::*;

use super::PassError;

/// Stack of each team worker. Kernels keep their scratch on the heap; per-plane
/// FFTs are single-threaded inside a worker, but a minor
/// cycle's lone plane transforms on FFTW's own threads, which keep their
/// own stacks (#780).
pub const WORKER_STACK_BYTES: usize = 2 * 1024 * 1024;

/// A fixed set of worker threads.
///
/// One worker runs inline on the caller and starts no thread. Work handed to
/// [`WorkerTeam::for_each_mut`] is joined before the call returns, so no job
/// outlives the data it borrows. Dropping a [`WorkerTeam`] stops its pool and
/// joins every spawned worker thread so worker stacks and thread-local
/// destructors (such as `crossbeam_epoch` deferred-bag retirement, `#772`)
/// finish before `drop` returns.
pub struct WorkerTeam {
    workers: usize,
    pool: Option<rayon::ThreadPool>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

impl WorkerTeam {
    /// A team of `workers` threads; `workers` must be positive.
    ///
    /// The team runs a job on every thread, and one [`Self::for_each_mut`]
    /// from the caller, before it returns: a pool's threads and the
    /// caller's hand-off make their first-use allocations then, as part of
    /// the team, rather than inside the first admitted phase that runs on
    /// it (#742 review: 7 KB on a fresh four-worker team).
    pub fn new(workers: usize) -> Result<Self, PassError> {
        if workers == 0 {
            return Err(PassError::Workers);
        }
        let (pool, handles) = if workers > 1 {
            let mut handles = Vec::with_capacity(workers);
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            let built = rayon::ThreadPoolBuilder::new()
                .num_threads(workers)
                .stack_size(WORKER_STACK_BYTES)
                .thread_name(|index| format!("imaging-worker-{index}"))
                .spawn_handler(|worker| {
                    let dispatch = dispatch.clone();
                    let mut thread = std::thread::Builder::new();
                    if let Some(name) = worker.name() {
                        thread = thread.name(name.to_owned());
                    }
                    if let Some(stack) = worker.stack_size() {
                        thread = thread.stack_size(stack);
                    }
                    let handle = thread.spawn(move || {
                        #[cfg(target_vendor = "apple")]
                        // SAFETY: `pthread_set_qos_class_self_np` sets the QoS
                        // class of the calling thread only, guiding macOS to
                        // keep imaging workers on performance cores under
                        // concurrent Metal execution.
                        unsafe {
                            let _ = libc::pthread_set_qos_class_self_np(
                                libc::qos_class_t::QOS_CLASS_USER_INITIATED,
                                0,
                            );
                        }
                        tracing::dispatcher::with_default(&dispatch, || worker.run());
                    })?;
                    handles.push(handle);
                    Ok(())
                })
                .build();
            match built {
                Ok(pool) => (Some(pool), handles),
                Err(_) => {
                    for handle in handles {
                        let _ = handle.join();
                    }
                    return Err(PassError::Workers);
                }
            }
        } else {
            (None, Vec::new())
        };
        let team = Self {
            workers,
            pool,
            handles,
        };
        if let Some(pool) = &team.pool {
            pool.broadcast(|_| ());
        }
        team.for_each_mut(&mut [(); 64], |_, ()| Ok::<_, PassError>(()))?;
        Ok(team)
    }

    /// Number of workers.
    #[must_use]
    pub const fn workers(&self) -> usize {
        self.workers
    }

    /// Whether the calling thread can wait on work spawned onto the team
    /// without holding one of the team's threads: the team has threads of
    /// its own, and the caller is not one of them. A caller on the team's
    /// own work that waited there could take the last thread the waited-on
    /// work needs ([`Self::in_place_scope`]).
    pub(crate) fn waits_off_team(&self) -> bool {
        self.pool
            .as_ref()
            .is_some_and(|pool| pool.current_thread_index().is_none())
    }

    /// Run `operation` on the calling thread with a scope whose spawned
    /// work runs on the team's threads, joined before this returns
    /// ([`rayon::ThreadPool::in_place_scope`]). The caller may wait on what
    /// the spawned work releases only when [`Self::waits_off_team`]. `None`
    /// for a team of one, which has no threads of its own.
    pub(crate) fn in_place_scope<'scope, R>(
        &self,
        operation: impl FnOnce(&rayon::Scope<'scope>) -> R,
    ) -> Option<R> {
        self.pool
            .as_ref()
            .map(|pool| pool.in_place_scope(operation))
    }

    /// Run `operation` with the team as the current rayon pool, so that
    /// parallel work inside it (a single plane's sparse refresh) runs on the
    /// team's threads.
    pub fn install<R: Send>(&self, operation: impl FnOnce() -> R + Send) -> R {
        match &self.pool {
            None => operation(),
            Some(pool) => pool.install(operation),
        }
    }

    /// Run `operation` on every item, one item per job, and join. Items are
    /// independent; the first error in item order is returned.
    pub fn for_each_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        operation: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        match &self.pool {
            None => items
                .iter_mut()
                .enumerate()
                .try_for_each(|(index, item)| operation(index, item)),
            Some(pool) => {
                let mut results = Vec::with_capacity(items.len());
                pool.install(|| {
                    items
                        .par_iter_mut()
                        .enumerate()
                        .map(|(index, item)| operation(index, item))
                        .collect_into_vec(&mut results);
                });
                results.into_iter().collect()
            }
        }
    }

    /// Run `operation` on every item in its own scoped job without calling
    /// `pool.install`, so when [`Self::waits_off_team`] is true the calling
    /// thread waits only for these items and never executes or blocks behind
    /// sibling pool work stolen at an inner `rayon::join` (#811).
    pub(crate) fn for_each_mut_detached<T: Send, E: Send>(
        &self,
        items: &mut [T],
        operation: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        let Some(pool) = &self.pool else {
            return self.for_each_mut(items, operation);
        };
        if !self.waits_off_team() {
            return self.for_each_mut(items, operation);
        }
        if items.is_empty() {
            return Ok(());
        }
        let mut errors: Vec<Option<E>> = (0..items.len()).map(|_| None).collect();
        let operation = &operation;
        pool.in_place_scope(|scope| {
            for (index, (item, slot)) in items.iter_mut().zip(&mut errors).enumerate() {
                scope.spawn(move |_| {
                    if let Err(error) = operation(index, item) {
                        *slot = Some(error);
                    }
                });
            }
        });
        errors.into_iter().flatten().next().map_or(Ok(()), Err)
    }

    /// Run `operation` across `0..count` using at most `max_lanes` concurrent
    /// workers (including the calling thread when `Self::waits_off_team` is
    /// true). Returns the first error in index order.
    ///
    /// # Errors
    ///
    /// Returns the first failing `operation` result in index order.
    pub fn run_indexed_bounded<E: Send>(
        &self,
        count: usize,
        max_lanes: usize,
        operation: impl Fn(usize) -> Result<(), E> + Sync,
    ) -> Result<(), E> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Mutex, PoisonError};

        if count == 0 {
            return Ok(());
        }
        let Some(pool) = &self.pool else {
            return (0..count).try_for_each(&operation);
        };
        if !self.waits_off_team() {
            return (0..count).try_for_each(&operation);
        }
        let lanes = count.min(max_lanes.max(1)).min(self.workers);
        if lanes <= 1 {
            return (0..count).try_for_each(&operation);
        }
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let first_error: Mutex<Option<(usize, E)>> = Mutex::new(None);
        let run_lane = || loop {
            if failed.load(Ordering::Acquire) {
                break;
            }
            let index = next.fetch_add(1, Ordering::AcqRel);
            if index >= count {
                break;
            }
            if let Err(error) = operation(index) {
                failed.store(true, Ordering::Release);
                let mut guard = first_error.lock().unwrap_or_else(PoisonError::into_inner);
                if guard.as_ref().is_none_or(|(prev, _)| index < *prev) {
                    *guard = Some((index, error));
                }
                break;
            }
        };
        pool.in_place_scope(|scope| {
            for _ in 1..lanes {
                scope.spawn(|_| run_lane());
            }
            run_lane();
        });
        first_error
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .map_or(Ok(()), |(_, error)| Err(error))
    }
}

impl Drop for WorkerTeam {
    fn drop(&mut self) {
        // Drop the rayon pool first so `Registry::terminate` signals every
        // worker thread to exit before we join them. Joining guarantees that
        // thread-local destructors (including `crossbeam_epoch` deferred-bag
        // teardown, #772) finish before `drop` returns.
        drop(self.pool.take());
        let current = std::thread::current().id();
        for handle in self.handles.drain(..) {
            if handle.thread().id() != current {
                let _ = handle.join();
            }
        }
    }
}

/// A run's worker teams, one per width of its [`CoreAllocation`]: the
/// phases that compute in memory run on [`Self::compute`], the phases that
/// stream the source on [`Self::streaming`]. One team serves both when the
/// widths agree.
///
/// [`CoreAllocation`]: crate::CoreAllocation
#[derive(Debug)]
pub struct WorkerTeams {
    compute: WorkerTeam,
    streaming: Option<WorkerTeam>,
}

impl WorkerTeams {
    /// The teams of `cores`.
    pub fn new(cores: crate::CoreAllocation) -> Result<Self, PassError> {
        let compute = WorkerTeam::new(cores.workers)?;
        let streaming = (cores.streaming_workers != cores.workers)
            .then(|| WorkerTeam::new(cores.streaming_workers))
            .transpose()?;
        Ok(Self { compute, streaming })
    }

    /// The team of the phases that compute on data in memory: minor cycles
    /// and products.
    #[must_use]
    pub const fn compute(&self) -> &WorkerTeam {
        &self.compute
    }

    /// The team of the phases that stream the source beside its producer:
    /// the major-cycle and imaging-weight passes.
    #[must_use]
    pub const fn streaming(&self) -> &WorkerTeam {
        match &self.streaming {
            Some(team) => team,
            None => &self.compute,
        }
    }
}

impl casa_imaging_products::ProductWindowExecutor for WorkerTeam {
    fn prepare<T: Send>(
        &self,
        slots: &mut [Option<T>],
        operation: &(dyn Fn(usize) -> Result<T, casa_imaging_products::ProductsError> + Sync),
    ) -> Result<(), casa_imaging_products::ProductsError> {
        self.for_each_mut(slots, |index, slot| {
            *slot = Some(operation(index)?);
            Ok(())
        })
    }
}

impl casa_imaging_operator::TaskRunner for WorkerTeam {
    fn run_mut<T: Send, E: Send>(
        &self,
        items: &mut [T],
        op: impl Fn(usize, &mut T) -> Result<(), E> + Send + Sync,
    ) -> Result<(), E> {
        self.for_each_mut(items, op)
    }

    fn parallelism(&self) -> usize {
        self.workers()
    }
}

impl std::fmt::Debug for WorkerTeam {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerTeam")
            .field("workers", &self.workers)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_item_runs_once_and_the_first_error_wins() {
        for workers in [1, 3] {
            let team = WorkerTeam::new(workers).expect("team");
            let mut items = vec![0_u32; 17];
            team.for_each_mut(&mut items, |index, item| {
                *item += index as u32 + 1;
                Ok::<_, ()>(())
            })
            .expect("no error");
            assert!(items.iter().enumerate().all(|(i, v)| *v == i as u32 + 1));
            let error = team
                .for_each_mut(&mut items, |index, _| {
                    if index == 4 || index == 9 {
                        Err(index)
                    } else {
                        Ok(())
                    }
                })
                .expect_err("errors propagate");
            assert_eq!(error, 4);
        }
        assert!(matches!(WorkerTeam::new(0), Err(PassError::Workers)));
    }

    #[test]
    fn detached_for_each_runs_every_item_and_keeps_first_error() {
        for workers in [1, 2, 3] {
            let team = WorkerTeam::new(workers).expect("team");
            team.for_each_mut_detached(&mut [0_u32; 0], |_, _| Ok::<_, ()>(()))
                .expect("empty slice");
            let mut items = vec![0_u32; 17];
            team.for_each_mut_detached(&mut items, |index, item| {
                *item += index as u32 + 1;
                Ok::<_, ()>(())
            })
            .expect("no error");
            assert!(items.iter().enumerate().all(|(i, v)| *v == i as u32 + 1));
            let error = team
                .for_each_mut_detached(&mut items, |index, _| {
                    if index == 4 || index == 9 {
                        Err(index)
                    } else {
                        Ok(())
                    }
                })
                .expect_err("errors propagate");
            assert_eq!(error, 4);
        }
    }

    #[test]
    fn detached_for_each_returns_before_a_sibling_outer_task_finishes() {
        use std::sync::{Arc, Barrier, Condvar, Mutex};
        use std::time::Duration;

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let team = WorkerTeam::new(2).expect("team");
            let pair = Arc::new(Barrier::new(2));
            let drain_state = Arc::new((Mutex::new((false, false, false)), Condvar::new()));

            team.in_place_scope(|outer| {
                let mut items = [0_u32, 1];
                team.for_each_mut_detached(&mut items, |index, _| {
                    pair.wait();
                    if index == 0 {
                        let state = Arc::clone(&drain_state);
                        outer.spawn(move |_| {
                            let (lock, cvar) = &*state;
                            let mut guard = lock.lock().unwrap();
                            guard.0 = true; // drain_started
                            cvar.notify_all();
                            while !guard.1 {
                                guard = cvar.wait(guard).unwrap();
                            }
                            guard.2 = true; // drain_finished
                        });
                    } else {
                        let (lock, cvar) = &*drain_state;
                        let mut guard = lock.lock().unwrap();
                        while !guard.0 {
                            guard = cvar.wait(guard).unwrap();
                        }
                    }
                    Ok::<_, ()>(())
                })
                .expect("detached placement finishes without joining outer drain");

                let (lock, cvar) = &*drain_state;
                let mut guard = lock.lock().unwrap();
                assert!(
                    guard.0,
                    "sibling drain job started before placement returned"
                );
                assert!(
                    !guard.2,
                    "detached placement returned without stalling on sibling drain"
                );
                guard.1 = true; // release_drain
                cvar.notify_all();
            })
            .expect("2-worker pool has an outer scope");

            let _ = done_tx.send(drain_state.0.lock().unwrap().2);
        });
        let drain_finished = done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("detached placement deadlocked instead of returning before outer drain");
        assert!(drain_finished);
    }

    #[test]
    fn run_indexed_bounded_limits_concurrency_orders_errors_and_progresses_when_pool_busy() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Condvar, Mutex};
        use std::time::Duration;

        let team = WorkerTeam::new(4).expect("4-worker team");
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let visited = Arc::new(Mutex::new(vec![false; 24]));
        team.run_indexed_bounded(24, 2, |index| -> Result<(), usize> {
            let now = active.fetch_add(1, Ordering::AcqRel) + 1;
            max_active.fetch_max(now, Ordering::AcqRel);
            std::thread::sleep(Duration::from_millis(2));
            visited.lock().unwrap()[index] = true;
            active.fetch_sub(1, Ordering::AcqRel);
            Ok(())
        })
        .expect("all items succeed");
        assert!(visited.lock().unwrap().iter().all(|&done| done));
        assert!(
            max_active.load(Ordering::Acquire) <= 2,
            "exceeded max_lanes=2: {}",
            max_active.load(Ordering::Acquire)
        );

        let err = team
            .run_indexed_bounded(16, 4, |index| -> Result<(), usize> {
                if index == 9 || index == 3 {
                    return Err(index);
                }
                std::thread::sleep(Duration::from_millis(2));
                Ok(())
            })
            .expect_err("expected smallest failing index");
        assert_eq!(err, 3);

        // Even if all pool threads are occupied externally, calling run_indexed_bounded
        // from off-team makes progress using the calling thread without deadlock.
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let occupied = Arc::new(AtomicUsize::new(0));
        let ran = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|outer| {
            team.in_place_scope(|scope| {
                for _ in 0..4 {
                    let gate = Arc::clone(&gate);
                    let occupied = Arc::clone(&occupied);
                    scope.spawn(move |_| {
                        occupied.fetch_add(1, Ordering::Release);
                        let (lock, cvar) = &*gate;
                        let mut guard = lock.lock().unwrap();
                        while !*guard {
                            guard = cvar.wait(guard).unwrap();
                        }
                    });
                }
                while occupied.load(Ordering::Acquire) < 4 {
                    std::thread::yield_now();
                }
                let ran_bg = Arc::clone(&ran);
                let team_ref = &team;
                let runner = outer.spawn(move || {
                    team_ref.run_indexed_bounded(6, 4, |_| -> Result<(), ()> {
                        ran_bg.fetch_add(1, Ordering::Release);
                        Ok(())
                    })
                });
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while ran.load(Ordering::Acquire) < 6 {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "off-team thread stalled instead of executing items inline"
                    );
                    std::thread::yield_now();
                }
                let (lock, cvar) = &*gate;
                *lock.lock().unwrap() = true;
                cvar.notify_all();
                runner.join().expect("runner thread").expect("items ok");
            });
        });
        assert_eq!(ran.load(Ordering::Acquire), 6);
    }

    #[test]
    fn drop_joins_worker_threads_including_tls_destructors() {
        use std::cell::RefCell;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<WorkerTeam>();

        struct TlsDropGuard(Arc<AtomicUsize>);
        impl Drop for TlsDropGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }

        thread_local! {
            static GUARD: RefCell<Option<TlsDropGuard>> = const { RefCell::new(None) };
        }

        let dropped = Arc::new(AtomicUsize::new(0));
        let team = WorkerTeam::new(4).expect("4-worker team");
        team.pool.as_ref().expect("4-worker pool").broadcast(|_| {
            let counter = Arc::clone(&dropped);
            GUARD.with(|slot| {
                *slot.borrow_mut() = Some(TlsDropGuard(counter));
            });
        });
        assert_eq!(dropped.load(Ordering::Acquire), 0);
        drop(team);
        assert_eq!(
            dropped.load(Ordering::Acquire),
            4,
            "WorkerTeam::drop must join every worker thread after TLS teardown"
        );
    }
}
