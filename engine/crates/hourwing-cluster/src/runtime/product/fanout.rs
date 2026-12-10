// SPDX-License-Identifier: Apache-2.0
//! Reusable bounded-idle worker pool for parallel peer RPC fanout on the write and verify paths.
//!
//! Replacing per-request `std::thread::scope` spawns eliminates OS thread creation/join overhead
//! without introducing fixed-size pool deadlocks: bursts beyond the cached idle pool spawn a
//! temporary reusable worker rather than blocking on a bounded worker queue.

use parking_lot::{Condvar, Mutex};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_MAX_IDLE: usize = 96;
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

type BoxedJob = Box<dyn FnOnce() + Send + 'static>;

enum SlotState {
    Idle,
    Job(BoxedJob),
    Exit,
}

struct WorkerSlot {
    state: Mutex<SlotState>,
    wake: Condvar,
}

struct IdlePool {
    workers: Vec<Arc<WorkerSlot>>,
    shutdown: bool,
}

struct FanoutInner {
    idle: Mutex<IdlePool>,
    max_idle: usize,
    idle_timeout: Duration,
}

pub(crate) struct FanoutPool {
    inner: Arc<FanoutInner>,
}

impl Default for FanoutPool {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_IDLE, DEFAULT_IDLE_TIMEOUT)
    }
}

impl FanoutPool {
    pub(crate) fn new(max_idle: usize, idle_timeout: Duration) -> Self {
        Self {
            inner: Arc::new(FanoutInner {
                idle: Mutex::new(IdlePool {
                    workers: Vec::with_capacity(max_idle.min(64)),
                    shutdown: false,
                }),
                max_idle,
                idle_timeout,
            }),
        }
    }

    /// Runs `remote` tasks concurrently on pooled workers while executing `inline` on the calling
    /// thread, then waits for every remote task to complete and returns `(inline_result, remote_results)`.
    ///
    /// Returns `Err(())` if any remote task panics.
    pub(crate) fn execute<T, R, F>(
        &self,
        inline: impl FnOnce() -> R,
        remote: Vec<F>,
    ) -> Result<(R, Vec<T>), ()>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        if remote.is_empty() {
            return Ok((inline(), Vec::new()));
        }
        let count = remote.len();
        struct WaiterState<T> {
            remaining: usize,
            results: Vec<Option<Result<T, ()>>>,
        }
        struct BatchWaiter<T> {
            state: Mutex<WaiterState<T>>,
            done: Condvar,
        }
        let mut slots = Vec::with_capacity(count);
        for _ in 0..count {
            slots.push(None);
        }
        let waiter = Arc::new(BatchWaiter {
            state: Mutex::new(WaiterState {
                remaining: count,
                results: slots,
            }),
            done: Condvar::new(),
        });

        for (idx, task) in remote.into_iter().enumerate() {
            let w = Arc::clone(&waiter);
            let run_task = move || {
                let outcome = catch_unwind(AssertUnwindSafe(task)).map_err(|_| ());
                let mut guard = w.state.lock();
                guard.results[idx] = Some(outcome);
                guard.remaining -= 1;
                if guard.remaining == 0 {
                    w.done.notify_one();
                }
            };
            if let Err(task_back) = self.try_dispatch(run_task) {
                // Only possible if OS refused spawning a brand-new thread.
                // Run the wrapped closure inline before waiting so `waiter` never hangs.
                task_back();
            }
        }

        let inline_result = inline();

        let mut guard = waiter.state.lock();
        while guard.remaining > 0 {
            waiter.done.wait(&mut guard);
        }
        let mut out = Vec::with_capacity(count);
        for entry in guard.results.drain(..) {
            match entry {
                Some(Ok(value)) => out.push(value),
                _ => return Err(()),
            }
        }
        Ok((inline_result, out))
    }

    fn try_dispatch<F>(&self, job: F) -> Result<(), BoxedJob>
    where
        F: FnOnce() + Send + 'static,
    {
        let boxed: BoxedJob = Box::new(job);
        loop {
            let slot = {
                let mut idle = self.inner.idle.lock();
                if idle.shutdown {
                    None
                } else {
                    idle.workers.pop()
                }
            };
            let Some(slot) = slot else {
                let slot = Arc::new(WorkerSlot {
                    state: Mutex::new(SlotState::Job(boxed)),
                    wake: Condvar::new(),
                });
                let worker_slot = Arc::clone(&slot);
                let inner = Arc::clone(&self.inner);
                if std::thread::Builder::new()
                    .name("hw-fanout".into())
                    .spawn(move || worker_loop_from_slot(inner, worker_slot))
                    .is_err()
                {
                    let mut state = slot.state.lock();
                    if let SlotState::Job(job) = std::mem::replace(&mut *state, SlotState::Exit) {
                        return Err(job);
                    }
                    return Ok(());
                }
                return Ok(());
            };
            let mut state = slot.state.lock();
            if matches!(*state, SlotState::Idle) {
                *state = SlotState::Job(boxed);
                slot.wake.notify_one();
                return Ok(());
            }
            drop(state);
        }
    }
}

impl Drop for FanoutPool {
    fn drop(&mut self) {
        let workers = {
            let mut idle = self.inner.idle.lock();
            idle.shutdown = true;
            std::mem::take(&mut idle.workers)
        };
        for slot in workers {
            let mut state = slot.state.lock();
            if matches!(*state, SlotState::Idle) {
                *state = SlotState::Exit;
                slot.wake.notify_one();
            }
        }
    }
}

fn worker_loop_from_slot(inner: Arc<FanoutInner>, slot: Arc<WorkerSlot>) {
    loop {
        let next = {
            let mut state = slot.state.lock();
            match std::mem::replace(&mut *state, SlotState::Idle) {
                SlotState::Job(job) => Some(job),
                SlotState::Exit => None,
                SlotState::Idle => None,
            }
        };
        let Some(job) = next else {
            return;
        };
        job();

        // Return to idle cache if below limit and pool is still open.
        // `slot.state` is already `SlotState::Idle` before publishing to `inner.idle`.
        {
            let mut idle = inner.idle.lock();
            if idle.shutdown || idle.workers.len() >= inner.max_idle {
                return;
            }
            idle.workers.push(Arc::clone(&slot));
        }

        let mut state = slot.state.lock();
        while matches!(*state, SlotState::Idle) {
            let wait = slot.wake.wait_for(&mut state, inner.idle_timeout);
            if wait.timed_out() && matches!(*state, SlotState::Idle) {
                *state = SlotState::Exit;
                return;
            }
        }
        if matches!(*state, SlotState::Exit) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::thread::ThreadId;

    #[test]
    fn reuses_idle_workers_and_preserves_result_order() {
        let pool = FanoutPool::new(8, Duration::from_secs(5));
        let mut seen: HashSet<ThreadId> = HashSet::new();
        for round in 0..20usize {
            let tasks: Vec<_> = (0..4usize)
                .map(|i| {
                    move || {
                        let tid = std::thread::current().id();
                        (round * 10 + i, tid)
                    }
                })
                .collect();
            let (inline, remote) = pool.execute(|| 999usize, tasks).unwrap();
            assert_eq!(inline, 999);
            assert_eq!(remote.len(), 4);
            for (i, (val, tid)) in remote.into_iter().enumerate() {
                assert_eq!(val, round * 10 + i);
                seen.insert(tid);
            }
        }
        assert!(seen.len() <= 8, "expected worker reuse, saw {}", seen.len());
    }

    #[test]
    fn worker_panic_returns_err_and_pool_stays_healthy() {
        let pool = FanoutPool::new(4, Duration::from_secs(5));
        let res: Result<(usize, Vec<usize>), ()> = pool.execute(
            || 1usize,
            vec![
                Box::new(|| 2usize) as Box<dyn FnOnce() -> usize + Send>,
                Box::new(|| -> usize { panic!("boom") }) as Box<dyn FnOnce() -> usize + Send>,
            ],
        );
        assert!(res.is_err());

        let (inline, remote) = pool
            .execute(|| 10usize, vec![|| 20usize, || 30usize])
            .unwrap();
        assert_eq!(inline, 10);
        assert_eq!(remote, vec![20, 30]);
    }

    #[test]
    fn idle_timeout_and_drop_exit_cleanly() {
        let pool = FanoutPool::new(4, Duration::from_millis(30));
        let (inline, remote) = pool.execute(|| 1, vec![|| 2, || 3]).unwrap();
        assert_eq!((inline, remote), (1, vec![2, 3]));
        std::thread::sleep(Duration::from_millis(60));
        // Dispatching after idle workers timed out transparently spawns fresh workers.
        let (inline2, remote2) = pool.execute(|| 4, vec![|| 5]).unwrap();
        assert_eq!((inline2, remote2), (4, vec![5]));
        drop(pool);
    }
}
