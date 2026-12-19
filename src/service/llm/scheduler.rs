#![cfg_attr(rustfmt, rustfmt_skip)]
//! Bounded scheduling and cancellation for local LLM generations: first in, first out, a background run (Sushi, a
//! cache warmed ahead) only while no interactive one runs or waits, giving its slot back between two tokens or two
//! chunks of its prompt when one comes: with free slots too, since runs side by side share the GPUs (no batching).

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex,
    },
};

use super::runtime::LlmError;

#[derive(Debug, Clone)]
pub struct LlmScheduler {
    inner: Arc<SchedulerInner>,
}

#[derive(Debug)]
struct SchedulerInner {
    max_parallel: usize,
    queue_size: usize,
    next_run_id: AtomicU64,
    state: Mutex<SchedulerState>,
    wake: Condvar,
}

#[derive(Debug, Default)]
struct SchedulerState {
    active: usize,
    /// The interactive runs among the active ones: a background run waits while there is one.
    interactive: usize,
    /// The runs waiting, each with whether it runs in the background: the interactive ones first.
    queued: VecDeque<(u64, bool)>,
    runs: HashMap<u64, RunControl>,
}

impl SchedulerState {
    /// Queues `run_id` behind the interactive runs, and behind the background ones too unless it gives its slot back.
    fn queue(&mut self, run_id: u64, background: bool, resumed: bool) {
        let at = if background && !resumed { self.queued.len() } else { self.queued.iter().position(|(_, waiting)| *waiting).unwrap_or(self.queued.len()) };
        self.queued.insert(at, (run_id, background));
    }
}

impl LlmScheduler {
    #[must_use]
    pub fn new(max_parallel: u32, queue_size: u32) -> Self {
        Self {
            inner: Arc::new(SchedulerInner {
                max_parallel: max_parallel as usize,
                queue_size: queue_size as usize,
                next_run_id: AtomicU64::new(1),
                state: Mutex::new(SchedulerState::default()),
                wake: Condvar::new(),
            }),
        }
    }

    pub fn schedule(&self, owner: String, background: bool) -> Result<ScheduledRun, LlmError> {
        let run_id = self.inner.next_run_id.fetch_add(1, Ordering::Relaxed);
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| LlmError::Runtime("LLM scheduler lock poisoned".to_owned()))?;

        let active = if state.active < self.inner.max_parallel && state.queued.is_empty() && (!background || state.interactive == 0) {
            state.active += 1;
            state.interactive += usize::from(!background);
            true
        } else {
            if state.queued.len() >= self.inner.queue_size {
                return Err(LlmError::Busy(format!(
                    "LLM queue is full (maxParallel={}, queueSize={})",
                    self.inner.max_parallel, self.inner.queue_size
                )));
            }
            state.queue(run_id, background, false);
            false
        };
        state.runs.insert(
            run_id,
            RunControl {
                owner,
                cancelled: Arc::clone(&cancelled),
            },
        );
        drop(state);

        Ok(ScheduledRun {
            inner: Arc::clone(&self.inner),
            run_id,
            cancelled,
            active,
            queued: !active,
            background,
        })
    }

    #[must_use]
    pub fn cancel(&self, run_id: u64, owner: &str) -> bool {
        let cancelled = self.inner.state.lock().ok().and_then(|state| {
            state
                .runs
                .get(&run_id)
                .filter(|run| run.owner == owner)
                .map(|run| Arc::clone(&run.cancelled))
        });
        if let Some(cancelled) = cancelled {
            cancelled.store(true, Ordering::Relaxed);
            self.inner.wake.notify_all();
            true
        } else {
            false
        }
    }

    #[must_use]
    pub fn active_requests(&self) -> usize {
        self.inner.state.lock().map_or(0, |state| state.active)
    }

    #[must_use]
    pub fn queued_requests(&self) -> usize {
        self.inner
            .state
            .lock()
            .map_or(0, |state| state.queued.len())
    }

    #[must_use]
    pub fn max_parallel(&self) -> u32 {
        self.inner.max_parallel as u32
    }

    #[must_use]
    pub fn queue_size(&self) -> u32 {
        self.inner.queue_size as u32
    }
}

#[derive(Debug)]
struct RunControl {
    owner: String,
    cancelled: Arc<AtomicBool>,
}

#[derive(Debug)]
pub struct ScheduledRun {
    inner: Arc<SchedulerInner>,
    pub(crate) run_id: u64,
    cancelled: Arc<AtomicBool>,
    active: bool,
    queued: bool,
    background: bool,
}

impl ScheduledRun {
    /// A background run gives its slot back while an interactive one runs or waits, and takes it again after them (its
    /// context kept meanwhile). Returns `false` if it was cancelled while waiting.
    pub fn yield_to_interactive(&mut self) -> Result<bool, LlmError> {
        if !self.background || !self.active { return Ok(!self.is_cancelled()); }
        {
            let mut state = self.inner.state.lock().map_err(|_| LlmError::Runtime("LLM scheduler lock poisoned".to_owned()))?;
            if state.interactive == 0 && !state.queued.iter().any(|(_, background)| !background) { return Ok(!self.is_cancelled()); }
            state.active = state.active.saturating_sub(1);
            state.queue(self.run_id, true, true);
            (self.active, self.queued) = (false, true);
            self.inner.wake.notify_all();
        }
        self.wait_until_active()
    }


    #[must_use]
    pub const fn initial_state(&self) -> &'static str {
        if self.active {
            "running"
        } else {
            "queued"
        }
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    /// Wait until this run owns one execution slot.
    ///
    /// Returns `false` if the run was cancelled while queued.
    pub fn wait_until_active(&mut self) -> Result<bool, LlmError> {
        if self.active {
            return Ok(!self.is_cancelled());
        }

        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| LlmError::Runtime("LLM scheduler lock poisoned".to_owned()))?;
        loop {
            if self.is_cancelled() {
                if self.queued {
                    remove_queued(&mut state.queued, self.run_id);
                    self.queued = false;
                }
                self.inner.wake.notify_all();
                return Ok(false);
            }

            let is_front = state.queued.front().map(|(run_id, _)| *run_id) == Some(self.run_id);
            if is_front && state.active < self.inner.max_parallel && (!self.background || state.interactive == 0) {
                let popped = state.queued.pop_front();
                debug_assert_eq!(popped.map(|(run_id, _)| run_id), Some(self.run_id));
                state.active += 1;
                state.interactive += usize::from(!self.background);
                self.active = true;
                self.queued = false;
                self.inner.wake.notify_all();
                return Ok(true);
            }

            state = self
                .inner
                .wake
                .wait(state)
                .map_err(|_| LlmError::Runtime("LLM scheduler lock poisoned".to_owned()))?;
        }
    }
}

impl Drop for ScheduledRun {
    fn drop(&mut self) {
        let Ok(mut state) = self.inner.state.lock() else {
            return;
        };
        if self.active {
            state.active = state.active.saturating_sub(1);
            state.interactive = state.interactive.saturating_sub(usize::from(!self.background));
            self.active = false;
        }
        if self.queued {
            remove_queued(&mut state.queued, self.run_id);
            self.queued = false;
        }
        state.runs.remove(&self.run_id);
        self.inner.wake.notify_all();
    }
}

fn remove_queued(queue: &mut VecDeque<(u64, bool)>, run_id: u64) {
    if let Some(index) = queue.iter().position(|(candidate, _)| *candidate == run_id) {
        queue.remove(index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn queue_is_bounded() { let scheduler = LlmScheduler::new(1, 1); let _active = scheduler.schedule("a".to_owned(), false).unwrap(); let _queued = scheduler.schedule("a".to_owned(), false).unwrap(); assert!(matches!( scheduler.schedule("a".to_owned(), false), Err(LlmError::Busy(_)) )); }
    #[test] fn an_interactive_run_goes_before_the_background_ones_and_takes_the_slot_of_a_running_one() { let scheduler = LlmScheduler::new(1, 4); let mut running = scheduler.schedule("sushi".to_owned(), true).unwrap(); let _later = scheduler.schedule("sushi".to_owned(), true).unwrap(); let mut ask = scheduler.schedule("ask".to_owned(), false).unwrap(); assert_eq!(scheduler.inner.state.lock().unwrap().queued.front().map(|(run_id, _)| *run_id), Some(ask.run_id)); let resumed = std::thread::spawn(move || { let resumed = running.yield_to_interactive().unwrap(); (resumed, running.active) }); assert!(ask.wait_until_active().unwrap()); drop(ask); assert_eq!(resumed.join().unwrap(), (true, true)); }
    #[test] fn a_background_run_waits_while_an_interactive_one_runs_even_with_free_slots() { let scheduler = LlmScheduler::new(4, 4); let mut running = scheduler.schedule("sushi".to_owned(), true).unwrap(); let ask = scheduler.schedule("ask".to_owned(), false).unwrap(); assert_eq!((ask.initial_state(), scheduler.schedule("sushi".to_owned(), true).unwrap().initial_state()), ("running", "queued")); let resumed = std::thread::spawn(move || running.yield_to_interactive().unwrap()); std::thread::sleep(std::time::Duration::from_millis(50)); assert!(!resumed.is_finished()); drop(ask); assert!(resumed.join().unwrap()); }
    #[test] fn cancelling_unknown_run_is_false() { let scheduler = LlmScheduler::new(1, 1); assert!(!scheduler.cancel(42, "a")); }
    #[test] fn cancellation_is_scoped_to_owner() { let scheduler = LlmScheduler::new(1, 1); let run = scheduler.schedule("owner-a".to_owned(), false).unwrap(); assert!(!scheduler.cancel(run.run_id, "owner-b")); assert!(scheduler.cancel(run.run_id, "owner-a")); }
}
