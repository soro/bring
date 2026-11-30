use std::fmt::Display;
use std::panic;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ScopedJoinHandle};
use std::time::{Duration, Instant};

pub struct Worker<'a> {
    name: &'static str,
    cancelled: &'a AtomicBool,
    deadline: Instant,
}

impl<'a> Worker<'a> {
    pub fn new(name: &'static str, cancelled: &'a AtomicBool) -> Self {
        Self {
            name,
            cancelled,
            deadline: Instant::now() + Duration::from_secs(60),
        }
    }

    /// Called after an unsuccessful operation. A peer panic ends this worker's loop.
    pub fn retry(&self, position: impl Display) -> bool {
        if self.cancelled.load(Ordering::Relaxed) {
            return false;
        }
        assert!(
            Instant::now() < self.deadline,
            "{} stalled at {position}",
            self.name
        );
        thread::yield_now();
        true
    }
}

impl Drop for Worker<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.cancelled.store(true, Ordering::Relaxed);
        }
    }
}

/// Propagate the worker's original assertion to the test thread.
pub fn join(worker: ScopedJoinHandle<'_, ()>) {
    if let Err(payload) = worker.join() {
        panic::resume_unwind(payload);
    }
}
