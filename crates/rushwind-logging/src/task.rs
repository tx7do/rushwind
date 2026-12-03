//! Shared writer-task plumbing: a stop/watch handle and rate-limited
//! stderr diagnostics. Sink plugins use these instead of duplicating
//! lifecycle or flooding the terminal.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::watch;

/// A spawned writer task with its shutdown channel.
pub struct TaskHandle {
    stop: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
}

impl TaskHandle {
    /// Wraps a spawned task and its stop sender.
    pub fn new(stop: watch::Sender<bool>, join: tokio::task::JoinHandle<()>) -> Self {
        Self { stop, join }
    }

    /// Signals the writer and waits up to two seconds for it to drain.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if tokio::time::timeout(Duration::from_secs(2), self.join)
            .await
            .is_err()
        {
            eprintln!("[rushwind.logging] sink writer did not stop within 2s");
        }
    }
}

/// Rate-limited stderr diagnostics: sink failures must never re-enter
/// the tracing pipeline (recursion) and must never storm the terminal.
pub fn warn_throttled(slot: &AtomicU64, component: &str, message: &str) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0);
    let last = slot.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 60
        && slot
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        eprintln!("[rushwind.logging] {component}: {message}");
    }
}
