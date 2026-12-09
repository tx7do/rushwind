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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs()
    }

    /// A slot stamped within the window swallows the diagnostic: the
    /// compare-exchange cannot win, and the slot keeps its old stamp.
    #[test]
    fn a_fresh_slot_stays_quiet_and_keeps_its_stamp() {
        let now = now_secs();
        let slot = AtomicU64::new(now);
        warn_throttled(&slot, "sink", "dropped");
        assert_eq!(slot.load(Ordering::Relaxed), now);
    }

    #[test]
    fn a_slot_just_inside_the_window_stays_quiet() {
        let slot = AtomicU64::new(now_secs() - 59);
        let before = slot.load(Ordering::Relaxed);
        warn_throttled(&slot, "sink", "dropped");
        assert_eq!(slot.load(Ordering::Relaxed), before);
    }

    /// A slot at or past the window advances to now — the next minute is
    /// quiet again.
    #[test]
    fn an_aged_slot_advances_past_the_window() {
        let slot = AtomicU64::new(now_secs() - 60);
        let before = slot.load(Ordering::Relaxed);
        warn_throttled(&slot, "sink", "dropped");
        let after = slot.load(Ordering::Relaxed);
        assert!(after >= before + 60, "{before} -> {after}");
    }

    /// A virgin slot (0) always emits.
    #[test]
    fn a_virgin_slot_emits() {
        let slot = AtomicU64::new(0);
        warn_throttled(&slot, "sink", "dropped");
        assert!(slot.load(Ordering::Relaxed) > 0);
    }

    #[tokio::test]
    async fn stop_signals_and_joins_the_writer() {
        let (stop, mut rx) = watch::channel(false);
        let join = tokio::spawn(async move {
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        });
        TaskHandle::new(stop, join).stop().await;
    }

    /// A writer that already exited is still joined without a warning.
    #[tokio::test]
    async fn stop_joins_an_already_finished_writer() {
        let (stop, _rx) = watch::channel(false);
        TaskHandle::new(stop, tokio::spawn(async {})).stop().await;
    }
}
