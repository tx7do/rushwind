//! Cooperative shutdown signalling.

use tokio_util::sync::CancellationToken;

/// A cloneable, one-way "please stop" signal shared between the orchestrator
/// and one server.
///
/// The orchestrator owns the source; every server receives a clone and is
/// expected to race [`StopSignal::wait`] against its own work, returning
/// `Err(ServerError::Cancelled)` as soon as the signal fires. Signalling is
/// idempotent — repeated calls have no additional effect.
///
/// This is a thin wrapper around `tokio_util::sync::CancellationToken` so the
/// contract surface stays behind a RushWind type, independent of any
/// particular primitive.
#[derive(Clone, Default)]
pub struct StopSignal {
    inner: CancellationToken,
}

impl StopSignal {
    /// Creates a new, un-signalled stop signal.
    pub fn new() -> Self {
        Self {
            inner: CancellationToken::new(),
        }
    }

    /// Fires the signal. Idempotent; wakes every current and future waiter.
    pub fn signal(&self) {
        self.inner.cancel();
    }

    /// Returns `true` once the signal has fired.
    pub fn is_signalled(&self) -> bool {
        self.inner.is_cancelled()
    }

    /// Resolves once the signal has fired. A server awaiting this should
    /// promptly return `Err(ServerError::Cancelled)`.
    pub async fn wait(&self) {
        self.inner.cancelled().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_new_signal_is_not_signalled() {
        assert!(!StopSignal::new().is_signalled());
        assert!(!StopSignal::default().is_signalled());
    }

    #[test]
    fn signalling_is_observed_by_the_signal_and_its_clones() {
        let signal = StopSignal::new();
        let clone = signal.clone();
        signal.signal();
        assert!(signal.is_signalled());
        assert!(clone.is_signalled());
    }

    #[test]
    fn signalling_is_idempotent() {
        let signal = StopSignal::new();
        signal.signal();
        signal.signal();
        assert!(signal.is_signalled());
    }

    #[tokio::test]
    async fn wait_resolves_once_the_signal_fires() {
        let signal = StopSignal::new();
        let waiter = signal.clone();
        let task = tokio::spawn(async move { waiter.wait().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!task.is_finished(), "wait must block before the signal");
        signal.signal();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("wait resolves")
            .expect("join");
    }

    #[tokio::test]
    async fn wait_resolves_immediately_on_an_already_fired_signal() {
        let signal = StopSignal::new();
        signal.signal();
        tokio::time::timeout(Duration::from_secs(1), signal.wait())
            .await
            .expect("an already-fired signal never blocks");
    }
}
