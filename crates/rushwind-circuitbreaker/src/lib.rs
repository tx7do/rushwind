//! Circuit-breaker contract for RushWind: an algorithm-agnostic
//! [`CircuitBreaker`] interface. Concrete implementations (Vegas,
//! Hystrix, SRE, ...) live in `rushwind-circuitbreaker-*` crates and
//! implement this trait so business code depends only on the contract.
//!
//! # The Mark protocol
//!
//! [`CircuitBreaker::allow`] gates the request; when it succeeds the
//! caller **must** call exactly one of
//! [`CircuitBreaker::mark_success`] / [`CircuitBreaker::mark_failure`]
//! when the request completes — the engines count those outcomes.
//! [`execute`] wraps the protocol: it rejects with
//! [`ExecuteError::CircuitOpen`] before invoking the closure, then
//! marks success/failure from the closure's result.
//!
//! # Engines
//!
//! - `rushwind-circuitbreaker-vegas` — latency-inflation detection
//!   (TCP Vegas style).
//! - `rushwind-circuitbreaker-hystrix` — error-rate threshold with a
//!   half-open trial window (Netflix Hystrix style).
//! - `rushwind-circuitbreaker-sres` — Google-SRE probabilistic
//!   acceptance.
//!
//! Sentinel is deferred: no maintained Rust SDK exists to build on, while
//! build an engine on.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::future::Future;
use std::pin::Pin;

/// Future type used across the circuit-breaker contract.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The internal state of a circuit breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum State {
    /// The circuit is healthy; all requests flow. The default state.
    #[default]
    Closed,
    /// The circuit tripped; requests are rejected immediately.
    Open,
    /// The circuit is testing recovery with a limited number of trial
    /// requests.
    HalfOpen,
}

impl State {
    /// The readable string form of a state.
    pub fn as_str(&self) -> &'static str {
        match self {
            State::Closed => "closed",
            State::Open => "open",
            State::HalfOpen => "half-open",
        }
    }
}

/// Errors surfaced by circuit breakers.
#[derive(Debug)]
#[non_exhaustive]
pub enum CircuitError {
    /// The circuit is open — the request was rejected.
    Open,
    /// The engine could not complete the operation.
    Failed(String),
}

impl std::fmt::Display for CircuitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Open => write!(f, "circuitbreaker: circuit is open"),
            Self::Failed(msg) => write!(f, "circuitbreaker operation failed: {msg}"),
        }
    }
}

impl std::error::Error for CircuitError {}

/// The core circuit-breaking contract.
/// Engines must be callable through shared references (`&self`) and
/// safe for concurrent use.
pub trait CircuitBreaker: Send + Sync {
    /// Checks whether a new request is permitted. `Err(Open)` when the
    /// circuit rejects — the caller must not then call the mark
    /// methods.
    fn allow(&self) -> std::result::Result<(), CircuitError>;

    /// Records a successful request outcome. Must be called exactly
    /// once after a successful [`CircuitBreaker::allow`].
    fn mark_success(&self);

    /// Records a failed request outcome. Must be called exactly once
    /// after a successful [`CircuitBreaker::allow`].
    fn mark_failure(&self);

    /// The current circuit-breaker state.
    fn state(&self) -> State;

    /// Releases any resources held by the breaker. A closed breaker
    /// rejects everything.
    fn close(&self);
}

/// The error of [`execute`]: the circuit rejected, or the wrapped
/// closure failed.
#[derive(Debug)]
pub enum ExecuteError<E> {
    /// The circuit rejected the request; the closure never ran.
    CircuitOpen,
    /// The closure ran and failed.
    Inner(E),
}

/// Convenience wrapper: allow, run the closure,
/// then mark success/failure from its result. When the circuit rejects,
/// the closure never runs and [`ExecuteError::CircuitOpen`] is
/// returned.
pub async fn execute<B, T, E, F, Fut>(breaker: &B, f: F) -> std::result::Result<T, ExecuteError<E>>
where
    B: CircuitBreaker + ?Sized,
    F: FnOnce() -> Fut,
    Fut: Future<Output = std::result::Result<T, E>>,
{
    breaker.allow().map_err(|_| ExecuteError::CircuitOpen)?;
    match f().await {
        Ok(value) => {
            breaker.mark_success();
            Ok(value)
        }
        Err(e) => {
            breaker.mark_failure();
            Err(ExecuteError::Inner(e))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
    use std::sync::Arc;

    use super::*;

    /// A breaker whose allow/mark calls are scripted and counted.
    struct Scripted {
        allow_open: bool,
        successes: AtomicU32,
        failures: AtomicU32,
        state: AtomicU8,
    }

    impl Scripted {
        fn new(allow_open: bool) -> Arc<Self> {
            Arc::new(Self {
                allow_open,
                successes: AtomicU32::new(0),
                failures: AtomicU32::new(0),
                state: AtomicU8::new(0),
            })
        }
    }

    impl CircuitBreaker for Scripted {
        fn allow(&self) -> std::result::Result<(), CircuitError> {
            if self.allow_open {
                Ok(())
            } else {
                Err(CircuitError::Open)
            }
        }

        fn mark_success(&self) {
            self.successes.fetch_add(1, Ordering::Relaxed);
        }

        fn mark_failure(&self) {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }

        fn state(&self) -> State {
            match self.state.load(Ordering::Relaxed) {
                1 => State::Open,
                2 => State::HalfOpen,
                _ => State::Closed,
            }
        }

        fn close(&self) {
            self.state.store(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn state_strings_are_the_wire_names() {
        assert_eq!(State::Closed.as_str(), "closed");
        assert_eq!(State::Open.as_str(), "open");
        assert_eq!(State::HalfOpen.as_str(), "half-open");
    }

    #[test]
    fn the_default_state_is_closed() {
        assert_eq!(State::default(), State::Closed);
    }

    #[test]
    fn the_error_variants_render_their_text() {
        assert_eq!(
            CircuitError::Open.to_string(),
            "circuitbreaker: circuit is open"
        );
        assert_eq!(
            CircuitError::Failed("boom".into()).to_string(),
            "circuitbreaker operation failed: boom"
        );
    }

    #[tokio::test]
    async fn a_successful_call_marks_success() {
        let breaker = Scripted::new(true);
        let out: std::result::Result<u32, ExecuteError<&str>> =
            execute(breaker.as_ref(), || async { Ok(7) }).await;
        assert_eq!(out.expect("ok"), 7);
        assert_eq!(breaker.successes.load(Ordering::Relaxed), 1);
        assert_eq!(breaker.failures.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_failed_call_marks_failure_and_returns_the_inner_error() {
        let breaker = Scripted::new(true);
        let out: std::result::Result<u32, ExecuteError<&str>> =
            execute(breaker.as_ref(), || async { Err("nope") }).await;
        assert!(matches!(out, Err(ExecuteError::Inner("nope"))));
        assert_eq!(breaker.failures.load(Ordering::Relaxed), 1);
        assert_eq!(breaker.successes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn an_open_circuit_never_runs_the_closure() {
        let breaker = Scripted::new(false);
        let out: std::result::Result<u32, ExecuteError<&str>> =
            execute(breaker.as_ref(), || async {
                panic!("closure must not run")
            })
            .await;
        assert!(matches!(out, Err(ExecuteError::CircuitOpen)));
        assert_eq!(breaker.successes.load(Ordering::Relaxed), 0);
        assert_eq!(breaker.failures.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn execute_accepts_an_unsized_breaker() {
        let breaker: Arc<dyn CircuitBreaker> = Scripted::new(true);
        let out: std::result::Result<u32, ExecuteError<&str>> =
            execute(breaker.as_ref(), || async { Ok(1) }).await;
        assert_eq!(out.expect("ok"), 1);
    }

    #[test]
    fn close_moves_the_breaker_to_open() {
        let breaker = Scripted::new(true);
        assert_eq!(breaker.state(), State::Closed);
        breaker.close();
        assert_eq!(breaker.state(), State::Open);
    }
}
