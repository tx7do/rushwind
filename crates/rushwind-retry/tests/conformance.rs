//! Retry conformance: max attempts, backoff pacing, jitter bounds,
//! non-retryable short-circuit, and the total timeout.

#![cfg(test)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rushwind_retry::{Backoff, Jitter, Retrier, RetryError, RetryHint};

/// Attempts count includes the first: max_attempts 3 means one
/// initial call plus two retries, then MaxAttempts carries the last
/// error.
#[tokio::test]
async fn max_attempts_carries_last_error() {
    let retrier = Retrier::default().max_attempts(3);
    let calls = Arc::new(AtomicU32::new(0));
    let result: Result<(), _> = retrier
        .execute(
            |_| true,
            || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Err("transient".to_string()) }
            },
        )
        .await;
    match result {
        Err(rushwind_retry::RetryError::MaxAttempts(e)) => {
            assert_eq!(e, "transient");
            assert_eq!(calls.load(Ordering::SeqCst), 3);
        }
        other => panic!("expected MaxAttempts, got {other:?}"),
    }
}

/// A non-retryable error surfaces immediately without burning the
/// remaining attempts.
#[tokio::test]
async fn non_retryable_short_circuits() {
    let retrier = Retrier::default().max_attempts(5);
    let calls = Arc::new(AtomicU32::new(0));
    let result: Result<(), _> = retrier
        .execute(
            |e: &String| e == "transient",
            || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Err("permanent".to_string()) }
            },
        )
        .await;
    match result {
        Err(rushwind_retry::RetryError::MaxAttempts(e)) => {
            assert_eq!(e, "permanent");
            assert_eq!(calls.load(Ordering::SeqCst), 1, "no retries burned");
        }
        other => panic!("expected MaxAttempts, got {other:?}"),
    }
}

/// The success path: a failing closure that recovers on the second
/// attempt returns the value.
#[tokio::test]
async fn recovers_after_failures() {
    let retrier = Retrier::default().max_attempts(5);
    let attempts = Arc::new(AtomicU32::new(0));
    let attempts_for_closure = Arc::clone(&attempts);
    let result: Result<u32, _> = retrier
        .execute(
            |_| true,
            move || {
                let attempts = Arc::clone(&attempts_for_closure);
                async move {
                    let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if n < 3 {
                        Err("flaky".to_string())
                    } else {
                        Ok(n)
                    }
                }
            },
        )
        .await;
    assert_eq!(result.expect("must succeed"), 3);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

/// The total timeout bounds the retries even when attempts remain.
#[tokio::test]
async fn total_timeout_bounds_the_retries() {
    let retrier = Retrier::default()
        .max_attempts(10)
        .backoff(Backoff::Fixed(Duration::from_millis(100)))
        .max_total_wait(Duration::from_millis(250));
    let result: Result<(), _> = retrier
        .execute(|_| true, || async { Err("slow".to_string()) })
        .await;
    assert!(
        matches!(result, Err(rushwind_retry::RetryError::Timeout)),
        "the budget must expire before the attempts run out, got {result:?}"
    );
}

/// Full jitter stays within `[0, delay)`; equal jitter within
/// `[delay/2, delay)` — sampled over many draws.
#[test]
fn jitter_stays_in_bounds() {
    let delay = Duration::from_millis(1000);
    for _ in 0..100 {
        let full = Jitter::Full.apply(delay);
        assert!(full < delay, "full jitter must stay below the delay");
        let equal = Jitter::Equal.apply(delay);
        assert!(
            equal >= Duration::from_millis(500) && equal < delay,
            "equal jitter must land in [delay/2, delay), got {equal:?}"
        );
    }
}

/// A hint longer than the configured backoff wins: the retry waits the
/// hinted delay.
#[tokio::test]
async fn a_retry_after_hint_lengthens_the_wait() {
    let retrier = Retrier::default()
        .max_attempts(2)
        .backoff(Backoff::Fixed(Duration::from_millis(10)));
    let started = std::time::Instant::now();
    let result: Result<(), RetryError<&str>> = retrier
        .execute_with_hint(
            |_: &&str| RetryHint::RetryAfter(Duration::from_millis(120)),
            || async { Err("slow down") },
        )
        .await;
    assert!(result.is_err());
    assert!(
        started.elapsed() >= Duration::from_millis(120),
        "waited {:?}",
        started.elapsed()
    );
}

/// A hint shorter than the configured backoff does not shorten the
/// wait — the hint is a floor, not a licence to hammer.
#[tokio::test]
async fn a_short_hint_does_not_undercut_the_backoff() {
    let retrier = Retrier::default()
        .max_attempts(2)
        .backoff(Backoff::Fixed(Duration::from_millis(120)));
    let started = std::time::Instant::now();
    let result: Result<(), RetryError<&str>> = retrier
        .execute_with_hint(
            |_: &&str| RetryHint::RetryAfter(Duration::from_millis(5)),
            || async { Err("soon") },
        )
        .await;
    assert!(result.is_err());
    assert!(
        started.elapsed() >= Duration::from_millis(120),
        "waited {:?}",
        started.elapsed()
    );
}

/// `GiveUp` short-circuits like a rejected predicate.
#[tokio::test]
async fn give_up_surfaces_the_error_at_once() {
    let retrier = Retrier::default()
        .max_attempts(5)
        .backoff(Backoff::Fixed(Duration::from_millis(10)));
    let calls = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&calls);
    let result: Result<(), RetryError<&str>> = retrier
        .execute_with_hint(
            |_: &&str| RetryHint::GiveUp,
            move || {
                let counted = Arc::clone(&counted);
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Err("fatal")
                }
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// A hint charges the total-timeout budget exactly like a computed
/// delay: a hint longer than what is left ends the run as `Timeout`.
#[tokio::test]
async fn a_hint_is_charged_against_the_total_budget() {
    let retrier = Retrier::default()
        .max_attempts(3)
        .backoff(Backoff::Fixed(Duration::from_millis(10)))
        .max_total_wait(Duration::from_millis(80));
    let result: Result<(), RetryError<&str>> = retrier
        .execute_with_hint(
            |_: &&str| RetryHint::RetryAfter(Duration::from_secs(1)),
            || async { Err("later") },
        )
        .await;
    assert!(matches!(result, Err(RetryError::Timeout)));
}

/// `Retry` behaves exactly like the plain predicate's accept path.
#[tokio::test]
async fn a_retry_hint_keeps_the_configured_backoff() {
    let retrier = Retrier::default()
        .max_attempts(3)
        .backoff(Backoff::Fixed(Duration::from_millis(5)));
    let calls = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&calls);
    let result: Result<(), RetryError<&str>> = retrier
        .execute_with_hint(
            |_: &&str| RetryHint::Retry,
            move || {
                let counted = Arc::clone(&counted);
                async move {
                    if counted.fetch_add(1, Ordering::SeqCst) < 2 {
                        Err("again")
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await;
    assert!(result.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

/// A sub-millisecond exponential backoff still waits: computing in
/// milliseconds truncated `initial` and `max` to zero and collapsed
/// the whole schedule.
#[tokio::test]
async fn a_sub_millisecond_backoff_still_waits() {
    let retrier = Retrier::default()
        .max_attempts(3)
        .backoff(Backoff::Exponential {
            initial: Duration::from_micros(300),
            factor: 2.0,
            max: Duration::from_micros(900),
        });
    let started = std::time::Instant::now();
    let result: Result<(), RetryError<&str>> = retrier
        .execute(|_: &&str| true, || async { Err("again") })
        .await;
    assert!(result.is_err());
    // 300µs then 600µs, both under the cap.
    assert!(
        started.elapsed() >= Duration::from_micros(900),
        "waited {:?}",
        started.elapsed()
    );
}

/// Full jitter over a sub-millisecond delay still returns a non-zero
/// wait most of the time rather than rounding everything to zero.
#[test]
fn full_jitter_survives_sub_millisecond_delays() {
    let delay = Duration::from_micros(800);
    let mut non_zero = 0;
    for _ in 0..64 {
        if !Jitter::Full.apply(delay).is_zero() {
            non_zero += 1;
        }
    }
    assert!(non_zero > 48, "only {non_zero}/64 non-zero");
}

/// Equal jitter keeps its floor: at least half the delay, always.
#[test]
fn equal_jitter_keeps_its_floor() {
    let delay = Duration::from_micros(800);
    for _ in 0..64 {
        let applied = Jitter::Equal.apply(delay);
        assert!(
            applied >= Duration::from_micros(400) && applied < delay,
            "{applied:?}"
        );
    }
}
