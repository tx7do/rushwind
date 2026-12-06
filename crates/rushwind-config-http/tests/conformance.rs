//! HTTP source conformance against an in-process server — no external
//! dependency needed, the engine speaks plain HTTP.

#![cfg(test)]

use std::time::Duration;

use rushwind_config::Source;
use rushwind_config_http::{HttpOptions, HttpSource};

/// A minimal HTTP server answering GET /config with a canned body.
async fn spawn_server(body: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind works");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buffer = [0u8; 512];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn load_reads_the_url_body() {
    let url = spawn_server("db-password").await;
    let source = HttpSource::new(HttpOptions {
        url: format!("{url}/config"),
        ..HttpOptions::default()
    })
    .expect("url valid");

    let value = source.load("").await.expect("load must succeed");
    assert_eq!(value, Some(b"db-password".to_vec()));
}

/// A zero request timeout is a hard deadline that fires before the
/// first byte — it must be raised, not obeyed.
#[tokio::test]
async fn a_zero_request_timeout_still_loads() {
    let url = spawn_server("db-password").await;
    let source = HttpSource::new(HttpOptions {
        url: format!("{url}/config"),
        request_timeout: Duration::ZERO,
        ..HttpOptions::default()
    })
    .expect("url valid");

    let value = source.load("").await.expect("load must succeed");
    assert_eq!(value, Some(b"db-password".to_vec()));
}

/// An empty key with no configured default fails the load — the
/// "url invalid" guard at the call site.
#[tokio::test]
async fn missing_url_fails_the_engine() {
    let result = HttpSource::new(HttpOptions::default());
    assert!(result.is_err(), "no default url must fail construction");
}

/// The poll watch pushes the body when it changes; the second poll
/// with an unchanged body does not re-push.
#[tokio::test]
async fn watch_pushes_changed_values() {
    let url = spawn_server("cache-value").await;
    let source = HttpSource::new(HttpOptions {
        url: format!("{url}/config"),
        poll_interval: Duration::from_millis(100),
        ..HttpOptions::default()
    })
    .expect("url valid");

    let mut stream = source.watch_value("").await.expect("watch must succeed");

    // The first poll tick pushes the current body.
    let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("first push arrives")
        .expect("stream open");
    assert_eq!(first, b"cache-value".to_vec());

    // The second tick with an unchanged body does not re-push; the
    // next push only happens after the body changes (longer than this
    // test waits).
    let unchanged = tokio::time::timeout(Duration::from_secs(2), stream.next()).await;
    assert!(
        unchanged.is_err(),
        "an unchanged body must not re-push within the window"
    );
}

/// The signal face is the value face with the values dropped: a tick
/// per change, and no tick while the body holds still.
#[tokio::test]
async fn the_signal_watch_ticks_on_change_only() {
    let url = spawn_server("cache-value").await;
    let source = HttpSource::new(HttpOptions {
        url: format!("{url}/config"),
        poll_interval: Duration::from_millis(100),
        ..HttpOptions::default()
    })
    .expect("url valid");

    let mut stream = source.watch("").await.expect("watch must succeed");
    tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("first tick arrives")
        .expect("stream open");
    let unchanged = tokio::time::timeout(Duration::from_secs(2), stream.next()).await;
    assert!(unchanged.is_err(), "an unchanged body must not tick");
}

/// A zero poll cadence is refused at construction instead of spinning.
#[tokio::test]
async fn a_zero_poll_interval_is_refused() {
    let result = HttpSource::new(HttpOptions {
        url: "http://127.0.0.1:1/config".to_string(),
        poll_interval: Duration::ZERO,
        ..HttpOptions::default()
    });
    let err = match result {
        Ok(_) => panic!("zero cadence must refuse"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("poll_interval"));
}

/// A server whose answers can be switched between "failing" and
/// "serving" from the test, so the poll loop sees an outage and then a
/// recovery.
async fn spawn_flaky_server() -> (String, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let healthy = std::sync::Arc::new(AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&healthy);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind works");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let healthy = std::sync::Arc::clone(&flag);
            tokio::spawn(async move {
                let mut buffer = [0u8; 512];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await;
                let response = if healthy.load(Ordering::SeqCst) {
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nfresh"
                        .to_string()
                } else {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndown"
                        .to_string()
                };
                let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), healthy)
}

/// An outage must not kill the watch: the loop keeps polling, and the
/// value is delivered once the endpoint recovers — the caller never
/// re-subscribes.
#[tokio::test]
async fn the_watch_survives_an_outage() {
    use std::sync::atomic::Ordering;
    let (url, healthy) = spawn_flaky_server().await;
    let source = HttpSource::new(HttpOptions {
        url: format!("{url}/config"),
        poll_interval: Duration::from_millis(50),
        ..HttpOptions::default()
    })
    .expect("url valid");

    let mut stream = source.watch_value("").await.expect("watch must succeed");
    // Nothing is pushed while the server is failing.
    let early = tokio::time::timeout(Duration::from_millis(200), stream.next()).await;
    assert!(early.is_err(), "a failing endpoint must not push");

    // The endpoint comes back: the next tick delivers the value.
    healthy.store(true, Ordering::SeqCst);
    let value = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the watch must still be running")
        .expect("the stream must stay open");
    assert_eq!(value, b"fresh".to_vec());
}
