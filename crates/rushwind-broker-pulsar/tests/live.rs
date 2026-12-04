//! Live Pulsar round trip for the engine the logging pulsar sink
//! rides. Needs a reachable broker; run with:
//!
//! ```text
//! LIVE_PULSAR=pulsar://127.0.0.1:16650 cargo test -p rushwind-broker-pulsar \
//!     --test live -- --ignored --nocapture
//! ```

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use rushwind_broker::{Broker, Event, Handler, Message};
use rushwind_broker_pulsar::PulsarBroker;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Pulsar (LIVE_PULSAR)"]
async fn publish_subscribe_round_trip_partition_key_and_payloads() {
    let Ok(addr) = std::env::var("LIVE_PULSAR") else {
        return;
    };
    let nanos = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let topic = format!("persistent://public/default/rushwind-live-{nanos}");
    let broker = Arc::new(PulsarBroker::connect(&addr).await.expect("connect"));

    let received = Arc::new(Mutex::new(Vec::new()));
    let handler: Handler = {
        let received = Arc::clone(&received);
        Arc::new(move |event: Event| {
            let received = Arc::clone(&received);
            Box::pin(async move {
                received
                    .lock()
                    .expect("collector lock")
                    .push(event.message().clone());
                Ok(())
            })
        })
    };
    let mut subscriber = broker.subscribe(&topic, handler).await.expect("subscribe");

    for index in 0..3u32 {
        let mut message = Message::from_payload(format!("live-{index}").into_bytes());
        message.key = format!("rid-{index}");
        broker.publish(&topic, message).await.expect("publish");
    }

    let deadline = Instant::now() + Duration::from_secs(90);
    let delivered = loop {
        let snapshot = received.lock().expect("collector lock").clone();
        if snapshot.len() >= 3 {
            break snapshot;
        }
        if Instant::now() > deadline {
            panic!("only {} of 3 deliveries arrived", snapshot.len());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let mut keys: Vec<String> = delivered.iter().map(|m| m.key.clone()).collect();
    keys.sort();
    assert_eq!(keys, vec!["rid-0", "rid-1", "rid-2"]);
    for message in &delivered {
        assert!(
            message.payload.starts_with(b"live-"),
            "{:?}",
            message.payload
        );
    }

    subscriber.unsubscribe().await.expect("unsubscribe");
    broker.disconnect().await.expect("disconnect");
}
