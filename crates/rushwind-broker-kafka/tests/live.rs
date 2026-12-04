//! Live Kafka round trip for the engine the logging kafka sink rides.
//! Needs a reachable broker; run with:
//!
//! ```text
//! LIVE_KAFKA=127.0.0.1:19092 cargo test -p rushwind-broker-kafka \
//!     --test live -- --ignored --nocapture
//! ```

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use rushwind_broker::{Broker, Event, Handler, Message};
use rushwind_broker_kafka::KafkaBroker;

fn unique_topic() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("rushwind-live-{nanos}")
}

fn collector(received: Arc<Mutex<Vec<Message>>>) -> Handler {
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
}

async fn wait_for(received: &Arc<Mutex<Vec<Message>>>, count: usize) -> Vec<Message> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let snapshot = received.lock().expect("collector lock").clone();
        if snapshot.len() >= count {
            return snapshot;
        }
        if Instant::now() > deadline {
            panic!("only {} of {count} deliveries arrived", snapshot.len());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live Kafka (LIVE_KAFKA)"]
async fn publish_subscribe_round_trip_keys_and_payloads() {
    let Ok(addrs) = std::env::var("LIVE_KAFKA") else {
        return;
    };
    let topic = unique_topic();
    let broker = Arc::new(KafkaBroker::new(
        addrs.split(',').map(str::trim).map(str::to_owned).collect(),
    ));
    broker.connect().await.expect("connect");

    let received = Arc::new(Mutex::new(Vec::new()));
    let mut subscriber = broker
        .subscribe(&topic, collector(Arc::clone(&received)))
        .await
        .expect("subscribe");

    for index in 0..3u32 {
        let mut message = Message::from_payload(format!("live-{index}").into_bytes());
        message.key = format!("rid-{index}");
        broker.publish(&topic, message).await.expect("publish");
    }

    let delivered = wait_for(&received, 3).await;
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
