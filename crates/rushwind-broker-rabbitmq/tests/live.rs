//! Live RabbitMQ round trip for the engine the logging amqp sink
//! rides. Needs a reachable broker; run with:
//!
//! ```text
//! LIVE_AMQP=amqp://guest:guest@127.0.0.1:15672 cargo test \
//!     -p rushwind-broker-rabbitmq --test live -- --ignored --nocapture
//! ```

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use rushwind_broker::{Broker, Event, Handler, Message};
use rushwind_broker_rabbitmq::RabbitmqBroker;

fn unique_key() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("rushwind-live-{nanos}")
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a live RabbitMQ (LIVE_AMQP)"]
async fn publish_subscribe_round_trip_routing_key_and_payloads() {
    let Ok(url) = std::env::var("LIVE_AMQP") else {
        return;
    };
    let key = unique_key();
    let broker = Arc::new(RabbitmqBroker::connect(&url).await.expect("connect"));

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
    let mut subscriber = broker.subscribe(&key, handler).await.expect("subscribe");

    for index in 0..3u32 {
        let message = Message::from_payload(format!("live-{index}").into_bytes());
        broker.publish(&key, message).await.expect("publish");
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let snapshot = received.lock().expect("collector lock").clone();
        if snapshot.len() >= 3 {
            for message in &snapshot {
                assert!(
                    message.payload.starts_with(b"live-"),
                    "{:?}",
                    message.payload
                );
            }
            break;
        }
        if Instant::now() > deadline {
            panic!("only {} of 3 deliveries arrived", snapshot.len());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    subscriber.unsubscribe().await.expect("unsubscribe");
    broker.disconnect().await.expect("disconnect");
}
