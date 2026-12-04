//! Live Kafka round trip for the engine the logging kafka sink rides.
//! Needs a reachable broker; run with:
//!
//! ```text
//! LIVE_KAFKA=127.0.0.1:19092 cargo test -p rushwind-broker-kafka \
//!     --test live -- --ignored --nocapture
//! ```

use std::collections::HashMap;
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

    // Log pipelines pre-create their topics; the engine does not
    // implicitly create one on subscribe.
    let brokers: Vec<samsa::prelude::BrokerAddress> = addrs
        .split(',')
        .map(|addr| {
            let (host, port) = addr.rsplit_once(':').expect("host:port");
            samsa::prelude::BrokerAddress {
                host: host.to_owned(),
                port: port.parse().expect("port"),
            }
        })
        .collect();
    let conn = samsa::prelude::TcpConnection::new_(brokers)
        .await
        .expect("conn");
    samsa::prelude::create_topics(
        conn,
        1,
        "rushwind-live",
        HashMap::from([(topic.as_str(), 1i32)]),
    )
    .await
    .expect("create topic");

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

#[tokio::test(flavor = "multi_thread")]
#[ignore = "diagnostic probe (LIVE_KAFKA)"]
async fn connect_stages_probe() {
    let Ok(addrs) = std::env::var("LIVE_KAFKA") else {
        return;
    };
    let started = Instant::now();
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", 19092))
        .await
        .expect("raw tokio connect");
    println!("raw tokio connect: {:?}", started.elapsed());
    drop(stream);

    let brokers: Vec<samsa::prelude::BrokerAddress> = addrs
        .split(',')
        .map(|addr| {
            let (host, port) = addr.rsplit_once(':').expect("host:port");
            samsa::prelude::BrokerAddress {
                host: host.to_owned(),
                port: port.parse().expect("port"),
            }
        })
        .collect();
    let started = Instant::now();
    let conn = samsa::prelude::TcpConnection::new_(brokers.clone())
        .await
        .expect("samsa conn");
    println!("samsa TcpConnection::new_: {:?}", started.elapsed());
    drop(conn);

    let started = Instant::now();
    let metadata = samsa::prelude::ClusterMetadata::<samsa::prelude::TcpConnection>::new(
        brokers,
        1,
        "probe".to_owned(),
        vec![],
    )
    .await
    .expect("cluster metadata");
    println!("ClusterMetadata::new: {:?}", started.elapsed());
    let partitions: usize = metadata.topics.iter().map(|t| t.partitions.len()).sum();
    println!(
        "brokers seen: {}, partition count: {}",
        metadata.brokers.len(),
        partitions
    );
}
