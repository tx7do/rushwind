//! The Kafka sink plugin: JSON records published to a topic through
//! the `rushwind-broker-kafka` engine. The record's request id (when
//! present) doubles as the Kafka partition key, so one request's log
//! lines land on one partition in order.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_broker::{Broker, Message};
use rushwind_broker_kafka::KafkaBroker;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use serde::Deserialize;
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    /// Comma-separated `host:port` bootstrap list.
    endpoint: String,
    /// The destination topic (a concrete name, no whitespace).
    topic: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    /// The connect/publish budget; a timed-out publish counts as a
    /// failed attempt.
    #[serde(default = "default_timeout", deserialize_with = "de_duration")]
    timeout: Duration,
}

/// The Kafka plugin (`kind: kafka`).
pub struct KafkaPlugin;

impl LogPlugin for KafkaPlugin {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        let addrs = parse_addrs(&settings.endpoint)?;
        if addrs.is_empty() {
            return Err("endpoint carries no host:port bootstrap".to_owned());
        }
        validate_topic(&settings.topic)?;
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.timeout.is_zero() {
            return Err("timeout must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "kafka", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(KafkaHandle {
                receiver: Some(receiver),
                broker: None,
                task: None,
                settings,
            })),
        })
    }
}

struct KafkaHandle {
    receiver: Option<QueueReceiver>,
    broker: Option<Arc<KafkaBroker>>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for KafkaHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let addrs = parse_addrs(&self.settings.endpoint)?;
        let broker = Arc::new(KafkaBroker::new(addrs));
        tokio::time::timeout(self.settings.timeout, broker.connect())
            .await
            .map_err(|_| "connect: timed out".to_owned())?
            .map_err(|error| format!("connect: {error}"))?;
        self.broker = Some(Arc::clone(&broker));

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "kafka sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(broker, receiver, stop_rx, settings));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
        if let Some(broker) = &self.broker {
            let _ = broker.disconnect().await;
        }
    }
}

async fn run(
    broker: Arc<KafkaBroker>,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => publish_with_retry(&broker, &settings, &record).await,
            },
        }
    }
    while let Ok(record) = receiver.try_recv() {
        publish_with_retry(&broker, &settings, &record).await;
    }
}

async fn publish_with_retry(broker: &KafkaBroker, settings: &Settings, record: &LogRecord) {
    let payload = serde_json::to_vec(record).unwrap_or_else(|_| record.message.as_bytes().to_vec());
    let mut last_error = String::new();
    for attempt in 0..2 {
        let mut message = Message::from_payload(payload.clone());
        // One request's records share a partition key, keeping their
        // relative order inside one partition.
        message.key = record.request_id().unwrap_or_default().to_owned();
        let topic = settings.topic.as_str();
        match tokio::time::timeout(settings.timeout, broker.publish(topic, message)).await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => last_error = error.to_string(),
            Err(_) => last_error = "timed out".to_owned(),
        }
        // The engine only reports NotConnected after an explicit
        // disconnect; a failed publish usually means the cluster or the
        // metadata view dropped, so re-prove connectivity before the
        // retry (connect is a no-op while the metadata view is live).
        let _ = tokio::time::timeout(settings.timeout, broker.connect()).await;
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    warn_throttled(
        &LAST_WARN,
        "kafka sink",
        &format!("publish to {} failed: {last_error}", settings.topic),
    );
}

fn parse_addrs(endpoint: &str) -> Result<Vec<String>, String> {
    let addrs: Vec<String> = endpoint
        .split(',')
        .map(str::trim)
        .filter(|addr| !addr.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if addrs
        .iter()
        .any(|addr| addr.contains(char::is_whitespace) || !addr.contains(':'))
    {
        return Err(format!(
            "endpoint addresses must be `host:port`, got `{endpoint}`"
        ));
    }
    Ok(addrs)
}

fn validate_topic(topic: &str) -> Result<(), String> {
    if topic.is_empty() || topic.contains(char::is_whitespace) {
        return Err("topic must be a non-empty name without whitespace".to_owned());
    }
    Ok(())
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_timeout() -> Duration {
    Duration::from_secs(5)
}

/// Registers the kafka plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(KafkaPlugin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_kafka_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["kafka"]);
    }

    #[test]
    fn endpoint_parses_a_bootstrap_list() {
        assert_eq!(
            parse_addrs("b1:9092, b2:9092").expect("addrs"),
            vec!["b1:9092".to_owned(), "b2:9092".to_owned()]
        );
        assert!(parse_addrs("b1:9092,localhost").is_err());
        assert!(parse_addrs("  ").expect("trimmed").is_empty());
    }

    #[test]
    fn topic_validation_rejects_empty_and_spaced_names() {
        assert!(validate_topic("rushwind.logs").is_ok());
        assert!(validate_topic("").is_err());
        assert!(validate_topic("rushwind logs").is_err());
    }

    #[test]
    fn record_serializes_with_the_request_id_intact() {
        let record = LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: serde_json::Map::from_iter([(
                "http.request_id".to_owned(),
                serde_json::Value::String("rid-7".to_owned()),
            )]),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        };
        let value: serde_json::Value = serde_json::to_value(&record).expect("json");
        assert_eq!(value["level"], "WARN");
        assert_eq!(value["message"], "hello");
        assert_eq!(record.request_id(), Some("rid-7"));
    }
}
