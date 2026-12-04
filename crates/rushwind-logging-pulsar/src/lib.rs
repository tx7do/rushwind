//! The Pulsar sink plugin: JSON records published to a topic through
//! the `rushwind-broker-pulsar` engine. The record's request id (when
//! present) doubles as the partition key, so one request's log lines
//! land on one partition in order.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_broker::{Broker, Message};
use rushwind_broker_pulsar::PulsarBroker;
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
    /// The Pulsar service URL (`pulsar://` or `pulsar+ssl://`).
    endpoint: String,
    /// The destination topic (a concrete `persistent://…/…` or
    /// `tenant/namespace/topic` name).
    topic: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    /// The connect/publish budget; a timed-out publish counts as a
    /// failed attempt.
    #[serde(default = "default_timeout", deserialize_with = "de_duration")]
    timeout: Duration,
}

/// The Pulsar plugin (`kind: pulsar`).
pub struct PulsarPlugin;

impl LogPlugin for PulsarPlugin {
    fn kind(&self) -> &'static str {
        "pulsar"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        validate_endpoint(&settings.endpoint)?;
        validate_topic(&settings.topic)?;
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.timeout.is_zero() {
            return Err("timeout must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "pulsar", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(PulsarHandle {
                receiver: Some(receiver),
                broker: None,
                task: None,
                settings,
            })),
        })
    }
}

struct PulsarHandle {
    receiver: Option<QueueReceiver>,
    broker: Option<Arc<PulsarBroker>>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for PulsarHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let broker = Arc::new(
            tokio::time::timeout(
                self.settings.timeout,
                PulsarBroker::connect(&self.settings.endpoint),
            )
            .await
            .map_err(|_| "connect: timed out".to_owned())?
            .map_err(|error| format!("connect: {error}"))?,
        );
        self.broker = Some(Arc::clone(&broker));

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "pulsar sink started twice".to_owned())?;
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
    broker: Arc<PulsarBroker>,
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

async fn publish_with_retry(broker: &PulsarBroker, settings: &Settings, record: &LogRecord) {
    let payload = serde_json::to_vec(record).unwrap_or_else(|_| record.message.as_bytes().to_vec());
    let mut last_error = String::new();
    for attempt in 0..2 {
        let mut message = Message::from_payload(payload.clone());
        // One request's records share a partition key, keeping their
        // relative order inside one partition.
        message.key = record.request_id().unwrap_or_default().to_owned();
        match tokio::time::timeout(settings.timeout, broker.publish(&settings.topic, message)).await
        {
            Ok(Ok(())) => return,
            Ok(Err(error)) => last_error = error.to_string(),
            Err(_) => last_error = "timed out".to_owned(),
        }
        // connect() rebuilds the closed client and is a no-op while it
        // is live, so re-prove connectivity before the retry.
        let _ = tokio::time::timeout(settings.timeout, broker.connect()).await;
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    warn_throttled(
        &LAST_WARN,
        "pulsar sink",
        &format!("publish to {} failed: {last_error}", settings.topic),
    );
}

fn validate_endpoint(endpoint: &str) -> Result<(), String> {
    if !(endpoint.starts_with("pulsar://") || endpoint.starts_with("pulsar+ssl://")) {
        return Err("endpoint must be pulsar:// or pulsar+ssl://".to_owned());
    }
    Ok(())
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

/// Registers the pulsar plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(PulsarPlugin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_pulsar_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["pulsar"]);
    }

    #[test]
    fn endpoint_requires_the_pulsar_scheme() {
        assert!(validate_endpoint("pulsar://127.0.0.1:6650").is_ok());
        assert!(validate_endpoint("pulsar+ssl://pulsar.example:6651").is_ok());
        assert!(validate_endpoint("http://127.0.0.1:8080").is_err());
        assert!(validate_endpoint("").is_err());
    }

    #[test]
    fn topic_validation_rejects_empty_and_spaced_names() {
        assert!(validate_topic("persistent://public/default/rushwind-logs").is_ok());
        assert!(validate_topic("public/default/rushwind-logs").is_ok());
        assert!(validate_topic("").is_err());
        assert!(validate_topic("public default").is_err());
    }

    #[test]
    fn record_serializes_with_the_request_id_intact() {
        let record = LogRecord {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: serde_json::Map::from_iter([(
                "http.request_id".to_owned(),
                serde_json::Value::String("rid-9".to_owned()),
            )]),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        };
        let value: serde_json::Value = serde_json::to_value(&record).expect("json");
        assert_eq!(value["level"], "INFO");
        assert_eq!(record.request_id(), Some("rid-9"));
    }
}
