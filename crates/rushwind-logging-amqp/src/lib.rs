//! The AMQP sink plugin: JSON records published to a routing key on
//! RabbitMQ's `amq.topic` exchange through the
//! `rushwind-broker-rabbitmq` engine.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_broker::{Broker, Message};
use rushwind_broker_rabbitmq::RabbitmqBroker;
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
    /// The AMQP connection URL (`amqp://` or `amqps://`).
    endpoint: String,
    /// The routing key (a concrete name, no wildcards).
    topic: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    /// The connect/publish budget; a timed-out publish counts as a
    /// failed attempt.
    #[serde(default = "default_timeout", deserialize_with = "de_duration")]
    timeout: Duration,
}

/// The AMQP plugin (`kind: amqp`).
pub struct AmqpPlugin;

impl LogPlugin for AmqpPlugin {
    fn kind(&self) -> &'static str {
        "amqp"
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
            QueueSink::channel(settings.queue_capacity, "amqp", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(AmqpHandle {
                receiver: Some(receiver),
                broker: None,
                task: None,
                settings,
            })),
        })
    }
}

struct AmqpHandle {
    receiver: Option<QueueReceiver>,
    broker: Option<Arc<RabbitmqBroker>>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for AmqpHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let broker = Arc::new(
            tokio::time::timeout(
                self.settings.timeout,
                RabbitmqBroker::connect(&self.settings.endpoint),
            )
            .await
            .map_err(|_| "connect: timed out".to_owned())?
            .map_err(|error| format!("connect: {error}"))?,
        );
        self.broker = Some(Arc::clone(&broker));

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "amqp sink started twice".to_owned())?;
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
    broker: Arc<RabbitmqBroker>,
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

async fn publish_with_retry(broker: &RabbitmqBroker, settings: &Settings, record: &LogRecord) {
    let payload = serde_json::to_vec(record).unwrap_or_else(|_| record.message.as_bytes().to_vec());
    let mut last_error = String::new();
    for attempt in 0..2 {
        // The routing key IS the publish topic on this engine; the
        // record rides as the payload alone.
        let message = Message::from_payload(payload.clone());
        match tokio::time::timeout(settings.timeout, broker.publish(&settings.topic, message)).await
        {
            Ok(Ok(())) => return,
            Ok(Err(error)) => last_error = error.to_string(),
            Err(_) => last_error = "timed out".to_owned(),
        }
        // No sink-side reconnect here: the engine redials in the
        // background once a dead connection is noticed, and the retry
        // rides that fresh connection.
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    warn_throttled(
        &LAST_WARN,
        "amqp sink",
        &format!("publish to {} failed: {last_error}", settings.topic),
    );
}

fn validate_endpoint(endpoint: &str) -> Result<(), String> {
    if !(endpoint.starts_with("amqp://") || endpoint.starts_with("amqps://")) {
        return Err("endpoint must be amqp:// or amqps://".to_owned());
    }
    Ok(())
}

fn validate_topic(topic: &str) -> Result<(), String> {
    if topic.is_empty() || topic.contains(char::is_whitespace) {
        return Err("topic must be a non-empty routing key without whitespace".to_owned());
    }
    Ok(())
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_timeout() -> Duration {
    Duration::from_secs(5)
}

/// Registers the amqp plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(AmqpPlugin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_amqp_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["amqp"]);
    }

    #[test]
    fn endpoint_requires_the_amqp_scheme() {
        assert!(validate_endpoint("amqp://guest:guest@127.0.0.1:5672").is_ok());
        assert!(validate_endpoint("amqps://rabbit.example:5671").is_ok());
        assert!(validate_endpoint("tcp://127.0.0.1:5672").is_err());
        assert!(validate_endpoint("").is_err());
    }

    #[test]
    fn topic_validation_rejects_empty_and_spaced_names() {
        assert!(validate_topic("rushwind.logs").is_ok());
        assert!(validate_topic("").is_err());
        assert!(validate_topic("rushwind.#").is_ok());
        assert!(validate_topic("rushwind logs").is_err());
    }
}
