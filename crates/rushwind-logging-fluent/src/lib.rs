//! The Fluentd forward sink plugin: `[tag, unix_seconds, record]`
//! MessagePack frames over TCP, reconnecting on failure.

use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    endpoint: String,
    #[serde(default = "default_tag")]
    tag: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(
        default = "default_reconnect_interval",
        deserialize_with = "de_duration"
    )]
    reconnect_interval: Duration,
}

/// The Fluentd forward plugin (`kind: fluent`).
pub struct FluentPlugin;

impl LogPlugin for FluentPlugin {
    fn kind(&self) -> &'static str {
        "fluent"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if !settings.endpoint.starts_with("tcp://") {
            return Err("endpoint must be tcp://host:port".to_owned());
        }
        if settings.endpoint["tcp://".len()..].trim().is_empty() {
            return Err("endpoint address is empty".to_owned());
        }
        if settings.tag.trim().is_empty() {
            return Err("tag is empty".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.reconnect_interval.is_zero() {
            return Err("reconnect_interval must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "fluent", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(FluentHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct FluentHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for FluentHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "fluent sink started twice".to_owned())?;
        let address = self.settings.endpoint["tcp://".len()..].trim().to_owned();
        let tag = self.settings.tag.clone();
        let reconnect = self.settings.reconnect_interval;
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = tokio::spawn(run(address, tag, reconnect, receiver, stop_rx));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

async fn run(
    address: String,
    tag: String,
    reconnect: Duration,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
) {
    let mut connection: Option<TcpStream> = None;

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    if connection.is_none() {
                        match tokio::time::timeout(
                            Duration::from_secs(2),
                            TcpStream::connect(&address),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => connection = Some(stream),
                            Ok(Err(error)) => {
                                warn_throttled(
                                    &LAST_WARN,
                                    "fluent sink",
                                    &format!("connect {address}: {error}"),
                                );
                                sleep_or_stop(&mut stop, reconnect).await;
                                continue;
                            }
                            Err(_) => {
                                warn_throttled(
                                    &LAST_WARN,
                                    "fluent sink",
                                    &format!("connect {address}: timeout"),
                                );
                                sleep_or_stop(&mut stop, reconnect).await;
                                continue;
                            }
                        }
                    }

                    if let Some(stream) = connection.as_mut() {
                        match encode(&tag, &record) {
                            Ok(bytes) => {
                                if let Err(error) = stream.write_all(&bytes).await {
                                    warn_throttled(
                                        &LAST_WARN,
                                        "fluent sink",
                                        &format!("write {address}: {error}"),
                                    );
                                    connection = None;
                                }
                            }
                            Err(error) => warn_throttled(&LAST_WARN, "fluent sink", &error),
                        }
                    }
                }
            },
        }
    }
}

async fn sleep_or_stop(stop: &mut watch::Receiver<bool>, duration: Duration) {
    tokio::select! {
        _ = tokio::time::sleep(duration) => {}
        _ = stop.changed() => {}
    }
}

/// Encodes one Fluent forward frame. `to_vec_named` keeps the record as
/// a map (the compact form would turn the struct into an array).
pub fn encode(tag: &str, record: &LogRecord) -> Result<Vec<u8>, String> {
    rmp_serde::to_vec_named(&(tag, record.timestamp.timestamp(), record))
        .map_err(|error| error.to_string())
}

/// Registers the Fluent plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(FluentPlugin)
}

fn default_tag() -> String {
    "rushwind".to_owned()
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_reconnect_interval() -> Duration {
    Duration::from_secs(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value};

    #[test]
    fn frame_is_tag_time_record() {
        let record = LogRecord {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_owned(),
            target: "t".to_owned(),
            message: "hello".to_owned(),
            fields: Map::new(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        };
        let bytes = encode("rushwind.test", &record).expect("encode");
        let value: Value = rmp_serde::from_slice(&bytes).expect("decode");
        let array = value.as_array().expect("array");
        assert_eq!(array.len(), 3);
        assert_eq!(array[0].as_str(), Some("rushwind.test"));
        assert!(array[1].is_i64() || array[1].is_u64());
        assert_eq!(array[2]["message"].as_str(), Some("hello"));
    }

    #[test]
    fn register_exposes_the_fluent_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["fluent"]);
    }
}
