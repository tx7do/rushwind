//! Redis Streams sink: batched `XADD` entries with optional `MAXLEN ~`
//! trimming. Each record is one stream entry with level/target/JSON
//! fields.

use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use redis::aio::ConnectionManager;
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
    endpoint: String,
    #[serde(default = "default_stream")]
    stream: String,
    #[serde(default)]
    maxlen: Option<usize>,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(default = "default_batch_size")]
    batch_size: usize,
    #[serde(default = "default_flush_interval", deserialize_with = "de_duration")]
    flush_interval: Duration,
}

/// The Redis Streams plugin (`kind: redis`).
pub struct RedisPlugin;

impl LogPlugin for RedisPlugin {
    fn kind(&self) -> &'static str {
        "redis"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.endpoint.trim().is_empty() {
            return Err("endpoint is empty".to_owned());
        }
        if settings.stream.trim().is_empty() {
            return Err("stream is empty".to_owned());
        }
        if settings.maxlen == Some(0) {
            return Err("maxlen must be > 0".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.batch_size == 0 {
            return Err("batch_size must be > 0".to_owned());
        }
        if settings.flush_interval.is_zero() {
            return Err("flush_interval must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "redis", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(RedisHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct RedisHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for RedisHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let client = redis::Client::open(self.settings.endpoint.clone())
            .map_err(|error| format!("redis endpoint: {error}"))?;
        let connection = client
            .get_connection_manager()
            .await
            .map_err(|error| format!("redis connect: {error}"))?;
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "redis sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(connection, receiver, stop_rx, settings));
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
    mut connection: ConnectionManager,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    let mut batch = Vec::with_capacity(settings.batch_size);
    let mut ticker = tokio::time::interval(settings.flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = ticker.tick() => flush(&mut connection, &settings, &mut batch).await,
            record = receiver.recv() => match record {
                Some(record) => {
                    batch.push(record);
                    if batch.len() >= settings.batch_size {
                        flush(&mut connection, &settings, &mut batch).await;
                    }
                }
                None => break,
            },
        }
    }
    while let Ok(record) = receiver.try_recv() {
        batch.push(record);
        if batch.len() >= settings.batch_size {
            flush(&mut connection, &settings, &mut batch).await;
        }
    }
    flush(&mut connection, &settings, &mut batch).await;
}

async fn flush(
    connection: &mut ConnectionManager,
    settings: &Settings,
    batch: &mut Vec<LogRecord>,
) {
    if batch.is_empty() {
        return;
    }
    let mut pipe = redis::pipe();
    for record in batch.iter() {
        let json = serde_json::to_string(record).unwrap_or_else(|_| record.message.clone());
        let command = pipe.cmd("XADD").arg(&settings.stream);
        if let Some(maxlen) = settings.maxlen {
            command.arg("MAXLEN").arg("~").arg(maxlen);
        }
        command
            .arg("*")
            .arg("level")
            .arg(&record.level)
            .arg("target")
            .arg(&record.target)
            .arg("record")
            .arg(json)
            .ignore();
    }

    match pipe.query_async::<redis::Value>(connection).await {
        Ok(_) => batch.clear(),
        Err(error) => {
            warn_throttled(
                &LAST_WARN,
                "redis sink",
                &format!(
                    "XADD batch failed ({} records dropped): {error}",
                    batch.len()
                ),
            );
            batch.clear();
        }
    }
}

/// Registers the Redis Streams plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(RedisPlugin)
}

fn default_stream() -> String {
    "rushwind:logs".to_owned()
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_batch_size() -> usize {
    100
}

fn default_flush_interval() -> Duration {
    Duration::from_secs(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_redis_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["redis"]);
    }
}
