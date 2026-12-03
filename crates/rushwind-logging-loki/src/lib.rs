//! Grafana Loki sink: label-grouped streams posted to the Loki push
//! API. Each log line is the structured JSON record.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::Client;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    endpoint: String,
    #[serde(default = "default_labels")]
    labels: BTreeMap<String, String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(default = "default_batch_size")]
    batch_size: usize,
    #[serde(default = "default_flush_interval", deserialize_with = "de_duration")]
    flush_interval: Duration,
    #[serde(default = "default_timeout", deserialize_with = "de_duration")]
    timeout: Duration,
}

/// The Loki plugin (`kind: loki`).
pub struct LokiPlugin;

impl LogPlugin for LokiPlugin {
    fn kind(&self) -> &'static str {
        "loki"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if !(settings.endpoint.starts_with("http://") || settings.endpoint.starts_with("https://"))
        {
            return Err("endpoint must be http:// or https://".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.batch_size == 0 {
            return Err("batch_size must be > 0".to_owned());
        }
        if settings.flush_interval.is_zero() || settings.timeout.is_zero() {
            return Err("durations must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "loki", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(LokiHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct LokiHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for LokiHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let client = Client::builder()
            .timeout(self.settings.timeout)
            .build()
            .map_err(|error| format!("build http client: {error}"))?;
        let mut headers = HeaderMap::new();
        for (name, value) in &self.settings.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("invalid header name `{name}`: {error}"))?;
            let value = HeaderValue::from_str(value)
                .map_err(|error| format!("invalid header value for `{name}`: {error}"))?;
            headers.insert(name, value);
        }

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "loki sink started twice".to_owned())?;
        let endpoint = self.settings.endpoint.clone();
        let labels = self.settings.labels.clone();
        let batch_size = self.settings.batch_size;
        let flush_interval = self.settings.flush_interval;
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = tokio::spawn(run(
            client,
            endpoint,
            headers,
            labels,
            batch_size,
            flush_interval,
            receiver,
            stop_rx,
        ));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    client: Client,
    endpoint: String,
    headers: HeaderMap,
    labels: BTreeMap<String, String>,
    batch_size: usize,
    flush_interval: Duration,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
) {
    let mut batch = Vec::with_capacity(batch_size);
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = ticker.tick() => flush(&client, &endpoint, &headers, &labels, &mut batch).await,
            record = receiver.recv() => match record {
                Some(record) => {
                    batch.push(record);
                    if batch.len() >= batch_size {
                        flush(&client, &endpoint, &headers, &labels, &mut batch).await;
                    }
                }
                None => break,
            },
        }
    }
    while let Ok(record) = receiver.try_recv() {
        batch.push(record);
        if batch.len() >= batch_size {
            flush(&client, &endpoint, &headers, &labels, &mut batch).await;
        }
    }
    flush(&client, &endpoint, &headers, &labels, &mut batch).await;
}

async fn flush(
    client: &Client,
    endpoint: &str,
    headers: &HeaderMap,
    labels: &BTreeMap<String, String>,
    batch: &mut Vec<LogRecord>,
) {
    if batch.is_empty() {
        return;
    }
    let body = build_body(labels, batch);
    let payload = match serde_json::to_vec(&body) {
        Ok(payload) => payload,
        Err(error) => {
            warn_throttled(&LAST_WARN, "loki sink", &format!("serialize body: {error}"));
            batch.clear();
            return;
        }
    };

    let mut last_error = String::new();
    for attempt in 0..2 {
        let result = client
            .post(endpoint)
            .headers(headers.clone())
            .header(CONTENT_TYPE, "application/json")
            .body(payload.clone())
            .send()
            .await;
        match result {
            Ok(response) if response.status().is_success() => {
                batch.clear();
                return;
            }
            Ok(response) => last_error = format!("status {}", response.status()),
            Err(error) => last_error = error.to_string(),
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    warn_throttled(
        &LAST_WARN,
        "loki sink",
        &format!(
            "push {endpoint} failed ({} records dropped): {last_error}",
            batch.len()
        ),
    );
    batch.clear();
}

/// Builds the Loki push body, grouping records into streams by the
/// configured labels plus `level`.
pub fn build_body(labels: &BTreeMap<String, String>, batch: &[LogRecord]) -> Value {
    type Stream = (BTreeMap<String, String>, Vec<Vec<String>>);
    let mut streams: BTreeMap<String, Stream> = BTreeMap::new();
    for record in batch {
        let mut stream_labels = labels.clone();
        stream_labels.insert("level".to_owned(), record.level.to_lowercase());
        let key = serde_json::to_string(&stream_labels).unwrap_or_default();
        let line = serde_json::to_string(record).unwrap_or_else(|_| record.message.clone());
        let nanos = record
            .timestamp
            .timestamp_nanos_opt()
            .unwrap_or_default()
            .to_string();
        streams
            .entry(key)
            .or_insert_with(|| (stream_labels, Vec::new()))
            .1
            .push(vec![nanos, line]);
    }

    let streams: Vec<Value> = streams
        .into_values()
        .map(|(labels, values)| json!({ "stream": labels, "values": values }))
        .collect();
    json!({ "streams": streams })
}

/// Registers the Loki plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(LokiPlugin)
}

fn default_labels() -> BTreeMap<String, String> {
    BTreeMap::from([("job".to_owned(), "rushwind".to_owned())])
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_batch_size() -> usize {
    100
}

fn default_flush_interval() -> Duration {
    Duration::from_secs(2)
}

fn default_timeout() -> Duration {
    Duration::from_secs(5)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn record(level: &str) -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: level.to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: Map::new(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn body_groups_by_level_and_keeps_json_lines() {
        let labels = default_labels();
        let body = build_body(&labels, &[record("WARN"), record("WARN"), record("INFO")]);
        let streams = body["streams"].as_array().expect("streams");
        assert_eq!(streams.len(), 2);
        let warn = streams
            .iter()
            .find(|stream| stream["stream"]["level"] == "warn")
            .expect("warn stream");
        assert_eq!(warn["values"].as_array().expect("values").len(), 2);
        assert!(warn["values"][0][1]
            .as_str()
            .expect("line")
            .contains("\"message\":\"hello\""));
    }

    #[test]
    fn register_exposes_the_loki_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["loki"]);
    }
}
