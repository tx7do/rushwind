//! The HTTP webhook sink plugin: batched JSON-array POSTs with
//! configurable headers, retry-once, drop-on-failure. This is the
//! cloud-vendor bridge: point it at a collector/gateway (Vector, Fluent
//! Bit, the vendor's HTTP forwarder) instead of embedding vendor SDKs.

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
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    endpoint: String,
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

/// The HTTP webhook plugin (`kind: http`).
pub struct HttpPlugin;

impl LogPlugin for HttpPlugin {
    fn kind(&self) -> &'static str {
        "http"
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
        if settings.flush_interval.is_zero() {
            return Err("flush_interval must be > 0".to_owned());
        }
        if settings.timeout.is_zero() {
            return Err("timeout must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "http", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(HttpHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct HttpHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for HttpHandle {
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
            .ok_or_else(|| "http sink started twice".to_owned())?;
        let endpoint = self.settings.endpoint.clone();
        let batch_size = self.settings.batch_size;
        let flush_interval = self.settings.flush_interval;
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = tokio::spawn(run(
            client,
            endpoint,
            headers,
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

async fn run(
    client: Client,
    endpoint: String,
    headers: HeaderMap,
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
            _ = ticker.tick() => flush(&client, &endpoint, &headers, &mut batch).await,
            record = receiver.recv() => match record {
                Some(record) => {
                    batch.push(record);
                    if batch.len() >= batch_size {
                        flush(&client, &endpoint, &headers, &mut batch).await;
                    }
                }
                None => break,
            },
        }
    }

    while let Ok(record) = receiver.try_recv() {
        batch.push(record);
        if batch.len() >= batch_size {
            flush(&client, &endpoint, &headers, &mut batch).await;
        }
    }
    flush(&client, &endpoint, &headers, &mut batch).await;
}

async fn flush(client: &Client, endpoint: &str, headers: &HeaderMap, batch: &mut Vec<LogRecord>) {
    if batch.is_empty() {
        return;
    }
    let payload = match serde_json::to_vec(batch) {
        Ok(payload) => payload,
        Err(error) => {
            warn_throttled(
                &LAST_WARN,
                "http sink",
                &format!("serialize batch failed: {error}"),
            );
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
        "http sink",
        &format!(
            "post {endpoint} failed ({} records dropped): {last_error}",
            batch.len()
        ),
    );
    batch.clear();
}

/// Registers the HTTP plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(HttpPlugin)
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_batch_size() -> usize {
    50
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
    use serde_json::{Map, Value};

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: Map::from_iter([(
                "answer".to_owned(),
                Value::Number(serde_json::Number::from(42)),
            )]),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn batch_is_a_json_array_of_structured_records() {
        let payload = serde_json::to_vec(&[record(), record()]).expect("serialize");
        let value: Value = serde_json::from_slice(&payload).expect("parse");
        let array = value.as_array().expect("array");
        assert_eq!(array.len(), 2);
        assert_eq!(array[0]["level"].as_str(), Some("WARN"));
        assert_eq!(array[0]["fields"]["answer"].as_u64(), Some(42));
    }

    #[test]
    fn register_exposes_the_http_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["http"]);
    }
}
