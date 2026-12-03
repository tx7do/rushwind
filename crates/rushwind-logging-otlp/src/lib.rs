//! OTLP/HTTP logs sink: OpenTelemetry log records over the OTLP HTTP
//! JSON protocol. Resource attributes, scope name and severity mapping
//! are explicit; no OpenTelemetry SDK is pulled in.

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
    #[serde(default = "default_service_name")]
    service_name: String,
    #[serde(default)]
    service_version: Option<String>,
    #[serde(default)]
    resource_attributes: BTreeMap<String, String>,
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

/// The OTLP plugin (`kind: otlp`).
pub struct OtlpPlugin;

impl LogPlugin for OtlpPlugin {
    fn kind(&self) -> &'static str {
        "otlp"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if !(settings.endpoint.starts_with("http://") || settings.endpoint.starts_with("https://"))
        {
            return Err("endpoint must be http:// or https:// (OTLP/HTTP)".to_owned());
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
            QueueSink::channel(settings.queue_capacity, "otlp", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(OtlpHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct OtlpHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for OtlpHandle {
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
            .ok_or_else(|| "otlp sink started twice".to_owned())?;
        let endpoint = self.settings.endpoint.clone();
        let settings = self.settings.clone();
        let batch_size = settings.batch_size;
        let flush_interval = settings.flush_interval;
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = tokio::spawn(run(
            client,
            endpoint,
            headers,
            settings,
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
    settings: Settings,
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
            _ = ticker.tick() => flush(&client, &endpoint, &headers, &settings, &mut batch).await,
            record = receiver.recv() => match record {
                Some(record) => {
                    batch.push(record);
                    if batch.len() >= batch_size {
                        flush(&client, &endpoint, &headers, &settings, &mut batch).await;
                    }
                }
                None => break,
            },
        }
    }
    while let Ok(record) = receiver.try_recv() {
        batch.push(record);
        if batch.len() >= batch_size {
            flush(&client, &endpoint, &headers, &settings, &mut batch).await;
        }
    }
    flush(&client, &endpoint, &headers, &settings, &mut batch).await;
}

async fn flush(
    client: &Client,
    endpoint: &str,
    headers: &HeaderMap,
    settings: &Settings,
    batch: &mut Vec<LogRecord>,
) {
    if batch.is_empty() {
        return;
    }
    let body = build_body(settings, batch);
    let payload = match serde_json::to_vec(&body) {
        Ok(payload) => payload,
        Err(error) => {
            warn_throttled(&LAST_WARN, "otlp sink", &format!("serialize body: {error}"));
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
        "otlp sink",
        &format!(
            "export {endpoint} failed ({} records dropped): {last_error}",
            batch.len()
        ),
    );
    batch.clear();
}

/// Builds an OTLP/HTTP JSON `ExportLogsServiceRequest`.
fn build_body(settings: &Settings, batch: &[LogRecord]) -> Value {
    let mut resource_attributes = Vec::new();
    resource_attributes.push(attribute(
        "service.name",
        Value::String(settings.service_name.clone()),
    ));
    if let Some(version) = &settings.service_version {
        resource_attributes.push(attribute("service.version", Value::String(version.clone())));
    }
    for (key, value) in &settings.resource_attributes {
        resource_attributes.push(attribute(key, Value::String(value.clone())));
    }

    let log_records: Vec<Value> = batch.iter().map(log_record).collect();
    json!({
        "resourceLogs": [{
            "resource": { "attributes": resource_attributes },
            "scopeLogs": [{
                "scope": { "name": "rushwind.logging" },
                "logRecords": log_records
            }]
        }]
    })
}

fn log_record(record: &LogRecord) -> Value {
    let mut attributes = vec![
        attribute("target", Value::String(record.target.clone())),
        attribute("level", Value::String(record.level.clone())),
    ];
    if let Some(module_path) = &record.module_path {
        attributes.push(attribute("module.path", Value::String(module_path.clone())));
    }
    if let Some(file) = &record.file {
        attributes.push(attribute("code.filepath", Value::String(file.clone())));
    }
    if let Some(line) = record.line {
        attributes.push(attribute(
            "code.lineno",
            Value::Number(serde_json::Number::from(line)),
        ));
    }
    if let Some(thread) = &record.thread {
        attributes.push(attribute("thread.name", Value::String(thread.clone())));
    }
    if let Some(request_id) = record.request_id() {
        attributes.push(attribute(
            "request.id",
            Value::String(request_id.to_owned()),
        ));
    }
    for (key, value) in &record.fields {
        attributes.push(attribute(key, value.clone()));
    }

    json!({
        "timeUnixNano": record.timestamp.timestamp_nanos_opt().unwrap_or_default().to_string(),
        "severityNumber": severity_number(&record.level),
        "severityText": record.level,
        "body": { "stringValue": record.message },
        "attributes": attributes
    })
}

fn attribute(key: &str, value: Value) -> Value {
    json!({ "key": key, "value": any_value(&value) })
}

fn any_value(value: &Value) -> Value {
    match value {
        Value::String(text) => json!({ "stringValue": text }),
        Value::Bool(flag) => json!({ "boolValue": flag }),
        Value::Number(number) => {
            if number.is_i64() || number.is_u64() {
                json!({ "intValue": number.to_string() })
            } else {
                json!({ "doubleValue": number })
            }
        }
        other => json!({ "stringValue": other.to_string() }),
    }
}

fn severity_number(level: &str) -> u8 {
    match level {
        "TRACE" => 1,
        "DEBUG" => 5,
        "INFO" => 9,
        "WARN" => 13,
        "ERROR" => 17,
        "FATAL" => 21,
        _ => 9,
    }
}

/// Registers the OTLP plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(OtlpPlugin)
}

fn default_service_name() -> String {
    "rushwind".to_owned()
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

    fn settings() -> Settings {
        Settings {
            endpoint: "http://127.0.0.1:4318/v1/logs".to_owned(),
            service_name: "admin".to_owned(),
            service_version: Some("1.0.0".to_owned()),
            resource_attributes: BTreeMap::new(),
            headers: BTreeMap::new(),
            queue_capacity: 8,
            batch_size: 10,
            flush_interval: Duration::from_secs(1),
            timeout: Duration::from_secs(1),
        }
    }

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: Map::from_iter([(
                "answer".to_owned(),
                serde_json::Value::Number(serde_json::Number::from(42)),
            )]),
            module_path: Some("test".to_owned()),
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn body_carries_service_resource_and_severity() {
        let body = build_body(&settings(), &[record()]);
        let resource = &body["resourceLogs"][0];
        let attributes = resource["resource"]["attributes"]
            .as_array()
            .expect("attrs");
        assert!(attributes
            .iter()
            .any(|a| a["key"] == "service.name" && a["value"]["stringValue"] == "admin"));
        let log = &resource["scopeLogs"][0]["logRecords"][0];
        assert_eq!(log["severityNumber"], 13);
        assert_eq!(log["body"]["stringValue"], "hello");
        assert!(log["attributes"]
            .as_array()
            .expect("log attrs")
            .iter()
            .any(|a| a["key"] == "answer" && a["value"]["intValue"] == "42"));
    }

    #[test]
    fn register_exposes_the_otlp_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["otlp"]);
    }
}
