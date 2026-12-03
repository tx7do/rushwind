//! NATS sink: JSON records published to a subject over the core NATS
//! text protocol (no client SDK dependency). TLS is out of scope here.

use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use serde::Deserialize;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    endpoint: String,
    #[serde(default = "default_subject")]
    subject: String,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(
        default = "default_reconnect_interval",
        deserialize_with = "de_duration"
    )]
    reconnect_interval: Duration,
}

/// The NATS plugin (`kind: nats`).
pub struct NatsPlugin;

impl LogPlugin for NatsPlugin {
    fn kind(&self) -> &'static str {
        "nats"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        let address = nats_address(&settings.endpoint)?;
        if address.is_empty() {
            return Err("endpoint address is empty".to_owned());
        }
        if settings.subject.trim().is_empty() || settings.subject.contains([' ', '*', '>']) {
            return Err("subject must be a concrete NATS subject".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.reconnect_interval.is_zero() {
            return Err("reconnect_interval must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "nats", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(NatsHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct NatsHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for NatsHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let address = nats_address(&self.settings.endpoint)?;
        let mut stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(&address))
            .await
            .map_err(|_| format!("connect {address}: timeout"))?
            .map_err(|error| format!("connect {address}: {error}"))?;
        stream
            .write_all(&connect_frame(&self.settings))
            .await
            .map_err(|error| format!("CONNECT {address}: {error}"))?;
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "nats sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(Some(stream), receiver, stop_rx, settings));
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
    mut connection: Option<TcpStream>,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    if connection.is_none() {
                        match tokio::time::timeout(
                            Duration::from_secs(2),
                            TcpStream::connect(nats_address(&settings.endpoint).unwrap_or_default()),
                        )
                        .await
                        {
                            Ok(Ok(mut stream)) => {
                                if let Err(error) = stream.write_all(&connect_frame(&settings)).await {
                                    warn_throttled(&LAST_WARN, "nats sink", &format!("CONNECT: {error}"));
                                    sleep_or_stop(&mut stop, settings.reconnect_interval).await;
                                    continue;
                                }
                                connection = Some(stream);
                            }
                            Ok(Err(error)) => {
                                warn_throttled(&LAST_WARN, "nats sink", &format!("connect: {error}"));
                                sleep_or_stop(&mut stop, settings.reconnect_interval).await;
                                continue;
                            }
                            Err(_) => {
                                warn_throttled(&LAST_WARN, "nats sink", "connect timeout");
                                sleep_or_stop(&mut stop, settings.reconnect_interval).await;
                                continue;
                            }
                        }
                    }
                    if let Some(stream) = connection.as_mut() {
                        match publish_frame(&settings, &record) {
                            Ok(frame) => {
                                if let Err(error) = stream.write_all(&frame).await {
                                    warn_throttled(&LAST_WARN, "nats sink", &format!("publish: {error}"));
                                    connection = None;
                                }
                            }
                            Err(error) => warn_throttled(&LAST_WARN, "nats sink", &error),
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

fn nats_address(endpoint: &str) -> Result<String, String> {
    let address = endpoint
        .strip_prefix("nats://")
        .unwrap_or(endpoint)
        .trim()
        .to_owned();
    if address.is_empty() {
        return Err("endpoint address is empty".to_owned());
    }
    Ok(address)
}

/// Builds the one-time `CONNECT` frame.
fn connect_frame(settings: &Settings) -> Vec<u8> {
    let mut connect = json!({
        "verbose": false,
        "pedantic": false,
        "name": "rushwind-logging",
    });
    if let Some(user) = &settings.user {
        connect["user"] = json!(user);
    }
    if let Some(password) = &settings.password {
        connect["pass"] = json!(password);
    }
    if let Some(token) = &settings.token {
        connect["auth_token"] = json!(token);
    }
    let mut frame = Vec::new();
    frame.extend_from_slice(b"CONNECT ");
    frame.extend_from_slice(connect.to_string().as_bytes());
    frame.extend_from_slice(b"\r\n");
    frame
}

/// Builds one `PUB` frame.
fn publish_frame(settings: &Settings, record: &LogRecord) -> Result<Vec<u8>, String> {
    let payload = serde_json::to_vec(record).map_err(|error| error.to_string())?;
    let mut frame = Vec::new();
    frame.extend_from_slice(format!("PUB {} {}\r\n", settings.subject, payload.len()).as_bytes());
    frame.extend_from_slice(&payload);
    frame.extend_from_slice(b"\r\n");
    Ok(frame)
}

/// Registers the NATS plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(NatsPlugin)
}

fn default_subject() -> String {
    "rushwind.logs".to_owned()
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
    use serde_json::Map;

    fn settings() -> Settings {
        Settings {
            endpoint: "nats://127.0.0.1:4222".to_owned(),
            subject: "rushwind.logs".to_owned(),
            user: Some("u".to_owned()),
            password: Some("p".to_owned()),
            token: None,
            queue_capacity: 8,
            reconnect_interval: Duration::from_secs(1),
        }
    }

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_owned(),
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
    fn frame_contains_connect_and_pub() {
        let connect = String::from_utf8_lossy(&connect_frame(&settings())).into_owned();
        assert!(connect.starts_with("CONNECT "), "{connect}");
        assert!(connect.contains("\"user\":\"u\""), "{connect}");
        let frame = publish_frame(&settings(), &record()).expect("frame");
        let text = String::from_utf8_lossy(&frame);
        assert!(text.starts_with("PUB rushwind.logs "), "{text}");
        assert!(text.contains("\"message\":\"hello\""), "{text}");
    }

    #[test]
    fn register_exposes_the_nats_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["nats"]);
    }
}
