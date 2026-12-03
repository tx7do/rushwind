//! Syslog (RFC 5424) sink: UDP datagrams or newline-framed TCP.
//! The message body is the structured JSON record, so receivers can
//! index every field instead of parsing a formatted line.

use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use chrono::SecondsFormat;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueSink, RuntimeContext, TaskHandle,
};
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch};

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
struct Settings {
    endpoint: String,
    #[serde(default = "default_app_name")]
    app_name: String,
    #[serde(default = "default_hostname")]
    hostname: String,
    #[serde(default = "default_facility")]
    facility: u8,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(
        default = "default_reconnect_interval",
        deserialize_with = "de_duration"
    )]
    reconnect_interval: Duration,
}

/// The syslog plugin (`kind: syslog`).
pub struct SyslogPlugin;

impl LogPlugin for SyslogPlugin {
    fn kind(&self) -> &'static str {
        "syslog"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if !(settings.endpoint.starts_with("udp://") || settings.endpoint.starts_with("tcp://")) {
            return Err("endpoint must be udp://host:port or tcp://host:port".to_owned());
        }
        if settings.endpoint[6..].trim().is_empty() {
            return Err("endpoint address is empty".to_owned());
        }
        if settings.facility > 23 {
            return Err("facility must be 0..=23".to_owned());
        }
        if settings.app_name.trim().is_empty() {
            return Err("app_name is empty".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.reconnect_interval.is_zero() {
            return Err("reconnect_interval must be > 0".to_owned());
        }

        let (sink, receiver) = QueueSink::channel(settings.queue_capacity, "syslog");
        Ok(PluginOutput {
            layer: record_layer(sink, &[]),
            handle: Some(Box::new(SyslogHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct SyslogHandle {
    receiver: Option<mpsc::Receiver<LogRecord>>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for SyslogHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "syslog sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(receiver, stop_rx, settings));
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
    mut receiver: mpsc::Receiver<LogRecord>,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    let udp = settings.endpoint.starts_with("udp://");
    let address = settings.endpoint[6..].trim().to_owned();

    let udp_socket = if udp {
        match UdpSocket::bind("0.0.0.0:0").await {
            Ok(socket) => Some(socket),
            Err(error) => {
                warn_throttled(&LAST_WARN, "syslog sink", &format!("bind udp: {error}"));
                return;
            }
        }
    } else {
        None
    };
    let mut tcp: Option<TcpStream> = None;

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    let line = encode(&settings, &record);
                    if let Some(socket) = udp_socket.as_ref() {
                        if let Err(error) = socket.send_to(line.as_bytes(), &address).await {
                            warn_throttled(&LAST_WARN, "syslog sink", &format!("udp send {address}: {error}"));
                        }
                        continue;
                    }

                    if tcp.is_none() {
                        match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(&address)).await {
                            Ok(Ok(stream)) => tcp = Some(stream),
                            Ok(Err(error)) => {
                                warn_throttled(&LAST_WARN, "syslog sink", &format!("connect {address}: {error}"));
                                sleep_or_stop(&mut stop, settings.reconnect_interval).await;
                                continue;
                            }
                            Err(_) => {
                                warn_throttled(&LAST_WARN, "syslog sink", &format!("connect {address}: timeout"));
                                sleep_or_stop(&mut stop, settings.reconnect_interval).await;
                                continue;
                            }
                        }
                    }
                    if let Some(stream) = tcp.as_mut() {
                        let mut framed = line;
                        framed.push('\n');
                        if let Err(error) = stream.write_all(framed.as_bytes()).await {
                            warn_throttled(&LAST_WARN, "syslog sink", &format!("write {address}: {error}"));
                            tcp = None;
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

/// Encodes one RFC 5424 line (without the TCP newline framing).
fn encode(settings: &Settings, record: &LogRecord) -> String {
    let priority = u16::from(settings.facility) * 8 + severity(&record.level);
    let timestamp = record
        .timestamp
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let msgid = sanitize_msgid(&record.target);
    let body = serde_json::to_string(record).unwrap_or_else(|_| record.message.clone());
    format!(
        "<{priority}>1 {timestamp} {} {} - {msgid} - {body}",
        header_field(&settings.hostname),
        header_field(&settings.app_name)
    )
}

fn severity(level: &str) -> u16 {
    match level {
        "ERROR" | "FATAL" => 3,
        "WARN" => 4,
        "INFO" => 6,
        "DEBUG" | "TRACE" => 7,
        _ => 6,
    }
}

fn header_field(value: &str) -> String {
    if value.is_empty() {
        "-".to_owned()
    } else {
        value.replace([' ', '\n', '\r'], "_")
    }
}

fn sanitize_msgid(target: &str) -> String {
    let cleaned: String = target
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "-".to_owned()
    } else {
        cleaned.chars().take(32).collect()
    }
}

/// Registers the syslog plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(SyslogPlugin)
}

fn default_app_name() -> String {
    "rushwind".to_owned()
}

fn default_hostname() -> String {
    "-".to_owned()
}

fn default_facility() -> u8 {
    1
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
            endpoint: "udp://127.0.0.1:514".to_owned(),
            app_name: "admin".to_owned(),
            hostname: "-".to_owned(),
            facility: 1,
            queue_capacity: 8,
            reconnect_interval: Duration::from_secs(1),
        }
    }

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.admin.test".to_owned(),
            message: "hello".to_owned(),
            fields: Map::new(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn rfc5424_header_carries_priority_and_app_name() {
        let line = encode(&settings(), &record());
        assert!(line.starts_with("<12>1 "), "{line}");
        assert!(line.contains(" admin "), "{line}");
        assert!(line.contains("rushwind.admin.test"), "{line}");
        assert!(line.contains("\"message\":\"hello\""), "{line}");
    }

    #[test]
    fn register_exposes_the_syslog_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["syslog"]);
    }
}
