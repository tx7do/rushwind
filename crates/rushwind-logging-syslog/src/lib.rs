//! Syslog (RFC 5424) sink: UDP datagrams or newline-framed TCP.
//! The message body is the structured JSON record, so receivers can
//! index every field instead of parsing a formatted line.

use std::fs::File;
use std::io::BufReader;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::SecondsFormat;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    endpoint: String,
    #[serde(default = "default_app_name")]
    app_name: String,
    #[serde(default = "default_hostname")]
    hostname: String,
    #[serde(default = "default_facility")]
    facility: u8,
    #[serde(default)]
    server_name: Option<String>,
    #[serde(default)]
    ca_file: Option<String>,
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
        if !(settings.endpoint.starts_with("udp://")
            || settings.endpoint.starts_with("tcp://")
            || settings.endpoint.starts_with("tls://"))
        {
            return Err("endpoint must be udp://, tcp:// or tls:// host:port".to_owned());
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

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "syslog", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(SyslogHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct SyslogHandle {
    receiver: Option<QueueReceiver>,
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
        let tls = if self.settings.endpoint.starts_with("tls://") {
            Some(build_tls(&self.settings)?)
        } else {
            None
        };
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(receiver, stop_rx, settings, tls));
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
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
    tls: Option<TlsConnector>,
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
    let mut connection: Option<Box<dyn AsyncWrite + Unpin + Send>> = None;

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

                    if connection.is_none() {
                        match tokio::time::timeout(
                            Duration::from_secs(2),
                            connect_stream(&address, tls.as_ref(), &settings),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => connection = Some(stream),
                            Ok(Err(error)) => {
                                warn_throttled(&LAST_WARN, "syslog sink", &error);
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
                    if let Some(stream) = connection.as_mut() {
                        let mut framed = line;
                        framed.push('\n');
                        if let Err(error) = stream.write_all(framed.as_bytes()).await {
                            warn_throttled(&LAST_WARN, "syslog sink", &format!("write {address}: {error}"));
                            connection = None;
                        }
                    }
                }
            },
        }
    }
}

async fn connect_stream(
    address: &str,
    tls: Option<&TlsConnector>,
    settings: &Settings,
) -> Result<Box<dyn AsyncWrite + Unpin + Send>, String> {
    let tcp = TcpStream::connect(address)
        .await
        .map_err(|error| format!("connect {address}: {error}"))?;
    let Some(connector) = tls else {
        return Ok(Box::new(tcp));
    };
    let host = settings
        .server_name
        .clone()
        .unwrap_or_else(|| host_of(address));
    let name = ServerName::try_from(host.clone())
        .map_err(|error| format!("invalid TLS server name `{host}`: {error}"))?;
    let stream = connector
        .connect(name, tcp)
        .await
        .map_err(|error| format!("tls handshake {address}: {error}"))?;
    Ok(Box::new(stream))
}

fn host_of(address: &str) -> String {
    let host = address
        .rsplit_once(':')
        .map(|(host, _)| host)
        .unwrap_or(address);
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned()
}

fn build_tls(settings: &Settings) -> Result<TlsConnector, String> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = &settings.ca_file {
        let file = File::open(path).map_err(|error| format!("open CA {path}: {error}"))?;
        let mut reader = BufReader::new(file);
        let certs = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("read CA {path}: {error}"))?;
        for cert in certs {
            roots
                .add(cert)
                .map_err(|error| format!("add CA {path}: {error}"))?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    // rustls 0.23.49 弃用了 `ClientConfig::builder()`（不再隐式取进程
    // 默认 provider）。本 crate 的 rustls/tokio-rustls 依赖只开了 ring，
    // 图里也只有这一个 provider，直接显式传它。ring 本身在 0.23.48 起
    // 带弃用标记（缺后量子密钥交换），这是该 crate 唯一可用的 provider。
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|error| format!("rustls protocol versions: {error}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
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
            server_name: None,
            ca_file: None,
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
