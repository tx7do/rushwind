//! systemd journald sink: native journal fields over the journal socket
//! (Unix only; on other targets the plugin reports a clear build error).

#[cfg(unix)]
use std::sync::atomic::AtomicU64;

#[cfg(any(unix, test))]
use rushwind_logging::LogRecord;
#[cfg(unix)]
use rushwind_logging::{record_layer, warn_throttled, QueueReceiver};
use rushwind_logging::{LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
use serde::Deserialize;

#[cfg(unix)]
static LAST_WARN: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default_identifier")]
    identifier: String,
    #[serde(default = "default_socket")]
    socket: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
}

/// The journald plugin (`kind: journald`).
pub struct JournaldPlugin;

impl LogPlugin for JournaldPlugin {
    fn kind(&self) -> &'static str {
        "journald"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.identifier.trim().is_empty() {
            return Err("identifier is empty".to_owned());
        }
        if settings.socket.trim().is_empty() {
            return Err("socket is empty".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }

        #[cfg(unix)]
        {
            let (sink, receiver) = rushwind_logging::QueueSink::channel(
                settings.queue_capacity,
                "journald",
                output.label.clone(),
            );
            Ok(PluginOutput {
                layer: record_layer(sink, &[], &output.redact_fields),
                handle: Some(Box::new(JournaldHandle {
                    receiver: Some(receiver),
                    task: None,
                    settings,
                })),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = settings;
            Err("journald sink is only available on Unix targets".to_owned())
        }
    }
}

#[cfg(unix)]
struct JournaldHandle {
    receiver: Option<QueueReceiver>,
    task: Option<rushwind_logging::TaskHandle>,
    settings: Settings,
}

#[cfg(unix)]
#[async_trait::async_trait]
impl rushwind_logging::PluginHandle for JournaldHandle {
    async fn start(&mut self, _ctx: &rushwind_logging::RuntimeContext<'_>) -> Result<(), String> {
        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "journald sink started twice".to_owned())?;
        let socket = tokio::net::UnixDatagram::unbound()
            .map_err(|error| format!("open journal socket: {error}"))?;
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(socket, receiver, stop_rx, settings));
        self.task = Some(rushwind_logging::TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

#[cfg(unix)]
async fn run(
    socket: tokio::net::UnixDatagram,
    mut receiver: QueueReceiver,
    mut stop: tokio::sync::watch::Receiver<bool>,
    settings: Settings,
) {
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => {
                    let entry = encode_entry(&settings, &record);
                    if let Err(error) = socket.send_to(entry.as_bytes(), &settings.socket).await {
                        warn_throttled(&LAST_WARN, "journald sink", &format!("send: {error}"));
                    }
                }
            },
        }
    }
}

/// Encodes one native journald datagram. Values containing newlines use
/// the length-prefixed form the journal protocol requires.
#[cfg(any(unix, test))]
fn encode_entry(settings: &Settings, record: &LogRecord) -> String {
    let mut out = String::new();
    push_field(&mut out, "PRIORITY", &priority(&record.level).to_string());
    push_field(&mut out, "SYSLOG_IDENTIFIER", &settings.identifier);
    push_field(&mut out, "MESSAGE", &record.message);
    push_field(&mut out, "RUSHWIND_LEVEL", &record.level);
    push_field(&mut out, "RUSHWIND_TARGET", &record.target);
    let fields = serde_json::to_string(&record.fields).unwrap_or_default();
    push_field(&mut out, "RUSHWIND_FIELDS", &fields);
    out
}

#[cfg(any(unix, test))]
fn push_field(out: &mut String, key: &str, value: &str) {
    if value.contains('\n') {
        out.push_str(key);
        out.push('\n');
        out.push_str(&value.len().to_string());
        out.push('\n');
        out.push_str(value);
        out.push('\n');
    } else {
        out.push_str(key);
        out.push('=');
        out.push_str(value);
        out.push('\n');
    }
}

#[cfg(any(unix, test))]
fn priority(level: &str) -> u8 {
    match level {
        "ERROR" | "FATAL" => 3,
        "WARN" => 4,
        "INFO" => 6,
        "DEBUG" | "TRACE" => 7,
        _ => 6,
    }
}

/// Registers the journald plugin (build fails on non-Unix targets).
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(JournaldPlugin)
}

fn default_identifier() -> String {
    "rushwind".to_owned()
}

fn default_socket() -> String {
    "/run/systemd/journal/socket".to_owned()
}

fn default_queue_capacity() -> usize {
    8_192
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn settings() -> Settings {
        Settings {
            identifier: "rushwind".to_owned(),
            socket: default_socket(),
            queue_capacity: 8,
        }
    }

    fn record(message: &str) -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.test".to_owned(),
            message: message.to_owned(),
            fields: Map::new(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn entry_is_native_key_value_format() {
        let entry = encode_entry(&settings(), &record("hello"));
        assert!(entry.contains("PRIORITY=4\n"), "{entry}");
        assert!(entry.contains("SYSLOG_IDENTIFIER=rushwind\n"), "{entry}");
        assert!(entry.contains("MESSAGE=hello\n"), "{entry}");
        assert!(entry.contains("RUSHWIND_TARGET=rushwind.test\n"), "{entry}");
    }

    #[test]
    fn multiline_message_uses_length_prefix() {
        let entry = encode_entry(&settings(), &record("line1\nline2"));
        assert!(entry.contains("MESSAGE\n11\nline1\nline2\n"), "{entry}");
    }

    #[test]
    fn register_exposes_the_journald_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["journald"]);
    }
}
