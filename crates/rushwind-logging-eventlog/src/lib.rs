//! The Windows Event Log sink plugin: records reported to the classic
//! `RegisterEventSource`/`ReportEvent` API through the safe `eventlog`
//! wrapper. Windows only; other platforms fail the output at build.

#[cfg(windows)]
use std::sync::atomic::AtomicU64;
#[cfg(windows)]
use std::sync::Arc;

#[cfg(windows)]
use async_trait::async_trait;
#[cfg(windows)]
use log::Log as _;
#[cfg(windows)]
use rushwind_logging::{
    record_layer, warn_throttled, LogRecord, PluginHandle, QueueReceiver, QueueSink,
    RuntimeContext, TaskHandle,
};
use rushwind_logging::{LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
#[cfg(windows)]
use serde::Deserialize;
#[cfg(windows)]
use tokio::sync::watch;

#[cfg(windows)]
static LAST_WARN: AtomicU64 = AtomicU64::new(0);

/// The `eventlog` plugin (`kind: eventlog`).
pub struct EventlogPlugin;

impl EventlogPlugin {
    /// Builds for the platform; non-Windows hosts refuse the output.
    #[cfg(not(windows))]
    fn build_platform(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
        Err("eventlog sink requires windows".to_owned())
    }

    #[cfg(windows)]
    fn build_platform(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.source.trim().is_empty()
            || settings.source.contains(char::is_whitespace)
            || settings.source.contains('%')
        {
            return Err("source must be a non-empty name without whitespace or %".to_owned());
        }
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "eventlog", output.label.clone());
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: Some(Box::new(EventlogHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

impl LogPlugin for EventlogPlugin {
    fn kind(&self) -> &'static str {
        "eventlog"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        self.build_platform(output)
    }
}

#[cfg(windows)]
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    /// The event source name as it appears in the Application log.
    source: String,
    /// Attempt the one-time registry registration so the viewer shows
    /// real messages instead of the unregistered-source placeholder
    /// (needs administrator rights; a refusal keeps the sink running).
    #[serde(default)]
    register: bool,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
}

#[cfg(windows)]
struct EventlogHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[cfg(windows)]
#[async_trait]
impl PluginHandle for EventlogHandle {
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        if self.settings.register {
            // Registry writes need admin; a refusal is survivable —
            // ReportEvent still works, the viewer just shows the
            // placeholder text for unregistered sources.
            if let Err(error) = eventlog::register(&self.settings.source) {
                warn_throttled(
                    &LAST_WARN,
                    "eventlog sink",
                    &format!("source registration skipped: {error}"),
                );
            }
        }
        let writer = eventlog::EventLog::new(&self.settings.source, log::Level::Trace)
            .map_err(|error| format!("open source `{}`: {error}", self.settings.source))?;
        let writer = Arc::new(writer);

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "eventlog sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let join = tokio::spawn(run(writer, receiver, stop_rx));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

#[cfg(windows)]
async fn run(
    writer: Arc<eventlog::EventLog>,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            record = receiver.recv() => match record {
                None => break,
                Some(record) => report(&writer, &record),
            },
        }
    }
    while let Ok(record) = receiver.try_recv() {
        report(&writer, &record);
    }
}

#[cfg(windows)]
fn report(writer: &eventlog::EventLog, record: &LogRecord) {
    let message = format_message(record);
    let target = record.target.as_str();
    // The record's format_args temporary lives to the end of the
    // statement, which spans the log call inside it.
    tokio::task::block_in_place(|| {
        writer.log(
            &log::Record::builder()
                .level(log_level(&record.level))
                .target(target)
                .args(format_args!("{message}"))
                .build(),
        );
    });
}

/// One viewer-visible line: `target: message` plus the record's fields
/// as compact JSON, clamped to the Event service's message budget
/// (ReportEvent accepts at most 32 KiB).
#[cfg(windows)]
fn format_message(record: &LogRecord) -> String {
    const BUDGET: usize = 31_800;
    let mut line = format!("{}: {}", record.target, record.message);
    if !record.fields.is_empty() {
        let fields = serde_json::to_string(&record.fields).unwrap_or_else(|_| "{}".to_owned());
        line.push(' ');
        line.push_str(&fields);
    }
    if line.len() > BUDGET {
        line.truncate(BUDGET);
        line.push_str(" …");
    }
    line
}

#[cfg(windows)]
fn log_level(level: &str) -> log::Level {
    match level {
        "ERROR" => log::Level::Error,
        "WARN" => log::Level::Warn,
        "DEBUG" => log::Level::Debug,
        "TRACE" => log::Level::Trace,
        _ => log::Level::Info,
    }
}

#[cfg(windows)]
fn default_queue_capacity() -> usize {
    8_192
}

/// Registers the eventlog plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(EventlogPlugin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_eventlog_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["eventlog"]);
    }

    #[cfg(windows)]
    mod windows {
        use super::*;
        use chrono::Utc;
        use serde_json::Map;

        fn record(message: &str, fields: Map<String, serde_json::Value>) -> LogRecord {
            LogRecord {
                timestamp: Utc::now(),
                level: "WARN".to_owned(),
                target: "rushwind.test".to_owned(),
                message: message.to_owned(),
                fields,
                module_path: None,
                file: None,
                line: None,
                thread: None,
            }
        }

        #[test]
        fn message_formatting_carries_fields_and_clamps() {
            let mut fields = Map::new();
            fields.insert(
                "http.request_id".to_owned(),
                serde_json::Value::String("rid-1".to_owned()),
            );
            let line = format_message(&record("hello", fields));
            assert!(line.starts_with("rushwind.test: hello "), "{line}");
            assert!(line.contains("\"http.request_id\":\"rid-1\""), "{line}");

            let long = record(&"x".repeat(40_000), Map::new());
            let line = format_message(&long);
            assert!(
                line.len() <= 31_800 + " …".len(),
                "clamped, got {}",
                line.len()
            );
            assert!(line.ends_with(" …"));
        }

        #[test]
        fn levels_map_onto_the_log_facade() {
            assert!(matches!(log_level("ERROR"), log::Level::Error));
            assert!(matches!(log_level("WARN"), log::Level::Warn));
            assert!(matches!(log_level("INFO"), log::Level::Info));
            assert!(matches!(log_level("DEBUG"), log::Level::Debug));
            assert!(matches!(log_level("TRACE"), log::Level::Trace));
            assert!(matches!(log_level("WHATEVER"), log::Level::Info));
        }

        #[test]
        fn settings_parse_rejects_unknown_keys() {
            assert!(serde_yaml::from_str::<Settings>(
                "source: rushwind\nregister: false\nqueue_capacity: 8\n"
            )
            .is_ok());
            assert!(serde_yaml::from_str::<Settings>("source: rushwind\nformt: json\n").is_err());
        }

        /// A real event in this machine's Application log — verify with
        /// `Get-WinEvent -FilterHashtable @{ProviderName='rushwind-logging-tests'}`
        /// (an unregistered source shows the placeholder message text;
        /// the event itself is there).
        #[test]
        fn writes_a_real_event() {
            let writer = eventlog::EventLog::new("rushwind-logging-tests", log::Level::Trace)
                .expect("open source");
            let stamp = Utc::now().to_rfc3339();
            writer.log(
                &log::Record::builder()
                    .level(log::Level::Warn)
                    .target("rushwind.test")
                    .args(format_args!("sink smoke test {stamp}"))
                    .build(),
            );
        }
    }
}
