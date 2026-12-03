//! The stream sink plugin: non-blocking stdout and stderr, text or JSON.

use async_trait::async_trait;
use rushwind_logging::{
    register_stream_stats, Format, LogPlugin, OutputConfig, PluginHandle, PluginOutput,
    PluginRegistry, RedactingFields, RedactingJson, StreamDropCounter,
};
use serde::Deserialize;
use tracing_appender::non_blocking::{ErrorCounter, WorkerGuard, DEFAULT_BUFFERED_LINES_LIMIT};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    format: Format,
    #[serde(default)]
    ansi: bool,
}

struct StreamPlugin {
    kind: &'static str,
    stdout: bool,
}

impl LogPlugin for StreamPlugin {
    fn kind(&self) -> &'static str {
        self.kind
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        let (writer, guard) = if self.stdout {
            tracing_appender::non_blocking(std::io::stdout())
        } else {
            tracing_appender::non_blocking(std::io::stderr())
        };
        register_stream_stats(
            self.kind,
            output.label.clone(),
            DEFAULT_BUFFERED_LINES_LIMIT,
            std::sync::Arc::new(StreamErrors(writer.error_counter())),
        );
        let layer: Box<dyn Layer<Registry> + Send + Sync> = match settings.format {
            Format::Text => {
                let layer = tracing_subscriber::fmt::layer::<Registry>()
                    .with_ansi(settings.ansi)
                    .with_writer(writer);
                if output.redact_fields.is_empty() {
                    Box::new(layer)
                } else {
                    Box::new(layer.fmt_fields(RedactingFields::new(output.redact_fields.clone())))
                }
            }
            Format::Json if output.redact_fields.is_empty() => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .json()
                    .with_writer(writer),
            ),
            Format::Json => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .json()
                    .with_writer(writer)
                    .event_format(RedactingJson::new(output.redact_fields.clone())),
            ),
        };
        Ok(PluginOutput {
            layer,
            handle: Some(Box::new(GuardHandle(Some(guard)))),
        })
    }
}

struct GuardHandle(Option<WorkerGuard>);

struct StreamErrors(ErrorCounter);

impl StreamDropCounter for StreamErrors {
    fn dropped(&self) -> u64 {
        self.0.dropped_lines() as u64
    }
}

#[async_trait]
impl PluginHandle for GuardHandle {
    async fn shutdown(&mut self) {
        self.0.take();
    }
}

/// Registers `stdout` and `stderr`.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry
        .register(StreamPlugin {
            kind: "stdout",
            stdout: true,
        })
        .register(StreamPlugin {
            kind: "stderr",
            stdout: false,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registers_both_stream_kinds() {
        let kinds = register(PluginRegistry::new()).kinds();
        assert_eq!(kinds, vec!["stderr", "stdout"]);
    }
}
