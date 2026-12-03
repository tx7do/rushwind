//! The stream sink plugin: non-blocking stdout and stderr, text or JSON.

use async_trait::async_trait;
use rushwind_logging::{
    Format, LogPlugin, OutputConfig, PluginHandle, PluginOutput, PluginRegistry,
};
use serde::Deserialize;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

#[derive(Debug, Clone, Default, Deserialize)]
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
        let layer: Box<dyn Layer<Registry> + Send + Sync> = match settings.format {
            Format::Text => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .with_ansi(settings.ansi)
                    .with_writer(writer),
            ),
            Format::Json => Box::new(
                tracing_subscriber::fmt::layer::<Registry>()
                    .json()
                    .with_writer(writer),
            ),
        };
        Ok(PluginOutput {
            layer,
            handle: Some(Box::new(GuardHandle(Some(guard)))),
        })
    }
}

struct GuardHandle(Option<WorkerGuard>);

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
