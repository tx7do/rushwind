//! The rolling-file sink plugin: a non-blocking `tracing-appender`
//! layer with text/JSON lines, rotation cadence and a retention cap.

use async_trait::async_trait;
use rushwind_logging::{
    Format, LogPlugin, OutputConfig, PluginHandle, PluginOutput, PluginRegistry, RedactingFields,
};
use serde::Deserialize;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

#[derive(Debug, Clone, Deserialize)]
struct Settings {
    #[serde(default)]
    format: Format,
    #[serde(default)]
    ansi: bool,
    #[serde(default = "default_dir")]
    dir: String,
    #[serde(default = "default_prefix")]
    filename_prefix: String,
    #[serde(default = "default_suffix")]
    filename_suffix: String,
    #[serde(default)]
    rotation: RotationConfig,
    #[serde(default = "default_max_files")]
    max_files: Option<usize>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            format: Format::Text,
            ansi: false,
            dir: default_dir(),
            filename_prefix: default_prefix(),
            filename_suffix: default_suffix(),
            rotation: RotationConfig::Daily,
            max_files: default_max_files(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum RotationConfig {
    Minutely,
    Hourly,
    #[default]
    Daily,
    Never,
}

impl RotationConfig {
    fn to_rotation(self) -> Rotation {
        match self {
            Self::Minutely => Rotation::MINUTELY,
            Self::Hourly => Rotation::HOURLY,
            Self::Daily => Rotation::DAILY,
            Self::Never => Rotation::NEVER,
        }
    }
}

/// The file sink plugin (`kind: file`).
pub struct FilePlugin;

impl LogPlugin for FilePlugin {
    fn kind(&self) -> &'static str {
        "file"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.dir.trim().is_empty() {
            return Err("dir is empty".to_owned());
        }
        if settings.filename_prefix.trim().is_empty() {
            return Err("filename_prefix is empty".to_owned());
        }
        if settings.max_files == Some(0) {
            return Err("max_files must be > 0".to_owned());
        }

        // The appender joins prefix/date/suffix with dots, so accept both
        // `log` and `.log` spellings and never emit a double dot.
        let suffix = settings.filename_suffix.trim_start_matches('.');
        let mut builder = RollingFileAppender::builder()
            .rotation(settings.rotation.to_rotation())
            .filename_prefix(settings.filename_prefix.clone());
        if !suffix.is_empty() {
            builder = builder.filename_suffix(suffix.to_owned());
        }
        if let Some(max_files) = settings.max_files {
            builder = builder.max_log_files(max_files);
        }
        let appender = builder
            .build(&settings.dir)
            .map_err(|error| format!("open {}: {error}", settings.dir))?;
        let (writer, guard) = tracing_appender::non_blocking(appender);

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
            Format::Json if !output.redact_fields.is_empty() => {
                return Err("redact_fields is not supported for json file output".to_owned());
            }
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

/// Registers the file plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(FilePlugin)
}

fn default_dir() -> String {
    "./logs".to_owned()
}

fn default_prefix() -> String {
    "rushwind".to_owned()
}

fn default_suffix() -> String {
    ".log".to_owned()
}

fn default_max_files() -> Option<usize> {
    Some(14)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_generic_and_rounded() {
        let settings = Settings::default();
        assert_eq!(settings.filename_prefix, "rushwind");
        assert_eq!(settings.filename_suffix, ".log");
        assert_eq!(settings.rotation, RotationConfig::Daily);
        assert_eq!(settings.max_files, Some(14));
    }

    #[test]
    fn register_exposes_the_file_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["file"]);
    }
}
