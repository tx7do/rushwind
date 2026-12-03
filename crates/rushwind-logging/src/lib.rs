//! Pluggable runtime logging for RushWind.
//!
//! One `tracing` subscriber fans events into the sink plugins the
//! application registered. The contract crate owns the subscriber
//! skeleton, the record/field capture and the plugin registry; each
//! sink lives in its own `rushwind-logging-<sink>` engine crate and is
//! pulled in through `rushwind-bootstrap`'s `logging-*` features (or
//! registered explicitly by the application).
//!
//! # Composition
//!
//! [`init`] installs the process-global subscriber (the app's main
//! entry does this before config loading, so startup failures have an
//! outlet). Applications composing their own subscriber — OTel tracer
//! layers, a custom reader — call [`layers`] and add the returned
//! layers to their own `tracing_subscriber::registry()`, then wrap the
//! handles in [`Logging`] for start/shutdown.
//!
//! # Lifecycle
//!
//! Plugins may defer resource creation to [`Logging::start`], which the
//! application calls once its database is ready (the database sink
//! connects, creates its table when configured, and spawns its writer
//! there). [`Logging::shutdown`] drains writers and flushes non-blocking
//! file/stdout guards.

use std::path::Path;

use tracing_subscriber::registry::Registry;
use tracing_subscriber::{layer::Layer, prelude::*};

mod config;
mod layer;
mod plugin;
mod queue;
mod record;
mod redact;
mod task;

pub use config::{de_duration, parse_duration, Format, LoggingConfig, LoggingFile, OutputConfig};
pub use layer::{allowed, filter_for, record_layer, RecordLayer, RecordSink};
pub use plugin::{LogPlugin, PluginHandle, PluginOutput, PluginRegistry, RuntimeContext};
pub use queue::{
    register_stream_stats, sink_stats, QueueReceiver, QueueSink, SinkStats, StreamDropCounter,
};
pub use record::LogRecord;
pub use redact::{RedactingFields, RedactingJson};
pub use task::{warn_throttled, TaskHandle};

/// The boxed layer type every sink plugin contributes.
pub type BoxedLayer = Box<dyn Layer<Registry> + Send + Sync>;
/// The boxed lifecycle handle every sink plugin contributes.
pub type BoxedHandle = Box<dyn PluginHandle>;

/// The built layers plus their lifecycle handles (for applications
/// composing their own subscriber).
pub struct BuiltLogging {
    /// The sink layers, ready to add to a registry.
    pub layers: Vec<BoxedLayer>,
    /// The lifecycle handles, ready to wrap in [`Logging`].
    pub handles: Vec<BoxedHandle>,
}

/// The live logging assembly: plugin lifecycle handles.
pub struct Logging {
    handles: Vec<Box<dyn PluginHandle>>,
}

impl Logging {
    /// Wraps the plugin handles (for applications composing their own
    /// subscriber from [`layers`]).
    pub fn new(handles: Vec<Box<dyn PluginHandle>>) -> Self {
        Self { handles }
    }

    /// Starts every plugin handle. A failure disables that output only:
    /// the handle is dropped and its sink's queue closes, while the
    /// other outputs and the process keep running.
    pub async fn start(&mut self, ctx: &RuntimeContext<'_>) {
        let mut kept = Vec::with_capacity(self.handles.len());
        for mut handle in self.handles.drain(..) {
            match handle.start(ctx).await {
                Ok(()) => kept.push(handle),
                Err(error) => eprintln!("[rushwind.logging] sink disabled: {error}"),
            }
        }
        self.handles = kept;
    }

    /// Stops every plugin handle (draining writers and flushing guards).
    pub async fn shutdown(mut self) {
        for mut handle in self.handles.drain(..) {
            handle.shutdown().await;
        }
    }
}

/// Builds the layers and lifecycle handles without installing a
/// subscriber. Applications composing their own subscriber use this;
/// [`init`] is the convenience path.
pub fn layers(config: &LoggingConfig, registry: &PluginRegistry) -> Result<BuiltLogging, String> {
    config.validate()?;
    let mut layers: Vec<BoxedLayer> = Vec::with_capacity(config.outputs.len());
    let mut handles: Vec<BoxedHandle> = Vec::new();

    for (index, output) in config.outputs.iter().enumerate() {
        let plugin = registry.get(&output.kind).ok_or_else(|| {
            format!(
                "logger.outputs[{index}]: unknown log sink kind `{}`; registered: {}",
                output.kind,
                registry.kinds().join(", ")
            )
        })?;
        let built = plugin
            .build_with_registry(output, registry)
            .map_err(|error| format!("logger.outputs[{index}] ({}): {error}", output.kind))?;
        let filter = filter_for(output.level, &output.exclude_targets);
        layers.push(Box::new(built.layer.with_filter(filter)));
        if let Some(handle) = built.handle {
            handles.push(handle);
        }
    }

    Ok(BuiltLogging { layers, handles })
}

/// Parses optional `logger.yaml` text, builds the layers, and installs
/// the process-global subscriber.
pub fn init_from_optional_yaml(
    text: Option<&str>,
    registry: PluginRegistry,
) -> Result<Logging, String> {
    let config = LoggingConfig::from_optional_yaml(text)?;
    init(config, registry)
}

/// Reads an optional `logger.yaml` file (a missing file keeps the
/// default stdout output) and installs the process-global subscriber.
pub fn init_from_file(path: impl AsRef<Path>, registry: PluginRegistry) -> Result<Logging, String> {
    let path = path.as_ref();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    init_from_optional_yaml(text.as_deref(), registry)
}

/// Builds the layers and installs the process-global subscriber. Must
/// not race another global subscriber install.
pub fn init(config: LoggingConfig, registry: PluginRegistry) -> Result<Logging, String> {
    let built = layers(&config, &registry)?;
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(built.layers)
        .with(env_filter)
        .try_init()
        .map_err(|error| format!("install logging subscriber: {error}"))?;
    Ok(Logging::new(built.handles))
}
