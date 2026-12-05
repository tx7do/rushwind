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

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::watch;
use tracing_subscriber::registry::Registry;
use tracing_subscriber::reload;
use tracing_subscriber::{layer::Layer, prelude::*};

mod config;
mod layer;
mod plugin;
mod queue;
mod record;
mod redact;
mod task;

pub use config::{de_duration, parse_duration, Format, LoggingConfig, LoggingFile, OutputConfig};
pub use layer::{allowed, filter_for, record_layer, RecordLayer, RecordSink, SinkFilter};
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
    /// One live handle per installed output filter, in output order —
    /// the hot-reload surface (absent entries mean the application
    /// assembled the filter itself).
    pub filter_handles: Vec<reload::Handle<SinkFilter, Registry>>,
}

/// The live logging assembly: plugin lifecycle handles.
pub struct Logging {
    handles: Vec<Box<dyn PluginHandle>>,
    reload: Option<ReloadRuntime>,
}

/// The hot-reload runtime: the config file's mtime watch plus one
/// live filter handle per output, in output order.
struct ReloadRuntime {
    path: PathBuf,
    interval: Duration,
    kinds: Vec<String>,
    handles: Vec<reload::Handle<SinkFilter, Registry>>,
    stop: watch::Sender<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ReloadRuntime {
    fn spawn(&mut self) {
        let (stop_tx, stop_rx) = watch::channel(false);
        self.stop = stop_tx;
        let runtime = ReloadTask {
            path: self.path.clone(),
            interval: self.interval,
            kinds: self.kinds.clone(),
            handles: self.handles.clone(),
            stop: stop_rx,
        };
        let join = tokio::spawn(run_reload(runtime));
        *self.task.lock().expect("logging reload lock") = Some(join);
    }

    async fn stop(&mut self) {
        let _ = self.stop.send(true);
        let join = self.task.lock().expect("logging reload lock").take();
        if let Some(join) = join {
            if tokio::time::timeout(Duration::from_secs(2), join)
                .await
                .is_err()
            {
                eprintln!("[rushwind.logging] reload watcher did not stop within 2s");
            }
        }
    }
}

/// Everything the spawned watcher needs; owned by the task.
struct ReloadTask {
    path: PathBuf,
    interval: Duration,
    kinds: Vec<String>,
    handles: Vec<reload::Handle<SinkFilter, Registry>>,
    stop: watch::Receiver<bool>,
}

impl Logging {
    /// Wraps the plugin handles (for applications composing their own
    /// subscriber from [`layers`]).
    pub fn new(handles: Vec<Box<dyn PluginHandle>>) -> Self {
        Self {
            handles,
            reload: None,
        }
    }

    /// Wraps the plugin handles and arms the per-output filter
    /// hot-reload watcher over `path`. A zero interval disables the
    /// watcher (the filters stay fixed for the process lifetime).
    fn with_reload(
        handles: Vec<Box<dyn PluginHandle>>,
        path: PathBuf,
        interval: Duration,
        kinds: Vec<String>,
        filter_handles: Vec<reload::Handle<SinkFilter, Registry>>,
    ) -> Self {
        let reload = if interval.is_zero() {
            None
        } else {
            Some(ReloadRuntime {
                path,
                interval,
                kinds,
                handles: filter_handles,
                stop: watch::channel(false).0,
                task: Mutex::new(None),
            })
        };
        Self { handles, reload }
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
        if let Some(reload) = self.reload.as_mut() {
            reload.spawn();
        }
    }

    /// Stops every plugin handle (draining writers and flushing guards).
    pub async fn shutdown(mut self) {
        if let Some(reload) = self.reload.as_mut() {
            reload.stop().await;
        }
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
    let mut filter_handles: Vec<reload::Handle<SinkFilter, Registry>> =
        Vec::with_capacity(config.outputs.len());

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
        let (filter, filter_handle) = tracing_subscriber::reload::Layer::new(filter_for(
            output.level,
            &output.exclude_targets,
        ));
        layers.push(Box::new(built.layer.with_filter(filter)));
        filter_handles.push(filter_handle);
        if let Some(handle) = built.handle {
            handles.push(handle);
        }
    }

    Ok(BuiltLogging {
        layers,
        handles,
        filter_handles,
    })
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
/// The per-output filters hot-reload from the file while the process
/// runs (see `LoggingConfig::reload_interval`).
pub fn init_from_file(path: impl AsRef<Path>, registry: PluginRegistry) -> Result<Logging, String> {
    let path = path.as_ref();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    let config = LoggingConfig::from_optional_yaml(text.as_deref())?;
    let kinds: Vec<String> = config.outputs.iter().map(|o| o.kind.clone()).collect();
    let interval = config.reload_interval;
    let built = layers(&config, &registry)?;
    install(built.layers)?;
    Ok(Logging::with_reload(
        built.handles,
        path.to_path_buf(),
        interval,
        kinds,
        built.filter_handles,
    ))
}

/// Builds the layers and installs the process-global subscriber. Must
/// not race another global subscriber install.
pub fn init(config: LoggingConfig, registry: PluginRegistry) -> Result<Logging, String> {
    let built = layers(&config, &registry)?;
    install(built.layers)?;
    Ok(Logging::new(built.handles))
}

/// Installs the process-global subscriber over the built layers.
fn install(layers: Vec<BoxedLayer>) -> Result<(), String> {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(layers)
        .with(env_filter)
        .try_init()
        .map_err(|error| format!("install logging subscriber: {error}"))
}

/// The hot-reload watcher: polls the config file's mtime and swaps the
/// installed per-output filters when only levels/exclusions changed.
async fn run_reload(task: ReloadTask) {
    let ReloadTask {
        path,
        interval,
        kinds,
        handles,
        mut stop,
    } = task;
    // The watched state is the file's *content*, not its mtime: a
    // rewrite can land on the same timestamp as the previous save (a
    // coarse or busy filesystem, two quick saves), and an mtime-only
    // check would then skip it and never look again. Reading the file
    // each tick also means an atomic-replace that keeps the mtime is
    // still noticed.
    let mut last: Option<String> = std::fs::read_to_string(&path).ok();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = tokio::time::sleep(interval) => {
                let text = match std::fs::read_to_string(&path) {
                    Ok(text) => text,
                    Err(error) => {
                        eprintln!("[rushwind.logging] reload read {}: {error}", path.display());
                        continue;
                    }
                };
                if last.as_deref() == Some(text.as_str()) {
                    continue;
                }
                last = Some(text.clone());
                let config = match LoggingConfig::from_optional_yaml(Some(&text)) {
                    Ok(config) => config,
                    Err(error) => {
                        eprintln!("[rushwind.logging] reload skipped: {error}");
                        continue;
                    }
                };
                let Some(filters) = reload_filters(&kinds, &config) else {
                    eprintln!(
                        "[rushwind.logging] reload skipped: the output set changed \
                         (add/remove/kind); restart to apply the new topology"
                    );
                    continue;
                };
                for (handle, filter) in handles.iter().zip(filters) {
                    // Err means the subscriber was dropped — the process
                    // is tearing down; nothing left to reload.
                    let _ = handle.modify(|current| *current = filter);
                }
                tracing::info!(
                    target: "rushwind.logging",
                    "log output filters reloaded from {}",
                    path.display()
                );
            }
        }
    }
}

/// Maps a re-parsed config onto the installed filters. `Some` only when
/// the topology matches slot for slot (count and kind); anything else
/// needs a restart.
fn reload_filters(kinds: &[String], config: &LoggingConfig) -> Option<Vec<SinkFilter>> {
    if config.outputs.len() != kinds.len()
        || config
            .outputs
            .iter()
            .zip(kinds)
            .any(|(output, kind)| output.kind != *kind)
    {
        return None;
    }
    Some(
        config
            .outputs
            .iter()
            .map(|output| filter_for(output.level, &output.exclude_targets))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::level_filters::LevelFilter;

    fn config(yaml: &str) -> LoggingConfig {
        LoggingConfig::from_optional_yaml(Some(yaml)).expect("config")
    }

    #[test]
    fn reload_interval_defaults_to_five_seconds() {
        let parsed = config(
            "logger:
  outputs:
    - kind: stdout
",
        );
        assert_eq!(parsed.reload_interval, Duration::from_secs(5));
        let disabled = config(
            "logger:
  reload_interval: 0s
  outputs:
    - kind: stdout
",
        );
        assert!(disabled.reload_interval.is_zero());
    }

    #[test]
    fn reload_maps_same_topology_onto_new_filters() {
        let kinds = vec!["stdout".to_owned(), "file".to_owned()];
        let updated = config(
            "logger:
  outputs:
    - kind: stdout
      level: warn
    - kind: file
      level: debug
      exclude_targets: [sqlx]
",
        );
        let filters = reload_filters(&kinds, &updated).expect("same topology");
        assert_eq!(
            filters,
            vec![
                SinkFilter::new(LevelFilter::WARN, Vec::new()),
                SinkFilter::new(LevelFilter::DEBUG, vec!["sqlx".to_owned()]),
            ]
        );
    }

    #[test]
    fn reload_refuses_topology_changes() {
        let kinds = vec!["stdout".to_owned()];
        // An empty output list normalizes to stdout, which is the same
        // topology, not a change.
        let swapped = config(
            "logger:
  outputs:
    - kind: file
",
        );
        assert!(reload_filters(&kinds, &swapped).is_none());
        let more = config(
            "logger:
  outputs:
    - kind: stdout
    - kind: file
",
        );
        assert!(reload_filters(&kinds, &more).is_none());
    }
}
