//! The plugin contract: a sink kind names a [`LogPlugin`], which builds
//! a tracing layer plus an optional lifecycle handle. The runtime owns
//! the subscriber and drives every handle through start/shutdown.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

use crate::config::OutputConfig;

/// A sink plugin: one `kind` string and a builder from its output
/// declaration.
pub trait LogPlugin: Send + Sync {
    /// The `kind` this plugin serves (for example `file`).
    fn kind(&self) -> &'static str;

    /// Builds the layer and optional lifecycle handle. Configuration
    /// errors fail startup; runtime failures are deferred to
    /// [`PluginHandle::start`].
    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String>;

    /// Build with the registry available, for decorators that embed
    /// another sink (sampling/rate-limit wrappers). Plain sinks use the
    /// default implementation.
    fn build_with_registry(
        &self,
        output: &OutputConfig,
        _registry: &PluginRegistry,
    ) -> Result<PluginOutput, String> {
        self.build(output)
    }
}

/// What a plugin contributes to the subscriber.
pub struct PluginOutput {
    /// The tracing layer (a format layer or a record-capture layer).
    pub layer: Box<dyn Layer<Registry> + Send + Sync>,
    /// Resources that need an explicit start/shutdown (writer channels,
    /// non-blocking guards, connection pools).
    pub handle: Option<Box<dyn PluginHandle>>,
}

/// A plugin's lifecycle handle. `start` runs after the application's
/// database is ready; `shutdown` drains the sink.
#[async_trait]
pub trait PluginHandle: Send {
    /// Starts the writer. A failure disables this output only.
    async fn start(&mut self, _ctx: &RuntimeContext<'_>) -> Result<(), String> {
        Ok(())
    }

    /// Stops the writer and flushes whatever it owns.
    async fn shutdown(&mut self);
}

/// The runtime context handed to plugin handles at start.
#[derive(Debug, Clone, Copy)]
pub struct RuntimeContext<'a> {
    /// The application's database DSN, when it has one (database sink).
    pub database_source: Option<&'a str>,
}

/// The registered sink plugins, keyed by kind.
pub struct PluginRegistry {
    plugins: HashMap<&'static str, Arc<dyn LogPlugin>>,
}

impl PluginRegistry {
    /// An empty registry (no sink kinds registered).
    pub fn new() -> Self {
        Self {
            plugins: HashMap::new(),
        }
    }

    /// Registers one plugin. A duplicate kind replaces the previous
    /// plugin (later registration wins).
    pub fn register<P: LogPlugin + 'static>(mut self, plugin: P) -> Self {
        self.plugins.insert(plugin.kind(), Arc::new(plugin));
        self
    }

    /// Registers one already-boxed plugin (for dynamic compositions).
    pub fn register_arc(&mut self, plugin: Arc<dyn LogPlugin>) {
        self.plugins.insert(plugin.kind(), plugin);
    }

    /// Looks up a plugin by kind.
    pub fn get(&self, kind: &str) -> Option<Arc<dyn LogPlugin>> {
        self.plugins.get(kind).cloned()
    }

    /// Every registered kind, sorted (for error messages and diagnostics).
    pub fn kinds(&self) -> Vec<&'static str> {
        let mut kinds: Vec<&'static str> = self.plugins.keys().copied().collect();
        kinds.sort_unstable();
        kinds
    }
}

impl Default for PluginRegistry {
    fn default() -> Self {
        Self::new()
    }
}
