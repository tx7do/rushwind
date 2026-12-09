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

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::registry::Registry;

    struct Stub(&'static str);

    impl LogPlugin for Stub {
        fn kind(&self) -> &'static str {
            self.0
        }

        fn build(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
            Ok(PluginOutput {
                layer: Box::new(tracing_subscriber::fmt::layer()),
                handle: None,
            })
        }
    }

    struct Decorator(&'static str);

    impl LogPlugin for Decorator {
        fn kind(&self) -> &'static str {
            self.0
        }

        fn build(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
            Err("decorator needs the registry".into())
        }

        fn build_with_registry(
            &self,
            _output: &OutputConfig,
            registry: &PluginRegistry,
        ) -> Result<PluginOutput, String> {
            let _ = registry.kinds();
            Ok(PluginOutput {
                layer: Box::new(tracing_subscriber::fmt::layer()),
                handle: None,
            })
        }
    }

    fn output() -> OutputConfig {
        OutputConfig::stdout()
    }

    #[test]
    fn a_registered_plugin_resolves_by_kind() {
        let registry = PluginRegistry::new().register(Stub("file"));
        assert_eq!(registry.get("file").expect("registered").kind(), "file");
        assert!(registry.get("stdout").is_none());
    }

    #[test]
    fn kinds_are_sorted() {
        let registry = PluginRegistry::new()
            .register(Stub("z"))
            .register(Stub("a"))
            .register(Stub("m"));
        assert_eq!(registry.kinds(), vec!["a", "m", "z"]);
    }

    #[test]
    fn a_duplicate_kind_later_registration_wins() {
        let registry = PluginRegistry::new()
            .register(Stub("file"))
            .register(Stub("file"));
        assert_eq!(registry.kinds(), vec!["file"]);
        assert_eq!(registry.get("file").expect("registered").kind(), "file");
    }

    #[test]
    fn register_arc_replaces_a_same_kind_plugin() {
        let mut registry = PluginRegistry::new().register(Stub("file"));
        registry.register_arc(Arc::new(Stub("file")));
        assert_eq!(registry.kinds(), vec!["file"]);
    }

    #[test]
    fn an_empty_registry_has_no_kinds() {
        assert!(PluginRegistry::new().kinds().is_empty());
        assert!(PluginRegistry::default().kinds().is_empty());
    }

    #[test]
    fn a_plain_plugin_builds_through_the_default_registry_path() {
        let registry = PluginRegistry::new().register(Stub("file"));
        let plugin = registry.get("file").expect("registered");
        assert!(plugin.build_with_registry(&output(), &registry).is_ok());
    }

    #[test]
    fn a_decorator_builds_through_the_registry_path() {
        let registry = PluginRegistry::new().register(Decorator("sample"));
        let plugin = registry.get("sample").expect("registered");
        assert!(plugin.build(&output()).is_err());
        assert!(plugin.build_with_registry(&output(), &registry).is_ok());
    }

    #[test]
    fn the_default_handle_hooks_are_no_ops() {
        struct Handle;
        #[async_trait]
        impl PluginHandle for Handle {
            async fn shutdown(&mut self) {}
        }
        let ctx = RuntimeContext {
            database_source: None,
        };
        let mut handle = Handle;
        let _: Box<dyn Layer<Registry>> = Box::new(tracing_subscriber::fmt::layer());
        // The default `start` is a success.
        assert!(futures_block_on(handle.start(&ctx)).is_ok());
        futures_block_on(handle.shutdown());
    }

    /// Minimal blocking runner: these hooks are trivially ready.
    fn futures_block_on<F: std::future::Future>(f: F) -> F::Output {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        rt.block_on(f)
    }
}
