//! The discard sink: accepts every event and writes nothing. Useful in
//! tests/benchmarks and as a deliberate off switch for a configured
//! output while keeping the rest of the topology intact.

use rushwind_logging::{LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

/// The null plugin (`kind: null`).
pub struct NullPlugin;

impl LogPlugin for NullPlugin {
    fn kind(&self) -> &'static str {
        "null"
    }

    fn build(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
        let layer: Box<dyn Layer<Registry> + Send + Sync> =
            Box::new(tracing_subscriber::layer::Identity::new());
        Ok(PluginOutput {
            layer,
            handle: None,
        })
    }
}

/// Registers the null plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(NullPlugin)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_null_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["null"]);
    }
}
