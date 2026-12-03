//! The discard sink: accepts every event and writes nothing. Useful in
//! tests/benchmarks and as a deliberate off switch for a configured
//! output while keeping the rest of the topology intact. `kind: discard`
//! is the YAML-safe spelling (`null` is a YAML null unless quoted).

use rushwind_logging::{LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
use tracing_subscriber::layer::Layer;
use tracing_subscriber::registry::Registry;

/// The discard plugin (`kind: discard`; `"null"` is a quoted alias).
pub struct NullPlugin {
    kind: &'static str,
}

impl LogPlugin for NullPlugin {
    fn kind(&self) -> &'static str {
        self.kind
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

/// Registers `discard` and the quoted `"null"` alias.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry
        .register(NullPlugin { kind: "discard" })
        .register(NullPlugin { kind: "null" })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_null_kind() {
        assert_eq!(
            register(PluginRegistry::new()).kinds(),
            vec!["discard", "null"]
        );
    }
}
