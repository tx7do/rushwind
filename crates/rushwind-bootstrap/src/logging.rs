//! Process-level logging assembly: the built-in sink registry selected
//! by this crate's `logging*` features, plus the init entry points.
//!
//! The app calls [`init_from_file`] (or [`init_from_optional_yaml`])
//! before loading the rest of its configuration, so startup failures
//! have an outlet. The returned [`Logging`] handle must be kept alive
//! for the process lifetime and driven through [`Logging::start`] once
//! the database is ready and [`Logging::shutdown`] at exit.
//!
//! Third-party sinks implement `rushwind_logging::LogPlugin` and build
//! their own registry via [`init_with`] (or `default_registry()` plus
//! `PluginRegistry::register`).

use std::path::Path;

pub use rushwind_logging::{
    sink_stats, Logging, LoggingConfig, PluginRegistry, RuntimeContext, SinkStats,
};
#[cfg(feature = "logging-memory")]
pub use rushwind_logging_memory::{recent, snapshot};

/// The registry of every built-in sink enabled by the `logging*`
/// features. `logging` itself always brings stdout/stderr.
pub fn default_registry() -> PluginRegistry {
    let registry = PluginRegistry::new();
    let registry = rushwind_logging_stdout::register(registry);
    #[cfg(feature = "logging-file")]
    let registry = rushwind_logging_file::register(registry);
    #[cfg(feature = "logging-database")]
    let registry = rushwind_logging_database::register(registry);
    #[cfg(feature = "logging-fluent")]
    let registry = rushwind_logging_fluent::register(registry);
    #[cfg(feature = "logging-http")]
    let registry = rushwind_logging_http::register(registry);
    #[cfg(feature = "logging-null")]
    let registry = rushwind_logging_null::register(registry);
    #[cfg(feature = "logging-syslog")]
    let registry = rushwind_logging_syslog::register(registry);
    #[cfg(feature = "logging-loki")]
    let registry = rushwind_logging_loki::register(registry);
    #[cfg(feature = "logging-otlp")]
    let registry = rushwind_logging_otlp::register(registry);
    #[cfg(feature = "logging-journald")]
    let registry = rushwind_logging_journald::register(registry);
    #[cfg(feature = "logging-redis")]
    let registry = rushwind_logging_redis::register(registry);
    #[cfg(feature = "logging-memory")]
    let registry = rushwind_logging_memory::register(registry);
    #[cfg(feature = "logging-archive")]
    let registry = rushwind_logging_archive::register(registry);
    #[cfg(feature = "logging-nats")]
    let registry = rushwind_logging_nats::register(registry);
    #[cfg(feature = "logging-kafka")]
    let registry = rushwind_logging_kafka::register(registry);
    #[cfg(feature = "logging-amqp")]
    let registry = rushwind_logging_amqp::register(registry);
    #[cfg(feature = "logging-pulsar")]
    let registry = rushwind_logging_pulsar::register(registry);
    #[cfg(feature = "logging-eventlog")]
    let registry = rushwind_logging_eventlog::register(registry);
    #[cfg(feature = "logging-governor")]
    let registry = rushwind_logging_governor::register(registry);
    registry
}

/// Reads an optional `logger.yaml` (missing = default stdout output)
/// and installs the process-global subscriber over the built-in sinks.
pub fn init_from_file(path: impl AsRef<Path>) -> Result<Logging, String> {
    rushwind_logging::init_from_file(path, default_registry())
}

/// Parses the optional `logger.yaml` text and installs the global
/// subscriber over the built-in sinks.
pub fn init_from_optional_yaml(text: Option<&str>) -> Result<Logging, String> {
    let config = LoggingConfig::from_optional_yaml(text)?;
    init_with(config, default_registry())
}

/// Installs the global subscriber over an explicit registry (third-party
/// plugins, or a hand-picked subset).
pub fn init_with(config: LoggingConfig, registry: PluginRegistry) -> Result<Logging, String> {
    rushwind_logging::init(config, registry)
}
