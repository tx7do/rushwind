//! Sink decorators: `sampling` keeps one event in N, `rate_limit` caps
//! events per second. Both wrap an `inner` sink declared with the same
//! shape as a normal output, so any registered plugin can be governed
//! without changing that plugin.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rushwind_logging::{filter_for, LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
use serde::Deserialize;
use serde_yaml::Value;
use tracing_subscriber::layer::Layer;

#[derive(Debug, Clone, Deserialize)]
struct SamplingSettings {
    #[serde(default = "default_every")]
    every: usize,
    inner: Value,
}

#[derive(Debug, Clone, Deserialize)]
struct RateLimitSettings {
    max_per_second: u32,
    inner: Value,
}

/// The sampling decorator (`kind: sampling`).
pub struct SamplingPlugin;

impl LogPlugin for SamplingPlugin {
    fn kind(&self) -> &'static str {
        "sampling"
    }

    fn build(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
        Err("sampling requires a registry; use build_with_registry".to_owned())
    }

    fn build_with_registry(
        &self,
        output: &OutputConfig,
        registry: &PluginRegistry,
    ) -> Result<PluginOutput, String> {
        let settings: SamplingSettings = output.settings_as()?;
        if settings.every == 0 {
            return Err("every must be > 0".to_owned());
        }
        let inner_output: OutputConfig =
            serde_yaml::from_value(settings.inner).map_err(|error| format!("inner: {error}"))?;
        let inner = build_inner(&inner_output, registry)?;

        let counter = AtomicUsize::new(0);
        let sample = tracing_subscriber::filter::filter_fn(move |_meta| {
            counter.fetch_add(1, Ordering::Relaxed) % settings.every == 0
        });
        let layer = inner
            .layer
            .with_filter(filter_for(
                inner_output.level,
                &inner_output.exclude_targets,
            ))
            .with_filter(sample);
        Ok(PluginOutput {
            layer: Box::new(layer),
            handle: inner.handle,
        })
    }
}

/// The per-second rate-limit decorator (`kind: rate_limit`).
pub struct RateLimitPlugin;

impl LogPlugin for RateLimitPlugin {
    fn kind(&self) -> &'static str {
        "rate_limit"
    }

    fn build(&self, _output: &OutputConfig) -> Result<PluginOutput, String> {
        Err("rate_limit requires a registry; use build_with_registry".to_owned())
    }

    fn build_with_registry(
        &self,
        output: &OutputConfig,
        registry: &PluginRegistry,
    ) -> Result<PluginOutput, String> {
        let settings: RateLimitSettings = output.settings_as()?;
        if settings.max_per_second == 0 {
            return Err("max_per_second must be > 0".to_owned());
        }
        let inner_output: OutputConfig =
            serde_yaml::from_value(settings.inner).map_err(|error| format!("inner: {error}"))?;
        let inner = build_inner(&inner_output, registry)?;

        let limit = settings.max_per_second;
        let state = Mutex::new((Instant::now(), 0u32));
        let rate = tracing_subscriber::filter::filter_fn(move |_meta| {
            let mut guard = state.lock().expect("rate limit lock");
            let now = Instant::now();
            if now.duration_since(guard.0) >= Duration::from_secs(1) {
                *guard = (now, 0);
            }
            if guard.1 < limit {
                guard.1 += 1;
                true
            } else {
                false
            }
        });
        let layer = inner
            .layer
            .with_filter(filter_for(
                inner_output.level,
                &inner_output.exclude_targets,
            ))
            .with_filter(rate);
        Ok(PluginOutput {
            layer: Box::new(layer),
            handle: inner.handle,
        })
    }
}

fn build_inner(
    inner_output: &OutputConfig,
    registry: &PluginRegistry,
) -> Result<PluginOutput, String> {
    let plugin = registry.get(&inner_output.kind).ok_or_else(|| {
        format!(
            "inner kind `{}` is not registered; registered: {}",
            inner_output.kind,
            registry.kinds().join(", ")
        )
    })?;
    plugin.build_with_registry(inner_output, registry)
}

/// Registers `sampling` and `rate_limit`.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(SamplingPlugin).register(RateLimitPlugin)
}

fn default_every() -> usize {
    10
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_both_decorators() {
        assert_eq!(
            register(PluginRegistry::new()).kinds(),
            vec!["rate_limit", "sampling"]
        );
    }

    #[test]
    fn sampling_settings_parse() {
        let settings: SamplingSettings =
            serde_yaml::from_str("every: 3\ninner:\n  kind: discard\n").expect("settings");
        assert_eq!(settings.every, 3);
        let inner: OutputConfig = serde_yaml::from_value(settings.inner).expect("inner");
        assert_eq!(inner.kind, "discard");
    }
}
