//! Sink decorators: `sampling` keeps one event in N or samples by
//! probability, `rate_limit` applies a token bucket. Both wrap an
//! `inner` sink and may scope their policy to target prefixes, with
//! per-target `rules` overriding the default policy.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use rushwind_logging::{filter_for, LogPlugin, OutputConfig, PluginOutput, PluginRegistry};
use serde::Deserialize;
use serde_yaml::Value;
use tracing_subscriber::layer::Layer;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct SamplingPolicy {
    #[serde(default)]
    every: Option<usize>,
    #[serde(default)]
    probability: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SamplingSettings {
    #[serde(default)]
    every: Option<usize>,
    #[serde(default)]
    probability: Option<f64>,
    #[serde(default)]
    targets: Vec<String>,
    #[serde(default)]
    rules: BTreeMap<String, SamplingPolicy>,
    inner: Value,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RatePolicy {
    #[serde(default)]
    max_per_second: Option<u32>,
    #[serde(default)]
    burst: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RateLimitSettings {
    #[serde(default)]
    max_per_second: Option<u32>,
    #[serde(default)]
    burst: Option<u32>,
    #[serde(default)]
    targets: Vec<String>,
    #[serde(default)]
    rules: BTreeMap<String, RatePolicy>,
    inner: Value,
}

enum Sampler {
    Every { counter: AtomicUsize, every: usize },
    Probability { state: AtomicU64, probability: f64 },
}

impl Sampler {
    fn from_policy(policy: &SamplingPolicy) -> Result<Option<Arc<Self>>, String> {
        match (policy.every, policy.probability) {
            (None, None) => Ok(None),
            (Some(every), None) if every > 0 => Ok(Some(Arc::new(Self::Every {
                counter: AtomicUsize::new(0),
                every,
            }))),
            (None, Some(probability)) if (0.0..=1.0).contains(&probability) => {
                Ok(Some(Arc::new(Self::Probability {
                    state: AtomicU64::new(0x9E37_79B9_7F4A_7C15),
                    probability,
                })))
            }
            _ => Err("set exactly one of `every` (> 0) or `probability` (0.0..=1.0)".to_owned()),
        }
    }

    fn allow(&self) -> bool {
        match self {
            Self::Every { counter, every } => counter.fetch_add(1, Ordering::Relaxed) % *every == 0,
            Self::Probability { state, probability } => {
                let mut seed = state.load(Ordering::Relaxed);
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                state.store(seed, Ordering::Relaxed);
                let unit = (seed >> 11) as f64 / ((1u64 << 53) as f64);
                unit < *probability
            }
        }
    }
}

struct SamplingPlan {
    default: Option<Arc<Sampler>>,
    rules: Vec<(String, Arc<Sampler>)>,
    targets: Vec<String>,
}

impl SamplingPlan {
    fn allow(&self, target: &str) -> bool {
        if !self.targets.is_empty() && !self.targets.iter().any(|prefix| target.starts_with(prefix))
        {
            return true;
        }
        let rule = self
            .rules
            .iter()
            .filter(|(prefix, _)| target.starts_with(prefix))
            .max_by_key(|(prefix, _)| prefix.len())
            .map(|(_, sampler)| sampler);
        match rule.or(self.default.as_ref()) {
            Some(sampler) => sampler.allow(),
            None => true,
        }
    }
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl Bucket {
    fn new(burst: f64) -> Self {
        Self {
            tokens: burst,
            last: Instant::now(),
        }
    }

    fn allow(&mut self, rate: f64, burst: f64) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * rate).min(burst);
        self.last = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

type RateBucket = (Arc<Mutex<Bucket>>, f64, f64);

struct RatePlan {
    default: Option<RateBucket>,
    rules: Vec<(String, RateBucket)>,
    targets: Vec<String>,
}

impl RatePlan {
    fn allow(&self, target: &str) -> bool {
        if !self.targets.is_empty() && !self.targets.iter().any(|prefix| target.starts_with(prefix))
        {
            return true;
        }
        let rule = self
            .rules
            .iter()
            .filter(|(prefix, _)| target.starts_with(prefix))
            .max_by_key(|(prefix, _)| prefix.len())
            .map(|(_, bucket)| bucket)
            .or(self.default.as_ref());
        match rule {
            Some((bucket, rate, burst)) => {
                bucket.lock().expect("rate limit lock").allow(*rate, *burst)
            }
            None => true,
        }
    }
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
        validate_targets(&settings.targets)?;
        let rules = build_sampling_rules(&settings.rules)?;
        let default = SamplingPolicy {
            every: settings.every,
            probability: settings.probability,
        };
        let default = match Sampler::from_policy(&default)? {
            Some(sampler) => Some(sampler),
            None if rules.is_empty() => Sampler::from_policy(&SamplingPolicy {
                every: Some(10),
                probability: None,
            })?,
            None => None,
        };
        let plan = Arc::new(SamplingPlan {
            default,
            rules,
            targets: settings.targets,
        });

        let inner_output: OutputConfig =
            serde_yaml::from_value(settings.inner).map_err(|error| format!("inner: {error}"))?;
        let inner = build_inner(&inner_output, registry)?;

        let sample = tracing_subscriber::filter::filter_fn(move |meta| plan.allow(meta.target()));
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

/// The token-bucket rate-limit decorator (`kind: rate_limit`).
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
        validate_targets(&settings.targets)?;
        let rules = build_rate_rules(&settings.rules)?;
        let default = build_rate_bucket(&RatePolicy {
            max_per_second: settings.max_per_second,
            burst: settings.burst,
        })?;
        if default.is_none() && rules.is_empty() {
            return Err("set max_per_second or at least one rule".to_owned());
        }
        let plan = Arc::new(RatePlan {
            default,
            rules,
            targets: settings.targets,
        });

        let inner_output: OutputConfig =
            serde_yaml::from_value(settings.inner).map_err(|error| format!("inner: {error}"))?;
        let inner = build_inner(&inner_output, registry)?;

        let rate = tracing_subscriber::filter::filter_fn(move |meta| plan.allow(meta.target()));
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

fn build_sampling_rules(
    rules: &BTreeMap<String, SamplingPolicy>,
) -> Result<Vec<(String, Arc<Sampler>)>, String> {
    let mut built = Vec::with_capacity(rules.len());
    for (prefix, policy) in rules {
        if prefix.trim().is_empty() {
            return Err("rules carries an empty target prefix".to_owned());
        }
        let sampler = Sampler::from_policy(policy)?
            .ok_or_else(|| format!("rule `{prefix}` sets neither every nor probability"))?;
        built.push((prefix.clone(), sampler));
    }
    Ok(built)
}

fn build_rate_rules(
    rules: &BTreeMap<String, RatePolicy>,
) -> Result<Vec<(String, RateBucket)>, String> {
    let mut built = Vec::with_capacity(rules.len());
    for (prefix, policy) in rules {
        if prefix.trim().is_empty() {
            return Err("rules carries an empty target prefix".to_owned());
        }
        let bucket = build_rate_bucket(policy)?
            .ok_or_else(|| format!("rule `{prefix}` sets no max_per_second"))?;
        built.push((prefix.clone(), bucket));
    }
    Ok(built)
}

fn build_rate_bucket(policy: &RatePolicy) -> Result<Option<RateBucket>, String> {
    let Some(max_per_second) = policy.max_per_second else {
        if policy.burst.is_some() {
            return Err("burst requires max_per_second".to_owned());
        }
        return Ok(None);
    };
    if max_per_second == 0 {
        return Err("max_per_second must be > 0".to_owned());
    }
    if policy.burst == Some(0) {
        return Err("burst must be > 0".to_owned());
    }
    let rate = f64::from(max_per_second);
    let burst = f64::from(policy.burst.unwrap_or(max_per_second));
    Ok(Some((
        Arc::new(Mutex::new(Bucket::new(burst))),
        rate,
        burst,
    )))
}

fn validate_targets(targets: &[String]) -> Result<(), String> {
    if targets.iter().any(|target| target.trim().is_empty()) {
        return Err("targets carries an empty entry".to_owned());
    }
    Ok(())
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
        let settings: SamplingSettings = serde_yaml::from_str(
            "every: 3\nrules:\n  rushwind.http:\n    probability: 0.5\ninner:\n  kind: discard\n",
        )
        .expect("settings");
        assert_eq!(settings.every, Some(3));
        assert_eq!(settings.rules["rushwind.http"].probability, Some(0.5));
        let inner: OutputConfig = serde_yaml::from_value(settings.inner).expect("inner");
        assert_eq!(inner.kind, "discard");
    }

    #[test]
    fn probability_sampler_honors_the_bounds() {
        let never = Sampler::Probability {
            state: AtomicU64::new(1),
            probability: 0.0,
        };
        assert!(!never.allow());
        let always = Sampler::Probability {
            state: AtomicU64::new(1),
            probability: 1.0,
        };
        assert!(always.allow());
    }

    #[test]
    fn token_bucket_allows_the_initial_burst_then_stops() {
        let mut bucket = Bucket::new(2.0);
        assert!(bucket.allow(1.0, 2.0));
        assert!(bucket.allow(1.0, 2.0));
        assert!(!bucket.allow(1.0, 2.0));
    }

    #[test]
    fn longest_prefix_rule_wins() {
        let plan = SamplingPlan {
            default: None,
            rules: vec![
                (
                    "rushwind".to_owned(),
                    Arc::new(Sampler::Probability {
                        state: AtomicU64::new(1),
                        probability: 1.0,
                    }),
                ),
                (
                    "rushwind.admin".to_owned(),
                    Arc::new(Sampler::Probability {
                        state: AtomicU64::new(1),
                        probability: 0.0,
                    }),
                ),
            ],
            targets: Vec::new(),
        };
        assert!(!plan.allow("rushwind.admin.audit"));
        assert!(plan.allow("rushwind.http"));
        assert!(plan.allow("other.target"));
    }
}
