//! In-memory ring-buffer sink: the most recent N records stay available
//! through [`recent`]/[`snapshot`] for diagnostics endpoints, admin
//! consoles, and tests. One process has one memory buffer.

use std::collections::VecDeque;
use std::sync::{Arc, OnceLock, RwLock};

use rushwind_logging::{
    record_layer, LogPlugin, LogRecord, OutputConfig, PluginOutput, PluginRegistry, RecordSink,
};
use serde::Deserialize;

static STORE: OnceLock<Arc<MemoryStore>> = OnceLock::new();

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default_capacity")]
    capacity: usize,
}

struct MemoryStore {
    capacity: usize,
    records: RwLock<VecDeque<LogRecord>>,
}

impl MemoryStore {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            records: RwLock::new(VecDeque::with_capacity(capacity)),
        }
    }

    fn push(&self, record: LogRecord) {
        let mut records = self.records.write().expect("memory log lock");
        if records.len() == self.capacity {
            records.pop_front();
        }
        records.push_back(record);
    }

    fn snapshot(&self, limit: Option<usize>) -> Vec<LogRecord> {
        let records = self.records.read().expect("memory log lock");
        let take = limit.unwrap_or(records.len()).min(records.len());
        records
            .iter()
            .skip(records.len().saturating_sub(take))
            .cloned()
            .collect()
    }
}

struct MemorySink {
    store: Arc<MemoryStore>,
}

impl RecordSink for MemorySink {
    fn send(&self, record: LogRecord) {
        self.store.push(record);
    }
}

/// The memory plugin (`kind: memory`).
pub struct MemoryPlugin;

impl LogPlugin for MemoryPlugin {
    fn kind(&self) -> &'static str {
        "memory"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        if settings.capacity == 0 {
            return Err("capacity must be > 0".to_owned());
        }
        if STORE.get().is_some() {
            return Err("memory sink is already configured in this process".to_owned());
        }
        let store = Arc::new(MemoryStore::new(settings.capacity));
        STORE
            .set(Arc::clone(&store))
            .map_err(|_| "memory sink is already configured in this process".to_owned())?;

        let sink: Arc<dyn RecordSink> = Arc::new(MemorySink { store });
        Ok(PluginOutput {
            layer: record_layer(sink, &[], &output.redact_fields),
            handle: None,
        })
    }
}

/// The most recent records, newest last. `None` returns the whole buffer.
pub fn snapshot(limit: Option<usize>) -> Vec<LogRecord> {
    STORE
        .get()
        .map(|store| store.snapshot(limit))
        .unwrap_or_default()
}

/// The most recent `limit` records (newest last).
pub fn recent(limit: usize) -> Vec<LogRecord> {
    snapshot(Some(limit))
}

/// Registers the memory plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(MemoryPlugin)
}

fn default_capacity() -> usize {
    1_024
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_exposes_the_memory_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["memory"]);
    }
}
