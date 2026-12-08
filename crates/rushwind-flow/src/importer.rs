//! Definition import/export: the format boundary.
//!
//! An [`Importer`] turns one serialisation into the engine's [`Definition`];
//! BPMN 2.0 XML and the go-wind node-config JSON both implement it, and a host
//! may register its own (a DingTalk-style approval JSON) with no engine
//! change. A [`FormatRegistry`] resolves a format tag — or sniffs one — to the
//! importer.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use crate::error::{FlowError, Result};
use crate::model::Definition;

/// Turns a serialised definition into the engine's shape.
pub trait Importer: Send + Sync {
    /// The format tag this importer claims, e.g. `wind-json-v2`.
    fn format(&self) -> &'static str;
    /// Parse `data`. Key, tenant and version are filled in by the deployer.
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidDefinition`] or [`FlowError::Import`] when the
    /// payload does not parse.
    fn import(&self, data: &[u8]) -> Result<Definition>;
}

/// Turns a [`Definition`] into a serialisation (e.g. BPMN for bpmn-js).
pub trait Exporter: Send + Sync {
    /// The format tag this exporter emits.
    fn format(&self) -> &'static str;
    /// Serialise `def`.
    ///
    /// # Errors
    ///
    /// [`FlowError::Import`] when the definition cannot be expressed.
    fn export(&self, def: &Definition) -> Result<Vec<u8>>;
}

/// A content sniffer: given a payload, name the format to use.
pub type Detector = Arc<dyn Fn(&[u8]) -> String + Send + Sync>;

/// The importer/exporter registry.
#[derive(Default, Clone)]
pub struct FormatRegistry {
    inner: Arc<RwLock<RegistryInner>>,
}

#[derive(Default)]
struct RegistryInner {
    importers: BTreeMap<String, Arc<dyn Importer>>,
    exporters: BTreeMap<String, Arc<dyn Exporter>>,
    detector: Option<Detector>,
    default_format: String,
}

impl std::fmt::Debug for FormatRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.inner.read().map_err(|_| std::fmt::Error)?;
        f.debug_struct("FormatRegistry")
            .field("importers", &inner.importers.keys().collect::<Vec<_>>())
            .field("exporters", &inner.exporters.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl FormatRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an importer, replacing any same-format one.
    pub fn register_importer(&self, importer: Arc<dyn Importer>) {
        if let Ok(mut inner) = self.inner.write() {
            inner
                .importers
                .insert(importer.format().to_owned(), importer);
        }
    }

    /// Register an exporter, replacing any same-format one.
    pub fn register_exporter(&self, exporter: Arc<dyn Exporter>) {
        if let Ok(mut inner) = self.inner.write() {
            inner
                .exporters
                .insert(exporter.format().to_owned(), exporter);
        }
    }

    /// Set the format used when none is given and sniffing yields nothing.
    pub fn set_default(&self, format: &str) {
        if let Ok(mut inner) = self.inner.write() {
            format.clone_into(&mut inner.default_format);
        }
    }

    /// Set the content sniffer, consulted before the default when the format
    /// is empty.
    pub fn set_detector(&self, detector: Detector) {
        if let Ok(mut inner) = self.inner.write() {
            inner.detector = Some(detector);
        }
    }

    /// The registered format tags.
    #[must_use]
    pub fn formats(&self) -> Vec<String> {
        self.inner
            .read()
            .map(|i| i.importers.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Resolve an importer by `format`; an empty format sniffs, then falls
    /// back to the default.
    ///
    /// # Errors
    ///
    /// [`FlowError::Import`] when no importer matches.
    pub fn resolve_import(&self, format: &str, data: &[u8]) -> Result<Arc<dyn Importer>> {
        let inner = self
            .inner
            .read()
            .map_err(|_| FlowError::Import("registry poisoned".into()))?;
        let mut chosen = format.to_owned();
        if chosen.is_empty() {
            if let Some(detect) = &inner.detector {
                chosen = detect(data);
            }
            if chosen.is_empty() {
                chosen.clone_from(&inner.default_format);
            }
        }
        inner.importers.get(&chosen).cloned().ok_or_else(|| {
            FlowError::Import(format!(
                "no importer registered for format {chosen:?} (have {:?})",
                inner.importers.keys().collect::<Vec<_>>()
            ))
        })
    }

    /// Resolve an exporter by `format`.
    ///
    /// # Errors
    ///
    /// [`FlowError::Import`] when no exporter matches.
    pub fn resolve_export(&self, format: &str) -> Result<Arc<dyn Exporter>> {
        let inner = self
            .inner
            .read()
            .map_err(|_| FlowError::Import("registry poisoned".into()))?;
        inner.exporters.get(format).cloned().ok_or_else(|| {
            FlowError::Import(format!("no exporter registered for format {format:?}"))
        })
    }
}
