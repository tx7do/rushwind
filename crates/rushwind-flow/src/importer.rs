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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Definition;

    struct Stub(&'static str);

    impl Importer for Stub {
        fn format(&self) -> &'static str {
            self.0
        }

        fn import(&self, data: &[u8]) -> Result<Definition> {
            Ok(Definition {
                key: String::from_utf8_lossy(data).into_owned(),
                name: self.0.into(),
                version: 1,
                tenant_id: "t".into(),
                format: self.0.into(),
                source: data.to_vec(),
                created_at: chrono::Utc::now(),
                nodes: BTreeMap::default(),
                edges: Vec::new(),
            })
        }
    }

    struct StubExporter(&'static str);

    impl Exporter for StubExporter {
        fn format(&self) -> &'static str {
            self.0
        }

        fn export(&self, def: &Definition) -> Result<Vec<u8>> {
            Ok(def.key.clone().into_bytes())
        }
    }

    fn import_err(reg: &FormatRegistry, format: &str) -> FlowError {
        match reg.resolve_import(format, b"x") {
            Ok(_) => panic!("format {format:?} must not resolve"),
            Err(e) => e,
        }
    }

    fn export_err(reg: &FormatRegistry, format: &str) -> FlowError {
        match reg.resolve_export(format) {
            Ok(_) => panic!("format {format:?} must not resolve"),
            Err(e) => e,
        }
    }

    #[test]
    fn a_registered_importer_resolves_by_its_format() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        let importer = reg.resolve_import("a", b"x").expect("registered");
        assert_eq!(importer.format(), "a");
        assert_eq!(reg.formats(), vec!["a".to_owned()]);
    }

    #[test]
    fn an_unknown_format_lists_what_is_registered() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        let err = import_err(&reg, "zzz");
        assert!(matches!(err, FlowError::Import(_)));
        assert!(err
            .message()
            .contains("no importer registered for format \"zzz\""));
        assert!(err.message().contains("\"a\""), "{}", err.message());
    }

    #[test]
    fn registering_the_same_format_again_replaces_it() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        reg.register_importer(Arc::new(Stub("b")));
        reg.register_importer(Arc::new(Stub("a")));
        assert_eq!(reg.formats().len(), 2);
        assert_eq!(reg.formats(), vec!["a".to_owned(), "b".to_owned()]);
    }

    #[test]
    fn an_empty_format_is_sniffed() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("json")));
        reg.register_importer(Arc::new(Stub("xml")));
        reg.set_detector(Arc::new(|data: &[u8]| {
            if data.starts_with(b"<") {
                "xml".to_owned()
            } else {
                "json".to_owned()
            }
        }));
        assert_eq!(reg.resolve_import("", b"<x").unwrap().format(), "xml");
        assert_eq!(reg.resolve_import("", b"{}").unwrap().format(), "json");
    }

    #[test]
    fn an_empty_format_falls_back_to_the_default_when_sniffing_yields_nothing() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        reg.set_detector(Arc::new(|_: &[u8]| String::new()));
        reg.set_default("a");
        assert_eq!(reg.resolve_import("", b"x").unwrap().format(), "a");
    }

    #[test]
    fn an_empty_format_without_a_default_or_detector_fails() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        let err = import_err(&reg, "");
        assert!(err.message().contains("for format \"\""));
    }

    #[test]
    fn exporters_resolve_independently_of_importers() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        reg.register_exporter(Arc::new(StubExporter("a")));
        let def = Stub("a").import(b"k").unwrap();
        let out = reg.resolve_export("a").unwrap().export(&def).unwrap();
        assert_eq!(out, b"k");
        assert!(matches!(export_err(&reg, "b"), FlowError::Import(_)));
    }

    #[test]
    fn a_registry_clone_shares_its_table() {
        let reg = FormatRegistry::new();
        let clone = reg.clone();
        reg.register_importer(Arc::new(Stub("a")));
        assert!(clone.resolve_import("a", b"x").is_ok());
    }

    #[test]
    fn debug_names_the_registered_formats() {
        let reg = FormatRegistry::new();
        reg.register_importer(Arc::new(Stub("a")));
        let rendered = format!("{reg:?}");
        assert!(rendered.contains("\"a\""), "{rendered}");
    }
}
