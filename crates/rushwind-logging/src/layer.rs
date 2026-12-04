//! The record-capture layer and the per-output filter shared by every
//! sink plugin: one enabled event becomes a [`LogRecord`], with the
//! parent span's fields merged into the event's own.

use std::sync::Arc;

use tracing::level_filters::LevelFilter;
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Filter, Layer};
use tracing_subscriber::registry::{LookupSpan, Registry};

use crate::record::{FieldVisitor, LogRecord, SpanFields};

/// A downstream record consumer (database, Fluent, HTTP).
pub trait RecordSink: Send + Sync {
    /// Enqueues one record. Implementations must never block.
    fn send(&self, record: LogRecord);
}

/// Captures events into a [`RecordSink`].
pub struct RecordLayer {
    sink: Arc<dyn RecordSink>,
    redact_fields: Vec<String>,
}

impl RecordLayer {
    /// Builds the layer over one sink.
    pub fn new(sink: Arc<dyn RecordSink>) -> Self {
        Self {
            sink,
            redact_fields: Vec::new(),
        }
    }

    /// Masks these top-level event fields before the sink receives the
    /// record (`[REDACTED]`).
    pub fn with_redact_fields(mut self, fields: Vec<String>) -> Self {
        self.redact_fields = fields;
        self
    }
}

impl<S> Layer<S> for RecordLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        id: &tracing::Id,
        ctx: Context<'_, S>,
    ) {
        let mut visitor = FieldVisitor::default();
        attributes.record(&mut visitor);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanFields(visitor.fields));
        }
    }

    fn on_record(&self, id: &tracing::Id, values: &tracing::span::Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        let Some(fields) = extensions.get_mut::<SpanFields>() else {
            return;
        };
        let mut visitor = FieldVisitor::default();
        values.record(&mut visitor);
        fields.0.extend(visitor.fields);
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);

        let mut fields = ctx
            .event_span(event)
            .and_then(|span| {
                let extensions = span.extensions();
                extensions
                    .get::<SpanFields>()
                    .map(|fields| fields.0.clone())
            })
            .unwrap_or_default();
        fields.extend(visitor.fields);
        for field in &self.redact_fields {
            if fields.contains_key(field) {
                fields.insert(
                    field.clone(),
                    serde_json::Value::String("[REDACTED]".to_owned()),
                );
            }
        }

        let metadata = event.metadata();
        self.sink.send(LogRecord {
            timestamp: chrono::Utc::now(),
            level: metadata.level().to_string(),
            target: metadata.target().to_owned(),
            message: visitor.message.unwrap_or_default(),
            fields,
            module_path: metadata.module_path().map(str::to_owned),
            file: metadata.file().map(str::to_owned),
            line: metadata.line(),
            thread: std::thread::current().name().map(str::to_owned),
        });
    }
}

/// The per-output filter: this sink's level ceiling plus target
/// exclusions (prefix match). A named struct — the runtime hands it
/// to a `reload` handle, which needs a concrete type to swap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkFilter {
    level: LevelFilter,
    excluded: Vec<String>,
}

impl SinkFilter {
    /// Builds the filter for one output declaration.
    pub fn new(level: LevelFilter, excluded: Vec<String>) -> Self {
        Self { level, excluded }
    }
}

impl Filter<Registry> for SinkFilter {
    fn enabled(
        &self,
        metadata: &tracing::Metadata<'_>,
        _cx: &tracing_subscriber::layer::Context<'_, Registry>,
    ) -> bool {
        allowed(metadata, self.level, &self.excluded)
    }
}

/// The per-output filter for a declaration.
pub fn filter_for(level: LevelFilter, excluded: &[String]) -> SinkFilter {
    SinkFilter::new(level, excluded.to_vec())
}

/// Whether a metadata record passes one sink's filter.
pub fn allowed(metadata: &tracing::Metadata<'_>, level: LevelFilter, excluded: &[String]) -> bool {
    let Some(max) = level.into_level() else {
        return false;
    };
    metadata.level() <= &max
        && !excluded
            .iter()
            .any(|target| metadata.target().starts_with(target.as_str()))
}

/// A boxed capture layer with extra target exclusions already applied.
/// The runtime applies the output's common level/exclusion filter on
/// top, so plugins only declare sink-specific exclusions (the database
/// sink excludes `sqlx`).
pub fn record_layer(
    sink: Arc<dyn RecordSink>,
    extra_excluded: &[&str],
    redact_fields: &[String],
) -> Box<dyn Layer<Registry> + Send + Sync> {
    let excluded: Vec<String> = extra_excluded
        .iter()
        .map(|target| (*target).to_owned())
        .collect();
    Box::new(
        RecordLayer::new(sink)
            .with_redact_fields(redact_fields.to_vec())
            .with_filter(filter_for(LevelFilter::TRACE, &excluded)),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::Level;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;
    use crate::record::LogRecord;

    #[derive(Default)]
    struct MemorySink(Mutex<Vec<LogRecord>>);

    impl RecordSink for MemorySink {
        fn send(&self, record: LogRecord) {
            self.0.lock().expect("lock").push(record);
        }
    }

    #[test]
    fn captures_event_fields_and_parent_span_fields() {
        let sink = Arc::new(MemorySink::default());
        let subscriber = tracing_subscriber::registry().with(RecordLayer::new(sink.clone()));

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                "request",
                http.request_id = "rid-1",
                http.status = tracing::field::Empty,
            );
            let _entered = span.enter();
            span.record("http.status", 200u64);
            tracing::warn!(target: "test.target", answer = 42, "hello");
        });

        let records = sink.0.lock().expect("lock");
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.level, "WARN");
        assert_eq!(record.target, "test.target");
        assert_eq!(record.message, "hello");
        assert_eq!(record.fields["http.request_id"], "rid-1");
        assert_eq!(record.fields["http.status"], 200);
        assert_eq!(record.fields["answer"], 42);
        assert_eq!(record.request_id(), Some("rid-1"));
    }

    #[test]
    fn redacts_configured_fields_before_the_sink() {
        let sink = Arc::new(MemorySink::default());
        let subscriber = tracing_subscriber::registry()
            .with(RecordLayer::new(sink.clone()).with_redact_fields(vec!["password".to_owned()]));

        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target: "app", password = "secret", ok = "yes", "login");
        });

        let records = sink.0.lock().expect("lock");
        assert_eq!(records[0].fields["password"], "[REDACTED]");
        assert_eq!(records[0].fields["ok"], "yes");
    }

    #[test]
    fn filter_narrows_level_and_excludes_targets() {
        let sink = Arc::new(MemorySink::default());
        let excluded = vec!["sqlx".to_owned()];
        let subscriber = tracing_subscriber::registry().with(
            RecordLayer::new(sink.clone()).with_filter(filter_for(LevelFilter::WARN, &excluded)),
        );

        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(target: "app", "dropped by level");
            tracing::warn!(target: "sqlx::query", "dropped by target");
            tracing::warn!(target: "app", "kept");
        });

        let records = sink.0.lock().expect("lock");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].message, "kept");
        assert_eq!(records[0].level, Level::WARN.as_str());
    }
}
