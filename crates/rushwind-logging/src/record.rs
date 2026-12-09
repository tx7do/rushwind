//! The structured record shared by the database, Fluent and HTTP sinks:
//! one event rendered with its parent span's fields merged in.

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};

/// One runtime log record.
#[derive(Debug, Clone, Serialize)]
pub struct LogRecord {
    /// Event time (UTC).
    pub timestamp: DateTime<Utc>,
    /// Uppercase level (`ERROR` … `TRACE`).
    pub level: String,
    /// The tracing target.
    pub target: String,
    /// The event message (empty when the event carries none).
    pub message: String,
    /// Event fields merged over the parent span's fields.
    pub fields: Map<String, Value>,
    /// The emitting module, when metadata carries it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub module_path: Option<String>,
    /// The emitting file, when metadata carries it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// The emitting line, when metadata carries it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    /// The emitting thread's name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
}

impl LogRecord {
    /// The correlation id, when the request-id span or the event
    /// carries one. `http.request_id` is the framework access-line
    /// field; `request_id` covers application events.
    pub fn request_id(&self) -> Option<&str> {
        self.fields
            .get("http.request_id")
            .and_then(Value::as_str)
            .or_else(|| self.fields.get("request_id").and_then(Value::as_str))
    }
}

/// The fields captured from one event or span.
#[derive(Debug, Default)]
pub(crate) struct FieldVisitor {
    /// The `message` field, when present.
    pub(crate) message: Option<String>,
    /// Every other field.
    pub(crate) fields: Map<String, Value>,
}

impl FieldVisitor {
    fn insert_debug(&mut self, field: &Field, rendered: String) {
        if field.name() == "message" {
            self.message = Some(rendered);
        } else {
            self.fields
                .insert(field.name().to_owned(), Value::String(rendered));
        }
    }
}

impl Visit for FieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.fields
                .insert(field.name().to_owned(), Value::String(value.to_owned()));
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name().to_owned(), Value::Bool(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.insert(
            field.name().to_owned(),
            Value::Number(serde_json::Number::from(value)),
        );
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(
            field.name().to_owned(),
            Value::Number(serde_json::Number::from(value)),
        );
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        let rendered = serde_json::Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(value.to_string()));
        self.fields.insert(field.name().to_owned(), rendered);
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let rendered = format!("{value:?}");
        self.insert_debug(field, rendered);
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert_debug(field, format!("{value:?}"));
    }

    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        self.insert_debug(field, String::from_utf8_lossy(value).into_owned());
    }
}

/// The span extension carrying the fields captured at creation and
/// updated by `record`.
pub(crate) struct SpanFields(pub(crate) Map<String, Value>);

#[cfg(test)]
mod tests {
    use super::*;

    fn record_with(fields: &[(&str, Value)]) -> LogRecord {
        LogRecord {
            timestamp: Utc::now(),
            level: "INFO".into(),
            target: "t".into(),
            message: String::new(),
            fields: fields
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
            module_path: None,
            file: None,
            line: None,
            thread: None,
        }
    }

    #[test]
    fn the_access_line_field_wins_over_the_application_field() {
        let record = record_with(&[
            ("http.request_id", Value::String("http".into())),
            ("request_id", Value::String("app".into())),
        ]);
        assert_eq!(record.request_id(), Some("http"));
    }

    #[test]
    fn the_application_field_is_the_fallback() {
        let record = record_with(&[("request_id", Value::String("app".into()))]);
        assert_eq!(record.request_id(), Some("app"));
    }

    #[test]
    fn a_record_without_either_field_has_no_request_id() {
        assert_eq!(record_with(&[]).request_id(), None);
        assert_eq!(
            record_with(&[("other", Value::String("x".into()))]).request_id(),
            None
        );
    }

    #[test]
    fn a_non_string_request_id_does_not_count() {
        let record = record_with(&[("request_id", Value::Number(7.into()))]);
        assert_eq!(record.request_id(), None);
    }

    /// Drives the visitor through real tracing events: `RecordLayer`
    /// captures them, so the field names and value kinds are the ones the
    /// sinks actually see.
    fn capture(build: impl FnOnce()) -> Vec<LogRecord> {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Default)]
        struct Sink(Mutex<Vec<LogRecord>>);

        impl crate::layer::RecordSink for Sink {
            fn send(&self, record: LogRecord) {
                self.0.lock().expect("lock").push(record);
            }
        }

        let sink = Arc::new(Sink::default());
        let subscriber =
            tracing_subscriber::registry().with(crate::layer::RecordLayer::new(sink.clone()));
        tracing::subscriber::with_default(subscriber, build);
        let records = sink.0.lock().expect("lock");
        records.clone()
    }

    fn only(build: impl FnOnce()) -> LogRecord {
        let mut records = capture(build);
        assert_eq!(records.len(), 1, "{records:?}");
        records.remove(0)
    }

    #[test]
    fn the_message_lands_in_message_not_fields() {
        let record = only(|| tracing::info!(target: "t", "hello"));
        assert_eq!(record.message, "hello");
        assert!(record.fields.is_empty());
    }

    #[test]
    fn scalar_fields_keep_their_json_types() {
        let record = only(|| {
            tracing::info!(
                target: "t",
                s = "str",
                b = true,
                i = -3i64,
                u = 9u64,
                f = 1.5f64,
                "m"
            );
        });
        assert_eq!(record.fields["s"], Value::String("str".into()));
        assert_eq!(record.fields["b"], Value::Bool(true));
        assert_eq!(record.fields["i"], Value::Number((-3).into()));
        assert_eq!(record.fields["u"], Value::Number(9.into()));
        assert_eq!(
            record.fields["f"],
            Value::Number(serde_json::Number::from_f64(1.5).unwrap())
        );
    }

    #[test]
    fn a_non_finite_float_falls_back_to_its_text_form() {
        let record = only(|| tracing::info!(target: "t", f = f64::NAN, "m"));
        assert_eq!(record.fields["f"], Value::String("NaN".into()));
    }

    #[test]
    fn debug_and_byte_values_render_as_text() {
        let record = only(|| tracing::info!(target: "t", dbg = ?vec![1, 2], "m"));
        assert_eq!(record.fields["dbg"], Value::String("[1, 2]".into()));
    }

    #[test]
    fn a_debug_rendered_message_lands_in_message() {
        let record = only(|| tracing::info!(target: "t", message = ?"rendered"));
        assert_eq!(record.message, "\"rendered\"");
    }
}
