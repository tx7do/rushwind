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
