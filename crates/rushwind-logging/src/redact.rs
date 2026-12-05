//! Redaction for `tracing_subscriber::fmt` layers: a field formatter that
//! masks configured top-level field names while keeping the default text
//! rendering for everything else.

use std::fmt;

use chrono::{SecondsFormat, Utc};
use serde_json::{Map, Value as Json};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::{FormatFields, Writer};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormattedFields};
use tracing_subscriber::registry::{LookupSpan, SpanRef};

/// A `FormatFields` implementation that replaces configured field values
/// with `[REDACTED]`.
#[derive(Debug, Clone)]
pub struct RedactingFields {
    redact: Vec<String>,
}

impl RedactingFields {
    /// Builds the formatter for the given field names.
    pub fn new(redact: Vec<String>) -> Self {
        Self { redact }
    }
}

impl<'writer> FormatFields<'writer> for RedactingFields {
    fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
        let mut visitor = RedactingVisitor {
            writer,
            is_empty: true,
            result: Ok(()),
            redact: &self.redact,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

struct RedactingVisitor<'writer, 'redact> {
    writer: Writer<'writer>,
    is_empty: bool,
    result: fmt::Result,
    redact: &'redact [String],
}

impl RedactingVisitor<'_, '_> {
    fn maybe_pad(&mut self) {
        if self.is_empty {
            self.is_empty = false;
        } else {
            self.result = write!(self.writer, " ");
        }
    }

    fn is_redacted(&self, field: &Field) -> bool {
        field.name() != "message" && self.redact.iter().any(|name| name == field.name())
    }
}

impl Visit for RedactingVisitor<'_, '_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        if self.result.is_err() {
            return;
        }
        if field.name() == "message" {
            self.record_debug(field, &format_args!("{value}"));
        } else if self.is_redacted(field) {
            self.record_debug(field, &"[REDACTED]");
        } else {
            self.record_debug(field, &value);
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if self.result.is_err() {
            return;
        }
        let name = field.name();
        self.maybe_pad();
        self.result = if name == "message" {
            write!(self.writer, "{value:?}")
        } else if self.is_redacted(field) {
            write!(self.writer, "{name}={:?}", "[REDACTED]")
        } else {
            write!(self.writer, "{name}={value:?}")
        };
    }
}

/// A JSON event formatter matching the stock `fmt` JSON shape while
/// masking configured field names in the event and its span context.
pub struct RedactingJson {
    redact: Vec<String>,
}

impl RedactingJson {
    /// Builds the formatter for the given field names.
    pub fn new(redact: Vec<String>) -> Self {
        Self { redact }
    }
}

impl<S, N> FormatEvent<S, N> for RedactingJson
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let meta = event.metadata();
        let mut object = Map::new();
        object.insert(
            "timestamp".to_owned(),
            Json::String(Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true)),
        );
        object.insert(
            "level".to_owned(),
            Json::String(meta.level().as_str().to_owned()),
        );

        let mut fields = Map::new();
        event.record(&mut JsonVisitor {
            object: &mut fields,
            redact: &self.redact,
        });
        object.insert("fields".to_owned(), Json::Object(fields));
        object.insert("target".to_owned(), Json::String(meta.target().to_owned()));
        if let Some(filename) = meta.file() {
            object.insert("filename".to_owned(), Json::String(filename.to_owned()));
        }
        if let Some(line) = meta.line() {
            object.insert("line_number".to_owned(), Json::from(line));
        }

        let current = event
            .parent()
            .and_then(|id| ctx.span(id))
            .or_else(|| ctx.lookup_current());
        if let Some(span) = current {
            object.insert("span".to_owned(), span_json::<S, N>(&span, &self.redact));
            let mut spans = Vec::new();
            let _ = ctx.visit_spans(|span| {
                spans.push(span_json::<S, N>(span, &self.redact));
                Ok::<(), ()>(())
            });
            object.insert("spans".to_owned(), Json::Array(spans));
        }

        let thread = std::thread::current();
        let name = match thread.name() {
            Some(name) => name.to_owned(),
            None => format!("{:?}", thread.id()),
        };
        object.insert("threadName".to_owned(), Json::String(name));

        writeln!(writer, "{}", Json::Object(object))
    }
}

fn span_json<S, N>(span: &SpanRef<'_, S>, redact: &[String]) -> Json
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    let mut object = Map::new();
    if let Some(fields) = span.extensions().get::<FormattedFields<N>>() {
        if let Ok(Json::Object(stored)) = serde_json::from_str::<Json>(fields.as_str()) {
            for (name, value) in stored {
                let masked = name != "message" && redact.contains(&name);
                object.insert(
                    name,
                    if masked {
                        Json::String("[REDACTED]".to_owned())
                    } else {
                        value
                    },
                );
            }
        }
    }
    object.insert(
        "name".to_owned(),
        Json::String(span.metadata().name().to_owned()),
    );
    Json::Object(object)
}

struct JsonVisitor<'a> {
    object: &'a mut Map<String, Json>,
    redact: &'a [String],
}

impl JsonVisitor<'_> {
    fn insert(&mut self, name: &str, value: Json) {
        let value = if name != "message" && self.redact.iter().any(|field| field == name) {
            Json::String("[REDACTED]".to_owned())
        } else {
            value
        };
        self.object.insert(name.to_owned(), value);
    }
}

impl Visit for JsonVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field.name(), Json::String(value.to_owned()));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field.name(), Json::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field.name(), Json::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field.name(), Json::Bool(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field.name(), Json::from(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field.name(), Json::String(format!("{value:?}")));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field.name(), Json::String(value.to_string()));
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl Write for Buffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("buffer lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Buffer {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[test]
    fn fmt_redaction_masks_configured_fields() {
        let buffer = Buffer::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(buffer.clone())
            .fmt_fields(RedactingFields::new(vec!["password".to_owned()]))
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target: "test", password = "secret", ok = "yes", "login");
        });

        let output = String::from_utf8(buffer.0.lock().expect("lock").clone()).expect("utf8");
        assert!(output.contains("password=\"[REDACTED]\""), "{output}");
        assert!(output.contains("ok=\"yes\""), "{output}");
        assert!(!output.contains("secret"), "{output}");
    }

    #[test]
    fn json_redaction_masks_event_and_span_fields() {
        use tracing_subscriber::layer::SubscriberExt;

        let buffer = Buffer::default();
        let layer = tracing_subscriber::fmt::layer::<tracing_subscriber::Registry>()
            .json()
            .with_ansi(false)
            .with_writer(buffer.clone())
            .event_format(RedactingJson::new(vec![
                "password".to_owned(),
                "token".to_owned(),
            ]));
        let subscriber = tracing_subscriber::registry().with(layer);

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("request", token = "span-secret");
            let _entered = span.enter();
            tracing::warn!(target: "test", password = "secret", ok = "yes", "login");
        });

        let output = String::from_utf8(buffer.0.lock().expect("lock").clone()).expect("utf8");
        let value: serde_json::Value = serde_json::from_str(output.trim()).expect("json");
        assert_eq!(value["fields"]["password"], "[REDACTED]");
        assert_eq!(value["fields"]["ok"], "yes");
        assert_eq!(value["fields"]["message"], "login");
        assert_eq!(value["span"]["token"], "[REDACTED]");
        assert_eq!(value["spans"][0]["token"], "[REDACTED]");
        assert!(!output.contains("secret"), "{output}");
    }

    /// Masking must not cost the span its other fields: a redacted
    /// span still carries everything that was not redacted.
    #[test]
    fn json_redaction_keeps_unredacted_span_fields() {
        use tracing_subscriber::layer::SubscriberExt;

        let buffer = Buffer::default();
        let layer = tracing_subscriber::fmt::layer::<tracing_subscriber::Registry>()
            .json()
            .with_ansi(false)
            .with_writer(buffer.clone())
            .event_format(RedactingJson::new(vec!["password".to_owned()]));
        let subscriber = tracing_subscriber::registry().with(layer);

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("request", password = "secret", route = "/login");
            let _entered = span.enter();
            tracing::warn!(target: "test", "login");
        });

        let output = String::from_utf8(buffer.0.lock().expect("lock").clone()).expect("utf8");
        let value: serde_json::Value = serde_json::from_str(output.trim()).expect("json");
        assert_eq!(value["span"]["password"], "[REDACTED]");
        assert_eq!(value["span"]["route"], "/login");
        assert_eq!(value["span"]["name"], "request");
    }
}
