//! Redaction for `tracing_subscriber::fmt` layers: a field formatter that
//! masks configured top-level field names while keeping the default text
//! rendering for everything else.

use std::fmt;

use tracing::field::{Field, Visit};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::{FormatFields, Writer};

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
}
