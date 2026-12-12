//! The four-field status error envelope — the port of Kratos's `Status`
//! message encoding as `DefaultErrorEncoder` emits it under
//! `EmitUnpopulated: true`: the four fields in field-number order with the
//! fixed `metadata: {}` trailer, strings escaped by the standard JSON
//! rules (serde_json's escape set matches protojson's: control characters,
//! quote, backslash; non-ASCII left as UTF-8), and `code` carrying the
//! **numeric** annotation value — the same number the reference passes to
//! both `errors.New` and `WriteHeader`.
//!
//! The message has no descriptor in a caller's compile closure (the
//! vendored errors.proto carries only the extension declarations), hence
//! the hand-rolled encoder.
//!
//! [`StatusError`] is the carrying type: a resolved (status, reason) pair
//! plus free-form text. Callers obtain pairs from their annotation tables
//! — never hand-picking numbers — and collapse unknowns into the
//! `FromError` Unknown shape (500, empty reason).

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};

/// A status error: HTTP status and envelope fields carried verbatim from a
/// resolved (status, reason) pair.
#[derive(Debug, Clone)]
pub struct StatusError {
    /// HTTP status == envelope `code`. Values outside 100..=599 are
    /// clamped to 500 by the constructor; the encoder still guards.
    pub status: i32,
    /// Envelope `reason` — an enum value name from the caller's error
    /// annotation tables, or one of the runtime reasons.
    pub reason: &'static str,
    /// Envelope `message` — free-form description text.
    pub message: String,
}

impl StatusError {
    /// Builds a status error from a resolved (status, reason) pair.
    pub fn new(status: i32, reason: &'static str, message: impl Into<String>) -> Self {
        let status = if (100..=599).contains(&status) {
            status
        } else {
            500
        };
        Self {
            status,
            reason,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for StatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "status error: code = {} reason = {} message = {}",
            self.status, self.reason, self.message
        )
    }
}

impl std::error::Error for StatusError {}

/// The `FromError` Unknown shape: status 500, empty reason.
pub fn internal_error(message: impl Into<String>) -> StatusError {
    StatusError::new(500, "", message)
}

/// The codec-failure pair: 400, `CODEC` — what the reference's
/// `DefaultRequestDecoder` and `binding.BindQuery` produce for every
/// decode/bind failure.
pub fn codec_error(message: impl Into<String>) -> StatusError {
    StatusError::new(400, "CODEC", message)
}

/// Encodes a status error into the envelope response. The `code` field
/// carries the bare numeric value — never the status-line text
/// `StatusCode`'s Display would produce (a regression pinned after the
/// assembly smoke test caught it emitting `500 Internal Server Error`).
pub fn error_response(err: StatusError) -> Response {
    let code = err.status;
    let status = StatusCode::from_u16(u16::try_from(err.status).unwrap_or(500))
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let reason = serde_json::to_string(err.reason).unwrap_or_else(|_| "\"\"".to_string());
    let message = serde_json::to_string(&err.message).unwrap_or_else(|_| "\"\"".to_string());
    let body =
        format!("{{\"code\":{code},\"reason\":{reason},\"message\":{message},\"metadata\":{{}}}}");
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::*;

    async fn render(err: StatusError) -> (StatusCode, String, String) {
        let response = error_response(err);
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            content_type,
            String::from_utf8(bytes.to_vec()).expect("utf8"),
        )
    }

    #[test]
    fn in_range_statuses_survive_the_constructor() {
        assert_eq!(StatusError::new(404, "NOT_FOUND", "x").status, 404);
        assert_eq!(StatusError::new(100, "CONTINUE", "x").status, 100);
        assert_eq!(StatusError::new(599, "ODD", "x").status, 599);
    }

    #[test]
    fn out_of_range_statuses_clamp_to_500() {
        assert_eq!(StatusError::new(0, "R", "x").status, 500);
        assert_eq!(StatusError::new(99, "R", "x").status, 500);
        assert_eq!(StatusError::new(600, "R", "x").status, 500);
        assert_eq!(StatusError::new(-1, "R", "x").status, 500);
    }

    #[test]
    fn the_unknown_shape_is_500_with_an_empty_reason() {
        let err = internal_error("boom");
        assert_eq!(err.status, 500);
        assert!(err.reason.is_empty());
        assert_eq!(err.message, "boom");
    }

    #[test]
    fn the_codec_shape_is_400_codec() {
        let err = codec_error("bad body");
        assert_eq!(err.status, 400);
        assert_eq!(err.reason, "CODEC");
    }

    #[test]
    fn display_names_every_field() {
        let rendered = StatusError::new(418, "TEAPOT", "short and stout").to_string();
        assert_eq!(
            rendered,
            "status error: code = 418 reason = TEAPOT message = short and stout"
        );
    }

    #[tokio::test]
    async fn the_envelope_carries_the_numeric_code_and_the_fixed_trailer() {
        let (status, content_type, body) =
            render(StatusError::new(404, "NOT_FOUND", "no such user")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(content_type, "application/json");
        assert_eq!(
            body,
            r#"{"code":404,"reason":"NOT_FOUND","message":"no such user","metadata":{}}"#
        );
    }

    /// The regression the assembly smoke test caught: the code must be the
    /// bare number, never `StatusCode`'s `500 Internal Server Error` text.
    #[tokio::test]
    async fn the_code_is_never_the_status_line_text() {
        let (_, _, body) = render(internal_error("boom")).await;
        assert!(body.starts_with(r#"{"code":500,"#), "{body}");
        assert!(!body.contains("Internal Server Error"), "{body}");
    }

    #[tokio::test]
    async fn strings_are_json_escaped() {
        let (_, _, body) = render(StatusError::new(400, "CODEC", "a \"b\"\n\\c")).await;
        assert!(body.contains(r#""message":"a \"b\"\n\\c""#), "{body}");
        // The rendered body must still parse as JSON.
        let parsed: serde_json::Value = serde_json::from_str(&body).expect("valid json");
        assert_eq!(parsed["message"], "a \"b\"\n\\c");
    }

    #[tokio::test]
    async fn non_ascii_text_is_left_as_utf8() {
        let (_, _, body) = render(StatusError::new(400, "CODEC", "用户名")).await;
        assert!(body.contains("用户名"), "{body}");
    }

    /// A struct-built (unclamped) out-of-range code: `700` still fits a
    /// `u16`, so the status line and the envelope both carry it verbatim.
    #[tokio::test]
    async fn an_unclamped_out_of_range_status_renders_verbatim() {
        let (status, _, body) = render(StatusError {
            status: 700,
            reason: "WEIRD",
            message: String::new(),
        })
        .await;
        assert_eq!(status.as_u16(), 700);
        assert!(body.contains(r#""code":700"#), "{body}");
    }

    /// A code outside `u16` (only reachable through the raw struct field)
    /// falls back to 500.
    #[tokio::test]
    async fn an_impossible_status_falls_back_to_500() {
        let (status, _, _) = render(StatusError {
            status: 70_000,
            reason: "HUGE",
            message: String::new(),
        })
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn an_empty_body_still_renders() {
        let response = error_response(StatusError::new(400, "CODEC", ""));
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
