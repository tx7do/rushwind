//! Wire conformance for the Anthropic engine, against a local axum mock
//! endpoint: the `x-api-key`/`anthropic-version` headers, the system
//! lift, the tool-block mapping, SSE streaming, and the error mapping
//! (status / decode).

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use rushwind_ai::{
    AiError, ChatModel, ChatRequest, CloudConfig, Config, Message, ModelType, StreamingChatModel,
    Tool,
};
use rushwind_ai_anthropic::{AnthropicClient, ChatStreamEvent};

/// What one request looked like on the wire.
#[derive(Debug)]
struct Recorded {
    method: String,
    path: String,
    api_key: Option<String>,
    version: Option<String>,
    body: serde_json::Value,
}

/// The canned reply the mock endpoint answers every request with.
#[derive(Clone)]
enum Reply {
    Json(serde_json::Value),
    Status(StatusCode, String),
    Sse(String),
}

#[derive(Clone)]
struct AppState {
    recorded: Arc<Mutex<Option<Recorded>>>,
    reply: Reply,
}

async fn handler(
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    State(state): State<AppState>,
    body: Bytes,
) -> Response {
    *state.recorded.lock().unwrap() = Some(Recorded {
        method: method.to_string(),
        path: uri.path().to_string(),
        api_key: headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
        version: headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
        body: serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null),
    });
    match &state.reply {
        Reply::Json(value) => (
            StatusCode::OK,
            [(CONTENT_TYPE, "application/json")],
            value.to_string(),
        )
            .into_response(),
        Reply::Status(code, text) => (*code, text.clone()).into_response(),
        Reply::Sse(text) => (
            StatusCode::OK,
            [(CONTENT_TYPE, "text/event-stream")],
            text.clone(),
        )
            .into_response(),
    }
}

/// Spawns the mock endpoint on an ephemeral port; returns the base URL
/// and the single-request recorder.
async fn spawn(reply: Reply) -> (String, Arc<Mutex<Option<Recorded>>>) {
    let recorded = Arc::new(Mutex::new(None));
    let state = AppState {
        recorded: recorded.clone(),
        reply,
    };
    let app = axum::Router::new().fallback(handler).with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), recorded)
}

fn client(base_url: &str, model: &str) -> AnthropicClient {
    AnthropicClient::new(Config {
        model_type: ModelType::Cloud,
        model_name: model.to_string(),
        timeout_seconds: 0,
        cloud: Some(CloudConfig {
            api_key: "sk-ant-test".to_string(),
            base_url: base_url.to_string(),
            organization: String::new(),
        }),
        local: None,
    })
    .unwrap()
}

const CHAT_REPLY: &str = r#"{
    "id": "msg_1",
    "type": "message",
    "role": "assistant",
    "content": [{"type": "text", "text": "Hello there"}],
    "stop_reason": "end_turn",
    "usage": {"input_tokens": 9, "output_tokens": 2}
}"#;

#[tokio::test]
async fn the_request_carries_the_api_key_and_version_headers() {
    let (base, recorded) = spawn(Reply::Json(serde_json::from_str(CHAT_REPLY).unwrap())).await;
    let client = client(&base, "claude-3-5-sonnet");
    let reply = client
        .chat(ChatRequest {
            messages: vec![Message::system("be terse"), Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    assert_eq!(reply.message.content.as_deref(), Some("Hello there"));

    let recorded = recorded.lock().unwrap().take().expect("one request");
    assert_eq!(recorded.method, "POST");
    assert_eq!(recorded.path, "/messages");
    assert_eq!(recorded.api_key.as_deref(), Some("sk-ant-test"));
    assert_eq!(recorded.version.as_deref(), Some("2023-06-01"));
}

#[tokio::test]
async fn the_system_turn_rides_the_top_level_field() {
    let (base, recorded) = spawn(Reply::Json(serde_json::from_str(CHAT_REPLY).unwrap())).await;
    client(&base, "claude-3-5-sonnet")
        .chat(ChatRequest {
            messages: vec![Message::system("be terse"), Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    let recorded = recorded.lock().unwrap().take().expect("one request");
    assert_eq!(recorded.body["system"], serde_json::json!("be terse"));
    assert_eq!(recorded.body["messages"].as_array().unwrap().len(), 1);
    assert_eq!(recorded.body["stream"], serde_json::json!(false));
}

#[tokio::test]
async fn the_configured_model_is_stamped_and_an_override_wins() {
    let (base, recorded) = spawn(Reply::Json(serde_json::from_str(CHAT_REPLY).unwrap())).await;
    let client = client(&base, "claude-3-5-sonnet");
    client
        .chat(ChatRequest {
            messages: vec![Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    assert_eq!(
        recorded.lock().unwrap().take().unwrap().body["model"],
        serde_json::json!("claude-3-5-sonnet")
    );
    client
        .chat(ChatRequest {
            model: Some("claude-3-opus".to_string()),
            messages: vec![Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    assert_eq!(
        recorded.lock().unwrap().take().unwrap().body["model"],
        serde_json::json!("claude-3-opus")
    );
}

#[tokio::test]
async fn a_tool_definition_rides_the_input_schema_shape() {
    let (base, recorded) = spawn(Reply::Json(serde_json::from_str(CHAT_REPLY).unwrap())).await;
    client(&base, "claude-3-5-sonnet")
        .chat(ChatRequest {
            messages: vec![Message::user("weather?")],
            tools: vec![Tool::function(
                "weather",
                "look it up",
                serde_json::json!({"type": "object", "properties": {"city": {"type": "string"}}}),
            )],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    let body = recorded.lock().unwrap().take().unwrap().body;
    assert_eq!(body["tools"][0]["name"], serde_json::json!("weather"));
    assert_eq!(
        body["tools"][0]["input_schema"]["properties"]["city"]["type"],
        serde_json::json!("string")
    );
}

#[tokio::test]
async fn a_tool_use_reply_becomes_a_tool_call() {
    let reply = serde_json::json!({
        "content": [
            {"type": "text", "text": "checking"},
            {"type": "tool_use", "id": "c1", "name": "weather", "input": {"city": "Oslo"}}
        ],
        "stop_reason": "tool_use"
    });
    let (base, _) = spawn(Reply::Json(reply)).await;
    let response = client(&base, "claude-3-5-sonnet")
        .chat(ChatRequest {
            messages: vec![Message::user("weather?")],
            ..ChatRequest::default()
        })
        .await
        .expect("chat succeeds");
    assert_eq!(response.message.tool_calls[0].id, "c1");
    assert_eq!(
        response.message.tool_calls[0].function.arguments,
        "{\"city\":\"Oslo\"}"
    );
    assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
}

#[tokio::test]
async fn streaming_yields_content_and_the_finish_reason() {
    let sse = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );
    let (base, recorded) = spawn(Reply::Sse(sse.to_string())).await;
    let client = client(&base, "claude-3-5-sonnet");
    let mut stream = client
        .chat_stream(ChatRequest {
            messages: vec![Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect("stream starts");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("event"));
    }
    assert_eq!(events[0], ChatStreamEvent::Content("Hi".to_string()));
    match events.last().expect("a terminal event") {
        ChatStreamEvent::Finish { reason } => assert_eq!(reason, "stop"),
        other => panic!("expected a finish, got {other:?}"),
    }
    assert_eq!(
        recorded.lock().unwrap().take().unwrap().body["stream"],
        serde_json::json!(true)
    );
}

#[tokio::test]
async fn a_streamed_tool_use_assembles_into_one_call() {
    let sse = concat!(
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"c1\",\"name\":\"weather\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"Oslo\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
    );
    let (base, _) = spawn(Reply::Sse(sse.to_string())).await;
    let mut stream = client(&base, "claude-3-5-sonnet")
        .chat_stream(ChatRequest {
            messages: vec![Message::user("weather?")],
            ..ChatRequest::default()
        })
        .await
        .expect("stream starts");
    let mut events = Vec::new();
    while let Some(event) = stream.next().await {
        events.push(event.expect("event"));
    }
    match &events[0] {
        ChatStreamEvent::ToolCall(call) => {
            assert_eq!(call.function.arguments, "{\"city\":\"Oslo\"}");
        }
        other => panic!("expected a tool call, got {other:?}"),
    }
}

#[tokio::test]
async fn a_non_success_status_maps_with_its_body() {
    let (base, _) = spawn(Reply::Status(
        StatusCode::TOO_MANY_REQUESTS,
        "slow down".to_string(),
    ))
    .await;
    let err = client(&base, "claude-3-5-sonnet")
        .chat(ChatRequest {
            messages: vec![Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect_err("fails");
    match err {
        AiError::Status { code, body } => {
            assert_eq!(code, 429);
            assert!(body.contains("slow down"));
        }
        other => panic!("expected a status error, got {other:?}"),
    }
}

#[tokio::test]
async fn an_undecodable_body_maps_to_decode() {
    let (base, _) = spawn(Reply::Status(StatusCode::OK, "not json".to_string())).await;
    let err = client(&base, "claude-3-5-sonnet")
        .chat(ChatRequest {
            messages: vec![Message::user("hi")],
            ..ChatRequest::default()
        })
        .await
        .expect_err("fails");
    assert!(matches!(err, AiError::Decode(_)), "got {err:?}");
}
