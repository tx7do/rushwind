//! Anthropic Messages API engine for the RushWind ai contract.
//!
//! The contract speaks the OpenAI chat-completions shape; this engine
//! translates it onto Anthropic's `/v1/messages`:
//!
//! * auth is the `x-api-key` header plus the required
//!   `anthropic-version` header — no bearer token;
//! * the system instruction is a **top-level** `system` string, not a
//!   message, so [`Role::System`] messages are lifted out of the
//!   conversation and joined;
//! * message content is a block array (`{"type":"text","text":…}`),
//!   and tool traffic uses `tool_use` / `tool_result` blocks rather
//!   than a `tool_calls` array plus a separate role;
//! * tools are `{name, description, input_schema}` (no `function`
//!   wrapper and no `type` discriminator);
//! * streaming is a typed event stream (`content_block_delta`,
//!   `message_delta`, …) rather than uniform delta chunks.
//!
//! What the contract has and the Messages API does not: embeddings —
//! Anthropic ships no embedding endpoint, so [`EmbeddingModel`] is
//! not implemented here.
//!
//! [`Role::System`]: rushwind_ai::Role::System

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::BoxStream;
use rushwind_ai::{
    AiError, BoxFuture, ChatModel, ChatRequest, ChatResponse, ChatStream, Config, Message,
    ModelType, Role, StreamingChatModel, ToolCall, ToolCallFunction, ToolKind, Usage,
};

/// One increment of a streamed completion — the contract's event
/// face, re-exported for callers of the engine directly.
pub use rushwind_ai::ChatStreamEvent;

/// The provider default when [`rushwind_ai::CloudConfig::base_url`]
/// is empty.
const DEFAULT_BASE_URL: &str = "https://api.anthropic.com/v1";

/// The request timeout when [`Config::timeout_seconds`] is 0.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// The Messages API version this engine speaks.
const ANTHROPIC_VERSION: &str = "2023-06-01";

#[derive(Debug)]
struct Inner {
    http: reqwest::Client,
    /// Endpoint root without a trailing slash; paths join onto it.
    base_url: String,
    /// The `x-api-key` value; empty omits the header.
    api_key: String,
    /// The [`Config::model_name`] fallback.
    default_model: String,
}

/// An Anthropic Messages API client.
#[derive(Debug)]
pub struct AnthropicClient {
    inner: Arc<Inner>,
}

impl AnthropicClient {
    /// Builds an engine from the connection settings. The Messages
    /// API is cloud-only, so a [`ModelType::Local`] config is refused
    /// the way a missing [`rushwind_ai::CloudConfig`] is.
    pub fn new(config: Config) -> Result<Self, AiError> {
        let cloud = match config.model_type {
            ModelType::Cloud => config.cloud.ok_or(AiError::MissingCloudConfig)?,
            ModelType::Local => return Err(AiError::MissingCloudConfig),
        };
        let base_url = if cloud.base_url.is_empty() {
            DEFAULT_BASE_URL.to_string()
        } else {
            cloud.base_url.trim_end_matches('/').to_string()
        };
        let timeout = if config.timeout_seconds == 0 {
            DEFAULT_TIMEOUT
        } else {
            Duration::from_secs(u64::from(config.timeout_seconds))
        };
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| AiError::Config(format!("http client: {e}")))?;
        Ok(Self {
            inner: Arc::new(Inner {
                http,
                base_url,
                api_key: cloud.api_key,
                default_model: config.model_name,
            }),
        })
    }

    /// Constructs from the bootstrap factory's settings wire shape —
    /// the [`Config`] fields, snake_case keys.
    pub fn from_settings(settings: serde_json::Value) -> Result<Self, AiError> {
        let config: Config = serde_json::from_value(settings)
            .map_err(|e| AiError::Config(format!("settings parse: {e}")))?;
        Self::new(config)
    }

    /// The model requests fall back to — the [`Config::model_name`].
    pub fn model(&self) -> &str {
        &self.inner.default_model
    }

    fn start(&self, path: &str) -> reqwest::RequestBuilder {
        let mut builder = self
            .inner
            .http
            .post(format!("{}/{path}", self.inner.base_url))
            .header("anthropic-version", ANTHROPIC_VERSION);
        if !self.inner.api_key.is_empty() {
            builder = builder.header("x-api-key", &self.inner.api_key);
        }
        builder
    }

    /// Streams a completion as server-sent events. The request is
    /// sent (and its status checked) before the call resolves; the
    /// returned stream then yields content deltas, assembled tool
    /// calls, and the finish reason.
    pub async fn chat_stream(
        &self,
        request: ChatRequest,
    ) -> Result<BoxStream<'static, Result<ChatStreamEvent, AiError>>, AiError> {
        let body = self.request_body(&request, true)?;
        let response = self
            .start("messages")
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| AiError::Request(e.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            let code = status.as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(AiError::Status { code, body });
        }
        let state = SseState {
            response: Some(response),
            ..SseState::default()
        };
        Ok(Box::pin(futures::stream::unfold(state, |mut state| async move {
            match state.advance().await {
                Ok(Some(event)) => Some((Ok(event), state)),
                Ok(None) => None,
                Err(e) => {
                    state.done = true;
                    Some((Err(e), state))
                }
            }
        })))
    }

    /// The `/v1/messages` request body.
    fn request_body(
        &self,
        request: &ChatRequest,
        stream: bool,
    ) -> Result<serde_json::Value, AiError> {
        let model = request
            .model
            .clone()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| self.inner.default_model.clone());
        if model.is_empty() {
            return Err(AiError::EmptyModel);
        }
        let (system, messages) = split_system(&request.messages);
        let mut body = serde_json::json!({
            "model": model,
            "messages": messages,
            "max_tokens": request.max_tokens.unwrap_or(1024),
            "stream": stream,
        });
        let map = body.as_object_mut().expect("object");
        if let Some(system) = system {
            map.insert("system".to_string(), serde_json::json!(system));
        }
        if !request.tools.is_empty() {
            map.insert(
                "tools".to_string(),
                serde_json::Value::Array(request.tools.iter().map(tool_json).collect()),
            );
        }
        if let Some(temperature) = request.temperature {
            map.insert("temperature".to_string(), serde_json::json!(temperature));
        }
        if let Some(top_p) = request.top_p {
            map.insert("top_p".to_string(), serde_json::json!(top_p));
        }
        if !request.stop.is_empty() {
            map.insert(
                "stop_sequences".to_string(),
                serde_json::json!(request.stop),
            );
        }
        Ok(body)
    }

    async fn chat_once(&self, request: ChatRequest) -> Result<ChatResponse, AiError> {
        let body = self.request_body(&request, false)?;
        let response = self
            .start("messages")
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| AiError::Request(e.to_string()))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|e| AiError::Request(e.to_string()))?;
        if !status.is_success() {
            return Err(AiError::Status {
                code: status.as_u16(),
                body: text,
            });
        }
        let wire: MessageWire = serde_json::from_str(&text)
            .map_err(|e| AiError::Decode(format!("{e}: {text}")))?;
        Ok(wire.into_response())
    }
}

impl ChatModel for AnthropicClient {
    fn chat<'a>(&'a self, request: ChatRequest) -> BoxFuture<'a, Result<ChatResponse, AiError>> {
        Box::pin(async move { self.chat_once(request).await })
    }
}

impl StreamingChatModel for AnthropicClient {
    fn chat_stream<'a>(
        &'a self,
        request: ChatRequest,
    ) -> BoxFuture<'a, Result<ChatStream, AiError>> {
        Box::pin(async move { AnthropicClient::chat_stream(self, request).await })
    }
}

/// Lifts the system messages out of the conversation, joined by blank
/// lines — the Messages API takes one top-level `system` string.
fn split_system(messages: &[Message]) -> (Option<String>, Vec<serde_json::Value>) {
    let mut system: Vec<String> = Vec::new();
    let mut rest = Vec::new();
    for message in messages {
        match message.role {
            Role::System => {
                if let Some(content) = &message.content {
                    system.push(content.clone());
                }
            }
            _ => rest.push(message_json(message)),
        }
    }
    let system = if system.is_empty() {
        None
    } else {
        Some(system.join("\n\n"))
    };
    (system, rest)
}

/// One conversation message as a content-block array.
///
/// A `Role::Tool` message becomes a `user` turn carrying a
/// `tool_result` block — the Messages API has no tool role, and tool
/// results are inputs from the caller's side. An assistant turn's
/// tool calls become `tool_use` blocks before its text.
fn message_json(message: &Message) -> serde_json::Value {
    let mut blocks = Vec::new();
    if message.role == Role::Assistant {
        for call in &message.tool_calls {
            blocks.push(serde_json::json!({
                "type": "tool_use",
                "id": call.id,
                "name": call.function.name,
                "input": serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                    .unwrap_or_else(|_| serde_json::json!({})),
            }));
        }
    }
    if message.role == Role::Tool {
        blocks.push(serde_json::json!({
            "type": "tool_result",
            "tool_use_id": message.tool_call_id.clone().unwrap_or_default(),
            "content": message.content.clone().unwrap_or_default(),
        }));
    } else if let Some(content) = &message.content {
        blocks.push(serde_json::json!({"type": "text", "text": content}));
    }
    let role = if message.role == Role::Assistant {
        "assistant"
    } else {
        "user"
    };
    serde_json::json!({"role": role, "content": blocks})
}

/// One tool definition — `{name, description, input_schema}`, without
/// the contract's `type`/`function` wrapper.
fn tool_json(tool: &rushwind_ai::Tool) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    map.insert("name".to_string(), serde_json::json!(tool.function.name));
    if let Some(description) = &tool.function.description {
        map.insert(
            "description".to_string(),
            serde_json::json!(description),
        );
    }
    map.insert(
        "input_schema".to_string(),
        tool.function
            .parameters
            .clone()
            .unwrap_or_else(|| serde_json::json!({"type": "object", "properties": {}})),
    );
    serde_json::Value::Object(map)
}

/// A completion response — the `/v1/messages` body.
#[derive(Debug, serde::Deserialize)]
struct MessageWire {
    #[serde(default)]
    content: Vec<BlockWire>,
    #[serde(default)]
    stop_reason: Option<String>,
    #[serde(default)]
    usage: Option<UsageWire>,
}

#[derive(Debug, serde::Deserialize)]
struct BlockWire {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    input: Option<serde_json::Value>,
}

#[derive(Debug, Default, serde::Deserialize)]
struct UsageWire {
    #[serde(default)]
    input_tokens: u32,
    #[serde(default)]
    output_tokens: u32,
}

impl MessageWire {
    fn into_response(self) -> ChatResponse {
        let mut text = String::new();
        let mut tool_calls = Vec::new();
        for block in self.content {
            match block.kind.as_str() {
                "text" => {
                    if let Some(chunk) = block.text {
                        text.push_str(&chunk);
                    }
                }
                "tool_use" => {
                    if let Some(id) = block.id {
                        tool_calls.push(ToolCall {
                            id,
                            kind: ToolKind::Function,
                            function: ToolCallFunction {
                                name: block.name.unwrap_or_default(),
                                arguments: block
                                    .input
                                    .map(|input| input.to_string())
                                    .unwrap_or_else(|| "{}".to_string()),
                            },
                        });
                    }
                }
                _ => {}
            }
        }
        ChatResponse {
            message: Message {
                role: Role::Assistant,
                content: (!text.is_empty()).then_some(text),
                tool_calls,
                tool_call_id: None,
            },
            finish_reason: self.stop_reason.map(map_stop_reason),
            usage: self.usage.map(|usage| Usage {
                prompt_tokens: usage.input_tokens,
                completion_tokens: usage.output_tokens,
                total_tokens: usage.input_tokens + usage.output_tokens,
            }),
        }
    }
}

/// Maps an Anthropic `stop_reason` onto the contract's vocabulary.
fn map_stop_reason(reason: String) -> String {
    match reason.as_str() {
        "end_turn" | "stop_sequence" => "stop".to_string(),
        "tool_use" => "tool_calls".to_string(),
        "max_tokens" => "length".to_string(),
        other => other.to_string(),
    }
}

/// The SSE assembly state: a line buffer, the pending events, the
/// open tool-use block, and the finish reason/usage tail.
struct SseState {
    /// The open response body; `None` in unit tests, which feed bytes
    /// directly.
    response: Option<reqwest::Response>,
    buffer: String,
    pending: VecDeque<ChatStreamEvent>,
    /// The open `tool_use` block: index, id, name and the arguments
    /// string assembled from the deltas.
    tool: Option<(u64, String, String, String)>,
    stop_reason: Option<String>,
    usage: Option<Usage>,
    finished: bool,
    done: bool,
}

impl Default for SseState {
    fn default() -> Self {
        Self {
            response: None,
            buffer: String::new(),
            pending: VecDeque::new(),
            tool: None,
            stop_reason: None,
            usage: None,
            finished: false,
            done: false,
        }
    }
}

impl SseState {
    /// Pulls the next pending event, reading more chunks until one
    /// arrives or the stream ends (when the terminal event is
    /// emitted once).
    async fn advance(&mut self) -> Result<Option<ChatStreamEvent>, AiError> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(Some(event));
            }
            if self.done {
                return Ok(None);
            }
            let Some(response) = self.response.as_mut() else {
                self.done = true;
                return Ok(self.finish());
            };
            match response.chunk().await {
                Ok(Some(bytes)) => self.feed(&bytes)?,
                Ok(None) => {
                    self.done = true;
                    return Ok(self.finish());
                }
                Err(e) => return Err(AiError::Request(format!("stream: {e}"))),
            }
        }
    }

    fn feed(&mut self, chunk: &[u8]) -> Result<(), AiError> {
        self.buffer.push_str(&String::from_utf8_lossy(chunk));
        while let Some(newline) = self.buffer.find('\n') {
            let line: String = self.buffer.drain(..=newline).collect();
            let line = line.trim_end();
            let Some(payload) = line.strip_prefix("data:") else {
                continue;
            };
            let payload = payload.trim();
            if payload.is_empty() || payload == "[DONE]" {
                continue;
            }
            let Ok(event) = serde_json::from_str::<serde_json::Value>(payload) else {
                continue;
            };
            self.event(&event)?;
        }
        Ok(())
    }

    fn event(&mut self, event: &serde_json::Value) -> Result<(), AiError> {
        match event["type"].as_str().unwrap_or_default() {
            "content_block_start" => {
                let block = &event["content_block"];
                if block["type"].as_str() == Some("tool_use") {
                    self.tool = Some((
                        event["index"].as_u64().unwrap_or_default(),
                        block["id"].as_str().unwrap_or_default().to_string(),
                        block["name"].as_str().unwrap_or_default().to_string(),
                        String::new(),
                    ));
                }
            }
            "content_block_delta" => {
                let delta = &event["delta"];
                match delta["type"].as_str().unwrap_or_default() {
                    "text_delta" => {
                        if let Some(text) = delta["text"].as_str() {
                            self.pending
                                .push_back(ChatStreamEvent::Content(text.to_string()));
                        }
                    }
                    "input_json_delta" => {
                        if let (Some((_, _, _, arguments)), Some(partial)) =
                            (self.tool.as_mut(), delta["partial_json"].as_str())
                        {
                            arguments.push_str(partial);
                        }
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                // A tool block completes here: the accumulated argument
                // fragments become one whole call.
                if let Some((_, id, name, arguments)) = self.tool.take() {
                    self.pending
                        .push_back(ChatStreamEvent::ToolCall(ToolCall {
                            id,
                            kind: ToolKind::Function,
                            function: ToolCallFunction {
                                name,
                                arguments: if arguments.is_empty() {
                                    "{}".to_string()
                                } else {
                                    arguments
                                },
                            },
                        }));
                }
            }
            "message_delta" => {
                if let Some(reason) = event["delta"]["stop_reason"].as_str() {
                    self.stop_reason = Some(reason.to_string());
                }
                if let Some(output) = event["usage"]["output_tokens"].as_u64() {
                    let usage = self.usage.get_or_insert_with(Usage::default);
                    usage.completion_tokens = output as u32;
                    usage.total_tokens = usage.prompt_tokens + usage.completion_tokens;
                }
            }
            "message_start" => {
                if let Some(input) = event["message"]["usage"]["input_tokens"].as_u64() {
                    let usage = self.usage.get_or_insert_with(Usage::default);
                    usage.prompt_tokens = input as u32;
                    usage.total_tokens = usage.prompt_tokens + usage.completion_tokens;
                }
            }
            "error" => {
                let message = event["error"]["message"]
                    .as_str()
                    .unwrap_or("stream error")
                    .to_string();
                return Err(AiError::Decode(message));
            }
            _ => {}
        }
        Ok(())
    }

    /// The terminal event, once the stream ends without one.
    fn finish(&mut self) -> Option<ChatStreamEvent> {
        if self.finished {
            return None;
        }
        self.finished = true;
        Some(ChatStreamEvent::Finish {
            reason: self
                .stop_reason
                .take()
                .map(map_stop_reason)
                .unwrap_or_else(|| "stop".to_string()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client() -> AnthropicClient {
        AnthropicClient::new(Config {
            model_type: ModelType::Cloud,
            model_name: "claude-3-5-sonnet".to_string(),
            timeout_seconds: 0,
            cloud: Some(rushwind_ai::CloudConfig {
                api_key: "k".to_string(),
                base_url: String::new(),
                organization: String::new(),
            }),
            local: None,
        })
        .expect("builds")
    }

    #[test]
    fn the_system_turn_lifts_out_of_the_conversation() {
        let body = client()
            .request_body(
                &ChatRequest {
                    messages: vec![
                        Message::system("be terse"),
                        Message::user("hi"),
                    ],
                    ..ChatRequest::default()
                },
                false,
            )
            .expect("renders");
        assert_eq!(body["system"], serde_json::json!("be terse"));
        let messages = body["messages"].as_array().expect("array");
        assert_eq!(messages.len(), 1, "the system turn leaves the array");
        assert_eq!(messages[0]["role"], serde_json::json!("user"));
    }

    #[test]
    fn a_tool_result_becomes_a_user_tool_result_block() {
        let body = client()
            .request_body(
                &ChatRequest {
                    messages: vec![Message::tool("call_1", "12 degrees")],
                    ..ChatRequest::default()
                },
                false,
            )
            .expect("renders");
        let block = &body["messages"][0]["content"][0];
        assert_eq!(block["type"], serde_json::json!("tool_result"));
        assert_eq!(block["tool_use_id"], serde_json::json!("call_1"));
        assert_eq!(body["messages"][0]["role"], serde_json::json!("user"));
    }

    #[test]
    fn an_assistant_tool_call_becomes_a_tool_use_block() {
        let body = client()
            .request_body(
                &ChatRequest {
                    messages: vec![Message {
                        role: Role::Assistant,
                        content: None,
                        tool_calls: vec![ToolCall {
                            id: "call_1".to_string(),
                            kind: ToolKind::Function,
                            function: ToolCallFunction {
                                name: "weather".to_string(),
                                arguments: "{\"city\":\"Oslo\"}".to_string(),
                            },
                        }],
                        tool_call_id: None,
                    }],
                    ..ChatRequest::default()
                },
                false,
            )
            .expect("renders");
        let block = &body["messages"][0]["content"][0];
        assert_eq!(block["type"], serde_json::json!("tool_use"));
        assert_eq!(block["input"]["city"], serde_json::json!("Oslo"));
    }

    #[test]
    fn a_tool_definition_drops_the_function_wrapper() {
        let body = client()
            .request_body(
                &ChatRequest {
                    tools: vec![rushwind_ai::Tool::function(
                        "weather",
                        "look it up",
                        serde_json::json!({"type": "object"}),
                    )],
                    ..ChatRequest::default()
                },
                false,
            )
            .expect("renders");
        let tool = &body["tools"][0];
        assert_eq!(tool["name"], serde_json::json!("weather"));
        assert!(tool.get("type").is_none());
        assert_eq!(tool["input_schema"]["type"], serde_json::json!("object"));
    }

    #[test]
    fn an_empty_model_is_refused() {
        let client = AnthropicClient::new(Config {
            model_type: ModelType::Cloud,
            model_name: String::new(),
            timeout_seconds: 0,
            cloud: Some(rushwind_ai::CloudConfig::default()),
            local: None,
        })
        .expect("builds");
        let err = client
            .request_body(&ChatRequest::default(), false)
            .expect_err("refuses");
        assert!(matches!(err, AiError::EmptyModel));
    }

    #[test]
    fn a_local_config_is_refused() {
        let err = AnthropicClient::new(Config {
            model_type: ModelType::Local,
            model_name: "claude".to_string(),
            timeout_seconds: 0,
            cloud: None,
            local: None,
        })
        .expect_err("refuses");
        assert!(matches!(err, AiError::MissingCloudConfig));
    }

    #[test]
    fn the_response_assembles_blocks_and_maps_the_stop_reason() {
        let wire: MessageWire = serde_json::from_value(serde_json::json!({
            "content": [
                {"type": "text", "text": "let me check"},
                {"type": "tool_use", "id": "c1", "name": "weather", "input": {"city": "Oslo"}}
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 9, "output_tokens": 4}
        }))
        .expect("decodes");
        let response = wire.into_response();
        assert_eq!(response.message.content.as_deref(), Some("let me check"));
        assert_eq!(response.message.tool_calls[0].function.name, "weather");
        assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
        let usage = response.usage.expect("usage");
        assert_eq!(usage.total_tokens, 13);
    }

    #[test]
    fn the_stream_events_assemble() {
        let mut state = SseState::default();
        state.done = true;
        let lines = concat!(
            "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":5}}}\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\"}}\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":2}}\n",
        );
        state.feed(lines.as_bytes()).expect("feeds");
        assert_eq!(
            state.pending.pop_front(),
            Some(ChatStreamEvent::Content("hi".to_string()))
        );
        match state.finish().expect("finishes") {
            ChatStreamEvent::Finish { reason } => assert_eq!(reason, "stop"),
            other => panic!("expected finish, got {other:?}"),
        }
        assert!(state.finish().is_none(), "finish is emitted once");
    }

    #[test]
    fn tool_use_deltas_assemble_into_one_call() {
        let mut state = SseState::default();
        let lines = concat!(
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"c1\",\"name\":\"weather\"}}\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\"\"}}\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\":\\\"Oslo\\\"}\"}}\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n",
        );
        state.feed(lines.as_bytes()).expect("feeds");
        match state.pending.pop_front() {
            Some(ChatStreamEvent::ToolCall(call)) => {
                assert_eq!(call.id, "c1");
                assert_eq!(call.function.name, "weather");
                assert_eq!(call.function.arguments, "{\"city\":\"Oslo\"}");
            }
            other => panic!("expected a tool call, got {other:?}"),
        }
    }

    #[test]
    fn a_stream_error_event_surfaces() {
        let mut state = SseState::default();
        let err = state
            .feed(b"data: {\"type\":\"error\",\"error\":{\"message\":\"overloaded\"}}\n")
            .expect_err("errors");
        assert!(matches!(err, AiError::Decode(msg) if msg.contains("overloaded")));
    }

    #[test]
    fn a_partial_line_waits_for_its_newline() {
        let mut state = SseState::default();
        state
            .feed(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"te")
            .expect("feeds");
        assert!(state.pending.is_empty());
        state.feed(b"xt\":\"a\"}}\n").expect("feeds");
        assert_eq!(
            state.pending.pop_front(),
            Some(ChatStreamEvent::Content("a".to_string()))
        );
    }
}
