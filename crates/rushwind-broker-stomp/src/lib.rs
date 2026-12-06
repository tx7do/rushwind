//! STOMP engine for the RushWind broker contract — a minimal STOMP
//! 1.2 client hand-rolled over tokio TCP, covering the
//! CONNECT/SEND/SUBSCRIBE/UNSUBSCRIBE/DISCONNECT surface.
//!
//! # The wire behavior
//!
//! Publishes are SEND frames to the `/topic/{topic}` destination —
//! against RabbitMQ's stomp plugin that maps to the `amq.topic`
//! exchange with the topic as the routing key, the same wire surface
//! the RabbitMQ engine uses. Payloads are binary-safe: every SEND
//! carries a `content-length` header, and MESSAGE frames are decoded
//! honoring it. Subscriptions use `ack:auto` under [`AckMode::Auto`]
//! (the server settles implicitly, the event's ack is a no-op) and
//! `ack:client-individual` under [`AckMode::Manual`] — the 1.2
//! per-message mode, where the frame's `ack` id settles exactly one
//! delivery (plain `ack:client` would cumulative-settle every earlier
//! unacked message on the subscription, breaking the per-event
//! contract).
//!
//! One TCP connection carries every subscription. A single
//! connection task owns the socket: it performs the CONNECT
//! handshake, re-sends every live SUBSCRIBE after each (re)connect,
//! and multiplexes outbound frames (publishes, unsubscribes) with
//! inbound MESSAGE routing. A broken connection re-dials with a
//! doubling backoff capped at thirty seconds and replays the
//! subscriptions.
//!
//! `disconnect` tears down orderly: UNSUBSCRIBE frames go out for
//! every live subscription while the connection can still carry
//! them, then the DISCONNECT frame, then the connection task exits.
//! Subscriptions stay registered for the next `connect`, which
//! replays them after the handshake. `disconnect` is idempotent, and
//! publishes after it fail with [`BrokerError::NotConnected`].
//!
//! # Divergences
//!
//! - STOMP frames carry no headers on the default path here; the
//!   payload travels alone, as in the MQTT and Redis engines.
//! - `Broker::disconnect` closes the socket; subscriptions resume on
//!   the next `connect` rather than surviving the disconnect.
//! - `connect` returns `Err` after ten seconds without a handshake,
//!   but the connection task keeps dialing in the background — a late
//!   success revives the broker's publish and delivery faces. Call
//!   `disconnect` to stop the background dialing.
//! - Heart-beats are refused at negotiation (`heart-beat:0,0`): the
//!   engine sends none and accepts none, and lone-EOL heartbeat bytes
//!   that a server emits anyway are stripped before frame parsing.
//!
//! # Testing
//!
//! Live conformance tests run against RabbitMQ's stomp plugin via the
//! `live` feature; there is no embedded STOMP broker for CI's unit
//! lanes.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rushwind_broker::{
    AckMode, BoxFuture, Broker, BrokerError, Event, Handler, Message, NackAction, Subscriber,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex, Notify};

/// The per-connection state shared with the frame senders.
struct Shared {
    addr: String,
    /// Live subscriptions: id → (topic, handler). The SUBSCRIBE
    /// destination is rebuilt from the topic.
    subscriptions: Mutex<HashMap<String, (String, Handler)>>,
    /// The frame sender of the live connection; `None` while
    /// disconnected. Bounded so a stalled broker applies backpressure to
    /// publishers instead of letting the queue grow without limit.
    frames: Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    connected: Mutex<bool>,
    /// Monotonic subscription ids.
    next_subscription_id: AtomicU64,
    /// The live connection generation; older tasks exit when it moves
    /// on.
    generation: AtomicU64,
}

/// A STOMP-backed broker over one TCP connection to the broker's
/// STOMP listener.
pub struct StompBroker {
    shared: Arc<Shared>,
    /// Per-generation connection-task shutdown.
    shutdown: Mutex<Option<Arc<Notify>>>,
    /// The subscription acknowledgment policy. `Manual` subscribes
    /// with STOMP's `ack:client` mode and hands the native ACK/NACK
    /// frames (keyed by the server's per-message ack id) to the
    /// handler's hooks.
    ack_mode: AckMode,
}

impl StompBroker {
    /// Connects to the STOMP listener at `addr` (`host:port`),
    /// anonymous (no login/passcode headers).
    pub fn new(addr: impl Into<String>) -> Self {
        Self::with_ack_mode(addr, AckMode::Auto)
    }

    /// Connects under an explicit acknowledgment policy —
    /// [`AckMode::Manual`] subscribes `ack:client` and routes the
    /// server's ACK/NACK frames through the handler's hooks.
    pub fn with_ack_mode(addr: impl Into<String>, ack_mode: AckMode) -> Self {
        Self {
            shared: Arc::new(Shared {
                addr: addr.into(),
                subscriptions: Mutex::new(HashMap::new()),
                frames: Mutex::new(None),
                connected: Mutex::new(false),
                next_subscription_id: AtomicU64::new(0),
                generation: AtomicU64::new(0),
            }),
            shutdown: Mutex::new(None),
            ack_mode,
        }
    }

    /// Constructs from the bootstrap factory's settings wire shape:
    /// `addr` (required), `ack_mode` (optional).
    pub fn from_settings(settings: serde_json::Value) -> Result<Self, BrokerError> {
        let settings: StompSettings = serde_json::from_value(settings)
            .map_err(|e| BrokerError::Failed(format!("settings parse: {e}")))?;
        Ok(Self::with_ack_mode(
            settings.addr,
            settings.ack_mode.unwrap_or_default(),
        ))
    }
}

/// The bootstrap factory's settings wire shape for
/// [`StompBroker::from_settings`].
#[derive(serde::Deserialize)]
pub struct StompSettings {
    /// The STOMP listener address as `host:port`.
    pub addr: String,
    /// The acknowledgment policy; absent reads as [`AckMode::Auto`].
    pub ack_mode: Option<AckMode>,
}

/// The in-memory queue depth for outbound frames. A publisher blocks
/// once the connection task falls this far behind — the backpressure
/// that keeps a stalled broker from turning publishes into unbounded
/// memory growth.
const FRAME_CHANNEL_CAPACITY: usize = 1024;

/// The largest accepted frame body, inbound or outbound: the hard
/// ceiling `content-length` is trusted against and the NUL-scan fallback
/// bails out at. The reference STOMP servers default to megabyte-scale
/// messages; this sits well above that while refusing the
/// attacker-chosen `content-length: 999999999999` allocation.
const MAX_FRAME_BODY: usize = 16 * 1024 * 1024;
/// The reply-destination prefix request-reply mints per call. Dotted,
/// not slashed: the destination is `/topic/<name>`, and RabbitMQ's STOMP
/// plugin rejects a `/` inside the name ("is not a valid topic
/// destination") — the subscription and its reply both die on it.
const REQUEST_REPLY_PREFIX: &str = "rushwind.request-reply.";
/// The header carrying the reply destination.
const REPLY_TO_HEADER: &str = "reply_to";

/// Mints a per-call reply suffix (process id + a counter — the
/// destinations only need to be unique among live callers of one
/// process).
fn next_request_id() -> String {
    rushwind_broker::request_id()
}

/// The JSON envelope carrying headers (see the publish note).
fn encode_body(message: &Message) -> Result<Vec<u8>, BrokerError> {
    if message.headers.is_empty() {
        return Ok(message.payload.clone());
    }
    serde_json::to_vec(&serde_json::json!({
        "headers": message.headers,
        "payload": message.payload,
    }))
    .map_err(|e| BrokerError::Failed(format!("stomp envelope: {e}")))
}

/// Decodes a delivered body: an envelope restores the headers and the
/// raw payload, anything else is a bare payload.
fn decode_body(body: &[u8]) -> Message {
    let parsed: Option<serde_json::Value> = serde_json::from_slice(body).ok();
    let Some(object) = parsed.as_ref().and_then(|value| value.as_object()) else {
        return Message::from_payload(body.to_vec());
    };
    let Some(headers) = object.get("headers").and_then(|value| value.as_object()) else {
        return Message::from_payload(body.to_vec());
    };
    let mut message = Message::from_payload(
        object
            .get("payload")
            .and_then(|value| value.as_array())
            .map(|bytes| {
                bytes
                    .iter()
                    .filter_map(|byte| byte.as_u64())
                    .map(|byte| byte as u8)
                    .collect::<Vec<u8>>()
            })
            .unwrap_or_default(),
    );
    for (key, value) in headers {
        if let Some(text) = value.as_str() {
            message.headers.insert(key.clone(), text.to_string());
        }
    }
    message
}

/// Escapes a header name or value per STOMP 1.2: `\\`, `\r`, `\n` and
/// `:` each get their backslash sequence.
///
/// Without it a `:` inside a value splits the header at the wrong
/// place and a newline ends the line early — a crafted header value
/// (an untrusted topic in a `destination`, for instance) would inject
/// structure into the wire.
fn escape_header(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.chars() {
        match byte {
            '\\' => out.push_str("\\\\"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            ':' => out.push_str("\\c"),
            other => out.push(other),
        }
    }
    out
}

/// Reverses [`escape_header`].
fn unescape_header(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(byte) = chars.next() {
        if byte != '\\' {
            out.push(byte);
            continue;
        }
        match chars.next() {
            Some('r') => out.push('\r'),
            Some('n') => out.push('\n'),
            Some('c') => out.push(':'),
            Some('\\') => out.push('\\'),
            // A stray backslash stays literal rather than swallowing
            // the character after it.
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// Encodes one STOMP frame: command, headers, optional body and the
/// terminating NUL. Names and values are escaped; a NUL is still
/// refused outright — STOMP has no escape for it and it would end the
/// frame early.
fn encode_frame(
    command: &str,
    headers: &[(&str, String)],
    body: &[u8],
) -> Result<Vec<u8>, BrokerError> {
    let poisoned = headers
        .iter()
        .any(|(name, value)| name.contains('\0') || value.contains('\0'));
    if poisoned {
        return Err(BrokerError::Failed(
            "stomp header carries a NUL".to_string(),
        ));
    }
    if body.len() > MAX_FRAME_BODY {
        return Err(BrokerError::Failed(
            "stomp frame body too large".to_string(),
        ));
    }
    let mut frame = Vec::new();
    frame.extend_from_slice(command.as_bytes());
    frame.push(b'\n');
    for (name, value) in headers {
        frame.extend_from_slice(escape_header(name).as_bytes());
        frame.push(b':');
        frame.extend_from_slice(escape_header(value).as_bytes());
        frame.push(b'\n');
    }
    frame.push(b'\n');
    frame.extend_from_slice(body);
    frame.push(0);
    Ok(frame)
}

/// A parsed inbound frame: the command, its headers, and the body.
struct Frame {
    command: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// Reads one STOMP frame from the stream: headers to the blank line,
/// body either by `content-length` or to the terminating NUL. Leading
/// EOL bytes (a server-emitted heartbeat, lone CR/LF/CRLF) are
/// stripped first — parsed as command bytes they would corrupt every
/// frame after them.
async fn read_frame(reader: &mut OwnedReadHalf) -> Result<Frame, BrokerError> {
    let mut byte = [0u8; 1];
    loop {
        reader
            .read_exact(&mut byte)
            .await
            .map_err(|e| BrokerError::Failed(format!("stomp read: {e}")))?;
        if byte[0] == b'\n' || byte[0] == b'\r' {
            continue;
        }
        break;
    }
    let mut buffer = vec![byte[0]];
    loop {
        reader
            .read_exact(&mut byte)
            .await
            .map_err(|e| BrokerError::Failed(format!("stomp read: {e}")))?;
        buffer.push(byte[0]);
        if buffer.ends_with(b"\n\n") {
            break;
        }
        if buffer.len() > 64 * 1024 {
            return Err(BrokerError::Failed(
                "stomp frame headers too large".to_string(),
            ));
        }
    }
    let header_block = String::from_utf8_lossy(&buffer[..buffer.len() - 2]).to_string();
    let mut lines = header_block.split('\n');
    let command = lines.next().unwrap_or_default().to_string();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((unescape_header(name), unescape_header(value)));
        }
    }
    let mut body = Vec::new();
    match headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse::<usize>().ok())
    {
        Some(length) => {
            // The length header is peer-chosen: refuse to pre-allocate
            // beyond the ceiling instead of trusting it with a
            // gigabyte-scale `resize`.
            if length > MAX_FRAME_BODY {
                return Err(BrokerError::Failed(
                    "stomp frame body too large".to_string(),
                ));
            }
            body.resize(length, 0);
            reader
                .read_exact(&mut body)
                .await
                .map_err(|e| BrokerError::Failed(format!("stomp read: {e}")))?;
            reader
                .read_exact(&mut byte)
                .await
                .map_err(|e| BrokerError::Failed(format!("stomp read: {e}")))?;
        }
        None => loop {
            reader
                .read_exact(&mut byte)
                .await
                .map_err(|e| BrokerError::Failed(format!("stomp read: {e}")))?;
            if byte[0] == 0 {
                break;
            }
            body.push(byte[0]);
            // The length-less fallback reads to the NUL, so it is the
            // same untrusted growth path — bounded at the same ceiling.
            if body.len() > MAX_FRAME_BODY {
                return Err(BrokerError::Failed(
                    "stomp frame body too large".to_string(),
                ));
            }
        },
    }
    Ok(Frame {
        command,
        headers,
        body,
    })
}

async fn write_frame(writer: &mut OwnedWriteHalf, frame: &[u8]) -> Result<(), BrokerError> {
    writer
        .write_all(frame)
        .await
        .map_err(|e| BrokerError::Failed(format!("stomp write: {e}")))
}

/// The permanent connection task: dials, handshakes, re-sends every
/// live subscription, then multiplexes outbound frames with inbound
/// MESSAGE routing. A broken connection re-dials with a doubling
/// backoff capped at thirty seconds; a superseded generation exits.
async fn connection_loop(
    ack_mode: AckMode,
    shared: Arc<Shared>,
    shutdown: Arc<Notify>,
    generation: u64,
    mut frames_rx: mpsc::Receiver<Vec<u8>>,
) {
    let mut backoff_secs = 1u64;
    loop {
        if shared.generation.load(Ordering::SeqCst) != generation {
            return;
        }
        // Dial and perform the CONNECT handshake.
        let Ok(stream) = TcpStream::connect(&shared.addr).await else {
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(30);
            continue;
        };
        let (mut reader, mut writer) = stream.into_split();
        let connect_frame = match encode_frame(
            "CONNECT",
            &[
                ("accept-version", "1.2".to_string()),
                ("host", "/".to_string()),
                // Refuse heart-beats both ways: the engine sends none
                // and accepts none (a server emitting lone-EOL
                // heartbeats anyway still survives the frame reader's
                // leading-EOL strip).
                ("heart-beat", "0,0".to_string()),
            ],
            &[],
        ) {
            Ok(frame) => frame,
            // The handshake headers are literals; this arm is unreachable
            // and kept only for the Result-carrying encoder.
            Err(_) => {
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }
        };
        if write_frame(&mut writer, &connect_frame).await.is_err() {
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(30);
            continue;
        }
        match read_frame(&mut reader).await {
            Ok(frame) if frame.command == "CONNECTED" => {}
            _ => {
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }
        }

        // Live: re-send every subscription, then multiplex.
        {
            let subscriptions = shared.subscriptions.lock().await.clone();
            for (id, (topic, _handler)) in &subscriptions {
                if let Ok(frame) = encode_frame(
                    "SUBSCRIBE",
                    &[
                        ("id", id.clone()),
                        ("destination", format!("/topic/{topic}")),
                        ("ack", ack_header(ack_mode).to_string()),
                    ],
                    &[],
                ) {
                    let _ = write_frame(&mut writer, &frame).await;
                }
            }
            *shared.connected.lock().await = true;
        }

        // The reader task owns the read half and pushes complete
        // frames — the pump's wait below is a channel recv
        // (cancellation-safe), so a completing settle-side arm can
        // never drop a half-read frame with its consumed bytes (the
        // old select-over-read lost bytes and desynchronized the
        // stream, silently swallowing every MESSAGE after the tear).
        let (inbound_tx, mut inbound_rx) = mpsc::unbounded_channel();
        let reader_task = tokio::spawn(async move {
            loop {
                match read_frame(&mut reader).await {
                    Ok(frame) => {
                        if inbound_tx.send(Ok(frame)).is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = inbound_tx.send(Err(e));
                        return;
                    }
                }
            }
        });

        loop {
            if shared.generation.load(Ordering::SeqCst) != generation {
                if let Ok(frame) = encode_frame("DISCONNECT", &[], &[]) {
                    let _ = write_frame(&mut writer, &frame).await;
                }
                return;
            }
            let broken = tokio::select! {
                _ = shutdown.notified() => {
                    if let Ok(frame) = encode_frame("DISCONNECT", &[], &[]) {
                        let _ = write_frame(&mut writer, &frame).await;
                    }
                    return;
                }
                frame = frames_rx.recv() => match frame {
                    Some(frame) => write_frame(&mut writer, &frame).await.is_err(),
                    None => return,
                },
                frame = inbound_rx.recv() => match frame {
                    Some(Ok(frame)) => {
                        route_message(&shared, frame, ack_mode).await;
                        false
                    }
                    Some(Err(_)) | None => true,
                },
            };
            if broken {
                reader_task.abort();
                break;
            }
            backoff_secs = 1;
        }
        // The flag write is generation-gated: a superseded task's
        // socket error must not clear the flag a newer task just set —
        // the old shape left the broker publishing-failing-forever on a
        // live connection.
        if shared.generation.load(Ordering::SeqCst) == generation {
            *shared.connected.lock().await = false;
        }
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(30);
    }
}

/// The SUBSCRIBE ack header per mode: `auto` settles at the server;
/// `client-individual` is STOMP 1.2's per-message mode — the frame's
/// ack id settles exactly that delivery. Plain `ack:client` would
/// cumulative-settle every earlier unacked message on the
/// subscription (the server-side semantics), which the per-event
/// contract cannot express.
fn ack_header(mode: AckMode) -> &'static str {
    match mode {
        AckMode::Auto => "auto",
        AckMode::Manual => "client-individual",
    }
}

/// Routes an inbound MESSAGE frame to its subscription's handler —
/// the destination is the event topic, the body the payload. Under
/// [`AckMode::Manual`] the frame's server-issued ack id rides the
/// event's hooks: ack sends the ACK frame, and the nack hook sends
/// NACK for requeue (the server re-queues per its own policy) or ACK
/// for drop (settling the poison message without redelivery).
async fn route_message(shared: &Shared, frame: Frame, ack_mode: AckMode) {
    if frame.command != "MESSAGE" {
        return;
    }
    let Some(subscription_id) = frame
        .headers
        .iter()
        .find(|(name, _)| name == "subscription")
        .map(|(_, value)| value.clone())
    else {
        return;
    };
    // The event topic is the subscription's original topic, not the
    // full /topic/… destination the server echoes back.
    let found = async {
        let subscriptions = shared.subscriptions.lock().await;
        subscriptions.get(&subscription_id).cloned()
    };
    let Some((topic, handler)) = found.await else {
        return;
    };
    if ack_mode == AckMode::Auto {
        let event = Event::new(topic, decode_body(&frame.body));
        rushwind_broker::spawn_dispatch(event, Arc::clone(&handler));
        return;
    }
    // Manual: the server-issued ack id rides the event's hooks.
    let Some(ack_id) = frame
        .headers
        .iter()
        .find(|(name, _)| name == "ack")
        .map(|(_, value)| value.clone())
    else {
        // `ack:client` deliveries always carry the ack id; a server
        // that omits it has handed us an unsettleable frame — deliver
        // it as an auto event rather than silently swallow it.
        let event = Event::new(topic, decode_body(&frame.body));
        rushwind_broker::spawn_dispatch(event, Arc::clone(&handler));
        return;
    };
    let frames_tx = shared.frames.lock().await.clone();
    let Some(frames_tx) = frames_tx else {
        return;
    };
    let ack_frames_tx = frames_tx.clone();
    let ack_ack_id = ack_id.clone();
    let event = Event::settle_with(
        topic,
        decode_body(&frame.body),
        move || {
            let frames_tx = ack_frames_tx.clone();
            let ack_id = ack_ack_id.clone();
            Box::pin(async move {
                let frame = encode_frame("ACK", &[("id", ack_id)], &[])
                    .map_err(|e| BrokerError::Failed(format!("stomp ack frame: {e}")))?;
                frames_tx
                    .send(frame)
                    .await
                    .map_err(|e| BrokerError::Failed(format!("stomp ack: {e}")))
            }) as BoxFuture<'static, Result<(), BrokerError>>
        },
        move |action| {
            let frames_tx = frames_tx.clone();
            let ack_id = ack_id.clone();
            Box::pin(async move {
                let command = match action {
                    NackAction::Requeue => "NACK",
                    NackAction::Drop => "ACK",
                };
                let frame = encode_frame(command, &[("id", ack_id)], &[])
                    .map_err(|e| BrokerError::Failed(format!("stomp settle frame: {e}")))?;
                frames_tx
                    .send(frame)
                    .await
                    .map_err(|e| BrokerError::Failed(format!("stomp settle: {e}")))
            }) as BoxFuture<'static, Result<(), BrokerError>>
        },
    );
    rushwind_broker::spawn_dispatch(event, Arc::clone(&handler));
}

impl Broker for StompBroker {
    fn name(&self) -> &'static str {
        "stomp"
    }

    fn connect(&self) -> BoxFuture<'_, Result<(), BrokerError>> {
        Box::pin(async move {
            // Retire the previous connection generation.
            if let Some(previous) = self.shutdown.lock().await.take() {
                previous.notify_waiters();
            }
            let generation = self
                .shared
                .generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            let shutdown = Arc::new(Notify::new());
            *self.shutdown.lock().await = Some(Arc::clone(&shutdown));

            let (frames_tx, frames_rx) = mpsc::channel::<Vec<u8>>(FRAME_CHANNEL_CAPACITY);
            *self.shared.frames.lock().await = Some(frames_tx.clone());

            let shared = Arc::clone(&self.shared);
            let ack_mode = self.ack_mode;
            tokio::spawn(async move {
                connection_loop(ack_mode, shared, shutdown, generation, frames_rx).await;
            });

            // The task's first handshake drives the connect; wait for
            // it so callers can publish straight away.
            for _ in 0..100 {
                if *self.shared.connected.lock().await {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(BrokerError::Failed("stomp connect timed out".to_string()))
        })
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), BrokerError>> {
        Box::pin(async move {
            *self.shared.connected.lock().await = false;
            // Orderly teardown, upstream's ordering (UNSUBSCRIBE frames
            // need a live connection — they must go out before the
            // DISCONNECT, not after it): UNSUBSCRIBE for every live
            // subscription, the DISCONNECT frame, then drop the frame
            // sender, whose closure ends the connection task and the
            // socket. The subscriptions map survives so the next
            // `connect` replays them after its handshake. A double
            // disconnect finds no sender and is a no-op.
            let frames = self.shared.frames.lock().await.clone();
            if let Some(frames) = frames {
                for id in self.shared.subscriptions.lock().await.keys() {
                    if let Ok(frame) = encode_frame("UNSUBSCRIBE", &[("id", id.clone())], &[]) {
                        let _ = frames.send(frame).await;
                    }
                }
                if let Ok(frame) = encode_frame("DISCONNECT", &[], &[]) {
                    let _ = frames.send(frame).await;
                }
                *self.shared.frames.lock().await = None;
            }
            Ok(())
        })
    }

    fn publish<'a>(
        &'a self,
        topic: &'a str,
        message: Message,
    ) -> BoxFuture<'a, Result<(), BrokerError>> {
        Box::pin(async move {
            let Some(frames) = self.shared.frames.lock().await.clone() else {
                return Err(BrokerError::NotConnected);
            };
            if !*self.shared.connected.lock().await {
                return Err(BrokerError::NotConnected);
            }
            // STOMP bodies are raw; a message that *has* headers
            // rides a JSON envelope, a headerless one keeps the
            // bare-payload wire shape.
            let body = encode_body(&message)?;
            let frame = encode_frame(
                "SEND",
                &[
                    ("destination", format!("/topic/{topic}")),
                    ("content-length", body.len().to_string()),
                ],
                &body,
            )?;
            // Bounded channel: this await is the backpressure point — a
            // stalled broker holds publishers here instead of letting
            // the queue (and the process memory) grow without limit.
            frames
                .send(frame)
                .await
                .map_err(|_| BrokerError::NotConnected)
        })
    }

    /// Request-reply over a per-call reply destination: STOMP has no
    /// reply-to convention the engines share, so the reply topic rides
    /// a `reply_to` header and the responder publishes onto it. The
    /// temporary subscription is torn down on every exit.
    fn request<'a>(
        &'a self,
        topic: &'a str,
        message: Message,
    ) -> BoxFuture<'a, Result<Message, BrokerError>> {
        Box::pin(async move {
            // A subscription alone defers to the next connect, but a
            // request cannot: its reply destination lives only for this
            // call, and publishing into the void would strand it. Dial
            // first, like every other engine's `request`.
            if !*self.shared.connected.lock().await {
                self.connect().await?;
            }
            let reply_topic = format!("{REQUEST_REPLY_PREFIX}{}", next_request_id());
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Message>();
            let sender = Arc::new(tokio::sync::Mutex::new(Some(tx)));
            let mut subscriber = self
                .subscribe(
                    &reply_topic,
                    Arc::new(move |event| {
                        let sender = Arc::clone(&sender);
                        Box::pin(async move {
                            if let Some(tx) = sender.lock().await.take() {
                                let _ = tx.send(event.message().clone());
                            }
                            Ok(())
                        })
                    }),
                )
                .await?;

            let outcome = async {
                let mut request = message;
                request
                    .headers
                    .insert(REPLY_TO_HEADER.to_string(), reply_topic.clone());
                self.publish(topic, request).await?;
                rx.recv().await.ok_or_else(|| {
                    BrokerError::Failed("stomp request: the reply subscription ended".to_string())
                })
            }
            .await;
            let _ = subscriber.unsubscribe().await;
            outcome
        })
    }

    fn subscribe<'a>(
        &'a self,
        topic: &'a str,
        handler: Handler,
    ) -> BoxFuture<'a, Result<Box<dyn Subscriber>, BrokerError>> {
        Box::pin(async move {
            let subscription_id = format!(
                "sub-{}",
                self.shared
                    .next_subscription_id
                    .fetch_add(1, Ordering::SeqCst)
            );
            let destination = format!("/topic/{topic}");
            // The frame is encoded (and its header validation runs)
            // before anything is registered: a topic carrying a frame
            // delimiter is refused without ever entering the replay
            // table.
            let frame = encode_frame(
                "SUBSCRIBE",
                &[
                    ("id", subscription_id.clone()),
                    ("destination", destination.clone()),
                    ("ack", ack_header(self.ack_mode).to_string()),
                ],
                &[],
            )?;
            self.shared.subscriptions.lock().await.insert(
                subscription_id.clone(),
                (topic.to_string(), Arc::clone(&handler)),
            );
            if let Some(frames) = self.shared.frames.lock().await.clone() {
                let _ = frames.send(frame).await;
            }
            Ok(Box::new(StompSubscriber {
                shared: Arc::clone(&self.shared),
                topic: topic.to_string(),
                subscription_id,
            }) as Box<dyn Subscriber>)
        })
    }
}

/// The STOMP subscription handle: the id is the routing key from
/// MESSAGE frames back to this subscription's handler.
struct StompSubscriber {
    shared: Arc<Shared>,
    topic: String,
    subscription_id: String,
}

impl Subscriber for StompSubscriber {
    fn topic(&self) -> &str {
        &self.topic
    }

    fn unsubscribe(&mut self) -> BoxFuture<'_, Result<(), BrokerError>> {
        Box::pin(async move {
            self.shared
                .subscriptions
                .lock()
                .await
                .remove(&self.subscription_id);
            if let Some(frames) = self.shared.frames.lock().await.clone() {
                if let Ok(frame) =
                    encode_frame("UNSUBSCRIBE", &[("id", self.subscription_id.clone())], &[])
                {
                    let _ = frames.send(frame).await;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker() -> StompBroker {
        StompBroker::new("127.0.0.1:61613")
    }

    fn sink() -> Handler {
        let (tx, _rx) = mpsc::unbounded_channel::<Event>();
        Arc::new(move |event: Event| {
            let tx = tx.clone();
            Box::pin(async move {
                let _ = tx.send(event);
                Ok::<(), BrokerError>(())
            }) as BoxFuture<'static, Result<(), BrokerError>>
        })
    }

    /// Publishing without a connection fails with NotConnected — a
    /// clear error, never a panic on a stale handle.
    #[tokio::test]
    async fn publish_before_connect_is_not_connected() {
        let broker = broker();
        let result = broker
            .publish("probe/never", Message::from_payload(vec![]))
            .await;
        assert!(
            matches!(result, Err(BrokerError::NotConnected)),
            "unconnected publish must fail with NotConnected, got {result:?}"
        );
    }

    /// Disconnect is idempotent — including before any connect — and
    /// afterwards publishes still fail with NotConnected.
    #[tokio::test]
    async fn disconnect_is_idempotent() {
        let broker = broker();
        broker.disconnect().await.expect("first disconnect");
        broker.disconnect().await.expect("second disconnect");
        let result = broker
            .publish("probe/never", Message::from_payload(vec![]))
            .await;
        assert!(matches!(result, Err(BrokerError::NotConnected)));
    }

    /// Subscribing while disconnected defers the SUBSCRIBE to the next
    /// connect (the registration survives for the reconnect replay),
    /// and the handle's unsubscribe tears the deferred registration
    /// down without hanging.
    #[tokio::test]
    async fn subscribe_before_connect_defers_and_unsubscribes() {
        let broker = broker();
        let mut subscriber = broker
            .subscribe("probe/deferred", sink())
            .await
            .expect("offline subscribe defers the registration");
        assert_eq!(subscriber.topic(), "probe/deferred");
        assert_eq!(
            broker.shared.subscriptions.lock().await.len(),
            1,
            "the deferred registration is kept for the next connect"
        );
        subscriber
            .unsubscribe()
            .await
            .expect("offline unsubscribe removes the registration");
        assert!(
            broker.shared.subscriptions.lock().await.is_empty(),
            "unsubscribe tears the deferred registration down"
        );
    }

    /// The reply destination must not carry a `/`. It rides inside
    /// `/topic/<name>`, and RabbitMQ's STOMP plugin rejects a slash in
    /// the name with "is not a valid topic destination" — the reply
    /// subscription and every reply then die, and the request just sits
    /// out its budget. Nothing local notices, so pin the shape.
    #[test]
    fn the_reply_destination_carries_no_slash() {
        let reply = format!("{REQUEST_REPLY_PREFIX}{}", next_request_id());
        assert!(!reply.contains('/'), "slashed reply destination: {reply}");
        assert!(reply.starts_with("rushwind."), "unexpected prefix: {reply}");
    }
}

#[cfg(test)]
mod header_escaping {
    use super::{encode_frame, escape_header, unescape_header};

    fn frame(headers: Vec<(&'static str, String)>) -> String {
        String::from_utf8(encode_frame("SEND", &headers, b"hi").expect("encodes")).expect("utf8")
    }

    #[test]
    fn a_colon_in_a_value_survives() {
        // `:` separates name from value; unescaped, the receiver splits
        // the header there and the value is truncated.
        let wire = frame(vec![("destination", "queue:a:b".to_string())]);
        let header = wire
            .lines()
            .find(|line| line.starts_with("destination"))
            .expect("header line");
        assert_eq!(header, "destination:queue\\ca\\cb");
    }

    #[test]
    fn a_backslash_in_a_value_survives() {
        // `\` is the escape introducer; a literal one must double.
        let wire = frame(vec![("custom", "a\\b".to_string())]);
        assert!(wire.lines().any(|line| line == "custom:a\\\\b"), "{wire}");
    }

    #[test]
    fn escaping_round_trips() {
        for original in [
            "plain",
            "queue:a:b",
            "a\\b",
            "line\nbreak",
            "cr\rcr",
            "mixed:a\\b\nc",
        ] {
            assert_eq!(unescape_header(&escape_header(original)), original);
        }
    }

    #[test]
    fn a_nul_is_still_refused() {
        let headers = vec![("destination", "queue:a\0b".to_string())];
        assert!(encode_frame("SEND", &headers, b"hi").is_err());
    }
}
