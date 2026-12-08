//! Runtime state: instances, tokens, tasks, history events — the shapes the
//! state machine moves and the store persists.
//!
//! A **token** is the instance's cursor in the graph. Forks mint child tokens,
//! joins consume them; a token is the unit of parallelism and of variable
//! scoping (its [`locals`](Token::locals) never touch the business variables).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// The variable namespace shared by expressions, scripts and listeners:
/// instance variables plus form data. Keys are business field names
/// (`days`, `amount`), not reserved words.
pub type Vars = BTreeMap<String, serde_json::Value>;

/// Instance lifecycle status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum InstanceStatus {
    /// In flight.
    Running,
    /// Reached an end event normally.
    Approved,
    /// Rejection terminated it (fail-closed).
    Rejected,
    /// The starter withdrew.
    Withdrawn,
    /// An administrator aborted it.
    Aborted,
}

impl InstanceStatus {
    /// Whether the instance is still in flight.
    #[must_use]
    pub fn is_live(self) -> bool {
        matches!(self, InstanceStatus::Running)
    }
}

/// Token status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TokenStatus {
    /// Advancing through the graph.
    Running,
    /// Blocked on a user task, subprocess, timer or join.
    Waiting,
    /// Done.
    Ended,
}

/// Task status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TaskStatus {
    /// Awaiting the assignee.
    Pending,
    /// Approved.
    Approved,
    /// Rejected.
    Rejected,
    /// Cancelled by an any-of sibling, a takeover or a withdrawal.
    Cancelled,
    /// Handed to someone else.
    Forwarded,
}

/// The two completion outcomes of v0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Outcome {
    /// Approve.
    Approve,
    /// Reject.
    Reject,
}

impl Outcome {
    /// Parse the wire form (`APPROVE`/`REJECT`, case-insensitive).
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`](crate::FlowError::InvalidState) for anything else.
    pub fn parse(s: &str) -> Result<Self, crate::FlowError> {
        match s.trim().to_ascii_uppercase().as_str() {
            "APPROVE" => Ok(Outcome::Approve),
            "REJECT" => Ok(Outcome::Reject),
            other => Err(crate::FlowError::InvalidState(format!(
                "unknown outcome {other:?}"
            ))),
        }
    }

    /// The task status this outcome lands on.
    #[must_use]
    pub fn task_status(self) -> TaskStatus {
        match self {
            Outcome::Approve => TaskStatus::Approved,
            Outcome::Reject => TaskStatus::Rejected,
        }
    }

    /// The wire form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Approve => "APPROVE",
            Outcome::Reject => "REJECT",
        }
    }
}

/// A flow instance.
#[derive(Debug, Clone, PartialEq)]
pub struct Instance {
    /// Instance id.
    pub id: String,
    /// Owning tenant, opaque to the engine.
    pub tenant_id: String,
    /// Definition key this instance runs.
    pub definition_key: String,
    /// The definition version it is pinned to.
    pub definition_version: i32,
    /// Business document id, opaque to the engine.
    pub business_key: String,
    /// Business document type, used by listeners to route callbacks.
    pub business_type: String,
    /// The starter's user id.
    pub starter_id: String,
    /// Lifecycle status.
    pub status: InstanceStatus,
    /// Business variables.
    pub variables: Vars,
    /// The parent instance when this one was started by a `callActivity`.
    pub parent_instance_id: String,
    /// The parent token that started this instance.
    pub parent_token_id: String,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Terminal time.
    pub ended_at: Option<DateTime<Utc>>,
}

/// An execution token: the instance's cursor in the graph.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    /// Token id.
    pub id: String,
    /// Owning instance.
    pub instance_id: String,
    /// Current node.
    pub node_id: String,
    /// Token status.
    pub status: TokenStatus,
    /// The fork token this token descended from.
    pub parent_id: String,
    /// The subprocess instance this token blocks on, when at a `callActivity`.
    pub child_instance_id: String,
    /// Due time when blocked on a timer node.
    pub due_at: Option<DateTime<Utc>>,
    /// Branch-private variables, overlaid on the instance variables on read
    /// and never written back.
    pub locals: Vars,
    /// Creation time.
    pub created_at: DateTime<Utc>,
}

/// A user task.
#[derive(Debug, Clone, PartialEq)]
pub struct Task {
    /// Task id.
    pub id: String,
    /// Owning instance.
    pub instance_id: String,
    /// Owning tenant.
    pub tenant_id: String,
    /// The user task node.
    pub node_id: String,
    /// The token the task belongs to.
    pub token_id: String,
    /// Node name, copied for display.
    pub name: String,
    /// The assignee; empty on an unclaimed candidate-group task.
    pub assignee: String,
    /// Candidate groups for an unclaimed task.
    pub candidate_groups: Vec<String>,
    /// Task status.
    pub status: TaskStatus,
    /// The outcome once completed.
    pub outcome: Option<Outcome>,
    /// The completion comment.
    pub comment: String,
    /// Due time from the node's timer.
    pub due_at: Option<DateTime<Utc>>,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Completion time.
    pub ended_at: Option<DateTime<Utc>>,
}

/// An append-only history record.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryEvent {
    /// Event id.
    pub id: String,
    /// Owning instance.
    pub instance_id: String,
    /// What happened.
    pub kind: EventType,
    /// Node involved.
    pub node_id: String,
    /// Task involved.
    pub task_id: String,
    /// Actor involved.
    pub actor_id: String,
    /// Event payload.
    pub payload: Vars,
    /// When.
    pub created_at: DateTime<Utc>,
}

/// Lifecycle event types, shared by history and listeners.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    /// An instance started.
    ProcessStarted,
    /// An instance reached a terminal status.
    ProcessEnded,
    /// A token moved.
    TokenMoved,
    /// A gateway picked an edge.
    GatewayDecided,
    /// A task was created.
    TaskCreated,
    /// A task was completed.
    TaskCompleted,
    /// A task was forwarded.
    TaskForwarded,
    /// An approver was added to a task.
    TaskApproverAdded,
    /// A task fell due.
    TaskDue,
    /// A candidate-group task was claimed or unclaimed.
    TaskClaimed,
    /// A timer fired.
    TimerFired,
    /// A message was delivered.
    MessageReceived,
    /// The instance was returned to an earlier node.
    InstanceReturned,
    /// Variables changed.
    VariableChanged,
}

impl EventType {
    /// The dotted wire name (`task.created`), matching the history column.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            EventType::ProcessStarted => "process.started",
            EventType::ProcessEnded => "process.ended",
            EventType::TokenMoved => "token.moved",
            EventType::GatewayDecided => "gateway.decided",
            EventType::TaskCreated => "task.created",
            EventType::TaskCompleted => "task.completed",
            EventType::TaskForwarded => "task.forwarded",
            EventType::TaskApproverAdded => "task.approver_added",
            EventType::TaskDue => "task.due",
            EventType::TaskClaimed => "task.claimed",
            EventType::TimerFired => "timer.fired",
            EventType::MessageReceived => "message.received",
            EventType::InstanceReturned => "instance.returned",
            EventType::VariableChanged => "variable.changed",
        }
    }
}

/// A listener event.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// What happened.
    pub kind: EventType,
    /// Owning tenant.
    pub tenant_id: String,
    /// Owning instance.
    pub instance_id: String,
    /// Token involved.
    pub token_id: String,
    /// Task involved.
    pub task_id: String,
    /// Node involved.
    pub node_id: String,
    /// Actor involved.
    pub actor_id: String,
    /// Terminal status, set only on [`EventType::ProcessEnded`].
    pub status: Option<InstanceStatus>,
    /// Read-only variable snapshot at event time.
    pub vars: Vars,
    /// When.
    pub at: DateTime<Utc>,
}

impl Event {
    /// A bare event of `kind` on an instance, other fields empty.
    #[must_use]
    pub fn new(kind: EventType, tenant_id: &str, instance_id: &str, at: DateTime<Utc>) -> Self {
        Self {
            kind,
            tenant_id: tenant_id.to_owned(),
            instance_id: instance_id.to_owned(),
            token_id: String::new(),
            task_id: String::new(),
            node_id: String::new(),
            actor_id: String::new(),
            status: None,
            vars: Vars::new(),
            at,
        }
    }
}

/// A host listener. Panics are caught by the engine and never disturb the
/// state machine's result.
pub trait Listener: Send + Sync {
    /// React to one event.
    fn on_event(&self, event: &Event);
}

impl<F> Listener for F
where
    F: Fn(&Event) + Send + Sync,
{
    fn on_event(&self, event: &Event) {
        self(event);
    }
}

/// A JSON duration: either a humantime string (`"24h"`) or a number of
/// seconds, matching the upstream wire form.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Duration(pub StdDuration);

impl Duration {
    /// The wrapped standard duration.
    #[must_use]
    pub fn std(self) -> StdDuration {
        self.0
    }
}

impl From<StdDuration> for Duration {
    fn from(d: StdDuration) -> Self {
        Duration(d)
    }
}

impl Serialize for Duration {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&humantime_string(self.0))
    }
}

impl<'de> Deserialize<'de> for Duration {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Duration;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a duration string like \"24h\" or a number of seconds")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Duration, E> {
                parse_humantime(v).map(Duration).map_err(E::custom)
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Duration, E> {
                Ok(Duration(StdDuration::from_secs(v)))
            }

            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Duration, E> {
                Ok(Duration(StdDuration::from_secs(v.unsigned_abs())))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Duration, E> {
                #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
                Ok(Duration(StdDuration::from_secs(v.max(0.0) as u64)))
            }
        }
        d.deserialize_any(V)
    }
}

/// Render a duration the humantime way (`1h30m`), the form the upstream
/// definitions carry.
#[must_use]
pub fn humantime_string(d: StdDuration) -> String {
    let secs = d.as_secs();
    if secs == 0 {
        return format!("{}ns", d.subsec_nanos());
    }
    let (h, rem) = (secs / 3600, secs % 3600);
    let (m, s) = (rem / 60, rem % 60);
    let mut out = String::new();
    if h > 0 {
        let _ = write!(out, "{h}h");
    }
    if m > 0 {
        let _ = write!(out, "{m}m");
    }
    if s > 0 {
        let _ = write!(out, "{s}s");
    }
    out
}

/// Parse a humantime string (`"24h"`, `"30m"`, `"1h30m"`, `"45s"`, `"500ms"`).
///
/// # Errors
///
/// A message when the string has no valid unit or no digits.
pub fn parse_humantime(s: &str) -> Result<StdDuration, String> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(StdDuration::ZERO);
    }
    let mut total = StdDuration::ZERO;
    let mut num = String::new();
    let mut unit = String::new();
    let mut flush = |num: &mut String, unit: &mut String| -> Result<(), String> {
        if num.is_empty() && unit.is_empty() {
            return Ok(());
        }
        let n: u64 = num
            .parse()
            .map_err(|_| format!("invalid duration segment {num:?}{unit:?}"))?;
        let scaled = match unit.as_str() {
            "ns" => StdDuration::from_nanos(n),
            "us" => StdDuration::from_micros(n),
            "ms" => StdDuration::from_millis(n),
            "s" => StdDuration::from_secs(n),
            "m" => StdDuration::from_secs(n * 60),
            "h" => StdDuration::from_secs(n * 3600),
            "d" => StdDuration::from_secs(n * 86400),
            other => return Err(format!("unknown duration unit {other:?}")),
        };
        total += scaled;
        num.clear();
        unit.clear();
        Ok(())
    };
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            if !unit.is_empty() {
                flush(&mut num, &mut unit)?;
            }
            num.push(ch);
        } else if ch.is_ascii_alphabetic() {
            unit.push(ch);
        } else if ch.is_whitespace() {
            flush(&mut num, &mut unit)?;
        } else {
            return Err(format!("invalid duration character {ch:?}"));
        }
    }
    flush(&mut num, &mut unit)?;
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn humantime_round_trips() {
        for (text, secs) in [("30m", 1800), ("24h", 86400), ("1h30m", 5400), ("45s", 45)] {
            assert_eq!(parse_humantime(text).unwrap(), StdDuration::from_secs(secs));
        }
        assert_eq!(humantime_string(StdDuration::from_secs(5400)), "1h30m");
        assert_eq!(
            parse_humantime("500ms").unwrap(),
            StdDuration::from_millis(500)
        );
        assert!(parse_humantime("12x").is_err());
    }

    #[test]
    fn duration_serde_accepts_string_and_seconds() {
        let d: Duration = serde_json::from_str("\"2h\"").unwrap();
        assert_eq!(d.std(), StdDuration::from_secs(7200));
        let d: Duration = serde_json::from_str("90").unwrap();
        assert_eq!(d.std(), StdDuration::from_secs(90));
        assert_eq!(
            serde_json::to_string(&Duration(StdDuration::from_secs(7200))).unwrap(),
            "\"2h\""
        );
    }

    #[test]
    fn outcome_parses_case_insensitively() {
        assert_eq!(Outcome::parse(" approve ").unwrap(), Outcome::Approve);
        assert!(Outcome::parse("maybe").is_err());
    }
}
