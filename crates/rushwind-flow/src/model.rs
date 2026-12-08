//! The definition model: what a deployed flow graph is made of.
//!
//! Node types name the BPMN 2.0 elements they mirror, so a definition is
//! interchangeable with a BPMN tool chain through the format importers.
//! A [`Definition`] is **immutable** — deploying mints a new version and
//! in-flight instances stay pinned to the version they started on.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::runtime::Duration;

/// What a node does. Names follow BPMN 2.0 elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeType {
    /// Where an instance starts.
    StartEvent,
    /// Where a token terminates the instance normally.
    EndEvent,
    /// A human approval step: blocks the token on a task.
    UserTask,
    /// A script step, run by the host's [`ScriptRunner`](crate::spi::ScriptRunner).
    ScriptTask,
    /// Same semantics as [`NodeType::ScriptTask`] in v0; the host listener
    /// carries the actual callback.
    ServiceTask,
    /// An intermediate timer: the token blocks until due, the host cron resumes it.
    IntermediateTimerEvent,
    /// An intermediate message: the token blocks until [`Engine::send_message`]
    /// delivers the named message.
    ///
    /// [`Engine::send_message`]: crate::Engine::send_message
    IntermediateMessageEvent,
    /// An error end: terminates the instance and raises a code the parent
    /// `callActivity` error boundary may catch.
    ErrorEndEvent,
    /// A boundary event attached to a `userTask`/`callActivity`, firing on
    /// timer or error to escalate or take over.
    BoundaryEvent,
    /// Exclusive gateway: exactly one outgoing edge, guarded or default.
    ExclusiveGateway,
    /// Parallel gateway: fork on multiple out-edges, join on multiple in-edges.
    ParallelGateway,
    /// Inclusive gateway: every satisfied out-edge, join waits for the fork set.
    InclusiveGateway,
    /// A subprocess (BPMN `callActivity`).
    CallActivity,
}

impl NodeType {
    /// Whether this node blocks its token awaiting something external.
    #[must_use]
    pub fn is_wait_state(self) -> bool {
        matches!(
            self,
            NodeType::UserTask
                | NodeType::IntermediateTimerEvent
                | NodeType::IntermediateMessageEvent
                | NodeType::CallActivity
                | NodeType::BoundaryEvent
        )
    }
}

/// How a multi-instance approval step completes (BPMN
/// `multiInstanceLoopCharacteristics` completion semantics).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Strategy {
    /// Countersign: every approver must approve; any rejection rejects. The
    /// fail-closed default.
    #[default]
    All,
    /// Any-of: one approval advances and cancels the rest; rejection only
    /// lands once every approver rejected.
    Any,
}

/// What a rejection does to the instance.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum RejectMode {
    /// Rejection terminates the instance as `REJECTED` (default).
    #[default]
    Terminate,
    /// Rejection parks: the task is marked `REJECTED`, the instance stays
    /// live, and the host listener decides the remedy.
    Stay,
}

/// How an approver rule resolves to users.
///
/// Static kinds ([`ApproverKind::User`], [`ApproverKind::Starter`]) resolve in
/// the core; dynamic kinds need the host's
/// [`IdentityProvider`](crate::spi::IdentityProvider) and fail closed without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ApproverKind {
    /// `value` is a user id.
    User,
    /// The instance starter.
    Starter,
    /// The leader of the starter's primary org unit.
    Leader,
    /// `value` is a position code: its incumbent holders.
    Position,
    /// `value` is a role code: its members.
    Role,
    /// `value` is an expression yielding a user id or an id array.
    Expr,
    /// `value` is a group code: the task lands unclaimed for a member to claim.
    Group,
}

/// One approver rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproverRule {
    /// How to resolve.
    pub kind: ApproverKind,
    /// Rule argument, kind-dependent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
}

/// An approver spec: rules resolve in order, de-duplicated preserving order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApproverSpec {
    /// The rules, in resolution order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<ApproverRule>,
}

/// What a due task does. Empty means "broadcast `task.due` only" — escalation
/// is the listener's call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimerAction {
    /// Broadcast only (the default).
    #[default]
    #[serde(rename = "")]
    None,
    /// Approve on due, signed by [`SystemActor`](crate::SystemActor).
    AutoApprove,
    /// Reject on due, honouring the node's [`RejectMode`].
    AutoReject,
}

/// A task timeout: `due_at = created_at + duration`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimerSpec {
    /// How long after creation the task falls due.
    #[serde(default)]
    pub duration: Duration,
    /// What happens on due.
    #[serde(default)]
    pub action: TimerAction,
}

/// A script step's spec. The `lang` is the host runner's vocabulary.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScriptSpec {
    /// Script language tag.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lang: String,
    /// Script source.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    /// Where a returned map lands: `""`/`"instance"` into instance variables,
    /// `"local"` into token locals (branch-private).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
}

/// Approval behaviour of a user task.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalSpec {
    /// Multi-instance completion strategy.
    #[serde(default)]
    pub strategy: Strategy,
    /// Rejection behaviour.
    #[serde(default)]
    pub reject_mode: RejectMode,
    /// Sequential multi-instance: approvers approve one after another in
    /// resolution order. Implies countersign.
    #[serde(default)]
    pub sequential: bool,
    /// Multi-instance collection expression (must evaluate to a string array).
    /// Overrides [`ApproverSpec`] resolution.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub collection: String,
    /// Element variable for sequential collection multi-instance; defaults to
    /// `item`. Written into token locals.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub element_var: String,
}

/// A node in the graph.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    /// Node id, unique within the definition.
    pub id: String,
    /// Display name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// What the node does.
    #[serde(rename = "type")]
    pub kind: NodeType,

    /// User task: how approvers resolve.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver: Option<ApproverSpec>,
    /// User task: multi-instance and rejection behaviour.
    #[serde(default)]
    pub approval: ApprovalSpec,
    /// User task: timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timer: Option<TimerSpec>,

    /// Script/service task: what to run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<ScriptSpec>,

    /// Call activity: subprocess key.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub subprocess_key: String,
    /// Call activity: subprocess version, 0 = latest.
    #[serde(default)]
    pub subprocess_version: i32,

    /// Exclusive gateway: fallback out-edge when no condition holds. Required
    /// (fail-closed) for a well-formed exclusive gateway.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub default_edge: String,

    /// Boundary event: the `userTask`/`callActivity` it is attached to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub attached_to: String,
    /// Boundary event: interrupting (cancel the host task and take over) —
    /// defaults to `true`, matching BPMN `cancelActivity`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupting: Option<bool>,
    /// Boundary event: catch this error code from the subprocess; empty is a
    /// wildcard.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,

    /// Message event: the message name a delivery must match.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,

    /// Free-form documentation.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub documentation: String,
}

impl Node {
    /// Whether this boundary event interrupts its host (default `true`).
    #[must_use]
    pub fn is_interrupting(&self) -> bool {
        self.interrupting.unwrap_or(true)
    }
}

/// A sequence flow between two nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Edge {
    /// Edge id, unique within the definition.
    pub id: String,
    /// Source node id.
    pub from: String,
    /// Target node id.
    pub to: String,
    /// Display name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// Boolean guard, a bare expression (not `${...}`-wrapped).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub condition: String,
    /// Marks the exclusive gateway's default flow.
    #[serde(default)]
    pub is_default: bool,
}

/// A deployed, immutable flow definition.
#[derive(Debug, Clone, PartialEq)]
pub struct Definition {
    /// Stable key; versions accumulate under it.
    pub key: String,
    /// Display name.
    pub name: String,
    /// Version, assigned by the engine on deploy (1-based).
    pub version: i32,
    /// Owning tenant, opaque to the engine.
    pub tenant_id: String,
    /// Source format tag, set by the importer that produced this definition.
    pub format: String,
    /// The original definition text, kept for audit and export.
    pub source: Vec<u8>,
    /// Deploy timestamp.
    pub created_at: DateTime<Utc>,
    /// Nodes by id.
    pub nodes: BTreeMap<String, Node>,
    /// Sequence flows, in definition order.
    pub edges: Vec<Edge>,
}

impl Definition {
    /// How many edges point at `node_id`.
    #[must_use]
    pub fn in_degree(&self, node_id: &str) -> usize {
        self.edges.iter().filter(|e| e.to == node_id).count()
    }

    /// The out-edges of `node_id`, in definition order.
    #[must_use]
    pub fn out_edges(&self, node_id: &str) -> Vec<&Edge> {
        self.edges.iter().filter(|e| e.from == node_id).collect()
    }

    /// The edge with `id`, if any.
    #[must_use]
    pub fn edge(&self, id: &str) -> Option<&Edge> {
        self.edges.iter().find(|e| e.id == id)
    }

    /// The node with `id`, if any.
    #[must_use]
    pub fn node(&self, id: &str) -> Option<&Node> {
        self.nodes.get(id)
    }
}
