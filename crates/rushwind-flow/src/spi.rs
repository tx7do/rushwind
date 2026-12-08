//! The engine's SPI: every external dependency the core has. Nothing here
//! carries a third-party type — a host assembles what it needs and the core
//! stays dependency-free.
//!
//! All SPI calls are synchronous: the engine is a state machine, not a
//! runtime, so a host with async storage bridges at its own boundary (a
//! `Handle::block_on`, a dedicated thread, or a sync facade over its pool).

use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::error::{FlowError, Result};
use crate::model::{ApproverRule, Definition, ScriptSpec};
use crate::runtime::{Event, HistoryEvent, Instance, InstanceStatus, Task, Token, Vars};

/// Boolean expression evaluation (gateway guards, dynamic approvers).
///
/// The expression arrives bare — the `${...}` shell is stripped by the
/// importer. Evaluation must be side-effect free and deterministic; a failure
/// makes the engine fail closed rather than guess a branch.
pub trait ExpressionEvaluator: Send + Sync {
    /// Evaluate `expression` against `env` to a boolean.
    ///
    /// # Errors
    ///
    /// Any evaluation failure; the engine wraps it as
    /// [`FlowError::Expression`] and fails closed.
    fn eval_bool(&self, expression: &str, env: &Vars) -> Result<bool>;

    /// Evaluate to an arbitrary value (multi-instance collections). The
    /// default reports "not configured", which the engine turns into a
    /// fail-closed error for collection nodes.
    ///
    /// # Errors
    ///
    /// Any evaluation failure.
    fn eval_any(&self, expression: &str, env: &Vars) -> Result<serde_json::Value> {
        let _ = env;
        Err(FlowError::NotConfigured(format!(
            "evaluator cannot yield a value for {expression:?}"
        )))
    }
}

/// Script execution (script tasks and script listeners). The implementation
/// owns sandboxing, timeouts and concurrency isolation.
pub trait ScriptRunner: Send + Sync {
    /// Run `spec` against `env`, yielding the script's value.
    ///
    /// # Errors
    ///
    /// Any execution failure; the engine wraps it as [`FlowError::Script`].
    fn run(&self, spec: &ScriptSpec, env: &Vars) -> Result<serde_json::Value>;
}

/// What the engine asks the identity provider to resolve.
#[derive(Debug, Clone)]
pub struct ResolveRequest {
    /// Owning tenant.
    pub tenant_id: String,
    /// The instance.
    pub instance_id: String,
    /// The definition key.
    pub definition_id: String,
    /// The user task node.
    pub node_id: String,
    /// The starter.
    pub starter_id: String,
    /// Instance variables at resolution time.
    pub instance_vars: Vars,
    /// The rules to resolve, in order.
    pub rules: Vec<ApproverRule>,
}

/// Approver resolution: rules to user ids, plus delegation.
///
/// Static rules (`USER`/`STARTER`) the core resolves itself; the dynamic ones
/// (`LEADER`/`POSITION`/`ROLE`/`EXPR`) need this trait, and without it the
/// engine fails closed.
pub trait IdentityProvider: Send + Sync {
    /// Resolve `req.rules` to user ids, de-duplicated and order-preserving.
    ///
    /// # Errors
    ///
    /// Any resolution failure; the engine aborts the step.
    fn resolve_approvers(&self, req: &ResolveRequest) -> Result<Vec<String>>;

    /// The delegate of `user_id`, or `user_id` itself when there is none.
    ///
    /// # Errors
    ///
    /// Any lookup failure.
    fn resolve_delegate(&self, tenant_id: &str, user_id: &str) -> Result<String>;

    /// The group codes `user_id` belongs to, for candidate-group claim
    /// authorisation and group task visibility. Hosts without groups answer
    /// empty.
    ///
    /// # Errors
    ///
    /// Any lookup failure.
    fn resolve_groups_for_user(&self, tenant_id: &str, user_id: &str) -> Result<Vec<String>>;
}

/// Definition persistence, unique by `(tenant_id, key, version)`.
pub trait DefinitionStore: Send + Sync {
    /// Persist a new version.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn save(&self, def: &Definition) -> Result<()>;
    /// Load a version; `version <= 0` means latest.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    fn get(&self, tenant_id: &str, key: &str, version: i32) -> Result<Definition>;
    /// The highest stored version, 0 when the key is unknown.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn max_version(&self, tenant_id: &str, key: &str) -> Result<i32>;
    /// List definitions; an empty `key` lists all, ordered by `(key, version)`.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list(&self, tenant_id: &str, key: &str) -> Result<Vec<Definition>>;
}

/// Instance persistence.
pub trait InstanceStore: Send + Sync {
    /// Persist a new instance.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn save(&self, inst: &Instance) -> Result<()>;
    /// Load by id.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    fn get(&self, id: &str) -> Result<Instance>;
    /// Persist a mutated instance.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn update(&self, inst: &Instance) -> Result<()>;
    /// List instances in `status`, oldest first.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_by_status(&self, status: InstanceStatus) -> Result<Vec<Instance>>;
    /// List a tenant's instances in every status, oldest first.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list(&self, tenant_id: &str) -> Result<Vec<Instance>>;
}

/// Token persistence.
pub trait TokenStore: Send + Sync {
    /// Persist a new token.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn save(&self, token: &Token) -> Result<()>;
    /// Persist a mutated token.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn update(&self, token: &Token) -> Result<()>;
    /// Delete a token.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn delete(&self, id: &str) -> Result<()>;
    /// Load by id.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    fn get(&self, id: &str) -> Result<Token>;
    /// All tokens of an instance.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<Token>>;
    /// Timer tokens that are `WAITING` with `due_at <= now`.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_due_timers(&self, now: DateTime<Utc>) -> Result<Vec<Token>>;
}

/// Task persistence.
pub trait TaskStore: Send + Sync {
    /// Persist a new task.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn save(&self, task: &Task) -> Result<()>;
    /// Persist a mutated task.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn update(&self, task: &Task) -> Result<()>;
    /// Load by id.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    fn get(&self, id: &str) -> Result<Task>;
    /// All tasks of an instance.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<Task>>;
    /// All tasks of a token.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_by_token(&self, token_id: &str) -> Result<Vec<Task>>;
    /// A tenant user's pending tasks.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_pending_by_assignee(&self, tenant_id: &str, assignee: &str) -> Result<Vec<Task>>;
    /// Pending, unclaimed tasks whose candidate groups intersect `groups`.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_unclaimed_by_groups(&self, tenant_id: &str, groups: &[String]) -> Result<Vec<Task>>;
    /// Tasks with `due_at <= now`.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_due(&self, now: DateTime<Utc>) -> Result<Vec<Task>>;
}

/// Append-only history persistence.
pub trait HistoryStore: Send + Sync {
    /// Append one event.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn append(&self, event: &HistoryEvent) -> Result<()>;
    /// An instance's history, oldest first.
    ///
    /// # Errors
    ///
    /// Any store failure.
    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<HistoryEvent>>;
}

/// The store aggregate. Every transition writes through it, so a crash
/// resumes from the last persisted state.
///
/// Ordering contract: writes for one instance must be visible in call order
/// (the engine is single-writer per instance); a production implementation
/// should wrap each engine entry point in a transaction.
pub trait Store: Send + Sync {
    /// Definitions.
    fn definitions(&self) -> &dyn DefinitionStore;
    /// Instances.
    fn instances(&self) -> &dyn InstanceStore;
    /// Tokens.
    fn tokens(&self) -> &dyn TokenStore;
    /// Tasks.
    fn tasks(&self) -> &dyn TaskStore;
    /// History.
    fn history(&self) -> &dyn HistoryStore;
}

impl<T: Store + ?Sized> Store for Arc<T> {
    fn definitions(&self) -> &dyn DefinitionStore {
        (**self).definitions()
    }
    fn instances(&self) -> &dyn InstanceStore {
        (**self).instances()
    }
    fn tokens(&self) -> &dyn TokenStore {
        (**self).tokens()
    }
    fn tasks(&self) -> &dyn TaskStore {
        (**self).tasks()
    }
    fn history(&self) -> &dyn HistoryStore {
        (**self).history()
    }
}

/// The engine's minimal log facade.
pub trait Logger: Send + Sync {
    /// Log one line.
    fn log(&self, message: &str);
}

impl<F> Logger for F
where
    F: Fn(&str) + Send + Sync,
{
    fn log(&self, message: &str) {
        self(message);
    }
}

/// A listener that fires on every engine event.
pub type ListenerSlot = Arc<dyn crate::runtime::Listener>;

/// Fire `event` at every listener, catching panics so a broken listener never
/// disturbs the state machine.
pub fn fire(listeners: &[ListenerSlot], event: &Event) {
    for l in listeners {
        let l = Arc::clone(l);
        let ev = event.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| l.on_event(&ev)));
        if result.is_err() {
            // A panicking listener never disturbs the state machine.
        }
    }
}
