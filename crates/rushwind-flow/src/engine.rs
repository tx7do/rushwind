//! The engine: definition lifecycle, instance lifecycle, task operations and
//! the cron-driven scans.
//!
//! Concurrency contract: the engine holds no locks. A host must serialise the
//! entry points of one instance (an in-process mutex keyed by instance id, or
//! store-level transactions/row locks). Subprocesses serialise naturally
//! through the parent's call chain.
//!
//! Every external dependency is a [`spi`](crate::spi) trait; the core itself
//! has none.

use std::fmt::Write as _;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use crate::error::{FlowError, Result};
use crate::importer::{Detector, Exporter, FormatRegistry, Importer};
use crate::model::{Definition, Edge, Node, NodeType, RejectMode, Strategy};
use crate::runtime::{
    Event, EventType, Instance, InstanceStatus, Outcome, Task, TaskStatus, Token, TokenStatus, Vars,
};
use crate::spi::{
    ExpressionEvaluator, IdentityProvider, ListenerSlot, Logger, ScriptRunner, Store,
};
use crate::validate::{reachable_from, validate_definition};
use crate::walker::{mi_done_key, mi_sequence_key};

/// The actor id engine-driven actions are signed with (timer auto actions).
pub const SYSTEM_ACTOR: &str = "flow:timer";

/// The actor id a systemic abort is signed with.
pub const SYSTEM_ACTOR_SYSTEM: &str = "flow:system";

/// The actor id a subprocess-driven rejection is signed with.
pub const SYSTEM_ACTOR_SUBPROCESS: &str = "flow:subprocess";

/// Default walk step cap before a walk is called cyclic.
const DEFAULT_MAX_STEPS: usize = 10_000;

/// A request to deploy a definition.
#[derive(Debug, Clone, Default)]
pub struct DeployRequest {
    /// Owning tenant.
    pub tenant_id: String,
    /// Definition key.
    pub key: String,
    /// Display name; the imported name when empty.
    pub name: String,
    /// Format tag; sniffed when empty.
    pub format: String,
    /// The definition payload.
    pub data: Vec<u8>,
}

/// A request to start an instance.
#[derive(Debug, Clone, Default)]
pub struct StartRequest {
    /// Owning tenant.
    pub tenant_id: String,
    /// Definition key.
    pub key: String,
    /// Definition version, 0 = latest.
    pub version: i32,
    /// Business document id.
    pub business_key: String,
    /// Business document type.
    pub business_type: String,
    /// The starter.
    pub starter_id: String,
    /// Initial variables.
    pub variables: Vars,
    /// Parent instance, set by the engine at a `callActivity`.
    pub parent_instance_id: String,
    /// Parent token, set by the engine at a `callActivity`.
    pub parent_token_id: String,
}

/// A request to complete a task.
#[derive(Debug, Clone, Default)]
pub struct CompleteTaskRequest {
    /// The task.
    pub task_id: String,
    /// The actor; must be the assignee.
    pub actor_id: String,
    /// [`Outcome::Approve`] or [`Outcome::Reject`].
    pub outcome: Option<Outcome>,
    /// Completion comment.
    pub comment: String,
    /// Business variables to merge into the instance.
    pub variables: Vars,
    /// Token-local variables to merge (this branch only).
    pub local_variables: Vars,
}

/// The engine.
pub struct Engine {
    pub(crate) store: Arc<dyn Store>,
    evaluator: Arc<dyn ExpressionEvaluator>,
    scripts: Option<Arc<dyn ScriptRunner>>,
    identity: Option<Arc<dyn IdentityProvider>>,
    logger: Option<Arc<dyn Logger>>,
    idgen: Arc<dyn Fn() -> String + Send + Sync>,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    listeners: Vec<ListenerSlot>,
    importers: FormatRegistry,
    exporters: FormatRegistry,
    max_steps: usize,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("max_steps", &self.max_steps)
            .field("listeners", &self.listeners.len())
            .field("importers", &self.importers.formats())
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Start building an engine over `store`.
    #[must_use]
    pub fn builder(store: Arc<dyn Store>) -> EngineBuilder {
        EngineBuilder {
            engine: Engine {
                store,
                evaluator: Arc::new(crate::simple_expr::SimpleEvaluator),
                scripts: None,
                identity: None,
                logger: None,
                idgen: Arc::new(default_idgen),
                clock: Arc::new(Utc::now),
                listeners: Vec::new(),
                importers: FormatRegistry::new(),
                exporters: FormatRegistry::new(),
                max_steps: DEFAULT_MAX_STEPS,
            },
        }
    }

    pub(crate) fn evaluator(&self) -> &dyn ExpressionEvaluator {
        self.evaluator.as_ref()
    }
    pub(crate) fn scripts(&self) -> Option<&dyn ScriptRunner> {
        self.scripts.as_deref()
    }
    pub(crate) fn identity(&self) -> Option<&dyn IdentityProvider> {
        self.identity.as_deref()
    }
    pub(crate) fn max_steps(&self) -> usize {
        self.max_steps
    }
    pub(crate) fn now(&self) -> DateTime<Utc> {
        (self.clock)()
    }
    pub(crate) fn idgen(&self) -> String {
        (self.idgen)()
    }
    pub(crate) fn log(&self, message: &str) {
        if let Some(logger) = &self.logger {
            logger.log(message);
        }
    }
    pub(crate) fn fire(&self, event: &Event) {
        crate::spi::fire(&self.listeners, event);
    }

    // ===================== definitions =====================

    /// Deploy (or re-version) a definition. Deploying mints the next version;
    /// in-flight instances stay pinned to theirs.
    ///
    /// # Errors
    ///
    /// [`FlowError::Import`] when no importer matches,
    /// [`FlowError::InvalidDefinition`] when validation fails.
    // By value: callers hand over an owned request and the engine consumes it.
    #[allow(clippy::needless_pass_by_value)]
    pub fn deploy(&self, req: DeployRequest) -> Result<Definition> {
        if req.key.is_empty() {
            return Err(FlowError::InvalidDefinition("deploy requires key".into()));
        }
        let importer = self.importers.resolve_import(&req.format, &req.data)?;
        let mut def = importer.import(&req.data)?;
        def.key.clone_from(&req.key);
        if !req.name.is_empty() {
            def.name.clone_from(&req.name);
        }
        def.tenant_id.clone_from(&req.tenant_id);
        importer.format().clone_into(&mut def.format);
        def.source.clone_from(&req.data);
        def.created_at = self.now();

        validate_definition(&def)?;
        def.version = self
            .store
            .definitions()
            .max_version(&req.tenant_id, &req.key)?
            + 1;
        self.store.definitions().save(&def)?;
        self.log(&format!(
            "flow: deployed definition {} v{} ({}, {} nodes/{} edges)",
            def.key,
            def.version,
            def.format,
            def.nodes.len(),
            def.edges.len()
        ));
        Ok(def)
    }

    /// Load a definition; `version <= 0` means latest.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    pub fn get_definition(&self, tenant_id: &str, key: &str, version: i32) -> Result<Definition> {
        self.store.definitions().get(tenant_id, key, version)
    }

    /// Export a definition in `format`.
    ///
    /// # Errors
    ///
    /// [`FlowError::Import`] when no exporter matches.
    pub fn export_definition(
        &self,
        tenant_id: &str,
        key: &str,
        version: i32,
        format: &str,
    ) -> Result<Vec<u8>> {
        let def = self.get_definition(tenant_id, key, version)?;
        self.exporters.resolve_export(format)?.export(&def)
    }

    // ===================== instances =====================

    /// Start an instance: create it with a root token and advance to the first
    /// blocking point. Returns the instance and the ids of the tasks created
    /// by this call.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] for an unknown definition, plus any walk error.
    pub fn start(&self, req: StartRequest) -> Result<(Instance, Vec<String>)> {
        let def = self
            .store
            .definitions()
            .get(&req.tenant_id, &req.key, req.version)?;
        if def.version == 0 && req.version > 0 {
            return Err(FlowError::NotFound(format!(
                "definition {} v{}",
                req.key, req.version
            )));
        }

        let now = self.now();
        let mut inst = Instance {
            id: self.idgen(),
            tenant_id: req.tenant_id,
            definition_key: def.key.clone(),
            definition_version: def.version,
            business_key: req.business_key.clone(),
            business_type: req.business_type,
            starter_id: req.starter_id.clone(),
            status: InstanceStatus::Running,
            variables: req.variables,
            parent_instance_id: req.parent_instance_id,
            parent_token_id: req.parent_token_id,
            created_at: now,
            ended_at: None,
        };
        self.store.instances().save(&inst)?;
        self.history(
            &inst,
            EventType::ProcessStarted,
            "",
            "",
            &req.starter_id,
            [("businessKey".to_owned(), req.business_key.clone().into())],
        );

        let Some(start_id) = find_start(&def) else {
            self.abort_instance(&mut inst, "definition has no start event")?;
            return Err(FlowError::InvalidDefinition("no start event".into()));
        };
        let mut root = Token {
            id: self.idgen(),
            instance_id: inst.id.clone(),
            node_id: start_id,
            status: TokenStatus::Running,
            parent_id: String::new(),
            child_instance_id: String::new(),
            due_at: None,
            locals: Vars::new(),
            created_at: now,
        };
        self.store.tokens().save(&root)?;

        self.run_token(&mut inst, &mut root, &def)?;
        // Report the tasks in creation order (store listings may tie on time).
        let mut created: Vec<String> = self
            .store
            .tasks()
            .list_by_instance(&inst.id)?
            .into_iter()
            .map(|t| t.id)
            .collect();
        created.sort_by_key(|id| {
            self.store.tasks().get(id).map_or(0, |t| {
                t.id.trim_start_matches(|c: char| !c.is_ascii_digit())
                    .parse()
                    .unwrap_or(0)
            })
        });
        if let Ok(fresh) = self.store.instances().get(&inst.id) {
            inst = fresh;
        }
        Ok((inst, created))
    }

    /// Complete a task. Countersign/any-of semantics come from the definition;
    /// rejection follows the node's [`RejectMode`].
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when the task is not pending,
    /// [`FlowError::Forbidden`] when `actor_id` is not the assignee.
    // By value, as above.
    #[allow(clippy::needless_pass_by_value)]
    pub fn complete_task(&self, req: CompleteTaskRequest) -> Result<()> {
        let task = self.store.tasks().get(&req.task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} already {:?}",
                task.id, task.status
            )));
        }
        if req.actor_id.is_empty() || req.actor_id != task.assignee {
            return Err(FlowError::Forbidden(format!(
                "actor {:?} is not assignee of task {}",
                req.actor_id, task.id
            )));
        }
        let outcome = req
            .outcome
            .ok_or_else(|| FlowError::InvalidState("missing outcome".into()))?;
        self.complete_task_internal(
            &task,
            &req.actor_id,
            outcome,
            &req.comment,
            &req.variables,
            &req.local_variables,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn complete_task_internal(
        &self,
        task: &Task,
        actor_id: &str,
        outcome: Outcome,
        comment: &str,
        variables: &Vars,
        local_variables: &Vars,
    ) -> Result<()> {
        let mut inst = self.store.instances().get(&task.instance_id)?;
        if !inst.status.is_live() {
            return Err(FlowError::InvalidState(format!(
                "instance {} is {:?}",
                inst.id, inst.status
            )));
        }

        let now = self.now();
        let mut task = task.clone();
        task.status = outcome.task_status();
        task.outcome = Some(outcome);
        comment.clone_into(&mut task.comment);
        task.ended_at = Some(now);
        self.store.tasks().update(&task)?;
        self.history(
            &inst,
            EventType::TaskCompleted,
            &task.node_id,
            &task.id,
            actor_id,
            [
                ("outcome".to_owned(), outcome.as_str().into()),
                ("comment".to_owned(), comment.into()),
            ],
        );

        if !variables.is_empty() {
            for (k, v) in variables {
                inst.variables.insert(k.clone(), v.clone());
            }
            self.store.instances().update(&inst)?;
            self.history(
                &inst,
                EventType::VariableChanged,
                "",
                "",
                "",
                variables.clone(),
            );
        }

        let mut tk = self.store.tokens().get(&task.token_id)?;
        if !local_variables.is_empty() {
            for (k, v) in local_variables {
                tk.locals.insert(k.clone(), v.clone());
            }
            self.store.tokens().update(&tk)?;
        }
        let def = self.definition_of(&inst)?;

        // Sequential multi-instance: spawn the next approver, advance only when
        // the sequence is exhausted.
        if outcome == Outcome::Approve {
            if let Some(node) = def.nodes.get(&task.node_id) {
                if node.approval.sequential
                    && self.create_next_sequential_task(&inst, &mut tk, &task, node)?
                {
                    return Ok(());
                }
            }
        }

        if outcome == Outcome::Reject {
            if let Some(node) = def.nodes.get(&task.node_id) {
                if node.approval.reject_mode == RejectMode::Stay {
                    return Ok(());
                }
            }
            return self.reject_instance(&mut inst, actor_id);
        }

        // Countersign: wait while any sibling on the token is pending.
        let siblings = self.store.tasks().list_by_token(&task.token_id)?;
        let strategy = def
            .nodes
            .get(&task.node_id)
            .map_or(Strategy::All, |n| n.approval.strategy);
        if strategy == Strategy::All {
            if siblings.iter().any(|s| s.status == TaskStatus::Pending) {
                return Ok(());
            }
        } else {
            for sib in siblings.iter().filter(|s| s.status == TaskStatus::Pending) {
                let mut sib = sib.clone();
                sib.status = TaskStatus::Cancelled;
                sib.ended_at = Some(self.now());
                self.store.tasks().update(&sib)?;
            }
        }

        // Through: the token leaves the task node along its single out-edge and
        // the attached, unfired boundary timers go with it.
        self.cancel_boundary_timers(&inst, &task.node_id, &def)?;
        tk.status = TokenStatus::Running;
        let out = def.out_edges(&task.node_id);
        if out.len() == 1 {
            tk.node_id.clone_from(&out[0].to);
        }
        self.store.tokens().update(&tk)?;
        self.run_token(&mut inst, &mut tk, &def)
    }

    /// Add approvers to a pending task (countersign-style: new tasks run in
    /// parallel with the existing ones, ALL/ANY semantics unchanged).
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when the task or instance is not live.
    pub fn add_task_approvers(
        &self,
        task_id: &str,
        actor_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<Task>> {
        let task = self.store.tasks().get(task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} not pending",
                task.id
            )));
        }
        if user_ids.is_empty() {
            return Err(FlowError::InvalidState("empty approvers".into()));
        }
        let inst = self.store.instances().get(&task.instance_id)?;
        if !inst.status.is_live() {
            return Err(FlowError::InvalidState(format!(
                "instance {} is {:?}",
                inst.id, inst.status
            )));
        }
        let def = self.definition_of(&inst)?;
        let node = def.nodes.get(&task.node_id).cloned();

        let mut resolved: Vec<String> = user_ids.to_vec();
        if let Some(identity) = self.identity() {
            for uid in &mut resolved {
                match identity.resolve_delegate(&inst.tenant_id, uid) {
                    Ok(delegate) => uid.clone_from(&delegate),
                    Err(e) => self.log(&format!(
                        "flow: resolve delegation for {uid} failed: {e} (keep original)"
                    )),
                }
            }
        }

        let siblings = self.store.tasks().list_by_token(&task.token_id)?;
        let mut existing: Vec<String> = siblings
            .iter()
            .filter(|s| s.status == TaskStatus::Pending)
            .map(|s| s.assignee.clone())
            .collect();

        let now = self.now();
        let mut tk = self.store.tokens().get(&task.token_id)?;
        tk.status = TokenStatus::Waiting;
        self.store.tokens().update(&tk)?;

        let mut created = Vec::new();
        for uid in resolved {
            if uid.is_empty() || existing.contains(&uid) {
                continue;
            }
            existing.push(uid.clone());
            let mut nt = Task {
                id: self.idgen(),
                instance_id: inst.id.clone(),
                tenant_id: inst.tenant_id.clone(),
                node_id: task.node_id.clone(),
                token_id: task.token_id.clone(),
                name: task.name.clone(),
                assignee: uid.clone(),
                candidate_groups: Vec::new(),
                status: TaskStatus::Pending,
                outcome: None,
                comment: String::new(),
                due_at: None,
                created_at: now,
                ended_at: None,
            };
            if let Some(timer) = node.as_ref().and_then(|n| n.timer.as_ref()) {
                nt.due_at = Some(
                    now + chrono::Duration::from_std(timer.duration.std())
                        .unwrap_or_else(|_| chrono::Duration::zero()),
                );
            }
            self.store.tasks().save(&nt)?;
            self.history(
                &inst,
                EventType::TaskApproverAdded,
                &task.node_id,
                &nt.id,
                actor_id,
                [
                    ("assignee".to_owned(), uid.clone().into()),
                    ("anchorTask".to_owned(), task.id.clone().into()),
                ],
            );
            let mut ev = Event::new(EventType::TaskApproverAdded, &inst.tenant_id, &inst.id, now);
            ev.task_id.clone_from(&nt.id);
            ev.node_id.clone_from(&task.node_id);
            actor_id.clone_into(&mut ev.actor_id);
            ev.vars = inst.variables.clone();
            self.fire(&ev);
            created.push(nt);
        }
        Ok(created)
    }

    /// Return the instance to an earlier user task. All pending tasks are
    /// cancelled, the instance stays live and walks again from `target_node_id`.
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when the target is not an ancestor user
    /// task or more than one branch is in flight.
    pub fn return_to(
        &self,
        task_id: &str,
        actor_id: &str,
        target_node_id: &str,
        comment: &str,
    ) -> Result<()> {
        let task = self.store.tasks().get(task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} not pending",
                task.id
            )));
        }
        let mut inst = self.store.instances().get(&task.instance_id)?;
        if !inst.status.is_live() {
            return Err(FlowError::InvalidState(format!(
                "instance {} is {:?}",
                inst.id, inst.status
            )));
        }
        let def = self.definition_of(&inst)?;
        let Some(target) = def.nodes.get(target_node_id) else {
            return Err(FlowError::InvalidState(format!(
                "return-to target {target_node_id:?} not in definition"
            )));
        };
        if target.kind != NodeType::UserTask {
            return Err(FlowError::InvalidState(format!(
                "return-to target {target_node_id} is {:?}, want userTask",
                target.kind
            )));
        }
        if target_node_id == task.node_id || !reachable_from(&def, target_node_id, &task.node_id) {
            return Err(FlowError::InvalidState(format!(
                "node {target_node_id} is not an ancestor of {}",
                task.node_id
            )));
        }

        let tokens = self.store.tokens().list_by_instance(&inst.id)?;
        let live = tokens
            .iter()
            .filter(|t| t.status != TokenStatus::Ended)
            .count();
        if live > 1 {
            return Err(FlowError::InvalidState(format!(
                "return-to unsupported with {live} live tokens (parallel in flight)"
            )));
        }

        for t in self.store.tasks().list_by_instance(&inst.id)? {
            if t.status == TaskStatus::Pending {
                let mut t = t;
                t.status = TaskStatus::Cancelled;
                t.ended_at = Some(self.now());
                self.store.tasks().update(&t)?;
            }
        }
        for mut t in tokens {
            if t.status != TokenStatus::Ended {
                t.status = TokenStatus::Ended;
                self.store.tokens().update(&t)?;
            }
        }

        self.history(
            &inst,
            EventType::InstanceReturned,
            target_node_id,
            "",
            actor_id,
            [
                ("from".to_owned(), task.node_id.clone().into()),
                ("to".to_owned(), target_node_id.into()),
                ("comment".to_owned(), comment.into()),
            ],
        );
        let mut ev = Event::new(
            EventType::InstanceReturned,
            &inst.tenant_id,
            &inst.id,
            self.now(),
        );
        target_node_id.clone_into(&mut ev.node_id);
        actor_id.clone_into(&mut ev.actor_id);
        ev.vars = inst.variables.clone();
        self.fire(&ev);

        let mut nt = Token {
            id: self.idgen(),
            instance_id: inst.id.clone(),
            node_id: target_node_id.to_owned(),
            status: TokenStatus::Running,
            parent_id: String::new(),
            child_instance_id: String::new(),
            due_at: None,
            locals: Vars::new(),
            created_at: self.now(),
        };
        self.store.tokens().save(&nt)?;
        self.run_token(&mut inst, &mut nt, &def)
    }

    /// Forward a pending task to someone else.
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when the task is not pending or the target
    /// is empty/unchanged.
    pub fn forward_task(&self, task_id: &str, actor_id: &str, to_user_id: &str) -> Result<()> {
        let mut task = self.store.tasks().get(task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} not pending",
                task.id
            )));
        }
        if !actor_id.is_empty() && actor_id != task.assignee {
            return Err(FlowError::Forbidden(format!(
                "actor {actor_id:?} is not assignee"
            )));
        }
        if to_user_id.is_empty() || to_user_id == task.assignee {
            return Err(FlowError::InvalidState("invalid forward target".into()));
        }
        let inst = self.store.instances().get(&task.instance_id)?;
        to_user_id.clone_into(&mut task.assignee);
        self.store.tasks().update(&task)?;
        self.history(
            &inst,
            EventType::TaskForwarded,
            &task.node_id,
            &task.id,
            actor_id,
            [("to".to_owned(), to_user_id.into())],
        );
        Ok(())
    }

    /// Claim an unclaimed candidate-group task.
    ///
    /// # Errors
    ///
    /// [`FlowError::Forbidden`] when the user is in none of the candidate
    /// groups, [`FlowError::NotConfigured`] without an identity provider.
    pub fn claim_task(&self, task_id: &str, user_id: &str) -> Result<()> {
        let mut task = self.store.tasks().get(task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} not pending",
                task.id
            )));
        }
        if !task.assignee.is_empty() {
            return Err(FlowError::InvalidState(format!(
                "task {} already assigned to {}",
                task.id, task.assignee
            )));
        }
        if task.candidate_groups.is_empty() {
            return Err(FlowError::Forbidden(format!(
                "task {} has no candidate groups",
                task.id
            )));
        }
        let Some(identity) = self.identity() else {
            return Err(FlowError::NotConfigured(
                "IdentityProvider is nil (group membership check)".into(),
            ));
        };
        let groups = identity.resolve_groups_for_user(&task.tenant_id, user_id)?;
        if !intersect_any(&task.candidate_groups, &groups) {
            return Err(FlowError::Forbidden(format!(
                "user {user_id} is not in candidate groups {:?}",
                task.candidate_groups
            )));
        }
        let inst = self.store.instances().get(&task.instance_id)?;
        user_id.clone_into(&mut task.assignee);
        self.store.tasks().update(&task)?;
        self.history(
            &inst,
            EventType::TaskClaimed,
            &task.node_id,
            &task.id,
            user_id,
            [("action".to_owned(), "claim".into())],
        );
        let mut ev = Event::new(
            EventType::TaskClaimed,
            &inst.tenant_id,
            &inst.id,
            self.now(),
        );
        ev.task_id.clone_from(&task.id);
        ev.node_id.clone_from(&task.node_id);
        user_id.clone_into(&mut ev.actor_id);
        ev.vars = inst.variables.clone();
        self.fire(&ev);
        Ok(())
    }

    /// Put a claimed candidate-group task back in the pool.
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when the task is not a claimed candidate
    /// task, [`FlowError::Forbidden`] when the actor is not its assignee.
    pub fn unclaim_task(&self, task_id: &str, actor_id: &str) -> Result<()> {
        let mut task = self.store.tasks().get(task_id)?;
        if task.status != TaskStatus::Pending {
            return Err(FlowError::InvalidState(format!(
                "task {} not pending",
                task.id
            )));
        }
        if task.assignee.is_empty() || task.candidate_groups.is_empty() {
            return Err(FlowError::InvalidState(format!(
                "task {} is not a claimed candidate task",
                task.id
            )));
        }
        if actor_id.is_empty() || actor_id != task.assignee {
            return Err(FlowError::Forbidden(format!(
                "actor {actor_id:?} is not assignee of task {}",
                task.id
            )));
        }
        let inst = self.store.instances().get(&task.instance_id)?;
        task.assignee.clear();
        self.store.tasks().update(&task)?;
        self.history(
            &inst,
            EventType::TaskClaimed,
            &task.node_id,
            &task.id,
            actor_id,
            [("action".to_owned(), "unclaim".into())],
        );
        let mut ev = Event::new(
            EventType::TaskClaimed,
            &inst.tenant_id,
            &inst.id,
            self.now(),
        );
        ev.task_id.clone_from(&task.id);
        ev.node_id.clone_from(&task.node_id);
        actor_id.clone_into(&mut ev.actor_id);
        ev.vars = inst.variables.clone();
        self.fire(&ev);
        Ok(())
    }

    /// Instances of a tenant in one status.
    ///
    /// # Errors
    ///
    /// Any store failure.
    pub fn list_instances_by_status(
        &self,
        tenant_id: &str,
        status: InstanceStatus,
    ) -> Result<Vec<Instance>> {
        Ok(self
            .store
            .instances()
            .list_by_status(status)?
            .into_iter()
            .filter(|i| i.tenant_id == tenant_id)
            .collect())
    }

    /// Candidate-group tasks `user_id` may claim.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotConfigured`] without an identity provider.
    pub fn list_candidate_tasks(&self, tenant_id: &str, user_id: &str) -> Result<Vec<Task>> {
        let Some(identity) = self.identity() else {
            return Err(FlowError::NotConfigured("IdentityProvider is nil".into()));
        };
        let groups = identity.resolve_groups_for_user(tenant_id, user_id)?;
        if groups.is_empty() {
            return Ok(Vec::new());
        }
        self.store
            .tasks()
            .list_unclaimed_by_groups(tenant_id, &groups)
    }

    /// The starter withdraws. Only the starter may (finer checks are the
    /// caller's).
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when not live, [`FlowError::Forbidden`]
    /// when the actor is not the starter.
    pub fn withdraw(&self, instance_id: &str, actor_id: &str) -> Result<()> {
        let mut inst = self.store.instances().get(instance_id)?;
        if !inst.status.is_live() {
            return Err(FlowError::InvalidState(format!(
                "instance {} is {:?}",
                inst.id, inst.status
            )));
        }
        if !inst.starter_id.is_empty() && actor_id != inst.starter_id {
            return Err(FlowError::Forbidden("only starter can withdraw".into()));
        }
        self.terminate_instance(&mut inst, InstanceStatus::Withdrawn, actor_id)
    }

    /// An administrator aborts. Does not propagate to a parent.
    ///
    /// # Errors
    ///
    /// [`FlowError::InvalidState`] when not live.
    pub fn abort(&self, instance_id: &str, actor_id: &str) -> Result<()> {
        let mut inst = self.store.instances().get(instance_id)?;
        if !inst.status.is_live() {
            return Err(FlowError::InvalidState(format!(
                "instance {} is {:?}",
                inst.id, inst.status
            )));
        }
        self.terminate_instance(&mut inst, InstanceStatus::Aborted, actor_id)
    }

    // ===================== queries =====================

    /// Load an instance.
    ///
    /// # Errors
    ///
    /// [`FlowError::NotFound`] when absent.
    pub fn get_instance(&self, id: &str) -> Result<Instance> {
        self.store.instances().get(id)
    }

    /// The tasks of an instance.
    ///
    /// # Errors
    ///
    /// Any store failure.
    pub fn list_instance_tasks(&self, instance_id: &str) -> Result<Vec<Task>> {
        self.store.tasks().list_by_instance(instance_id)
    }

    /// A user's pending tasks.
    ///
    /// # Errors
    ///
    /// Any store failure.
    pub fn list_pending_tasks(&self, tenant_id: &str, assignee: &str) -> Result<Vec<Task>> {
        self.store
            .tasks()
            .list_pending_by_assignee(tenant_id, assignee)
    }

    /// An instance's history.
    ///
    /// # Errors
    ///
    /// Any store failure.
    pub fn list_history(&self, instance_id: &str) -> Result<Vec<crate::runtime::HistoryEvent>> {
        self.store.history().list_by_instance(instance_id)
    }

    // ===================== cron-driven scans =====================

    /// Scan due tasks, broadcast `task.due`, and run a node's declared due
    /// action (signed [`SYSTEM_ACTOR`]).
    ///
    /// # Errors
    ///
    /// Any store failure, or a failing auto action.
    pub fn check_due_tasks(&self, now: DateTime<Utc>) -> Result<Vec<Task>> {
        let due = self.store.tasks().list_due(now)?;
        for task in &due {
            let Ok(inst) = self.store.instances().get(&task.instance_id) else {
                continue;
            };
            if !inst.status.is_live() {
                continue;
            }
            let payload = task
                .due_at
                .map_or(serde_json::Value::Null, |d| d.timestamp().into());
            self.history(
                &inst,
                EventType::TaskDue,
                &task.node_id,
                &task.id,
                "",
                [("dueAt".to_owned(), payload)],
            );
            let def = self.definition_of(&inst)?;
            let Some(node) = def.nodes.get(&task.node_id) else {
                continue;
            };
            let Some(timer) = &node.timer else { continue };
            match timer.action {
                crate::model::TimerAction::AutoApprove => self.complete_task_internal(
                    task,
                    SYSTEM_ACTOR,
                    Outcome::Approve,
                    "auto: timeout",
                    &Vars::new(),
                    &Vars::new(),
                )?,
                crate::model::TimerAction::AutoReject => self.complete_task_internal(
                    task,
                    SYSTEM_ACTOR,
                    Outcome::Reject,
                    "auto: timeout",
                    &Vars::new(),
                    &Vars::new(),
                )?,
                crate::model::TimerAction::None => {}
            }
        }
        Ok(due)
    }

    /// Scan due timer tokens and fire them. Intermediate timers walk on;
    /// boundary timers escalate (interrupting) or fork an escalation branch
    /// (non-interrupting).
    ///
    /// # Errors
    ///
    /// Any store failure, or a failing resume (fail-closed).
    pub fn resume_due_timers(&self, now: DateTime<Utc>) -> Result<Vec<Token>> {
        let due = self.store.tokens().list_due_timers(now)?;
        let mut resumed = Vec::new();
        for mut tk in due {
            let Ok(mut inst) = self.store.instances().get(&tk.instance_id) else {
                continue;
            };
            if !inst.status.is_live() {
                continue;
            }
            let def = self.definition_of(&inst)?;
            let Some(node) = def.nodes.get(&tk.node_id).cloned() else {
                continue;
            };

            let payload = tk
                .due_at
                .map_or(serde_json::Value::Null, |d| d.timestamp().into());
            self.history(
                &inst,
                EventType::TimerFired,
                &tk.node_id,
                "",
                "",
                [("dueAt".to_owned(), payload)],
            );
            let mut ev = Event::new(EventType::TimerFired, &inst.tenant_id, &inst.id, self.now());
            ev.node_id.clone_from(&tk.node_id);
            ev.vars = inst.variables.clone();
            self.fire(&ev);

            if node.kind == NodeType::BoundaryEvent {
                if let Some(done) = self.fire_boundary_timer(&mut inst, &mut tk, &def, &node)? {
                    resumed.push(done);
                }
                continue;
            }

            let out = def.out_edges(&tk.node_id);
            if out.len() != 1 {
                return Err(FlowError::InvalidState(format!(
                    "timer node {} has {} out edges",
                    tk.node_id,
                    out.len()
                )));
            }
            tk.status = TokenStatus::Running;
            tk.node_id.clone_from(&out[0].to);
            tk.due_at = None;
            self.store.tokens().update(&tk)?;
            resumed.push(tk.clone());
            self.run_token(&mut inst, &mut tk, &def)?;
        }
        Ok(resumed)
    }

    /// Deliver a message to an instance, unblocking tokens waiting on a
    /// matching message event; `payload` merges into the instance variables.
    ///
    /// Returns whether a token was released — the caller owns retry/discard
    /// policy, the engine caches nothing.
    ///
    /// # Errors
    ///
    /// Any store failure, or a failing walk after release.
    pub fn send_message(
        &self,
        instance_id: &str,
        message_name: &str,
        payload: &Vars,
    ) -> Result<bool> {
        let mut inst = self.store.instances().get(instance_id)?;
        if !inst.status.is_live() {
            return Ok(false);
        }
        let def = self.definition_of(&inst)?;
        for mut tk in self.store.tokens().list_by_instance(&inst.id)? {
            if tk.status != TokenStatus::Waiting {
                continue;
            }
            let Some(node) = def.nodes.get(&tk.node_id) else {
                continue;
            };
            if node.kind != NodeType::IntermediateMessageEvent || node.message != message_name {
                continue;
            }
            if !payload.is_empty() {
                for (k, v) in payload {
                    inst.variables.insert(k.clone(), v.clone());
                }
                self.store.instances().update(&inst)?;
                self.history(
                    &inst,
                    EventType::VariableChanged,
                    "",
                    "",
                    "",
                    payload.clone(),
                );
            }
            self.history(
                &inst,
                EventType::MessageReceived,
                &tk.node_id,
                "",
                "",
                [("message".to_owned(), message_name.into())],
            );
            let mut ev = Event::new(
                EventType::MessageReceived,
                &inst.tenant_id,
                &inst.id,
                self.now(),
            );
            ev.node_id.clone_from(&tk.node_id);
            ev.vars = inst.variables.clone();
            self.fire(&ev);

            let out = def.out_edges(&tk.node_id);
            if out.len() != 1 {
                return Err(FlowError::InvalidState(format!(
                    "message event {} has {} out edges",
                    tk.node_id,
                    out.len()
                )));
            }
            tk.status = TokenStatus::Running;
            tk.node_id.clone_from(&out[0].to);
            self.store.tokens().update(&tk)?;
            self.run_token(&mut inst, &mut tk, &def)?;
            return Ok(true);
        }
        Ok(false)
    }

    // ===================== internals =====================

    pub(crate) fn definition_of(&self, inst: &Instance) -> Result<Definition> {
        self.store.definitions().get(
            &inst.tenant_id,
            &inst.definition_key,
            inst.definition_version,
        )
    }

    pub(crate) fn reject_instance(&self, inst: &mut Instance, actor_id: &str) -> Result<()> {
        self.terminate_instance(inst, InstanceStatus::Rejected, actor_id)
    }

    fn abort_instance(&self, inst: &mut Instance, reason: &str) -> Result<()> {
        self.log(&format!("flow: abort instance {}: {reason}", inst.id));
        self.terminate_instance(inst, InstanceStatus::Aborted, SYSTEM_ACTOR_SYSTEM)
    }

    fn terminate_instance(
        &self,
        inst: &mut Instance,
        status: InstanceStatus,
        actor_id: &str,
    ) -> Result<()> {
        for t in self.store.tasks().list_by_instance(&inst.id)? {
            if t.status == TaskStatus::Pending {
                let mut t = t;
                t.status = TaskStatus::Cancelled;
                t.ended_at = Some(self.now());
                self.store.tasks().update(&t)?;
            }
        }
        for mut tk in self.store.tokens().list_by_instance(&inst.id)? {
            if tk.status != TokenStatus::Ended {
                tk.status = TokenStatus::Ended;
                self.store.tokens().update(&tk)?;
            }
        }

        let now = self.now();
        inst.status = status;
        inst.ended_at = Some(now);
        self.store.instances().update(inst)?;
        let mut payload = Vars::new();
        payload.insert("status".into(), format!("{status:?}").into());
        self.history(inst, EventType::ProcessEnded, "", "", actor_id, payload);
        let mut ev = Event::new(EventType::ProcessEnded, &inst.tenant_id, &inst.id, now);
        ev.status = Some(status);
        actor_id.clone_into(&mut ev.actor_id);
        ev.vars = inst.variables.clone();
        self.fire(&ev);

        // A subprocess ending propagates to the parent (fail-closed: anything
        // but approval rejects the parent).
        if !inst.parent_instance_id.is_empty() {
            let child = inst.clone();
            return self.resume_parent_on_child_end(&child, status);
        }
        Ok(())
    }

    pub(crate) fn resume_parent_on_child_end(
        &self,
        child: &Instance,
        status: InstanceStatus,
    ) -> Result<()> {
        let mut parent = self.store.instances().get(&child.parent_instance_id)?;
        if !parent.status.is_live() {
            return Ok(());
        }
        if status != InstanceStatus::Approved {
            return self.reject_instance(&mut parent, SYSTEM_ACTOR_SUBPROCESS);
        }
        let mut tk = self.store.tokens().get(&child.parent_token_id)?;
        let def = self.definition_of(&parent)?;
        // Leave the callActivity node along its single out-edge, or the walk
        // would enter the subprocess again.
        let out = def.out_edges(&tk.node_id);
        if out.len() == 1 {
            tk.node_id.clone_from(&out[0].to);
        }
        tk.status = TokenStatus::Running;
        self.store.tokens().update(&tk)?;
        self.run_token(&mut parent, &mut tk, &def)
    }

    pub(crate) fn throw_error(&self, inst: &mut Instance, _tk: &Token, code: &str) -> Result<()> {
        // Parent-side catch.
        if !inst.parent_instance_id.is_empty() && !inst.parent_token_id.is_empty() {
            if let Ok(mut parent) = self.store.instances().get(&inst.parent_instance_id) {
                if parent.status.is_live() {
                    if let Ok(pdef) = self.definition_of(&parent) {
                        if let Ok(mut ptk) = self.store.tokens().get(&inst.parent_token_id) {
                            if ptk.status == TokenStatus::Waiting {
                                if let Some(pnode) = pdef.nodes.get(&ptk.node_id).cloned() {
                                    if pnode.kind == NodeType::CallActivity {
                                        for be in pdef.nodes.values() {
                                            if be.kind != NodeType::BoundaryEvent
                                                || be.attached_to != pnode.id
                                                || be.error_code.is_empty()
                                            {
                                                continue;
                                            }
                                            if be.error_code != code && be.error_code != "*" {
                                                continue;
                                            }
                                            self.end_instance_with_error(inst, code)?;
                                            let out = pdef.out_edges(&be.id);
                                            if out.is_empty() {
                                                return Err(FlowError::InvalidState(format!(
                                                    "error boundary {} has no out edge",
                                                    be.id
                                                )));
                                            }
                                            ptk.status = TokenStatus::Running;
                                            ptk.node_id.clone_from(&out[0].to);
                                            self.store.tokens().update(&ptk)?;
                                            return self.run_token(&mut parent, &mut ptk, &pdef);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Uncaught: this instance ends with the error, the parent fails closed.
        self.end_instance_with_error(inst, code)?;
        if !inst.parent_instance_id.is_empty() {
            let child = inst.clone();
            return self.resume_parent_on_child_end(&child, InstanceStatus::Aborted);
        }
        Ok(())
    }

    fn end_instance_with_error(&self, inst: &mut Instance, code: &str) -> Result<()> {
        for t in self.store.tasks().list_by_instance(&inst.id)? {
            if t.status == TaskStatus::Pending {
                let mut t = t;
                t.status = TaskStatus::Cancelled;
                t.ended_at = Some(self.now());
                self.store.tasks().update(&t)?;
            }
        }
        for mut tk in self.store.tokens().list_by_instance(&inst.id)? {
            if tk.status != TokenStatus::Ended {
                tk.status = TokenStatus::Ended;
                self.store.tokens().update(&tk)?;
            }
        }
        let now = self.now();
        inst.status = InstanceStatus::Aborted;
        inst.ended_at = Some(now);
        self.store.instances().update(inst)?;
        self.history(
            inst,
            EventType::ProcessEnded,
            "",
            "",
            "",
            [("errorCode".to_owned(), code.into())],
        );
        let mut ev = Event::new(EventType::ProcessEnded, &inst.tenant_id, &inst.id, now);
        ev.status = Some(InstanceStatus::Aborted);
        ev.vars = inst.variables.clone();
        self.fire(&ev);
        Ok(())
    }

    fn fire_boundary_timer(
        &self,
        inst: &mut Instance,
        tk: &mut Token,
        def: &Definition,
        node: &Node,
    ) -> Result<Option<Token>> {
        let out = def.out_edges(&node.id);
        if out.is_empty() {
            return Err(FlowError::InvalidState(format!(
                "boundary event {} has no out edge",
                node.id
            )));
        }

        if node.is_interrupting() {
            for t in self.store.tasks().list_by_instance(&inst.id)? {
                if t.status == TaskStatus::Pending && t.node_id == node.attached_to {
                    let mut t = t;
                    t.status = TaskStatus::Cancelled;
                    t.ended_at = Some(self.now());
                    self.store.tasks().update(&t)?;
                }
            }
            for mut t in self.store.tokens().list_by_instance(&inst.id)? {
                if t.id == tk.id || t.status == TokenStatus::Ended {
                    continue;
                }
                let Some(n) = def.nodes.get(&t.node_id) else {
                    continue;
                };
                if t.node_id == node.attached_to
                    || (n.kind == NodeType::BoundaryEvent && n.attached_to == node.attached_to)
                {
                    t.status = TokenStatus::Ended;
                    self.store.tokens().update(&t)?;
                }
            }
            tk.status = TokenStatus::Running;
            tk.node_id.clone_from(&out[0].to);
            tk.due_at = None;
            self.store.tokens().update(tk)?;
            self.run_token(inst, tk, def)?;
            return Ok(Some(tk.clone()));
        }

        // Non-interrupting: fork an escalation branch, the host task stands.
        let mut child = Token {
            id: self.idgen(),
            instance_id: inst.id.clone(),
            node_id: out[0].to.clone(),
            status: TokenStatus::Running,
            parent_id: tk.id.clone(),
            child_instance_id: String::new(),
            due_at: None,
            locals: tk.locals.clone(),
            created_at: self.now(),
        };
        self.store.tokens().save(&child)?;
        self.store.tokens().delete(&tk.id)?;
        self.run_token(inst, &mut child, def)?;
        Ok(None)
    }

    /// Spawn the next approver of a sequential multi-instance node. Returns
    /// whether one was created (`false` = sequence exhausted).
    fn create_next_sequential_task(
        &self,
        inst: &Instance,
        tk: &mut Token,
        task: &Task,
        node: &Node,
    ) -> Result<bool> {
        let seq = tk
            .locals
            .get(&mi_sequence_key(&task.node_id))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        let done = tk
            .locals
            .get(&mi_done_key(&task.node_id))
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        let mut done_set: Vec<String> = done
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
        if !task.assignee.is_empty() && !done_set.contains(&task.assignee) {
            done_set.push(task.assignee.clone());
        }

        let next = seq
            .iter()
            .filter_map(|v| v.as_str())
            .find(|s| !done_set.contains(&(*s).to_owned()))
            .map(str::to_owned);
        let Some(next) = next else {
            return Ok(false);
        };

        if !node.approval.collection.is_empty() {
            let ev = if node.approval.element_var.is_empty() {
                "item".to_owned()
            } else {
                node.approval.element_var.clone()
            };
            tk.locals.insert(ev, next.clone().into());
        }

        let now = self.now();
        self.create_task(inst, tk, node, Some(&next), &[], now, true)?;
        let mut served: Vec<serde_json::Value> = done.clone();
        if !task.assignee.is_empty() {
            served.push(task.assignee.clone().into());
        }
        served.push(next.into());
        tk.locals
            .insert(mi_done_key(&task.node_id), serde_json::Value::Array(served));
        self.store.tokens().update(tk)?;
        Ok(true)
    }

    fn cancel_boundary_timers(
        &self,
        inst: &Instance,
        node_id: &str,
        def: &Definition,
    ) -> Result<()> {
        for tk in self.store.tokens().list_by_instance(&inst.id)? {
            if tk.status != TokenStatus::Waiting {
                continue;
            }
            if let Some(n) = def.nodes.get(&tk.node_id) {
                if n.kind == NodeType::BoundaryEvent && n.attached_to == node_id {
                    self.store.tokens().delete(&tk.id)?;
                }
            }
        }
        Ok(())
    }
}

/// Builder for an [`Engine`].
pub struct EngineBuilder {
    engine: Engine,
}

impl EngineBuilder {
    /// Swap the expression evaluator.
    #[must_use]
    pub fn evaluator(mut self, evaluator: Arc<dyn ExpressionEvaluator>) -> Self {
        self.engine.evaluator = evaluator;
        self
    }

    /// Set the script runner.
    #[must_use]
    pub fn scripts(mut self, runner: Arc<dyn ScriptRunner>) -> Self {
        self.engine.scripts = Some(runner);
        self
    }

    /// Set the identity provider.
    #[must_use]
    pub fn identity(mut self, identity: Arc<dyn IdentityProvider>) -> Self {
        self.engine.identity = Some(identity);
        self
    }

    /// Set the logger.
    #[must_use]
    pub fn logger(mut self, logger: Arc<dyn Logger>) -> Self {
        self.engine.logger = Some(logger);
        self
    }

    /// Set the id generator (tests, deterministic runs).
    #[must_use]
    pub fn id_generator(mut self, idgen: Arc<dyn Fn() -> String + Send + Sync>) -> Self {
        self.engine.idgen = idgen;
        self
    }

    /// Set the clock (tests).
    #[must_use]
    pub fn clock(mut self, clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>) -> Self {
        self.engine.clock = clock;
        self
    }

    /// Cap the walk steps before a definition is called cyclic.
    #[must_use]
    pub fn max_steps(mut self, steps: usize) -> Self {
        self.engine.max_steps = steps;
        self
    }

    /// Add a listener (called in registration order).
    #[must_use]
    pub fn listener(mut self, listener: ListenerSlot) -> Self {
        self.engine.listeners.push(listener);
        self
    }

    /// Register an importer.
    #[must_use]
    pub fn importer(self, importer: Arc<dyn Importer>) -> Self {
        self.engine.importers.register_importer(importer);
        self
    }

    /// Register an exporter.
    #[must_use]
    pub fn exporter(self, exporter: Arc<dyn Exporter>) -> Self {
        self.engine.exporters.register_exporter(exporter);
        self
    }

    /// Set the content sniffer used when a deploy names no format.
    #[must_use]
    pub fn detector(self, detector: Detector) -> Self {
        self.engine.importers.set_detector(detector);
        self
    }

    /// Finish.
    #[must_use]
    pub fn build(self) -> Engine {
        self.engine
    }
}

fn default_idgen() -> String {
    uuid_lite()
}

/// A 24-hex-char random id without a uuid dependency.
fn uuid_lite() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut out = String::with_capacity(24);
    for _ in 0..3 {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
        h.write_u64(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)),
        );
        let _ = write!(out, "{:016x}", h.finish());
    }
    out.truncate(24);
    out
}

fn find_start(def: &Definition) -> Option<String> {
    def.nodes
        .values()
        .find(|n| n.kind == NodeType::StartEvent)
        .map(|n| n.id.clone())
}

fn intersect_any(a: &[String], b: &[String]) -> bool {
    a.iter().any(|x| b.contains(x))
}

/// The default content sniffer: a leading `<` is BPMN XML, anything else the
/// node-config JSON.
#[must_use]
pub fn default_detector() -> Detector {
    Arc::new(|data: &[u8]| {
        let head = data.iter().find(|c| !c.is_ascii_whitespace());
        if head == Some(&b'<') {
            "bpmn-xml".to_owned()
        } else {
            "wind-json-v2".to_owned()
        }
    })
}

/// Re-exported for hosts building `Edge`s by hand.
pub(crate) fn _edge_marker(_: &Edge) {}
