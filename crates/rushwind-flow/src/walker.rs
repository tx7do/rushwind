//! The graph walker: what a token does at each node.
//!
//! Every state change persists immediately — this is a persistence-driven
//! state machine, so a crash resumes from the last write. A walk stops at a
//! blocking point (user task, timer, message, subprocess, join) and returns.

use chrono::Utc;

use crate::engine::Engine;
use crate::error::{FlowError, Result};
use crate::model::{ApproverKind, ApproverRule, Definition, Edge, Node, NodeType};
use crate::runtime::{
    Event, EventType, HistoryEvent, Instance, InstanceStatus, Task, TaskStatus, Token, TokenStatus,
    Vars,
};

/// Engine-reserved token-local key prefix; never enters the eval environment.
pub(crate) const RESERVED_PREFIX: &str = "flow:";

fn err(message: impl Into<String>) -> FlowError {
    FlowError::InvalidState(message.into())
}

/// Read-side environment: instance variables, token locals on top (locals win,
/// never written back). Reserved keys stay out.
pub(crate) fn merged_env(inst: &Instance, tk: &Token) -> Vars {
    let mut env = inst.variables.clone();
    for (k, v) in &tk.locals {
        if !k.starts_with(RESERVED_PREFIX) {
            env.insert(k.clone(), v.clone());
        }
    }
    env
}

pub(crate) fn mi_sequence_key(node_id: &str) -> String {
    format!("{RESERVED_PREFIX}miSeq:{node_id}")
}

pub(crate) fn mi_done_key(node_id: &str) -> String {
    format!("{RESERVED_PREFIX}miDone:{node_id}")
}

fn join_expected_key(node_id: &str) -> String {
    format!("flow:joinExpected:{node_id}")
}

impl Engine {
    /// Advance `tk` until it blocks or the instance terminates.
    pub(crate) fn run_token(
        &self,
        inst: &mut Instance,
        tk: &mut Token,
        def: &Definition,
    ) -> Result<()> {
        let max_steps = self.max_steps();
        for _ in 0..max_steps {
            let node =
                def.nodes.get(&tk.node_id).cloned().ok_or_else(|| {
                    err(format!("token {} at unknown node {:?}", tk.id, tk.node_id))
                })?;

            match node.kind {
                NodeType::StartEvent => {
                    let out = def.out_edges(&tk.node_id);
                    let Some(edge) = out.first() else {
                        return Err(err(format!("start {} has no out edge", tk.node_id)));
                    };
                    if out.len() != 1 {
                        return Err(err(format!(
                            "start {} has {} out edges",
                            tk.node_id,
                            out.len()
                        )));
                    }
                    self.move_token(inst, tk, edge)?;
                }
                NodeType::EndEvent => return self.finish_token_at_end(inst, tk),
                NodeType::ErrorEndEvent => return self.throw_error(inst, tk, &node.error_code),
                NodeType::UserTask => return self.arrive_at_user_task(inst, tk, &node, def),
                NodeType::ScriptTask | NodeType::ServiceTask => {
                    self.exec_script_task(inst, tk, &node)?;
                    let out = def.out_edges(&tk.node_id);
                    if out.len() != 1 {
                        return Err(err(format!(
                            "script task {} must have 1 out edge",
                            tk.node_id
                        )));
                    }
                    let edge = out[0].clone();
                    self.move_token(inst, tk, &edge)?;
                }
                NodeType::ExclusiveGateway => {
                    let edge = self.select_exclusive(inst, tk, def, &node)?;
                    self.move_token(inst, tk, &edge)?;
                }
                NodeType::ParallelGateway | NodeType::InclusiveGateway => {
                    self.walk_gateway(inst, tk, def, &node)?;
                    if tk.status != TokenStatus::Running {
                        return Ok(());
                    }
                }
                NodeType::IntermediateTimerEvent => {
                    let now = self.now();
                    let due = now
                        + node
                            .timer
                            .as_ref()
                            .map_or_else(chrono::Duration::zero, |t| {
                                chrono::Duration::from_std(t.duration.std())
                                    .unwrap_or_else(|_| chrono::Duration::zero())
                            });
                    tk.status = TokenStatus::Waiting;
                    tk.due_at = Some(due);
                    self.store.tokens().update(tk)?;
                    self.history(
                        inst,
                        EventType::TokenMoved,
                        "",
                        "",
                        "",
                        [("dueAt".to_owned(), due.timestamp().into())],
                    );
                    return Ok(());
                }
                NodeType::IntermediateMessageEvent => {
                    tk.status = TokenStatus::Waiting;
                    self.store.tokens().update(tk)?;
                    self.history(
                        inst,
                        EventType::TokenMoved,
                        "",
                        "",
                        "",
                        [("message".to_owned(), node.message.clone().into())],
                    );
                    return Ok(());
                }
                NodeType::CallActivity => return self.start_subprocess(inst, tk, &node),
                // A boundary event never carries a token of its own; it fires
                // from the attached node.
                NodeType::BoundaryEvent => {
                    return Err(err(format!(
                        "node {} is a boundary event with its own token",
                        tk.node_id
                    )))
                }
            }
        }
        Err(err(format!(
            "token {} exceeded max steps ({max_steps}); cyclic definition?",
            tk.id
        )))
    }

    fn move_token(&self, inst: &Instance, tk: &mut Token, edge: &Edge) -> Result<()> {
        tk.node_id.clone_from(&edge.to);
        tk.status = TokenStatus::Running;
        self.store.tokens().update(tk)?;
        self.history(
            inst,
            EventType::TokenMoved,
            &edge.to,
            "",
            "",
            [("edge".to_owned(), edge.id.clone().into())],
        );
        Ok(())
    }

    fn finish_token_at_end(&self, inst: &mut Instance, tk: &mut Token) -> Result<()> {
        tk.status = TokenStatus::Ended;
        self.store.tokens().update(tk)?;
        let tokens = self.store.tokens().list_by_instance(&inst.id)?;
        if tokens
            .iter()
            .any(|t| t.id != tk.id && t.status != TokenStatus::Ended)
        {
            return Ok(());
        }
        let now = self.now();
        inst.status = InstanceStatus::Approved;
        inst.ended_at = Some(now);
        self.store.instances().update(inst)?;
        let mut payload = Vars::new();
        payload.insert("status".into(), "APPROVED".into());
        self.history(inst, EventType::ProcessEnded, "", "", "", payload);
        let mut ev = Event::new(EventType::ProcessEnded, &inst.tenant_id, &inst.id, now);
        ev.status = Some(InstanceStatus::Approved);
        ev.vars = inst.variables.clone();
        self.fire(&ev);
        if !inst.parent_instance_id.is_empty() {
            let child = inst.clone();
            return self.resume_parent_on_child_end(&child, InstanceStatus::Approved);
        }
        Ok(())
    }

    fn arrive_at_user_task(
        &self,
        inst: &mut Instance,
        tk: &mut Token,
        node: &Node,
        def: &Definition,
    ) -> Result<()> {
        let (assignees, groups) = if node.approval.collection.is_empty() {
            self.resolve_approvers(inst, tk, node)?
        } else {
            let items = self.eval_collection(inst, tk, &node.approval.collection)?;
            if items.is_empty() {
                return Err(FlowError::Expression(format!(
                    "collection {:?} empty (fail-closed)",
                    node.approval.collection
                )));
            }
            (items, Vec::new())
        };

        let now = self.now();
        tk.status = TokenStatus::Waiting;
        self.store.tokens().update(tk)?;

        let element_var = if node.approval.element_var.is_empty() {
            "item".to_owned()
        } else {
            node.approval.element_var.clone()
        };

        if node.approval.sequential {
            if assignees.is_empty() && !groups.is_empty() {
                return Err(FlowError::InvalidDefinition(format!(
                    "sequential multi-instance does not support GROUP approvers (node {})",
                    node.id
                )));
            }
            tk.locals.insert(
                mi_sequence_key(&node.id),
                serde_json::Value::Array(assignees.iter().map(|a| a.clone().into()).collect()),
            );
            tk.locals
                .insert(mi_done_key(&node.id), serde_json::Value::Array(Vec::new()));
            if !node.approval.collection.is_empty() {
                if let Some(first) = assignees.first() {
                    tk.locals.insert(element_var, first.clone().into());
                }
            }
            self.store.tokens().update(tk)?;
            let Some(first) = assignees.first() else {
                return Err(FlowError::Expression(format!(
                    "node {} resolved to zero approvers (fail-closed)",
                    node.id
                )));
            };
            return self.create_task(inst, tk, node, Some(first), &[], now, true);
        }

        // Candidate-group task: one unclaimed task, no explicit assignee.
        if assignees.is_empty() && !groups.is_empty() {
            self.create_task(inst, tk, node, None, &groups, now, false)?;
        }

        for uid in &assignees {
            self.create_task(inst, tk, node, Some(uid), &groups, now, false)?;
        }

        // Attached boundary timers each get a waiting token.
        for be in def.nodes.values() {
            if be.kind != NodeType::BoundaryEvent || be.attached_to != node.id {
                continue;
            }
            let Some(timer) = &be.timer else { continue };
            let due = now
                + chrono::Duration::from_std(timer.duration.std())
                    .unwrap_or_else(|_| chrono::Duration::zero());
            let btk = Token {
                id: self.idgen(),
                instance_id: inst.id.clone(),
                node_id: be.id.clone(),
                status: TokenStatus::Waiting,
                parent_id: tk.id.clone(),
                child_instance_id: String::new(),
                due_at: Some(due),
                locals: tk.locals.clone(),
                created_at: now,
            };
            self.store.tokens().save(&btk)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_task(
        &self,
        inst: &Instance,
        tk: &Token,
        node: &Node,
        assignee: Option<&String>,
        groups: &[String],
        now: chrono::DateTime<Utc>,
        sequential: bool,
    ) -> Result<()> {
        let mut task = Task {
            id: self.idgen(),
            instance_id: inst.id.clone(),
            tenant_id: inst.tenant_id.clone(),
            node_id: node.id.clone(),
            token_id: tk.id.clone(),
            name: node.name.clone(),
            assignee: assignee.cloned().unwrap_or_default(),
            candidate_groups: groups.to_vec(),
            status: TaskStatus::Pending,
            outcome: None,
            comment: String::new(),
            due_at: None,
            created_at: now,
            ended_at: None,
        };
        if let Some(timer) = &node.timer {
            task.due_at = Some(
                now + chrono::Duration::from_std(timer.duration.std())
                    .unwrap_or_else(|_| chrono::Duration::zero()),
            );
        }
        self.store.tasks().save(&task)?;

        let mut payload = Vars::new();
        if let Some(uid) = assignee {
            payload.insert("assignee".into(), uid.clone().into());
        }
        if sequential {
            payload.insert("sequential".into(), true.into());
        }
        if !groups.is_empty() {
            payload.insert("candidateGroups".into(), groups.join(",").into());
        }
        self.history(
            inst,
            EventType::TaskCreated,
            &node.id,
            &task.id,
            "",
            payload,
        );

        let mut ev = Event::new(EventType::TaskCreated, &inst.tenant_id, &inst.id, now);
        ev.token_id.clone_from(&tk.id);
        ev.task_id.clone_from(&task.id);
        ev.node_id.clone_from(&node.id);
        task.assignee.clone_into(&mut ev.actor_id);
        ev.vars = inst.variables.clone();
        self.fire(&ev);
        Ok(())
    }

    fn eval_collection(
        &self,
        inst: &Instance,
        tk: &Token,
        expression: &str,
    ) -> Result<Vec<String>> {
        let value = self
            .evaluator()
            .eval_any(expression, &merged_env(inst, tk))?;
        let serde_json::Value::Array(items) = value else {
            return Err(FlowError::Expression(format!(
                "collection {expression:?} must evaluate to an array, got {value:?}"
            )));
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item {
                serde_json::Value::String(s) if !s.is_empty() => out.push(s),
                other => {
                    return Err(FlowError::Expression(format!(
                        "collection {expression:?} items must be non-empty strings, got {other:?}"
                    )));
                }
            }
        }
        Ok(out)
    }

    /// Resolve task approvers: de-duplicated, order-preserving, delegation on
    /// top. `GROUP` rules come back separately (they make unclaimed tasks).
    fn resolve_approvers(
        &self,
        inst: &Instance,
        tk: &Token,
        node: &Node,
    ) -> Result<(Vec<String>, Vec<String>)> {
        let Some(spec) = &node.approver else {
            return Err(FlowError::InvalidDefinition(format!(
                "node {} has no approver rules",
                node.id
            )));
        };
        if spec.rules.is_empty() {
            return Err(FlowError::InvalidDefinition(format!(
                "node {} has no approver rules",
                node.id
            )));
        }

        let mut user_rules: Vec<ApproverRule> = Vec::new();
        let mut groups: Vec<String> = Vec::new();
        let mut need_dynamic = false;
        for rule in &spec.rules {
            if rule.kind == ApproverKind::Group {
                if !rule.value.is_empty() && !groups.contains(&rule.value) {
                    groups.push(rule.value.clone());
                }
                continue;
            }
            if matches!(
                rule.kind,
                ApproverKind::Leader
                    | ApproverKind::Position
                    | ApproverKind::Role
                    | ApproverKind::Expr
            ) {
                need_dynamic = true;
            }
            user_rules.push(rule.clone());
        }

        let mut ids: Vec<String> = match self.identity() {
            Some(identity) if !user_rules.is_empty() => {
                identity.resolve_approvers(&crate::spi::ResolveRequest {
                    tenant_id: inst.tenant_id.clone(),
                    instance_id: inst.id.clone(),
                    definition_id: inst.definition_key.clone(),
                    node_id: node.id.clone(),
                    starter_id: inst.starter_id.clone(),
                    instance_vars: merged_env(inst, tk),
                    rules: user_rules,
                })?
            }
            _ if !need_dynamic => {
                let mut seen: Vec<String> = Vec::new();
                for rule in &user_rules {
                    let v = if rule.kind == ApproverKind::Starter {
                        inst.starter_id.clone()
                    } else {
                        rule.value.clone()
                    };
                    if !v.is_empty() && !seen.contains(&v) {
                        seen.push(v);
                    }
                }
                seen
            }
            _ => {
                return Err(FlowError::NotConfigured(format!(
                    "node {} needs dynamic approver but IdentityProvider is nil",
                    node.id
                )));
            }
        };

        if ids.is_empty() && groups.is_empty() {
            return Err(FlowError::Expression(format!(
                "node {} resolved to zero approvers (fail-closed)",
                node.id
            )));
        }

        if let Some(identity) = self.identity() {
            for uid in &mut ids {
                match identity.resolve_delegate(&inst.tenant_id, uid) {
                    Ok(delegate) => uid.clone_from(&delegate),
                    Err(e) => self.log(&format!(
                        "flow: resolve delegation for {uid} failed: {e} (keep original)"
                    )),
                }
            }
        }
        Ok((ids, groups))
    }

    fn exec_script_task(&self, inst: &mut Instance, tk: &mut Token, node: &Node) -> Result<()> {
        let Some(script) = &node.script else {
            return Err(FlowError::InvalidDefinition(format!(
                "script task {} has no script",
                node.id
            )));
        };
        if script.code.is_empty() {
            return Err(FlowError::InvalidDefinition(format!(
                "script task {} has no script",
                node.id
            )));
        }
        let Some(runner) = self.scripts() else {
            return Err(FlowError::NotConfigured(format!(
                "ScriptRunner is nil (node {})",
                node.id
            )));
        };
        let result = match runner.run(script, &merged_env(inst, tk)) {
            Ok(v) => v,
            Err(e) => {
                self.history(
                    inst,
                    EventType::TokenMoved,
                    &node.id,
                    "",
                    "",
                    [("scriptError".to_owned(), e.to_string().into())],
                );
                return Err(FlowError::Script(format!("node {}: {e}", node.id)));
            }
        };

        let serde_json::Value::Object(map) = result else {
            return Ok(());
        };
        if map.is_empty() {
            return Ok(());
        }

        if script.scope == "local" {
            for (k, v) in map {
                tk.locals.insert(k, v);
            }
            return self.store.tokens().update(tk);
        }
        for (k, v) in &map {
            inst.variables.insert(k.clone(), v.clone());
        }
        self.store.instances().update(inst)?;
        self.history(inst, EventType::VariableChanged, "", "", "", map);
        Ok(())
    }

    fn select_exclusive(
        &self,
        inst: &Instance,
        tk: &Token,
        def: &Definition,
        node: &Node,
    ) -> Result<Edge> {
        let env = merged_env(inst, tk);
        let mut default_edge: Option<Edge> = None;
        for edge in def.out_edges(&node.id) {
            if edge.is_default || edge.condition == "default" {
                default_edge = Some(edge.clone());
                continue;
            }
            let ok = self
                .evaluator()
                .eval_bool(&edge.condition, &env)
                .map_err(|e| {
                    FlowError::Expression(format!(
                        "gateway {} edge {}: {e} (fail-closed)",
                        node.id, edge.id
                    ))
                })?;
            if ok {
                self.history(
                    inst,
                    EventType::GatewayDecided,
                    &node.id,
                    "",
                    "",
                    [("edge".to_owned(), edge.id.clone().into())],
                );
                return Ok(edge.clone());
            }
        }
        let Some(edge) = default_edge else {
            return Err(FlowError::Expression(format!(
                "gateway {} no branch matched and no default edge",
                node.id
            )));
        };
        self.history(
            inst,
            EventType::GatewayDecided,
            &node.id,
            "",
            "",
            [("edge".to_owned(), edge.id.clone().into())],
        );
        Ok(edge)
    }

    #[allow(clippy::too_many_lines)]
    fn walk_gateway(
        &self,
        inst: &mut Instance,
        tk: &mut Token,
        def: &Definition,
        node: &Node,
    ) -> Result<()> {
        let in_deg = def.in_degree(&node.id);
        let out = def.out_edges(&node.id);

        // ---- join ----
        if in_deg >= 2 {
            let need = if node.kind == NodeType::InclusiveGateway {
                let expected = inst
                    .variables
                    .get(&join_expected_key(&node.id))
                    .and_then(serde_json::Value::as_f64)
                    .unwrap_or_default();
                if expected < 1.0 {
                    in_deg
                } else {
                    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    let n = expected as usize;
                    n
                }
            } else {
                in_deg
            };
            tk.status = TokenStatus::Waiting;
            self.store.tokens().update(tk)?;
            let tokens = self.store.tokens().list_by_instance(&inst.id)?;
            let waiting: Vec<Token> = tokens
                .into_iter()
                .filter(|t| t.node_id == node.id && t.status == TokenStatus::Waiting)
                .collect();
            if waiting.len() < need {
                return Ok(());
            }
            for t in &waiting {
                if t.id != tk.id {
                    self.store.tokens().delete(&t.id)?;
                }
            }
            tk.status = TokenStatus::Running;
            self.store.tokens().update(tk)?;
            self.history(
                inst,
                EventType::GatewayDecided,
                &node.id,
                "",
                "",
                [("join".to_owned(), node.id.clone().into())],
            );
        }

        // ---- fork ----
        if out.len() >= 2 {
            if node.kind == NodeType::InclusiveGateway {
                let env = merged_env(inst, tk);
                let mut chosen: Vec<Edge> = Vec::new();
                let mut default_edge: Option<Edge> = None;
                for edge in &out {
                    if edge.is_default || edge.condition.is_empty() {
                        if default_edge.is_none() {
                            default_edge = Some((*edge).clone());
                        }
                        continue;
                    }
                    let ok = self
                        .evaluator()
                        .eval_bool(&edge.condition, &env)
                        .map_err(|e| {
                            FlowError::Expression(format!(
                                "inclusive gateway {} edge {}: {e}",
                                node.id, edge.id
                            ))
                        })?;
                    if ok {
                        chosen.push((*edge).clone());
                    }
                }
                if chosen.is_empty() {
                    let Some(fallback) = default_edge else {
                        return Err(FlowError::Expression(format!(
                            "inclusive gateway {} no branch matched and no default",
                            node.id
                        )));
                    };
                    chosen.push(fallback);
                }
                let chosen_edges = chosen;
                let out_len = chosen_edges.len();
                if let Some(join_id) = find_join_node(def, node) {
                    #[allow(clippy::cast_precision_loss)]
                    inst.variables
                        .insert(join_expected_key(&join_id), (out_len as f64).into());
                    self.store.instances().update(inst)?;
                }
                let mut rest = chosen_edges;
                let first = rest.remove(0);
                self.move_token(inst, tk, &first)?;
                for edge in rest {
                    let mut child = Token {
                        id: self.idgen(),
                        instance_id: inst.id.clone(),
                        node_id: edge.to.clone(),
                        status: TokenStatus::Running,
                        parent_id: tk.id.clone(),
                        child_instance_id: String::new(),
                        due_at: None,
                        locals: tk.locals.clone(),
                        created_at: self.now(),
                    };
                    self.store.tokens().save(&child)?;
                    let mut shadow = inst.clone();
                    self.run_token(&mut shadow, &mut child, def)?;
                    *inst = shadow;
                }
                return Ok(());
            }

            let edges: Vec<Edge> = out.iter().map(|e| (*e).clone()).collect();
            let mut rest = edges;
            let first = rest.remove(0);
            self.move_token(inst, tk, &first)?;
            for edge in rest {
                let mut child = Token {
                    id: self.idgen(),
                    instance_id: inst.id.clone(),
                    node_id: edge.to.clone(),
                    status: TokenStatus::Running,
                    parent_id: tk.id.clone(),
                    child_instance_id: String::new(),
                    due_at: None,
                    locals: tk.locals.clone(),
                    created_at: self.now(),
                };
                self.store.tokens().save(&child)?;
                let mut shadow = inst.clone();
                self.run_token(&mut shadow, &mut child, def)?;
                *inst = shadow;
            }
            return Ok(());
        }

        if out.len() == 1 {
            let edge = out[0].clone();
            return self.move_token(inst, tk, &edge);
        }
        Err(err(format!("gateway {} has no out edge", node.id)))
    }

    fn start_subprocess(&self, inst: &mut Instance, tk: &mut Token, node: &Node) -> Result<()> {
        tk.status = TokenStatus::Waiting;
        self.store.tokens().update(tk)?;
        let (child, _) = self.start(crate::engine::StartRequest {
            tenant_id: inst.tenant_id.clone(),
            key: node.subprocess_key.clone(),
            version: node.subprocess_version,
            business_key: inst.business_key.clone(),
            business_type: inst.business_type.clone(),
            starter_id: inst.starter_id.clone(),
            variables: inst.variables.clone(),
            parent_instance_id: inst.id.clone(),
            parent_token_id: tk.id.clone(),
        })?;
        if child.status.is_live() {
            tk.child_instance_id = child.id;
            self.store.tokens().update(tk)?;
        }
        Ok(())
    }

    /// Append one history row.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn history(
        &self,
        inst: &Instance,
        kind: EventType,
        node_id: &str,
        task_id: &str,
        actor_id: &str,
        payload: impl IntoIterator<Item = (String, serde_json::Value)>,
    ) {
        let ev = HistoryEvent {
            id: self.idgen(),
            instance_id: inst.id.clone(),
            kind,
            node_id: node_id.to_owned(),
            task_id: task_id.to_owned(),
            actor_id: actor_id.to_owned(),
            payload: payload.into_iter().collect(),
            created_at: self.now(),
        };
        let _ = self.store.history().append(&ev);
    }
}

/// From every branch out of `fork`, BFS until a gateway all branches reach —
/// the inclusive gateway's join. Empty when the branches end separately.
fn find_join_node(def: &Definition, fork: &Node) -> Option<String> {
    let outs = def.out_edges(&fork.id);
    if outs.len() < 2 {
        return None;
    }
    let mut reached: std::collections::BTreeMap<String, std::collections::BTreeSet<usize>> =
        std::collections::BTreeMap::new();
    let mut seen: std::collections::BTreeSet<(String, usize)> = std::collections::BTreeSet::new();
    let mut queue: std::collections::VecDeque<(String, usize)> = outs
        .iter()
        .enumerate()
        .map(|(i, e)| (e.to.clone(), i))
        .collect();
    while let Some((id, branch)) = queue.pop_front() {
        if !seen.insert((id.clone(), branch)) {
            continue;
        }
        reached.entry(id.clone()).or_default().insert(branch);
        if reached[&id].len() == outs.len() {
            let kind = def.nodes.get(&id).map(|n| n.kind);
            if matches!(
                kind,
                Some(
                    NodeType::ParallelGateway
                        | NodeType::InclusiveGateway
                        | NodeType::ExclusiveGateway
                )
            ) {
                return Some(id);
            }
        }
        for e in def.out_edges(&id) {
            queue.push_back((e.to.clone(), branch));
        }
    }
    None
}
