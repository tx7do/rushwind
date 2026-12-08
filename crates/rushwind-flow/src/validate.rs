//! Deploy-time definition validation.
//!
//! The rules generalise the constraints the upstream engines already enforced:
//! exactly one start event, at least one end, shape limits per node type
//! (arity, required specs, gateway guards and default edges), and liveness —
//! every node reachable from the start and able to reach an end. A definition
//! that deploys can therefore always run to termination.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::error::{FlowError, Result};
use crate::model::{Definition, NodeType};

fn bad(message: impl Into<String>) -> FlowError {
    FlowError::InvalidDefinition(message.into())
}

/// Validate `def` before it is stored.
///
/// # Errors
///
/// [`FlowError::InvalidDefinition`] naming the first rule that failed.
#[allow(clippy::too_many_lines)]
pub fn validate_definition(def: &Definition) -> Result<()> {
    if def.nodes.is_empty() {
        return Err(bad("no nodes"));
    }

    let mut starts = 0;
    let mut ends = 0;
    for (id, n) in &def.nodes {
        if id.is_empty() {
            return Err(bad("node missing id"));
        }
        match n.kind {
            NodeType::StartEvent => starts += 1,
            NodeType::EndEvent | NodeType::ErrorEndEvent => ends += 1,
            NodeType::UserTask
            | NodeType::ScriptTask
            | NodeType::ServiceTask
            | NodeType::CallActivity
            | NodeType::IntermediateTimerEvent
            | NodeType::BoundaryEvent
            | NodeType::IntermediateMessageEvent
            | NodeType::ExclusiveGateway
            | NodeType::ParallelGateway
            | NodeType::InclusiveGateway => {}
        }
    }
    if starts != 1 {
        return Err(bad(format!("want exactly 1 startEvent, got {starts}")));
    }
    if ends < 1 {
        return Err(bad(format!("want at least 1 endEvent, got {ends}")));
    }

    for e in &def.edges {
        if !def.nodes.contains_key(&e.from) || !def.nodes.contains_key(&e.to) {
            return Err(bad(format!(
                "edge {} references unknown node ({} -> {})",
                e.id, e.from, e.to
            )));
        }
    }

    for (id, n) in &def.nodes {
        let out = def.out_edges(id);
        let in_deg = def.in_degree(id);
        match n.kind {
            NodeType::StartEvent => {
                if in_deg != 0 || out.len() != 1 {
                    return Err(bad(format!("startEvent {id} must have 0 in / 1 out")));
                }
            }
            NodeType::EndEvent => {
                if in_deg < 1 || !out.is_empty() {
                    return Err(bad(format!("endEvent {id} must have >=1 in / 0 out")));
                }
            }
            NodeType::UserTask
            | NodeType::ScriptTask
            | NodeType::ServiceTask
            | NodeType::CallActivity => {
                if in_deg != 1 || out.len() != 1 {
                    return Err(bad(format!(
                        "node {id} ({:?}) must have 1 in / 1 out",
                        n.kind
                    )));
                }
                if matches!(n.kind, NodeType::ScriptTask | NodeType::ServiceTask)
                    && n.script.is_none()
                {
                    return Err(bad(format!("script task {id} missing script spec")));
                }
                if n.kind == NodeType::CallActivity && n.subprocess_key.is_empty() {
                    return Err(bad(format!("callActivity {id} missing subprocess key")));
                }
            }
            NodeType::IntermediateTimerEvent => {
                if in_deg != 1 || out.len() != 1 {
                    return Err(bad(format!("timer event {id} must have 1 in / 1 out")));
                }
                let ok = n
                    .timer
                    .as_ref()
                    .is_some_and(|t| !t.duration.std().is_zero());
                if !ok {
                    return Err(bad(format!("timer event {id} missing positive duration")));
                }
            }
            NodeType::IntermediateMessageEvent => {
                if in_deg != 1 || out.len() != 1 {
                    return Err(bad(format!("message event {id} must have 1 in / 1 out")));
                }
                if n.message.is_empty() {
                    return Err(bad(format!("message event {id} missing message name")));
                }
            }
            NodeType::BoundaryEvent => {
                if in_deg != 0 || out.is_empty() {
                    return Err(bad(format!("boundary event {id} must have 0 in / >=1 out")));
                }
                if n.attached_to.is_empty() {
                    return Err(bad(format!("boundary event {id} missing attachedToRef")));
                }
                let Some(attached) = def.nodes.get(&n.attached_to) else {
                    return Err(bad(format!(
                        "boundary event {id} attached to unknown node {}",
                        n.attached_to
                    )));
                };
                let has_timer = n
                    .timer
                    .as_ref()
                    .is_some_and(|t| !t.duration.std().is_zero());
                let has_error = !n.error_code.is_empty();
                if has_error && attached.kind != NodeType::CallActivity {
                    return Err(bad(format!(
                        "error boundary {id} can only attach to callActivity, got {:?}",
                        attached.kind
                    )));
                }
                if !has_error && attached.kind != NodeType::UserTask {
                    return Err(bad(format!(
                        "timer boundary {id} can only attach to userTask, got {:?}",
                        attached.kind
                    )));
                }
                if !has_timer && !has_error {
                    return Err(bad(format!(
                        "boundary event {id} missing trigger (timer duration or error code)"
                    )));
                }
            }
            NodeType::ErrorEndEvent => {
                if in_deg < 1 || !out.is_empty() {
                    return Err(bad(format!("errorEndEvent {id} must have >=1 in / 0 out")));
                }
                if n.error_code.is_empty() {
                    return Err(bad(format!("errorEndEvent {id} missing error code")));
                }
            }
            NodeType::ExclusiveGateway => {
                // Merge shape: many in, one out (approval-tree convergence).
                if in_deg >= 2 && out.len() == 1 {
                    continue;
                }
                if out.len() < 2 {
                    return Err(bad(format!(
                        "exclusiveGateway {id} must have >=2 out edges (or be a merge gateway: >=2 in / 1 out)"
                    )));
                }
                let mut defaults = 0;
                for e in &out {
                    if e.is_default || e.condition == "default" {
                        defaults += 1;
                    } else if e.condition.is_empty() {
                        return Err(bad(format!(
                            "exclusiveGateway {id} out edge {} missing condition",
                            e.id
                        )));
                    }
                }
                if defaults != 1 {
                    return Err(bad(format!(
                        "exclusiveGateway {id} must have exactly 1 default out edge"
                    )));
                }
            }
            NodeType::ParallelGateway | NodeType::InclusiveGateway => {
                let is_fork = out.len() >= 2;
                let is_join = in_deg >= 2;
                if !is_fork && !is_join {
                    return Err(bad(format!(
                        "gateway {id} degenerated (in={in_deg} out={})",
                        out.len()
                    )));
                }
                if is_fork && n.kind == NodeType::ParallelGateway {
                    for e in &out {
                        if !e.condition.is_empty() {
                            return Err(bad(format!(
                                "parallel fork {id} out edge {} must not carry condition",
                                e.id
                            )));
                        }
                    }
                }
                if is_fork && is_join && out.len() != 1 {
                    return Err(bad(format!(
                        "gateway {id} as join must have exactly 1 out edge"
                    )));
                }
            }
        }
    }

    check_reachability(def)
}

/// Forward reachability from the start and backward reachability from every
/// end must both cover all nodes.
fn check_reachability(def: &Definition) -> Result<()> {
    let mut start = None;
    let mut ends = BTreeSet::new();
    for (id, n) in &def.nodes {
        match n.kind {
            NodeType::StartEvent => {
                if start.is_none() {
                    start = Some(id.clone());
                }
            }
            NodeType::EndEvent | NodeType::ErrorEndEvent => {
                ends.insert(id.clone());
            }
            _ => {}
        }
    }

    let mut reachable: BTreeSet<String> = BTreeSet::new();
    if let Some(start) = start {
        let mut queue = VecDeque::from([start.clone()]);
        reachable.insert(start);
        while let Some(cur) = queue.pop_front() {
            for e in def.out_edges(&cur) {
                if reachable.insert(e.to.clone()) {
                    queue.push_back(e.to.clone());
                }
            }
        }
    }
    // Boundary events hang off the main line (no in-edges), so they seed their
    // own spread — an escalation branch's nodes count as reachable.
    for (id, n) in &def.nodes {
        if n.kind != NodeType::BoundaryEvent || reachable.contains(id) {
            continue;
        }
        let mut queue = VecDeque::from([id.clone()]);
        reachable.insert(id.clone());
        while let Some(cur) = queue.pop_front() {
            for e in def.out_edges(&cur) {
                if reachable.insert(e.to.clone()) {
                    queue.push_back(e.to.clone());
                }
            }
        }
    }
    for id in def.nodes.keys() {
        if !reachable.contains(id) {
            return Err(bad(format!("node {id} not reachable from start")));
        }
    }

    let mut reverse: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for e in &def.edges {
        reverse
            .entry(e.to.clone())
            .or_default()
            .push(e.from.clone());
    }
    let mut back: BTreeSet<String> = BTreeSet::new();
    let mut queue: VecDeque<String> = ends.iter().cloned().collect();
    while let Some(cur) = queue.pop_front() {
        if !back.insert(cur.clone()) {
            continue;
        }
        if let Some(preds) = reverse.get(&cur) {
            queue.extend(preds.iter().cloned());
        }
    }
    for id in def.nodes.keys() {
        if !back.contains(id) {
            return Err(bad(format!("node {id} cannot reach any end")));
        }
    }
    Ok(())
}

/// Whether `to` is reachable from `from` along sequence flows.
#[must_use]
pub(crate) fn reachable_from(def: &Definition, from: &str, to: &str) -> bool {
    let mut seen = BTreeSet::from([from.to_owned()]);
    let mut queue = VecDeque::from([from.to_owned()]);
    while let Some(cur) = queue.pop_front() {
        if cur == to {
            return true;
        }
        for e in def.out_edges(&cur) {
            if seen.insert(e.to.clone()) {
                queue.push_back(e.to.clone());
            }
        }
    }
    false
}
