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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ApprovalSpec, Edge, Node, ScriptSpec, TimerSpec};
    use crate::runtime::Duration;

    fn node(id: &str, kind: NodeType) -> (String, Node) {
        (
            id.to_owned(),
            Node {
                id: id.to_owned(),
                name: String::new(),
                kind,
                approver: None,
                approval: ApprovalSpec::default(),
                timer: None,
                script: None,
                subprocess_key: String::new(),
                subprocess_version: 0,
                default_edge: String::new(),
                attached_to: String::new(),
                interrupting: None,
                error_code: String::new(),
                message: String::new(),
                documentation: String::new(),
            },
        )
    }

    fn edge(id: &str, from: &str, to: &str) -> Edge {
        Edge {
            id: id.to_owned(),
            from: from.to_owned(),
            to: to.to_owned(),
            name: String::new(),
            condition: String::new(),
            is_default: false,
        }
    }

    fn def(nodes: Vec<(String, Node)>, edges: Vec<Edge>) -> Definition {
        Definition {
            key: "k".into(),
            name: "k".into(),
            version: 1,
            tenant_id: "t".into(),
            format: "wind-json-v2".into(),
            source: Vec::new(),
            created_at: chrono::Utc::now(),
            nodes: nodes.into_iter().collect(),
            edges,
        }
    }

    /// start → task → end, the smallest shape every case mutates.
    fn linear(mid: (String, Node)) -> Definition {
        def(
            vec![
                node("s", NodeType::StartEvent),
                mid,
                node("e", NodeType::EndEvent),
            ],
            vec![edge("e1", "s", "t"), edge("e2", "t", "e")],
        )
    }

    fn task(kind: NodeType) -> (String, Node) {
        node("t", kind)
    }

    fn err(def: &Definition) -> String {
        validate_definition(def)
            .expect_err("must be rejected")
            .message()
            .to_owned()
    }

    #[test]
    fn a_linear_definition_passes() {
        validate_definition(&linear(task(NodeType::UserTask))).expect("valid");
    }

    #[test]
    fn an_empty_graph_is_rejected() {
        assert!(err(&def(Vec::new(), Vec::new())).contains("no nodes"));
    }

    #[test]
    fn a_missing_start_is_rejected() {
        let d = def(
            vec![node("t", NodeType::UserTask), node("e", NodeType::EndEvent)],
            vec![edge("e1", "t", "e")],
        );
        assert!(err(&d).contains("want exactly 1 startEvent, got 0"));
    }

    #[test]
    fn a_second_start_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("s2", NodeType::StartEvent),
                node("e", NodeType::EndEvent),
            ],
            vec![edge("e1", "s", "e"), edge("e2", "s2", "e")],
        );
        assert!(err(&d).contains("want exactly 1 startEvent, got 2"));
    }

    #[test]
    fn a_missing_end_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
            ],
            vec![edge("e1", "s", "t")],
        );
        assert!(err(&d).contains("want at least 1 endEvent, got 0"));
    }

    #[test]
    fn an_edge_to_an_unknown_node_is_rejected() {
        let mut d = linear(task(NodeType::UserTask));
        d.edges[1].to = "ghost".into();
        assert!(err(&d).contains("references unknown node"));
    }

    #[test]
    fn a_start_with_an_in_edge_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "t", "s"),
            ],
        );
        assert!(err(&d).contains("must have 0 in / 1 out"));
    }

    #[test]
    fn an_end_with_an_out_edge_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("e", NodeType::EndEvent),
                node("e2", NodeType::EndEvent),
            ],
            vec![edge("e1", "s", "e"), edge("e2e", "e", "e2")],
        );
        assert!(err(&d).contains("must have >=1 in / 0 out"));
    }

    #[test]
    fn a_script_task_without_a_script_spec_is_rejected() {
        assert!(err(&linear(task(NodeType::ScriptTask))).contains("missing script spec"));
    }

    #[test]
    fn a_service_task_without_a_script_spec_is_rejected() {
        assert!(err(&linear(task(NodeType::ServiceTask))).contains("missing script spec"));
    }

    #[test]
    fn a_call_activity_without_a_subprocess_key_is_rejected() {
        assert!(err(&linear(task(NodeType::CallActivity))).contains("missing subprocess key"));
    }

    #[test]
    fn a_timer_event_without_a_duration_is_rejected() {
        assert!(err(&linear(task(NodeType::IntermediateTimerEvent)))
            .contains("missing positive duration"));
    }

    #[test]
    fn a_zero_duration_timer_is_rejected() {
        let mut n = task(NodeType::IntermediateTimerEvent);
        n.1.timer = Some(TimerSpec::default());
        assert!(err(&linear(n)).contains("missing positive duration"));
    }

    #[test]
    fn a_positive_duration_timer_passes() {
        let mut n = task(NodeType::IntermediateTimerEvent);
        n.1.timer = Some(TimerSpec {
            duration: Duration::from(std::time::Duration::from_secs(5)),
            ..TimerSpec::default()
        });
        validate_definition(&linear(n)).expect("valid");
    }

    #[test]
    fn a_message_event_without_a_name_is_rejected() {
        assert!(
            err(&linear(task(NodeType::IntermediateMessageEvent))).contains("missing message name")
        );
    }

    #[test]
    fn a_boundary_without_an_attachment_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
                node("b", NodeType::BoundaryEvent),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "e"),
            ],
        );
        assert!(err(&d).contains("missing attachedToRef"));
    }

    #[test]
    fn a_boundary_attached_to_an_unknown_node_is_rejected() {
        let mut b = node("b", NodeType::BoundaryEvent);
        b.1.attached_to = "ghost".into();
        b.1.error_code = "E".into();
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
                b,
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "e"),
            ],
        );
        assert!(err(&d).contains("attached to unknown node"));
    }

    #[test]
    fn a_boundary_without_a_trigger_is_rejected() {
        let mut b = node("b", NodeType::BoundaryEvent);
        b.1.attached_to = "t".into();
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
                b,
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "e"),
            ],
        );
        assert!(err(&d).contains("missing trigger"));
    }

    #[test]
    fn an_error_boundary_may_only_attach_to_a_call_activity() {
        let mut b = node("b", NodeType::BoundaryEvent);
        b.1.attached_to = "t".into();
        b.1.error_code = "E".into();
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("t", NodeType::UserTask),
                b,
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "e"),
            ],
        );
        assert!(err(&d).contains("can only attach to callActivity"));
    }

    #[test]
    fn a_timer_boundary_may_only_attach_to_a_user_task() {
        let mut b = node("b", NodeType::BoundaryEvent);
        b.1.attached_to = "t".into();
        b.1.timer = Some(TimerSpec {
            duration: Duration::from(std::time::Duration::from_secs(1)),
            ..TimerSpec::default()
        });
        let mut c = node("t", NodeType::CallActivity);
        c.1.subprocess_key = "sub".into();
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                c,
                b,
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "e"),
            ],
        );
        assert!(err(&d).contains("can only attach to userTask"));
    }

    #[test]
    fn an_error_end_without_a_code_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("ee", NodeType::ErrorEndEvent),
            ],
            vec![edge("e1", "s", "ee")],
        );
        assert!(err(&d).contains("missing error code"));
    }

    #[test]
    fn an_exclusive_gateway_with_one_out_edge_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ExclusiveGateway),
                node("e", NodeType::EndEvent),
            ],
            vec![edge("e1", "s", "g"), edge("e2", "g", "e")],
        );
        assert!(err(&d).contains("must have >=2 out edges"));
    }

    #[test]
    fn an_exclusive_branch_without_a_condition_is_rejected() {
        let mut d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ExclusiveGateway),
                node("a", NodeType::UserTask),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "g"),
                edge("e2", "g", "a"),
                edge("e3", "g", "e"),
                edge("e4", "a", "e"),
            ],
        );
        d.edges[1].condition = "x > 1".into();
        d.edges[2].is_default = true;
        validate_definition(&d).expect("valid");

        d.edges[1].condition.clear();
        assert!(err(&d).contains("missing condition"));
    }

    #[test]
    fn an_exclusive_gateway_needs_exactly_one_default() {
        let mut d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ExclusiveGateway),
                node("a", NodeType::UserTask),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "g"),
                edge("e2", "g", "a"),
                edge("e3", "g", "e"),
                edge("e4", "a", "e"),
            ],
        );
        d.edges[1].condition = "x".into();
        d.edges[2].condition = "y".into();
        assert!(err(&d).contains("exactly 1 default out edge"));

        // The literal `default` condition counts as a default too.
        d.edges[2].condition = "default".into();
        validate_definition(&d).expect("valid");
    }

    #[test]
    fn an_exclusive_merge_gateway_passes() {
        // s -> f (fork) -> a | b -> g (merge) -> e
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("f", NodeType::ParallelGateway),
                node("a", NodeType::UserTask),
                node("b", NodeType::UserTask),
                node("g", NodeType::ExclusiveGateway),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "f"),
                edge("e2", "f", "a"),
                edge("e3", "f", "b"),
                edge("e4", "a", "g"),
                edge("e5", "b", "g"),
                edge("e6", "g", "e"),
            ],
        );
        validate_definition(&d).expect("valid merge");
    }

    #[test]
    fn a_degenerate_gateway_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ParallelGateway),
                node("e", NodeType::EndEvent),
            ],
            vec![edge("e1", "s", "g"), edge("e2", "g", "e")],
        );
        assert!(err(&d).contains("degenerated"));
    }

    #[test]
    fn a_conditional_parallel_fork_edge_is_rejected() {
        let mut d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ParallelGateway),
                node("a", NodeType::UserTask),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "g"),
                edge("e2", "g", "a"),
                edge("e3", "g", "e"),
                edge("e4", "a", "e"),
            ],
        );
        validate_definition(&d).expect("valid fork");

        d.edges[1].condition = "x".into();
        assert!(err(&d).contains("must not carry condition"));
    }

    #[test]
    fn a_join_gateway_with_several_out_edges_is_rejected() {
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("a", NodeType::UserTask),
                node("b", NodeType::UserTask),
                node("g", NodeType::InclusiveGateway),
                node("e", NodeType::EndEvent),
                node("e2", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "a"),
                edge("e2", "s", "b"),
                edge("e3", "a", "g"),
                edge("e4", "b", "g"),
                edge("e5", "g", "e"),
                edge("e6", "g", "e2"),
            ],
        );
        assert!(err(&d).contains("as join must have exactly 1 out edge"));
    }

    #[test]
    fn a_node_unreachable_from_the_start_is_rejected() {
        // `orphan` sits in a closed cycle: it reaches an end? No — it is
        // its own island, so the forward pass reports it first.
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("e", NodeType::EndEvent),
                node("orphan", NodeType::UserTask),
                node("loop", NodeType::UserTask),
            ],
            vec![
                edge("e1", "s", "e"),
                edge("e2", "orphan", "loop"),
                edge("e3", "loop", "orphan"),
            ],
        );
        assert!(err(&d).contains("not reachable from start"));
    }

    #[test]
    fn a_node_that_cannot_reach_an_end_is_rejected() {
        // `dead` is reachable but a dead end of its own: no end ahead of it.
        let mut d = def(
            vec![
                node("s", NodeType::StartEvent),
                node("g", NodeType::ExclusiveGateway),
                node("dead", NodeType::ParallelGateway),
                node("sink", NodeType::ParallelGateway),
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "g"),
                edge("e2", "g", "e"),
                edge("e3", "g", "sink"),
                edge("e3b", "g", "dead"),
            ],
        );
        d.edges[1].condition = "ok".into();
        d.edges[2].is_default = true;
        d.edges[3].condition = "other".into();
        // `dead` <-> `sink` (both joins): each is shaped legally, but no end
        // lies ahead of either.
        d.edges.push(edge("e4", "dead", "sink"));
        d.edges.push(edge("e5", "sink", "dead"));
        assert!(err(&d).contains("cannot reach any end"));
    }

    #[test]
    fn a_boundary_branch_seeds_its_own_reachability() {
        let mut b = node("b", NodeType::BoundaryEvent);
        b.1.attached_to = "t".into();
        b.1.error_code = "E".into();
        let mut c = task(NodeType::CallActivity);
        c.1.subprocess_key = "sub".into();
        let mut esc = node("esc", NodeType::UserTask);
        esc.1.script = Some(ScriptSpec::default());
        let d = def(
            vec![
                node("s", NodeType::StartEvent),
                c,
                b,
                esc,
                node("e", NodeType::EndEvent),
            ],
            vec![
                edge("e1", "s", "t"),
                edge("e2", "t", "e"),
                edge("e3", "b", "esc"),
                edge("e4", "esc", "e"),
            ],
        );
        validate_definition(&d).expect("the escalation branch is reachable");
    }

    #[test]
    fn reachable_from_walks_out_edges() {
        let d = linear(task(NodeType::UserTask));
        assert!(reachable_from(&d, "s", "e"));
        assert!(reachable_from(&d, "s", "s"));
        assert!(!reachable_from(&d, "e", "s"));
    }

    #[test]
    fn reachable_from_terminates_on_a_cycle() {
        let d = def(
            vec![node("a", NodeType::UserTask), node("b", NodeType::UserTask)],
            vec![edge("e1", "a", "b"), edge("e2", "b", "a")],
        );
        assert!(reachable_from(&d, "a", "b"));
        assert!(!reachable_from(&d, "a", "ghost"));
    }
}
