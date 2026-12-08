//! The go-wind node-config JSON importer (`wind-json-v2`) and its legacy
//! node-array predecessor.
//!
//! Existing OA/IM definitions migrate to the engine unchanged: the v2 graph
//! form maps one-to-one, and the older flat array expands into an equivalent
//! linear graph between a synthetic start and end.

use serde::Deserialize;

use crate::error::{FlowError, Result};
use crate::importer::Importer;
use crate::model::{
    ApprovalSpec, ApproverKind, ApproverRule, ApproverSpec, Definition, Edge, Node, NodeType,
    RejectMode, Strategy,
};

/// The registered format tag.
pub const FORMAT: &str = "wind-json-v2";

const DEFAULT_CONDITION: &str = "default";

/// The importer.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindJsonImporter;

impl Importer for WindJsonImporter {
    fn format(&self) -> &'static str {
        FORMAT
    }

    fn import(&self, data: &[u8]) -> Result<Definition> {
        parse(data)
    }
}

#[derive(Debug, Deserialize)]
struct GraphJson {
    #[serde(default)]
    version: i32,
    #[serde(default)]
    nodes: Vec<NodeJson>,
    #[serde(default)]
    edges: Vec<EdgeJson>,
}

#[derive(Debug, Deserialize)]
struct NodeJson {
    #[serde(default)]
    id: String,
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    approvers: Vec<ApproverJson>,
    #[serde(default)]
    strategy: String,
    #[serde(default)]
    subprocess_definition: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    sequential: bool,
    #[serde(default, rename = "rejectMode")]
    reject_mode: String,
    #[serde(default)]
    collection: String,
    #[serde(default, rename = "elementVar")]
    element_var: String,
    #[serde(default)]
    due: String,
    #[serde(default)]
    action: String,
    #[serde(default, rename = "attachedTo")]
    attached_to: String,
    #[serde(default, rename = "errorCode")]
    error_code: String,
    #[serde(default, rename = "interrupting")]
    interrupting: Option<bool>,
    #[serde(default)]
    message: String,
    #[serde(default)]
    script: String,
    #[serde(default)]
    lang: String,
    #[serde(default)]
    scope: String,
    #[serde(default)]
    approver_type: String,
    #[serde(default)]
    approver: i64,
}

#[derive(Debug, Deserialize)]
struct ApproverJson {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    id: i64,
    #[serde(default)]
    code: String,
}

#[derive(Debug, Deserialize)]
struct EdgeJson {
    #[serde(default)]
    from: String,
    #[serde(default)]
    to: String,
    #[serde(default)]
    condition: String,
}

fn bad(message: impl Into<String>) -> FlowError {
    FlowError::InvalidDefinition(message.into())
}

/// Parse node-config JSON, v2 graph first, legacy array second.
///
/// # Errors
///
/// [`FlowError::InvalidDefinition`] when the payload is neither form.
pub fn parse(data: &[u8]) -> Result<Definition> {
    if let Ok(graph) = serde_json::from_slice::<GraphJson>(data) {
        if graph.version == 2 {
            return from_graph(&graph);
        }
    }
    if let Ok(legacy) = serde_json::from_slice::<Vec<NodeJson>>(data) {
        if !legacy.is_empty() {
            return Ok(from_legacy(&legacy));
        }
    }
    Err(bad("invalid node config json"))
}

#[allow(clippy::too_many_lines)]
fn from_graph(g: &GraphJson) -> Result<Definition> {
    let mut def = Definition {
        key: String::new(),
        name: String::new(),
        version: 0,
        tenant_id: String::new(),
        format: String::new(),
        source: Vec::new(),
        created_at: chrono::Utc::now(),
        nodes: std::collections::BTreeMap::new(),
        edges: Vec::new(),
    };

    for nj in &g.nodes {
        if nj.id.is_empty() || nj.kind.is_empty() {
            return Err(bad("node missing id or type"));
        }
        let mut node = Node {
            id: nj.id.clone(),
            name: String::new(),
            kind: NodeType::UserTask,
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
        };
        match nj.kind.as_str() {
            "START" => node.kind = NodeType::StartEvent,
            "END" => node.kind = NodeType::EndEvent,
            "TASK" | "USER_TASK" => {
                node.kind = NodeType::UserTask;
                node.name.clone_from(&nj.id);
                node.approver = Some(ApproverSpec {
                    rules: nj.approvers.iter().filter_map(approver_rule).collect(),
                });
                node.approval.strategy = if nj.strategy.eq_ignore_ascii_case("ANY") {
                    Strategy::Any
                } else {
                    Strategy::All
                };
                node.approval.reject_mode = if nj.reject_mode.eq_ignore_ascii_case("STAY") {
                    RejectMode::Stay
                } else {
                    RejectMode::Terminate
                };
                node.approval.sequential = nj.sequential;
                node.approval.collection.clone_from(&nj.collection);
                node.approval.element_var.clone_from(&nj.element_var);
            }
            "EXCLUSIVE_GATEWAY" => node.kind = NodeType::ExclusiveGateway,
            "PARALLEL_GATEWAY_FORK" | "PARALLEL_GATEWAY_JOIN" | "PARALLEL_GATEWAY" => {
                node.kind = NodeType::ParallelGateway;
            }
            "INCLUSIVE_GATEWAY_FORK" | "INCLUSIVE_GATEWAY_JOIN" | "INCLUSIVE_GATEWAY" => {
                node.kind = NodeType::InclusiveGateway;
            }
            "TIMER" | "INTERMEDIATE_TIMER" => node.kind = NodeType::IntermediateTimerEvent,
            "MESSAGE" | "INTERMEDIATE_MESSAGE" => {
                node.kind = NodeType::IntermediateMessageEvent;
                node.message.clone_from(&nj.message);
            }
            "BOUNDARY" | "BOUNDARY_EVENT" => {
                node.kind = NodeType::BoundaryEvent;
                node.attached_to.clone_from(&nj.attached_to);
                node.error_code.clone_from(&nj.error_code);
                node.interrupting = nj.interrupting;
            }
            "ERROR_END" | "ERROR_END_EVENT" => {
                node.kind = NodeType::ErrorEndEvent;
                node.error_code.clone_from(&nj.error_code);
            }
            "SCRIPT" | "SCRIPT_TASK" => {
                node.kind = NodeType::ScriptTask;
                node.script = Some(crate::model::ScriptSpec {
                    lang: nj.lang.clone(),
                    code: nj.script.clone(),
                    scope: nj.scope.clone(),
                });
            }
            "SERVICE" | "SERVICE_TASK" => {
                node.kind = NodeType::ServiceTask;
                node.script = Some(crate::model::ScriptSpec {
                    lang: nj.lang.clone(),
                    code: nj.script.clone(),
                    scope: nj.scope.clone(),
                });
            }
            "SUBPROCESS" | "CALL_ACTIVITY" => {
                node.kind = NodeType::CallActivity;
                let (key, version) = split_ref(&nj.subprocess_definition);
                node.subprocess_key = key;
                node.subprocess_version = version;
            }
            other => return Err(bad(format!("unknown node type {other:?} ({})", nj.id))),
        }
        if !nj.name.is_empty() {
            node.name.clone_from(&nj.name);
        }
        if !nj.due.is_empty() {
            if let Ok(dur) = crate::runtime::parse_humantime(&nj.due) {
                node.timer = Some(crate::model::TimerSpec {
                    duration: crate::runtime::Duration(dur),
                    action: match nj.action.as_str() {
                        "auto_approve" => crate::model::TimerAction::AutoApprove,
                        "auto_reject" => crate::model::TimerAction::AutoReject,
                        _ => crate::model::TimerAction::None,
                    },
                });
            }
        }
        def.nodes.insert(nj.id.clone(), node);
    }

    for (i, ej) in g.edges.iter().enumerate() {
        let mut edge = Edge {
            id: format!("e_{}", i + 1),
            from: ej.from.clone(),
            to: ej.to.clone(),
            name: String::new(),
            condition: String::new(),
            is_default: false,
        };
        if ej.condition == DEFAULT_CONDITION {
            edge.is_default = true;
        } else {
            edge.condition.clone_from(&ej.condition);
        }
        if !def.nodes.contains_key(&ej.from) || !def.nodes.contains_key(&ej.to) {
            return Err(bad(format!("edge {} references unknown node", i + 1)));
        }
        def.edges.push(edge);
    }
    Ok(def)
}

#[allow(clippy::too_many_lines)]
fn from_legacy(nodes: &[NodeJson]) -> Definition {
    let mut def = Definition {
        key: String::new(),
        name: String::new(),
        version: 0,
        tenant_id: String::new(),
        format: String::new(),
        source: Vec::new(),
        created_at: chrono::Utc::now(),
        nodes: std::collections::BTreeMap::new(),
        edges: Vec::new(),
    };
    def.nodes.insert(
        "__legacy_start".into(),
        Node {
            id: "__legacy_start".into(),
            name: String::new(),
            kind: NodeType::StartEvent,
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
    );
    def.nodes.insert(
        "__legacy_end".into(),
        Node {
            id: "__legacy_end".into(),
            name: String::new(),
            kind: NodeType::EndEvent,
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
    );

    let mut prev = "__legacy_start".to_owned();
    for (i, ln) in nodes.iter().enumerate() {
        let id = format!("__legacy_node_{i}");
        let mut rules: Vec<ApproverRule> = ln.approvers.iter().filter_map(approver_rule).collect();
        if rules.is_empty() && ln.approver_type == "USER" && ln.approver != 0 {
            rules.push(ApproverRule {
                kind: ApproverKind::User,
                value: ln.approver.to_string(),
            });
        }
        def.nodes.insert(
            id.clone(),
            Node {
                id: id.clone(),
                name: ln.id.clone(),
                kind: NodeType::UserTask,
                approver: Some(ApproverSpec { rules }),
                approval: ApprovalSpec {
                    strategy: if ln.strategy.eq_ignore_ascii_case("ANY") {
                        Strategy::Any
                    } else {
                        Strategy::All
                    },
                    reject_mode: RejectMode::Terminate,
                    sequential: false,
                    collection: String::new(),
                    element_var: String::new(),
                },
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
        );
        def.edges.push(Edge {
            id: format!("e_{}", def.edges.len() + 1),
            from: prev,
            to: id.clone(),
            name: String::new(),
            condition: String::new(),
            is_default: false,
        });
        prev = id;
    }
    def.edges.push(Edge {
        id: format!("e_{}", def.edges.len() + 1),
        from: prev,
        to: "__legacy_end".into(),
        name: String::new(),
        condition: String::new(),
        is_default: false,
    });
    def
}

fn approver_rule(a: &ApproverJson) -> Option<ApproverRule> {
    match a.kind.to_ascii_uppercase().as_str() {
        "USER" => Some(ApproverRule {
            kind: ApproverKind::User,
            value: a.id.to_string(),
        }),
        "LEADER" => Some(ApproverRule {
            kind: ApproverKind::Leader,
            value: String::new(),
        }),
        "POSITION" => Some(ApproverRule {
            kind: ApproverKind::Position,
            value: a.code.clone(),
        }),
        "ROLE" => Some(ApproverRule {
            kind: ApproverKind::Role,
            value: a.code.clone(),
        }),
        "GROUP" => Some(ApproverRule {
            kind: ApproverKind::Group,
            value: a.code.clone(),
        }),
        "STARTER" => Some(ApproverRule {
            kind: ApproverKind::Starter,
            value: String::new(),
        }),
        "EXPR" => Some(ApproverRule {
            kind: ApproverKind::Expr,
            value: a.code.clone(),
        }),
        _ => None,
    }
}

/// Split a `key:vN` subprocess reference into `(key, version)`.
fn split_ref(reference: &str) -> (String, i32) {
    if let Some(idx) = reference.rfind(':') {
        let v = reference[idx + 1..].trim_start_matches('v');
        if let Ok(version) = v.parse::<i32>() {
            return (reference[..idx].to_owned(), version);
        }
    }
    (reference.to_owned(), 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_graph_parses() {
        let data = br#"{"version":2,"nodes":[
            {"id":"s","type":"START"},
            {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":9}],"strategy":"ANY"},
            {"id":"g","type":"EXCLUSIVE_GATEWAY"},
            {"id":"e","type":"END"}],
            "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"g"},
            {"from":"g","to":"e","condition":"default"}]}"#;
        let def = parse(data).unwrap();
        assert_eq!(def.nodes.len(), 4);
        assert_eq!(def.nodes["t1"].approval.strategy, Strategy::Any);
        assert!(def.edges[2].is_default);
        assert_eq!(
            def.nodes["t1"].approver.as_ref().unwrap().rules[0].value,
            "9"
        );
    }

    #[test]
    fn legacy_array_expands_to_linear_graph() {
        let data = r#"[{"id":"审批","approvers":[{"type":"LEADER"}]},{"id":"复核"}]"#;
        let def = parse(data.as_bytes()).unwrap();
        assert!(def.nodes.contains_key("__legacy_start"));
        assert!(def.nodes.contains_key("__legacy_end"));
        assert_eq!(
            def.nodes["__legacy_node_0"]
                .approver
                .as_ref()
                .unwrap()
                .rules[0]
                .kind,
            ApproverKind::Leader
        );
        // start -> n0 -> n1 -> end
        assert_eq!(def.edges.len(), 3);
    }

    #[test]
    fn subprocess_ref_splits_version() {
        assert_eq!(split_ref("leave:v3"), ("leave".into(), 3));
        assert_eq!(split_ref("leave"), ("leave".into(), 0));
    }

    #[test]
    fn junk_is_rejected() {
        assert!(parse(b"{}").is_err());
        assert!(parse(b"[]").is_err());
    }
}
