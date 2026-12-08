//! BPMN 2.0 XML import and export.
//!
//! This is the bridge to the BPMN tool chain (bpmn-js, Camunda Modeler): the
//! importer accepts the subset documented below, the exporter writes it back.
//! Vendor extensions ride in an `<flow:assignees>` JSON blob inside
//! `<extensionElements>`; standard attributes (`assignee`,
//! `candidateUsers`, `candidateGroups`, `multiInstanceLoopCharacteristics`) are
//! honoured too.
//!
//! The XML reader is a small, dependency-free scanner: it understands the
//! constructs BPMN needs (nested elements, attributes, CDATA, text) and
//! deliberately nothing else — no DTDs, no entities beyond the five predefined
//! ones, no namespaces beyond "ignore the prefix".

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::error::{FlowError, Result};
use crate::importer::{Exporter, Importer};
use crate::model::{
    ApprovalSpec, ApproverKind, ApproverRule, ApproverSpec, Definition, Edge, Node, NodeType,
    RejectMode, ScriptSpec, Strategy, TimerAction, TimerSpec,
};
use crate::runtime::Duration;

/// The registry format tag.
pub const FORMAT_NAME: &str = "bpmn-xml";

/// The go-wind-flow extension namespace.
pub const NS_FLOW: &str = "https://github.com/tx7do/go-wind-flow";

/// The importer.
#[derive(Debug, Clone, Copy, Default)]
pub struct BpmnImporter;

/// The exporter.
#[derive(Debug, Clone, Copy, Default)]
pub struct BpmnExporter;

impl Importer for BpmnImporter {
    fn format(&self) -> &'static str {
        FORMAT_NAME
    }
    fn import(&self, data: &[u8]) -> Result<Definition> {
        parse(data)
    }
}

impl Exporter for BpmnExporter {
    fn format(&self) -> &'static str {
        FORMAT_NAME
    }
    fn export(&self, def: &Definition) -> Result<Vec<u8>> {
        Ok(write(def).into_bytes())
    }
}

// ============================================================
// A minimal XML scanner
// ============================================================

#[derive(Debug, Clone)]
struct Elem {
    name: String,
    attrs: BTreeMap<String, String>,
    /// Direct text content, CDATA included.
    text: String,
    children: Vec<Elem>,
}

impl Elem {
    fn attr(&self, name: &str) -> String {
        self.attrs.get(name).cloned().unwrap_or_default()
    }

    fn child(&self, name: &str) -> Option<&Elem> {
        self.children.iter().find(|c| c.name == name)
    }

    fn kids(&self, name: &str) -> Vec<&Elem> {
        self.children.iter().filter(|c| c.name == name).collect()
    }

    fn inner_text(&self) -> String {
        let mut out = self.text.clone();
        for c in &self.children {
            out.push_str(&c.inner_text());
        }
        out
    }
}

/// Strip a namespace prefix.
fn local(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        let Some(j) = rest.find(';') else {
            out.push_str(rest);
            return out;
        };
        let entity = &rest[1..j];
        out.push_str(match entity {
            "lt" => "<",
            "gt" => ">",
            "amp" => "&",
            "quot" => "\"",
            "apos" => "'",
            _ => {
                out.push_str(rest);
                rest = "";
                continue;
            }
        });
        rest = &rest[j + 1..];
    }
    out.push_str(rest);
    out
}

#[allow(clippy::too_many_lines)]
fn parse_xml(data: &[u8]) -> Result<Elem> {
    let text = std::str::from_utf8(data)
        .map_err(|e| FlowError::Import(format!("bpmn xml is not utf-8: {e}")))?;
    let bytes = text.as_bytes();
    let mut pos = 0_usize;
    let mut stack: Vec<Elem> = Vec::new();
    let mut root: Option<Elem> = None;

    while pos < bytes.len() {
        let Some(open) = text[pos..].find('<').map(|i| pos + i) else {
            append_text(&mut stack, &text[pos..]);
            break;
        };
        if open > pos {
            append_text(&mut stack, &text[pos..open]);
        }
        let rest = &text[open..];

        if rest.starts_with("<!--") {
            let Some(end) = rest.find("-->") else {
                return Err(FlowError::Import("unterminated XML comment".into()));
            };
            pos = open + end + 3;
            continue;
        }
        if rest.starts_with("<![CDATA[") {
            let Some(end) = rest.find("]]>") else {
                return Err(FlowError::Import("unterminated CDATA".into()));
            };
            if let Some(top) = stack.last_mut() {
                top.text.push_str(&rest[9..end]);
            }
            pos = open + end + 3;
            continue;
        }
        if rest.starts_with("<?") {
            let Some(end) = rest.find("?>") else {
                return Err(FlowError::Import("unterminated XML declaration".into()));
            };
            pos = open + end + 2;
            continue;
        }
        if rest.starts_with("<!") {
            let Some(end) = rest.find('>') else {
                return Err(FlowError::Import("unterminated XML directive".into()));
            };
            pos = open + end + 1;
            continue;
        }

        // A real tag: find its closing '>' respecting quoted attribute values.
        let mut quote: Option<u8> = None;
        let mut end = None;
        for (i, b) in bytes[open + 1..].iter().enumerate() {
            match (quote, b) {
                (None, b'"' | b'\'') => quote = Some(*b),
                (Some(q), b) if *b == q => quote = None,
                (None, b'>') => {
                    end = Some(open + 1 + i);
                    break;
                }
                _ => {}
            }
        }
        let Some(end) = end else {
            return Err(FlowError::Import("unterminated XML tag".into()));
        };
        let body = &text[open + 1..end];
        pos = end + 1;

        if let Some(name) = body.strip_prefix('/') {
            let name = local(name.trim()).to_owned();
            let Some(done) = stack.pop() else {
                return Err(FlowError::Import(format!("unexpected </{name}>")));
            };
            if done.name != name {
                return Err(FlowError::Import(format!(
                    "mismatched tag: <{}> closed by </{name}>",
                    done.name
                )));
            }
            if let Some(parent) = stack.last_mut() {
                parent.children.push(done);
            } else {
                root = Some(done);
            }
            continue;
        }

        let self_closing = body.ends_with('/');
        let body = body.trim_end_matches('/');
        let (name, attr_text) = match body.find(char::is_whitespace) {
            Some(i) => (&body[..i], &body[i..]),
            None => (body, ""),
        };
        let mut attrs = BTreeMap::new();
        for pair in split_attrs(attr_text) {
            if let Some(eq) = pair.find('=') {
                let key = local(pair[..eq].trim()).to_owned();
                let raw = pair[eq + 1..].trim();
                let value = raw.trim_matches(|c| c == '"' || c == '\'').to_owned();
                attrs.insert(key, unescape(&value));
            }
        }
        let elem = Elem {
            name: local(name).to_owned(),
            attrs,
            text: String::new(),
            children: Vec::new(),
        };
        if self_closing {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(elem);
            } else {
                root = Some(elem);
            }
        } else {
            stack.push(elem);
        }
    }

    if !stack.is_empty() {
        return Err(FlowError::Import(format!(
            "unclosed XML tag <{}>",
            stack[0].name
        )));
    }
    root.ok_or_else(|| FlowError::Import("empty bpmn xml".into()))
}

fn append_text(stack: &mut [Elem], text: &str) {
    if let Some(top) = stack.last_mut() {
        top.text.push_str(&unescape(text));
    }
}

fn split_attrs(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut quote: Option<u8> = None;
    let mut start = 0;
    for (i, b) in s.as_bytes().iter().enumerate() {
        match (quote, b) {
            (None, b'"' | b'\'') => quote = Some(*b),
            (Some(q), b) if *b == q => quote = None,
            (None, b) if b.is_ascii_whitespace() => {
                if i > start {
                    out.push(&s[start..i]);
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

// ============================================================
// Durations
// ============================================================

/// Parse an ISO 8601 duration (`PT24H`, `P1D`, `PT30M`, `PT1.5S`).
///
/// Calendar units (Y/M/W) are rejected: their length is not fixed. Zero and
/// negative durations are rejected too.
///
/// # Errors
///
/// [`FlowError::InvalidDefinition`] on anything else.
pub fn parse_iso_duration(s: &str) -> Result<std::time::Duration> {
    let s = s.trim();
    if s.is_empty() {
        return Err(FlowError::InvalidDefinition(
            "empty ISO8601 duration".into(),
        ));
    }
    let upper = s.to_ascii_uppercase();
    let rest = upper.strip_prefix('P').ok_or_else(|| {
        FlowError::InvalidDefinition(format!("invalid ISO8601 duration {s:?}: missing P"))
    })?;
    let (date_part, time_part) = match rest.find('T') {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };

    let mut total = 0.0_f64;
    let mut scan = |part: &str, units: &[(char, f64)], ctx: &str| -> Result<()> {
        let mut num = String::new();
        for ch in part.chars() {
            if ch.is_ascii_digit() || ch == '.' {
                num.push(ch);
                continue;
            }
            let Some((_, factor)) = units.iter().find(|(u, _)| *u == ch) else {
                return Err(FlowError::InvalidDefinition(format!(
                    "invalid ISO8601 duration {s:?}: {ctx} unit {ch:?} unsupported"
                )));
            };
            let value: f64 = num.parse().map_err(|_| {
                FlowError::InvalidDefinition(format!(
                    "invalid ISO8601 duration {s:?}: bad number {num:?}"
                ))
            })?;
            total += value * factor;
            num.clear();
        }
        if !num.is_empty() {
            return Err(FlowError::InvalidDefinition(format!(
                "invalid ISO8601 duration {s:?}: trailing number {num:?}"
            )));
        }
        Ok(())
    };
    scan(date_part, &[('D', 86_400.0)], "date")?;
    if let Some(t) = time_part {
        scan(t, &[('H', 3_600.0), ('M', 60.0), ('S', 1.0)], "time")?;
    }

    if total <= 0.0 {
        return Err(FlowError::InvalidDefinition(format!(
            "invalid ISO8601 duration {s:?}: must be positive"
        )));
    }
    Ok(std::time::Duration::from_secs_f64(total))
}

/// Render a duration as `PTnHnMnS` (hours may exceed 24).
#[must_use]
pub fn write_iso_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let mut out = String::from("PT");
    if h > 0 {
        let _ = write!(out, "{h}H");
    }
    if m > 0 || (h == 0 && s == 0) {
        let _ = write!(out, "{m}M");
    }
    if s > 0 || (h == 0 && m == 0) {
        let _ = write!(out, "{s}S");
    }
    out
}

// ============================================================
// Import
// ============================================================

/// The `<flow:assignees>` extension payload.
#[derive(Debug, Default, serde::Deserialize)]
struct ExtSpec {
    #[serde(default)]
    approvers: Vec<ApproverRule>,
    #[serde(default)]
    strategy: String,
    #[serde(default, rename = "rejectMode")]
    reject_mode: String,
    #[serde(default)]
    due: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    collection: String,
    #[serde(default, rename = "elementVar")]
    element_var: String,
}

fn invalid(message: impl Into<String>) -> FlowError {
    FlowError::InvalidDefinition(message.into())
}

/// Parse BPMN XML into a definition (key/tenant/version are filled by the
/// deployer).
///
/// # Errors
///
/// [`FlowError::Import`] on malformed XML, [`FlowError::InvalidDefinition`]
/// on a structurally unusable document.
#[allow(clippy::too_many_lines)]
pub fn parse(data: &[u8]) -> Result<Definition> {
    let root = parse_xml(data)?;
    if root.name != "definitions" {
        return Err(invalid(format!(
            "root element is <{}>, want <definitions>",
            root.name
        )));
    }
    let processes = root.kids("process");
    let Some(process) = processes.first() else {
        return Err(invalid("no <process> in bpmn xml"));
    };

    let mut def = Definition {
        key: String::new(),
        name: process.attr("name"),
        version: 0,
        tenant_id: String::new(),
        format: FORMAT_NAME.to_owned(),
        source: data.to_vec(),
        created_at: chrono::Utc::now(),
        nodes: BTreeMap::new(),
        edges: Vec::new(),
    };

    for s in process.kids("startEvent") {
        let mut node = Node::empty(s.attr("id"), s.attr("name"), NodeType::StartEvent);
        node.documentation = s
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        if let Some(timer) = s.child("timerEventDefinition") {
            if let Some(d) = timer.child("timeDuration") {
                if !d.inner_text().trim().is_empty() {
                    let dur = parse_iso_duration(&d.inner_text()).map_err(|e| {
                        FlowError::InvalidDefinition(format!("startEvent {}: {e}", node.id))
                    })?;
                    node.timer = Some(TimerSpec {
                        duration: Duration(dur),
                        action: TimerAction::None,
                    });
                }
            }
        }
        insert(&mut def, node)?;
    }

    for s in process.kids("endEvent") {
        let kind = if s.child("errorEventDefinition").is_some() {
            NodeType::ErrorEndEvent
        } else {
            NodeType::EndEvent
        };
        let mut node = Node::empty(s.attr("id"), s.attr("name"), kind);
        node.documentation = s
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        if let Some(err) = s.child("errorEventDefinition") {
            err.attr("errorRef").trim().clone_into(&mut node.error_code);
        }
        insert(&mut def, node)?;
    }

    for t in process.kids("userTask") {
        let node = build_user_task(t);
        insert(&mut def, node)?;
    }

    for (tag, kind) in [
        ("scriptTask", NodeType::ScriptTask),
        ("serviceTask", NodeType::ServiceTask),
    ] {
        for t in process.kids(tag) {
            let mut node = Node::empty(t.attr("id"), t.attr("name"), kind);
            node.documentation = t
                .child("documentation")
                .map_or(String::new(), |d| d.inner_text().trim().to_owned());
            if let Some(script) = t.child("script") {
                node.script = Some(ScriptSpec {
                    lang: t.attr("scriptFormat"),
                    code: script.inner_text().trim().to_owned(),
                    scope: t.attr("scope"),
                });
            }
            insert(&mut def, node)?;
        }
    }

    for ev in process.kids("intermediateCatchEvent") {
        let mut node = Node::empty(
            ev.attr("id"),
            ev.attr("name"),
            NodeType::IntermediateTimerEvent,
        );
        node.documentation = ev
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        if let Some(timer) = ev.child("timerEventDefinition") {
            let dur = timer
                .child("timeDuration")
                .map(Elem::inner_text)
                .unwrap_or_default();
            if dur.trim().is_empty() {
                return Err(invalid(format!(
                    "intermediateCatchEvent {} missing timeDuration",
                    node.id
                )));
            }
            node.timer = Some(TimerSpec {
                duration: Duration(parse_iso_duration(&dur).map_err(|e| {
                    FlowError::InvalidDefinition(format!("intermediateCatchEvent {}: {e}", node.id))
                })?),
                action: TimerAction::None,
            });
        } else if let Some(msg) = ev.child("messageEventDefinition") {
            node.kind = NodeType::IntermediateMessageEvent;
            msg.attr("messageRef").trim().clone_into(&mut node.message);
            if node.message.is_empty() {
                return Err(invalid(format!(
                    "intermediateCatchEvent {} missing messageRef",
                    node.id
                )));
            }
        } else {
            return Err(invalid(format!(
                "intermediateCatchEvent {} has no supported eventDefinition (timer/message)",
                node.id
            )));
        }
        insert(&mut def, node)?;
    }

    for be in process.kids("boundaryEvent") {
        let mut node = Node::empty(be.attr("id"), be.attr("name"), NodeType::BoundaryEvent);
        node.attached_to = be.attr("attachedToRef");
        node.documentation = be
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        let cancel = be.attr("cancelActivity");
        node.interrupting = Some(cancel.is_empty() || cancel.eq_ignore_ascii_case("true"));
        if let Some(err) = be.child("errorEventDefinition") {
            err.attr("errorRef").trim().clone_into(&mut node.error_code);
            insert(&mut def, node)?;
            continue;
        }
        let dur = be
            .child("timerEventDefinition")
            .and_then(|t| t.child("timeDuration"))
            .map(Elem::inner_text)
            .unwrap_or_default();
        if dur.trim().is_empty() {
            return Err(invalid(format!(
                "boundaryEvent {} missing timerEventDefinition/timeDuration",
                node.id
            )));
        }
        node.timer = Some(TimerSpec {
            duration: Duration(parse_iso_duration(&dur).map_err(|e| {
                FlowError::InvalidDefinition(format!("boundaryEvent {}: {e}", node.id))
            })?),
            action: TimerAction::None,
        });
        insert(&mut def, node)?;
    }

    for (tag, kind) in [
        ("exclusiveGateway", NodeType::ExclusiveGateway),
        ("parallelGateway", NodeType::ParallelGateway),
        ("inclusiveGateway", NodeType::InclusiveGateway),
    ] {
        for g in process.kids(tag) {
            let mut node = Node::empty(g.attr("id"), g.attr("name"), kind);
            node.default_edge = g.attr("default");
            node.documentation = g
                .child("documentation")
                .map_or(String::new(), |d| d.inner_text().trim().to_owned());
            insert(&mut def, node)?;
        }
    }

    for c in process.kids("callActivity") {
        let mut node = Node::empty(c.attr("id"), c.attr("name"), NodeType::CallActivity);
        node.documentation = c
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        let (key, version) = split_called_element(&c.attr("calledElement"));
        node.subprocess_key = key;
        node.subprocess_version = version;
        insert(&mut def, node)?;
    }

    let mut defaults: BTreeMap<String, String> = BTreeMap::new();
    for g in process.kids("exclusiveGateway") {
        let d = g.attr("default");
        if !d.is_empty() {
            defaults.insert(g.attr("id"), d);
        }
    }
    for (i, f) in process.kids("sequenceFlow").iter().enumerate() {
        let mut edge = Edge {
            id: f.attr("id"),
            from: f.attr("sourceRef"),
            to: f.attr("targetRef"),
            name: f.attr("name"),
            condition: String::new(),
            is_default: false,
        };
        if edge.id.is_empty() {
            edge.id = format!("flow_{}", i + 1);
        }
        if let Some(cond) = f.child("conditionExpression") {
            edge.condition = strip_uel(&cond.inner_text());
        }
        edge.is_default = defaults.get(&edge.from) == Some(&edge.id);
        def.edges.push(edge);
    }

    for sp in process.kids("subProcess") {
        flatten_subprocess(&mut def, sp)?;
    }

    Ok(def)
}

fn insert(def: &mut Definition, node: Node) -> Result<()> {
    if node.id.is_empty() {
        return Err(invalid(format!("{:?} node without id", node.kind)));
    }
    if def.nodes.contains_key(&node.id) {
        return Err(invalid(format!("duplicate node id {}", node.id)));
    }
    def.nodes.insert(node.id.clone(), node);
    Ok(())
}

fn build_user_task(t: &Elem) -> Node {
    let mut node = Node::empty(t.attr("id"), t.attr("name"), NodeType::UserTask);
    node.documentation = t
        .child("documentation")
        .map_or(String::new(), |d| d.inner_text().trim().to_owned());
    let spec = parse_ext(t.child("extensionElements"));

    let mut rules = spec.approvers.clone();
    if rules.is_empty() {
        let assignee = t.attr("assignee");
        if !assignee.is_empty() {
            rules.push(ApproverRule {
                kind: ApproverKind::User,
                value: assignee,
            });
        }
        for uid in t.attr("candidateUsers").split(',') {
            let uid = uid.trim();
            if !uid.is_empty() {
                rules.push(ApproverRule {
                    kind: ApproverKind::User,
                    value: uid.to_owned(),
                });
            }
        }
    }
    for g in t.attr("candidateGroups").split(',') {
        let g = g.trim();
        if !g.is_empty() {
            rules.push(ApproverRule {
                kind: ApproverKind::Group,
                value: g.to_owned(),
            });
        }
    }
    node.approver = Some(ApproverSpec { rules });
    node.approval = approval_from(&spec, t.child("multiInstanceLoopCharacteristics"));
    if !spec.due.is_empty() {
        if let Ok(dur) = humantime(&spec.due) {
            node.timer = Some(TimerSpec {
                duration: Duration(dur),
                action: timer_action(&spec.action),
            });
        }
    }
    node
}

fn parse_ext(e: Option<&Elem>) -> ExtSpec {
    let Some(e) = e else {
        return ExtSpec::default();
    };
    let text = e.inner_text();
    let text = text.trim();
    if text.is_empty() {
        return ExtSpec::default();
    }
    serde_json::from_str(text).unwrap_or_default()
}

fn approval_from(spec: &ExtSpec, mi: Option<&Elem>) -> ApprovalSpec {
    let mut a = ApprovalSpec {
        collection: spec.collection.clone(),
        element_var: spec.element_var.clone(),
        ..ApprovalSpec::default()
    };
    a.strategy = if spec.strategy.eq_ignore_ascii_case("ANY") {
        Strategy::Any
    } else {
        Strategy::All
    };
    if let Some(mi) = mi {
        a.sequential = mi.attr("isSequential").eq_ignore_ascii_case("true");
        if let Some(cond) = mi.child("completionCondition") {
            let cond = cond.inner_text();
            let cond = cond.trim();
            if cond.eq_ignore_ascii_case("ANY") {
                a.strategy = Strategy::Any;
            } else if cond.eq_ignore_ascii_case("ALL") {
                a.strategy = Strategy::All;
            }
        }
    }
    a.reject_mode = if spec.reject_mode.eq_ignore_ascii_case("STAY") {
        RejectMode::Stay
    } else {
        RejectMode::Terminate
    };
    a
}

fn timer_action(action: &str) -> TimerAction {
    match action {
        "auto_approve" => TimerAction::AutoApprove,
        "auto_reject" => TimerAction::AutoReject,
        _ => TimerAction::None,
    }
}

/// Restore a bare expression from a `${...}` shell.
fn strip_uel(s: &str) -> String {
    let s = s.trim();
    let s = s
        .strip_prefix("${")
        .and_then(|r| r.strip_suffix('}'))
        .unwrap_or(s);
    s.trim().to_owned()
}

/// `key`, `key:3` or `key:v3`.
fn split_called_element(reference: &str) -> (String, i32) {
    if let Some(i) = reference.rfind(':') {
        let v = reference[i + 1..].trim_start_matches('v');
        if let Ok(version) = v.parse::<i32>() {
            return (reference[..i].to_owned(), version);
        }
    }
    (reference.to_owned(), 0)
}

fn humantime(s: &str) -> Result<std::time::Duration> {
    crate::runtime::parse_humantime(s)
        .map_err(|e| FlowError::InvalidDefinition(format!("bad duration {s:?}: {e}")))
}

/// Flatten an embedded subprocess into the parent graph, prefixing ids with
/// `<subProcessID>.`.
///
/// v1 constraint (SES): exactly one plain start and one plain end inside; the
/// outer flows are rewired to the inner entry/exit. Error ends, boundary events
/// on the subprocess itself and multi-instance subprocesses are rejected.
#[allow(clippy::too_many_lines)]
fn flatten_subprocess(def: &mut Definition, sp: &Elem) -> Result<()> {
    let id = sp.attr("id");
    if id.trim().is_empty() {
        return Err(invalid("embedded subProcess missing id"));
    }
    let prefix = format!("{id}.");
    let starts = sp.kids("startEvent");
    if starts.len() != 1 {
        return Err(invalid(format!(
            "embedded subProcess {id} must have exactly 1 startEvent (flatten v1)"
        )));
    }
    let ends = sp.kids("endEvent");
    if ends
        .iter()
        .any(|e| e.child("errorEventDefinition").is_some())
    {
        return Err(invalid(format!(
            "embedded subProcess {id} error end unsupported (flatten v1)"
        )));
    }
    if ends.len() != 1 {
        return Err(invalid(format!(
            "embedded subProcess {id} must have exactly 1 endEvent (flatten v1)"
        )));
    }
    if def
        .nodes
        .values()
        .any(|n| n.kind == NodeType::BoundaryEvent && n.attached_to == id)
    {
        return Err(invalid(format!(
            "boundary attached to embedded subProcess {id} unsupported (flatten v1)"
        )));
    }

    let start_id = starts[0].attr("id");
    let end_id = ends[0].attr("id");
    let mut first_inner = String::new();
    let mut last_inner = String::new();
    for f in sp.kids("sequenceFlow") {
        let from = format!("{prefix}{}", f.attr("sourceRef"));
        let to = format!("{prefix}{}", f.attr("targetRef"));
        if f.attr("sourceRef") == start_id {
            first_inner.clone_from(&to);
            continue;
        }
        if f.attr("targetRef") == end_id {
            last_inner.clone_from(&from);
            continue;
        }
        let mut edge = Edge {
            id: format!("{prefix}{}", f.attr("id")),
            from,
            to,
            name: f.attr("name"),
            condition: String::new(),
            is_default: false,
        };
        if let Some(cond) = f.child("conditionExpression") {
            edge.condition = strip_uel(&cond.inner_text());
        }
        def.edges.push(edge);
    }
    if first_inner.is_empty() || last_inner.is_empty() {
        return Err(invalid(format!(
            "embedded subProcess {id} missing inner entry/exit flow (SES)"
        )));
    }

    for t in sp.kids("userTask") {
        let mut node = build_user_task(t);
        node.id = format!("{prefix}{}", node.id);
        insert(def, node)?;
    }
    for tag in ["scriptTask", "serviceTask"] {
        for t in sp.kids(tag) {
            let mut node = Node::empty(t.attr("id"), t.attr("name"), NodeType::ScriptTask);
            node.documentation = t
                .child("documentation")
                .map_or(String::new(), |d| d.inner_text().trim().to_owned());
            if let Some(script) = t.child("script") {
                node.script = Some(ScriptSpec {
                    lang: t.attr("scriptFormat"),
                    code: script.inner_text().trim().to_owned(),
                    scope: t.attr("scope"),
                });
            }
            node.id = format!("{prefix}{}", node.id);
            insert(def, node)?;
        }
    }
    for g in sp.kids("exclusiveGateway") {
        let mut node = Node::empty(g.attr("id"), g.attr("name"), NodeType::ExclusiveGateway);
        node.documentation = g
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        let default = g.attr("default");
        node.default_edge = if default.is_empty() {
            String::new()
        } else {
            format!("{prefix}{default}")
        };
        node.id = format!("{prefix}{}", node.id);
        insert(def, node)?;
    }
    for g in sp.kids("parallelGateway") {
        let mut node = Node::empty(g.attr("id"), g.attr("name"), NodeType::ParallelGateway);
        node.documentation = g
            .child("documentation")
            .map_or(String::new(), |d| d.inner_text().trim().to_owned());
        node.id = format!("{prefix}{}", node.id);
        insert(def, node)?;
    }

    for e in &mut def.edges {
        if e.from.starts_with(&prefix) || e.to.starts_with(&prefix) {
            continue;
        }
        if e.from == id {
            e.from.clone_from(&last_inner);
        }
        if e.to == id {
            e.to.clone_from(&first_inner);
        }
    }
    Ok(())
}

// ============================================================
// Export
// ============================================================

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Render a definition as BPMN XML. A source that carried `BPMNDiagram` data gets
/// its `definitions` tag and diagram block written back, so bpmn-js round-trips
/// visually intact.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn write(def: &Definition) -> String {
    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    let (defs_tag, di) = harvest_source(&def.source);
    if let Some(tag) = defs_tag {
        out.push_str(&tag);
    } else {
        out.push_str(
            "<definitions xmlns=\"http://www.omg.org/spec/BPMN/20100524/MODEL\" xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xmlns:flow=\"",
        );
        out.push_str(NS_FLOW);
        out.push_str("\" targetNamespace=\"");
        out.push_str(NS_FLOW);
        out.push_str("\">");
    }
    out.push('\n');
    let _ = writeln!(
        out,
        "  <process id=\"{}\" name=\"{}\" isExecutable=\"true\">",
        esc(&def.key),
        esc(&def.name)
    );

    for node in def.nodes.values() {
        let doc = if node.documentation.is_empty() {
            String::new()
        } else {
            format!(
                "      <documentation>{}</documentation>\n",
                esc(&node.documentation)
            )
        };
        let id = esc(&node.id);
        let name = esc(&node.name);
        match node.kind {
            NodeType::StartEvent | NodeType::EndEvent => {
                let tag = if node.kind == NodeType::StartEvent {
                    "startEvent"
                } else {
                    "endEvent"
                };
                if doc.is_empty() {
                    let _ = writeln!(out, "    <{tag} id=\"{id}\" name=\"{name}\"/>");
                } else {
                    let _ = write!(
                        out,
                        "    <{tag} id=\"{id}\" name=\"{name}\">\n{doc}    </{tag}>\n"
                    );
                }
            }
            NodeType::ErrorEndEvent => {
                let _ = write!(out, "    <endEvent id=\"{id}\" name=\"{name}\">\n{doc}");
                let _ = write!(
                    out,
                    "      <errorEventDefinition errorRef=\"{}\"/>\n    </endEvent>\n",
                    esc(&node.error_code)
                );
            }
            NodeType::UserTask => {
                let _ = write!(out, "    <userTask id=\"{id}\" name=\"{name}\">\n{doc}");
                out.push_str("      <extensionElements>\n");
                let mut spec = serde_json::Map::new();
                if let Some(a) = &node.approver {
                    spec.insert(
                        "approvers".into(),
                        serde_json::to_value(&a.rules).unwrap_or(serde_json::Value::Null),
                    );
                }
                if node.approval.strategy == Strategy::Any {
                    spec.insert("strategy".into(), "ANY".into());
                }
                if node.approval.reject_mode == RejectMode::Stay {
                    spec.insert("rejectMode".into(), "STAY".into());
                }
                if !node.approval.collection.is_empty() {
                    spec.insert("collection".into(), node.approval.collection.clone().into());
                }
                if !node.approval.element_var.is_empty() {
                    spec.insert(
                        "elementVar".into(),
                        node.approval.element_var.clone().into(),
                    );
                }
                if let Some(t) = &node.timer {
                    spec.insert(
                        "due".into(),
                        crate::runtime::humantime_string(t.duration.std()).into(),
                    );
                    if t.action != TimerAction::None {
                        let action = match t.action {
                            TimerAction::AutoApprove => "auto_approve",
                            TimerAction::AutoReject => "auto_reject",
                            TimerAction::None => "",
                        };
                        spec.insert("action".into(), action.into());
                    }
                }
                let _ = writeln!(
                    out,
                    "        <flow:assignees>{}</flow:assignees>",
                    serde_json::Value::Object(spec)
                );
                out.push_str("      </extensionElements>\n    </userTask>\n");
            }
            NodeType::ScriptTask | NodeType::ServiceTask => {
                let tag = if node.kind == NodeType::ScriptTask {
                    "scriptTask"
                } else {
                    "serviceTask"
                };
                let (lang, scope) =
                    node.script
                        .as_ref()
                        .map_or((String::new(), String::new()), |s| {
                            (
                                s.lang.clone(),
                                if s.scope == "local" {
                                    " flow:scope=\"local\"".to_owned()
                                } else {
                                    String::new()
                                },
                            )
                        });
                let _ = write!(
                    out,
                    "    <{tag} id=\"{id}\" name=\"{name}\" scriptFormat=\"{}\"{scope}>\n{doc}",
                    esc(&lang)
                );
                if let Some(s) = &node.script {
                    let _ = writeln!(out, "      <script><![CDATA[{}]]></script>", s.code);
                }
                let _ = writeln!(out, "    </{tag}>");
            }
            NodeType::ExclusiveGateway | NodeType::ParallelGateway | NodeType::InclusiveGateway => {
                let tag = match node.kind {
                    NodeType::ExclusiveGateway => "exclusiveGateway",
                    NodeType::ParallelGateway => "parallelGateway",
                    _ => "inclusiveGateway",
                };
                let default = if node.default_edge.is_empty() {
                    String::new()
                } else {
                    format!(" default=\"{}\"", esc(&node.default_edge))
                };
                if doc.is_empty() {
                    let _ = writeln!(out, "    <{tag} id=\"{id}\" name=\"{name}\"{default}/>");
                } else {
                    let _ = write!(
                        out,
                        "    <{tag} id=\"{id}\" name=\"{name}\"{default}>\n{doc}    </{tag}>\n"
                    );
                }
            }
            NodeType::IntermediateTimerEvent => {
                let dur = node
                    .timer
                    .as_ref()
                    .map(|t| write_iso_duration(t.duration.std()))
                    .unwrap_or_default();
                let _ = write!(
                    out,
                    "    <intermediateCatchEvent id=\"{id}\" name=\"{name}\">\n{doc}"
                );
                out.push_str("      <timerEventDefinition>\n");
                let _ = writeln!(out, "        <timeDuration>{dur}</timeDuration>");
                out.push_str("      </timerEventDefinition>\n    </intermediateCatchEvent>\n");
            }
            NodeType::IntermediateMessageEvent => {
                let _ = write!(
                    out,
                    "    <intermediateCatchEvent id=\"{id}\" name=\"{name}\">\n{doc}"
                );
                let _ = write!(out,
                    "      <messageEventDefinition messageRef=\"{}\"/>\n    </intermediateCatchEvent>\n",
                    esc(&node.message)
                );
            }
            NodeType::BoundaryEvent => {
                let cancel = if node.is_interrupting() {
                    "true"
                } else {
                    "false"
                };
                let _ = write!(out,
                    "    <boundaryEvent id=\"{id}\" name=\"{name}\" attachedToRef=\"{}\" cancelActivity=\"{cancel}\">\n{doc}",
                    esc(&node.attached_to)
                );
                if node.error_code.is_empty() {
                    let dur = node
                        .timer
                        .as_ref()
                        .map(|t| write_iso_duration(t.duration.std()))
                        .unwrap_or_default();
                    out.push_str("      <timerEventDefinition>\n");
                    let _ = writeln!(out, "        <timeDuration>{dur}</timeDuration>");
                    out.push_str("      </timerEventDefinition>\n");
                } else {
                    let _ = writeln!(
                        out,
                        "      <errorEventDefinition errorRef=\"{}\"/>",
                        esc(&node.error_code)
                    );
                }
                out.push_str("    </boundaryEvent>\n");
            }
            NodeType::CallActivity => {
                let reference = if node.subprocess_version > 0 {
                    format!("{}:v{}", node.subprocess_key, node.subprocess_version)
                } else {
                    node.subprocess_key.clone()
                };
                if doc.is_empty() {
                    let _ = writeln!(
                        out,
                        "    <callActivity id=\"{id}\" name=\"{name}\" calledElement=\"{}\"/>",
                        esc(&reference)
                    );
                } else {
                    let _ = write!(out,
                        "    <callActivity id=\"{id}\" name=\"{name}\" calledElement=\"{}\">\n{doc}    </callActivity>\n",
                        esc(&reference)
                    );
                }
            }
        }
    }

    for e in &def.edges {
        let (id, name) = (esc(&e.id), esc(&e.name));
        if e.condition.is_empty() {
            let _ =
                writeln!(out,
                "    <sequenceFlow id=\"{id}\" name=\"{name}\" sourceRef=\"{}\" targetRef=\"{}\"/>",
                esc(&e.from),
                esc(&e.to)
            );
        } else {
            let _ = writeln!(out,
                "    <sequenceFlow id=\"{id}\" name=\"{name}\" sourceRef=\"{}\" targetRef=\"{}\"><conditionExpression xsi:type=\"tFormalExpression\">${{{}}}</conditionExpression></sequenceFlow>",
                esc(&e.from),
                esc(&e.to),
                esc(&e.condition)
            );
        }
    }

    out.push_str("  </process>\n");
    if let Some(di) = di {
        out.push_str("  ");
        out.push_str(&di);
        out.push('\n');
    }
    out.push_str("</definitions>\n");
    out
}

/// Recover the original `definitions` open tag and the `BPMNDiagram` block.
fn harvest_source(source: &[u8]) -> (Option<String>, Option<String>) {
    let Ok(src) = std::str::from_utf8(source) else {
        return (None, None);
    };
    if !src.contains("BPMNDiagram") {
        return (None, None);
    }
    let tag = src
        .find("<definitions")
        .or_else(|| src.find(":definitions"))
        .and_then(|i| {
            let start = src[..i].rfind('<')?;
            let end = src[start..].find('>')? + start;
            Some(src[start..=end].to_owned())
        });
    let start = src.find("BPMNDiagram").and_then(|i| src[..i].rfind('<'));
    let end = src
        .find("</definitions")
        .or_else(|| src.find("</bpmn:definitions"));
    let di = match (start, end) {
        (Some(s), Some(e)) if e > s => Some(src[s..e].trim().to_owned()),
        _ => None,
    };
    if di.is_none() {
        return (None, None);
    }
    (tag, di)
}

impl Node {
    fn empty(id: String, name: String, kind: NodeType) -> Self {
        Node {
            id,
            name,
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
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SIMPLE: &str = r#"<?xml version="1.0"?>
<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL">
  <process id="p" name="Leave">
    <startEvent id="s"/>
    <userTask id="t" name="Manager">
      <extensionElements><flow:assignees>{"approvers":[{"kind":"USER","value":"u1"}],"strategy":"ANY"}</flow:assignees></extensionElements>
    </userTask>
    <endEvent id="e"/>
    <sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <sequenceFlow id="f2" sourceRef="t" targetRef="e"/>
  </process>
</definitions>"#;

    #[test]
    fn parses_nodes_edges_and_extensions() {
        let def = parse(SIMPLE.as_bytes()).unwrap();
        assert_eq!(def.nodes.len(), 3);
        assert_eq!(def.edges.len(), 2);
        let t = &def.nodes["t"];
        assert_eq!(t.kind, NodeType::UserTask);
        assert_eq!(t.approval.strategy, Strategy::Any);
        assert_eq!(t.approver.as_ref().unwrap().rules[0].value, "u1");
    }

    #[test]
    fn strips_uel_from_conditions() {
        let xml = SIMPLE.replace(
            r#"<sequenceFlow id="f2" sourceRef="t" targetRef="e"/>"#,
            r#"<sequenceFlow id="f2" sourceRef="t" targetRef="e"><conditionExpression>${days &gt; 3}</conditionExpression></sequenceFlow>"#,
        );
        let def = parse(xml.as_bytes()).unwrap();
        assert_eq!(def.edges[1].condition, "days > 3");
    }

    #[test]
    fn rejects_mismatched_tags() {
        let bad = SIMPLE.replace("</process>", "</proces>");
        assert!(parse(bad.as_bytes()).is_err());
    }

    #[test]
    fn rejects_bad_duration() {
        assert!(parse_iso_duration("PT24H").is_ok());
        assert!(parse_iso_duration("P1DT2H").is_ok());
        assert!(parse_iso_duration("P1M").is_err());
        assert!(parse_iso_duration("PT0S").is_err());
    }

    #[test]
    fn round_trips() {
        let def = parse(SIMPLE.as_bytes()).unwrap();
        let xml = write(&def);
        let back = parse(xml.as_bytes()).unwrap();
        assert_eq!(back.nodes.len(), 3);
        assert_eq!(
            back.nodes["t"].approver.as_ref().unwrap().rules[0].kind,
            ApproverKind::User
        );
    }

    #[test]
    fn flattens_subprocess() {
        let xml = SIMPLE.replace(
            r#"<userTask id="t" name="Manager">
      <extensionElements><flow:assignees>{"approvers":[{"kind":"USER","value":"u1"}],"strategy":"ANY"}</flow:assignees></extensionElements>
    </userTask>"#,
            r#"<subProcess id="sp">
      <startEvent id="ss"/>
      <userTask id="it" assignee="u9"/>
      <endEvent id="se"/>
      <sequenceFlow id="isf1" sourceRef="ss" targetRef="it"/>
      <sequenceFlow id="isf2" sourceRef="it" targetRef="se"/>
    </subProcess>"#,
        );
        let xml = xml
            .replace(
                r#"sourceRef="s" targetRef="t""#,
                r#"sourceRef="s" targetRef="sp""#,
            )
            .replace(
                r#"sourceRef="t" targetRef="e""#,
                r#"sourceRef="sp" targetRef="e""#,
            );
        let def = parse(xml.as_bytes()).unwrap();
        assert!(def.nodes.contains_key("sp.it"));
        assert!(!def.nodes.contains_key("ss"));
        assert_eq!(def.edges[0].to, "sp.it");
        assert_eq!(def.edges[1].from, "sp.it");
    }
}
