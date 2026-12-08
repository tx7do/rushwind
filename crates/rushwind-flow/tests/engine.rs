//! End-to-end engine behaviour: the upstream `engine_*_test.go` semantics
//! (countersign, any-of, rejection modes, gateways, timers, boundary events,
//! subprocesses, delegation, claims) driven through the public API.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rushwind_flow::error::FlowError;
use rushwind_flow::model::{
    ApprovalSpec, ApproverKind, ApproverRule, ApproverSpec, NodeType, RejectMode, Strategy,
};
use rushwind_flow::runtime::{InstanceStatus, TaskStatus, TokenStatus, Vars};
use rushwind_flow::spi::ResolveRequest;
use rushwind_flow::WindJsonImporter;
use rushwind_flow::{
    CompleteTaskRequest, DeployRequest, Engine, IdentityProvider, MemoryStore, Outcome,
    StartRequest,
};

const TENANT: &str = "t1";

struct Rig {
    engine: Engine,
    store: Arc<MemoryStore>,
}

fn rig() -> Rig {
    let store = Arc::new(MemoryStore::new());
    let counter = Arc::new(AtomicU64::new(0));
    let ids = Arc::clone(&counter);
    let engine = Engine::builder(store.clone())
        .importer(Arc::new(WindJsonImporter))
        .id_generator(Arc::new(move || {
            let n = ids.fetch_add(1, Ordering::Relaxed);
            format!("id{n:06}")
        }))
        .build();
    Rig { engine, store }
}

fn deploy(rig: &Rig, key: &str, json: &str) {
    rig.engine
        .deploy(DeployRequest {
            tenant_id: TENANT.into(),
            key: key.into(),
            name: key.into(),
            format: "wind-json-v2".into(),
            data: json.as_bytes().to_vec(),
        })
        .unwrap();
}

fn start(rig: &Rig, key: &str) -> (String, Vec<String>) {
    let (inst, tasks) = rig
        .engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: key.into(),
            starter_id: "1".into(),
            business_key: "b1".into(),
            ..StartRequest::default()
        })
        .unwrap();
    (inst.id, tasks)
}

fn approve(rig: &Rig, task_id: &str, actor: &str) {
    rig.engine
        .complete_task(CompleteTaskRequest {
            task_id: task_id.into(),
            actor_id: actor.into(),
            outcome: Some(Outcome::Approve),
            ..CompleteTaskRequest::default()
        })
        .unwrap();
}

fn reject(rig: &Rig, task_id: &str, actor: &str) {
    rig.engine
        .complete_task(CompleteTaskRequest {
            task_id: task_id.into(),
            actor_id: actor.into(),
            outcome: Some(Outcome::Reject),
            ..CompleteTaskRequest::default()
        })
        .unwrap();
}

fn task(rig: &Rig, task_id: &str) -> rushwind_flow::Task {
    for inst in rig.store.all_instances().unwrap() {
        if let Some(t) = rig
            .engine
            .list_instance_tasks(&inst.id)
            .unwrap()
            .into_iter()
            .find(|t| t.id == task_id)
        {
            return t;
        }
    }
    panic!("task {task_id} not found");
}

// ============================================================
// Linear happy path
// ============================================================

const LINEAR: &str = r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","name":"Apply","approvers":[{"type":"USER","id":2}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#;

#[test]
fn linear_approval_reaches_end() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (inst_id, tasks) = start(&rig, "linear");
    assert_eq!(tasks.len(), 1);
    approve(&rig, &tasks[0], "2");
    let inst = rig.engine.get_instance(&inst_id).unwrap();
    assert_eq!(inst.status, InstanceStatus::Approved);
    assert!(inst.ended_at.is_some());
}

#[test]
fn foreign_actor_cannot_complete() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (_, tasks) = start(&rig, "linear");
    let err = rig
        .engine
        .complete_task(CompleteTaskRequest {
            task_id: tasks[0].clone(),
            actor_id: "99".into(),
            outcome: Some(Outcome::Approve),
            ..CompleteTaskRequest::default()
        })
        .unwrap_err();
    assert!(matches!(err, FlowError::Forbidden(_)));
}

#[test]
fn completed_task_cannot_be_completed_again() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (_, tasks) = start(&rig, "linear");
    approve(&rig, &tasks[0], "2");
    let err = rig
        .engine
        .complete_task(CompleteTaskRequest {
            task_id: tasks[0].clone(),
            actor_id: "2".into(),
            outcome: Some(Outcome::Approve),
            ..CompleteTaskRequest::default()
        })
        .unwrap_err();
    assert!(matches!(err, FlowError::InvalidState(_)));
}

// ============================================================
// Countersign vs any-of
// ============================================================

fn two_approver(strategy: &str) -> String {
    format!(
        r#"{{"version":2,"nodes":[
  {{"id":"s","type":"START"}},
  {{"id":"t1","type":"TASK","approvers":[{{"type":"USER","id":2}},{{"type":"USER","id":3}}],"strategy":"{strategy}"}},
  {{"id":"e","type":"END"}}],
  "edges":[{{"from":"s","to":"t1"}},{{"from":"t1","to":"e"}}]}}"#
    )
}

#[test]
fn countersign_waits_for_every_approver() {
    let rig = rig();
    deploy(&rig, "cs", &two_approver("ALL"));
    let (inst_id, tasks) = start(&rig, "cs");
    assert_eq!(tasks.len(), 2);
    approve(&rig, &tasks[0], "2");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Running
    );
    approve(&rig, &tasks[1], "3");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

#[test]
fn any_of_advances_on_first_approval_and_cancels_the_rest() {
    let rig = rig();
    deploy(&rig, "any", &two_approver("ANY"));
    let (inst_id, tasks) = start(&rig, "any");
    approve(&rig, &tasks[0], "2");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
    let sibling = task(&rig, &tasks[1]);
    assert_eq!(sibling.status, TaskStatus::Cancelled);
}

#[test]
fn countersign_rejects_terminate_the_instance() {
    let rig = rig();
    deploy(&rig, "cs", &two_approver("ALL"));
    let (inst_id, tasks) = start(&rig, "cs");
    reject(&rig, &tasks[0], "2");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Rejected
    );
    let sibling = task(&rig, &tasks[1]);
    assert_eq!(sibling.status, TaskStatus::Cancelled);
}

// ============================================================
// RejectMode::Stay
// ============================================================

#[test]
fn reject_mode_stay_parks_the_instance() {
    let rig = rig();
    deploy(
        &rig,
        "stay",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2}],"rejectMode":"STAY"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    let (inst_id, tasks) = start(&rig, "stay");
    reject(&rig, &tasks[0], "2");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Running
    );
    assert_eq!(task(&rig, &tasks[0]).status, TaskStatus::Rejected);
}

// ============================================================
// Gateways
// ============================================================

const BRANCH: &str = r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t0","type":"TASK","approvers":[{"type":"USER","id":1}]},
  {"id":"g","type":"EXCLUSIVE_GATEWAY"},
  {"id":"big","type":"TASK","approvers":[{"type":"USER","id":6}]},
  {"id":"e","type":"END"},
  {"id":"e2","type":"END"}],
  "edges":[{"from":"s","to":"t0"},{"from":"t0","to":"g"},
  {"from":"g","to":"big","condition":"days > 3"},{"from":"big","to":"e"},
  {"from":"g","to":"e2","condition":"default"}]}"#;

fn start_with_days(rig: &Rig, days: i64) -> (String, Vec<String>) {
    let (inst, tasks) = rig
        .engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "branch".into(),
            starter_id: "1".into(),
            variables: Vars::from([("days".to_owned(), days.into())]),
            ..StartRequest::default()
        })
        .unwrap();
    (inst.id, tasks)
}

#[test]
fn guarded_branch_is_taken() {
    let rig = rig();
    deploy(&rig, "branch", BRANCH);
    let (inst_id, tasks) = start_with_days(&rig, 5);
    approve(&rig, &tasks[0], "1");
    let pending = rig.engine.list_pending_tasks(TENANT, "6").unwrap();
    assert_eq!(pending.len(), 1);
    approve(&rig, &pending[0].id, "6");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

#[test]
fn default_branch_is_taken_when_nothing_matches() {
    let rig = rig();
    deploy(&rig, "branch", BRANCH);
    let (inst_id, tasks) = start_with_days(&rig, 1);
    approve(&rig, &tasks[0], "1");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

#[test]
fn parallel_fork_joins_before_continuing() {
    let rig = rig();
    deploy(
        &rig,
        "par",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"f","type":"PARALLEL_GATEWAY"},
  {"id":"a","type":"TASK","approvers":[{"type":"USER","id":4}]},
  {"id":"b","type":"TASK","approvers":[{"type":"USER","id":5}]},
  {"id":"j","type":"PARALLEL_GATEWAY"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"f"},{"from":"f","to":"a"},{"from":"f","to":"b"},
  {"from":"a","to":"j"},{"from":"b","to":"j"},{"from":"j","to":"e"}]}"#,
    );
    let (inst_id, tasks) = start(&rig, "par");
    assert_eq!(tasks.len(), 2);
    let by = |uid: &str| {
        tasks
            .iter()
            .find(|t| task(&rig, t).assignee == uid)
            .cloned()
            .unwrap()
    };
    approve(&rig, &by("4"), "4");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Running
    );
    approve(&rig, &by("5"), "5");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

// ============================================================
// Timers
// ============================================================

#[test]
fn due_task_auto_approves() {
    let rig = rig();
    deploy(
        &rig,
        "timer",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2}],"due":"1h","action":"auto_approve"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    let (inst_id, _) = start(&rig, "timer");
    let later = chrono::Utc::now() + chrono::Duration::hours(2);
    let due = rig.engine.check_due_tasks(later).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

#[test]
fn interrupting_boundary_timer_takes_over() {
    let rig = rig();
    deploy(
        &rig,
        "boundary",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2}]},
  {"id":"bt","type":"BOUNDARY","attachedTo":"t1","due":"1h"},
  {"id":"esc","type":"TASK","approvers":[{"type":"USER","id":6}]},
  {"id":"e","type":"END"},
  {"id":"e2","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"},{"from":"bt","to":"esc"},{"from":"esc","to":"e2"}]}"#,
    );
    let (_, tasks) = start(&rig, "boundary");
    let later = chrono::Utc::now() + chrono::Duration::hours(2);
    rig.engine.resume_due_timers(later).unwrap();
    assert_eq!(task(&rig, &tasks[0]).status, TaskStatus::Cancelled);
    assert_eq!(rig.engine.list_pending_tasks(TENANT, "6").unwrap().len(), 1);
}

#[test]
fn finishing_the_task_cancels_its_boundary_timer() {
    let rig = rig();
    deploy(
        &rig,
        "boundary",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2}]},
  {"id":"bt","type":"BOUNDARY","attachedTo":"t1","due":"1h"},
  {"id":"esc","type":"TASK","approvers":[{"type":"USER","id":6}]},
  {"id":"e","type":"END"},
  {"id":"e2","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"},{"from":"bt","to":"esc"},{"from":"esc","to":"e2"}]}"#,
    );
    let (_, tasks) = start(&rig, "boundary");
    approve(&rig, &tasks[0], "2");
    let later = chrono::Utc::now() + chrono::Duration::hours(2);
    assert!(rig.engine.resume_due_timers(later).unwrap().is_empty());
}

// ============================================================
// Sequential multi-instance
// ============================================================

#[test]
fn sequential_multi_instance_runs_approvers_one_by_one() {
    let rig = rig();
    deploy(
        &rig,
        "seq",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2},{"type":"USER","id":3}],"sequential":true},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    let (inst_id, tasks) = start(&rig, "seq");
    assert_eq!(tasks.len(), 1);
    approve(&rig, &tasks[0], "2");
    let next = rig.engine.list_pending_tasks(TENANT, "3").unwrap();
    assert_eq!(next.len(), 1);
    approve(&rig, &next[0].id, "3");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

// ============================================================
// Delegation
// ============================================================

struct Delegating;
impl IdentityProvider for Delegating {
    fn resolve_approvers(&self, _req: &ResolveRequest) -> rushwind_flow::Result<Vec<String>> {
        Ok(vec!["leader".into()])
    }
    fn resolve_delegate(&self, _t: &str, uid: &str) -> rushwind_flow::Result<String> {
        Ok(if uid == "leader" {
            "backup".into()
        } else {
            uid.into()
        })
    }
    fn resolve_groups_for_user(&self, _t: &str, _u: &str) -> rushwind_flow::Result<Vec<String>> {
        Ok(vec!["grp".into()])
    }
}

#[test]
fn delegation_redirects_the_task() {
    let store = Arc::new(MemoryStore::new());
    let engine = Engine::builder(store)
        .importer(Arc::new(WindJsonImporter))
        .identity(Arc::new(Delegating))
        .build();
    engine
        .deploy(DeployRequest {
            tenant_id: TENANT.into(),
            key: "deleg".into(),
            format: "wind-json-v2".into(),
            data: br#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"LEADER"}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#
                .to_vec(),
            ..DeployRequest::default()
        })
        .unwrap();
    let (_, tasks) = engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "deleg".into(),
            starter_id: "1".into(),
            ..StartRequest::default()
        })
        .unwrap();
    let t = engine.list_instance_tasks(&tasks[0].clone()).unwrap();
    let _ = t;
    let inst = engine
        .list_instances_by_status(TENANT, InstanceStatus::Running)
        .unwrap();
    let task = engine.list_instance_tasks(&inst[0].id).unwrap();
    assert_eq!(task[0].assignee, "backup");
}

#[test]
fn dynamic_approver_without_identity_fails_closed() {
    let rig = rig();
    deploy(
        &rig,
        "dyn",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"ROLE","value":"mgr"}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    let err = rig
        .engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "dyn".into(),
            starter_id: "1".into(),
            ..StartRequest::default()
        })
        .unwrap_err();
    assert!(matches!(err, FlowError::NotConfigured(_)));
}

// ============================================================
// Candidate groups
// ============================================================

#[test]
fn candidate_task_is_claimed_and_unclaimed() {
    let store = Arc::new(MemoryStore::new());
    let engine = Engine::builder(store)
        .importer(Arc::new(WindJsonImporter))
        .identity(Arc::new(Delegating))
        .build();
    engine
        .deploy(DeployRequest {
            tenant_id: TENANT.into(),
            key: "grp".into(),
            format: "wind-json-v2".into(),
            data: br#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"GROUP","code":"grp"}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#
                .to_vec(),
            ..DeployRequest::default()
        })
        .unwrap();
    let (_, tasks) = engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "grp".into(),
            starter_id: "1".into(),
            ..StartRequest::default()
        })
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert!(engine.claim_task(&tasks[0], "9").is_ok());
    assert!(engine.unclaim_task(&tasks[0], "9").is_ok());
    assert!(engine.claim_task(&tasks[0], "9").is_ok());
}

// ============================================================
// Withdraw / abort / return / forward
// ============================================================

#[test]
fn starter_withdraws() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (inst_id, _) = start(&rig, "linear");
    rig.engine.withdraw(&inst_id, "1").unwrap();
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Withdrawn
    );
}

#[test]
fn non_starter_cannot_withdraw() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (inst_id, _) = start(&rig, "linear");
    assert!(matches!(
        rig.engine.withdraw(&inst_id, "someone").unwrap_err(),
        FlowError::Forbidden(_)
    ));
}

#[test]
fn forward_moves_the_task() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (_, tasks) = start(&rig, "linear");
    rig.engine.forward_task(&tasks[0], "2", "3").unwrap();
    assert_eq!(rig.engine.list_pending_tasks(TENANT, "3").unwrap().len(), 1);
}

#[test]
fn return_to_rewinds_to_an_ancestor() {
    let rig = rig();
    deploy(
        &rig,
        "two",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":2}]},
  {"id":"t2","type":"TASK","approvers":[{"type":"USER","id":3}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"t2"},{"from":"t2","to":"e"}]}"#,
    );
    let (_, tasks) = start(&rig, "two");
    approve(&rig, &tasks[0], "2");
    let second = rig.engine.list_pending_tasks(TENANT, "3").unwrap();
    rig.engine
        .return_to(&second[0].id, "3", "t1", "redo")
        .unwrap();
    assert_eq!(rig.engine.list_pending_tasks(TENANT, "2").unwrap().len(), 1);
}

// ============================================================
// Subprocesses and error boundaries
// ============================================================

#[test]
fn subprocess_approval_resumes_the_parent() {
    let rig = rig();
    deploy(
        &rig,
        "child",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":7}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    deploy(
        &rig,
        "parent",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"c","type":"CALL_ACTIVITY","subprocess_definition":"child"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"c"},{"from":"c","to":"e"}]}"#,
    );
    let (inst_id, _) = start(&rig, "parent");
    let child = rig.engine.list_pending_tasks(TENANT, "7").unwrap();
    approve(&rig, &child[0].id, "7");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

#[test]
fn subprocess_rejection_rejects_the_parent() {
    let rig = rig();
    deploy(
        &rig,
        "child",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","approvers":[{"type":"USER","id":7}]},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    deploy(
        &rig,
        "parent",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"c","type":"CALL_ACTIVITY","subprocess_definition":"child"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"c"},{"from":"c","to":"e"}]}"#,
    );
    let (inst_id, _) = start(&rig, "parent");
    let child = rig.engine.list_pending_tasks(TENANT, "7").unwrap();
    reject(&rig, &child[0].id, "7");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Rejected
    );
}

#[test]
fn error_boundary_catches_the_subprocess_error() {
    let rig = rig();
    deploy(
        &rig,
        "child",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"x","type":"ERROR_END","errorCode":"NOPE"}],
  "edges":[{"from":"s","to":"x"}]}"#,
    );
    deploy(
        &rig,
        "parent",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"c","type":"CALL_ACTIVITY","subprocess_definition":"child"},
  {"id":"be","type":"BOUNDARY","attachedTo":"c","errorCode":"*"},
  {"id":"fix","type":"TASK","approvers":[{"type":"USER","id":8}]},
  {"id":"e","type":"END"},
  {"id":"e2","type":"END"}],
  "edges":[{"from":"s","to":"c"},{"from":"c","to":"e"},{"from":"be","to":"fix"},{"from":"fix","to":"e2"}]}"#,
    );
    let (inst_id, _) = start(&rig, "parent");
    let fix = rig.engine.list_pending_tasks(TENANT, "8").unwrap();
    assert_eq!(fix.len(), 1);
    approve(&rig, &fix[0].id, "8");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
}

// ============================================================
// Messages and history
// ============================================================

#[test]
fn message_releases_a_waiting_token() {
    let rig = rig();
    deploy(
        &rig,
        "msg",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"m","type":"MESSAGE","message":"go"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"m"},{"from":"m","to":"e"}]}"#,
    );
    let (inst_id, _) = start(&rig, "msg");
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Running
    );
    assert!(rig
        .engine
        .send_message(&inst_id, "go", &Vars::new())
        .unwrap());
    assert_eq!(
        rig.engine.get_instance(&inst_id).unwrap().status,
        InstanceStatus::Approved
    );
    assert!(!rig
        .engine
        .send_message(&inst_id, "go", &Vars::new())
        .unwrap());
}

#[test]
fn history_records_the_lifecycle() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    let (inst_id, tasks) = start(&rig, "linear");
    approve(&rig, &tasks[0], "2");
    let history = rig.engine.list_history(&inst_id).unwrap();
    let kinds: Vec<_> = history.iter().map(|h| h.kind.as_str()).collect();
    assert!(kinds.contains(&"process.started"));
    assert!(kinds.contains(&"task.created"));
    assert!(kinds.contains(&"task.completed"));
    assert!(kinds.contains(&"process.ended"));
}

#[test]
fn listeners_receive_events() {
    let store = Arc::new(MemoryStore::new());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let engine = Engine::builder(store)
        .importer(Arc::new(WindJsonImporter))
        .listener(Arc::new(move |ev: &rushwind_flow::Event| {
            sink.lock().unwrap().push(ev.kind.as_str().to_owned());
        }))
        .build();
    engine
        .deploy(DeployRequest {
            tenant_id: TENANT.into(),
            key: "linear".into(),
            format: "wind-json-v2".into(),
            data: LINEAR.as_bytes().to_vec(),
            ..DeployRequest::default()
        })
        .unwrap();
    let (_, tasks) = engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "linear".into(),
            starter_id: "1".into(),
            ..StartRequest::default()
        })
        .unwrap();
    engine
        .complete_task(CompleteTaskRequest {
            task_id: tasks[0].clone(),
            actor_id: "2".into(),
            outcome: Some(Outcome::Approve),
            ..CompleteTaskRequest::default()
        })
        .unwrap();
    let seen = seen.lock().unwrap();
    // `process.started` is history-only upstream; listeners see the rest.
    assert!(seen.contains(&"task.created".to_owned()));
    assert!(seen.contains(&"process.ended".to_owned()));
}

// ============================================================
// Validation and fail-closed
// ============================================================

#[test]
fn deploying_an_unreachable_end_fails() {
    let rig = rig();
    let err = rig
        .engine
        .deploy(DeployRequest {
            tenant_id: TENANT.into(),
            key: "bad".into(),
            format: "wind-json-v2".into(),
            data: br#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"e","type":"END"},
  {"id":"orphan","type":"END"}],
  "edges":[{"from":"s","to":"e"}]}"#
                .to_vec(),
            ..DeployRequest::default()
        })
        .unwrap_err();
    assert!(matches!(err, FlowError::InvalidDefinition(_)));
}

#[test]
fn deploy_mints_increasing_versions() {
    let rig = rig();
    deploy(&rig, "linear", LINEAR);
    deploy(&rig, "linear", LINEAR);
    let def = rig.engine.get_definition(TENANT, "linear", 0).unwrap();
    assert_eq!(def.version, 2);
}

#[test]
fn collection_resolving_empty_fails_closed() {
    let rig = rig();
    deploy(
        &rig,
        "coll",
        r#"{"version":2,"nodes":[
  {"id":"s","type":"START"},
  {"id":"t1","type":"TASK","collection":"users"},
  {"id":"e","type":"END"}],
  "edges":[{"from":"s","to":"t1"},{"from":"t1","to":"e"}]}"#,
    );
    let err = rig
        .engine
        .start(StartRequest {
            tenant_id: TENANT.into(),
            key: "coll".into(),
            starter_id: "1".into(),
            variables: Vars::from([("users".to_owned(), serde_json::json!([]))]),
            ..StartRequest::default()
        })
        .unwrap_err();
    assert!(matches!(err, FlowError::Expression(_)));
}

#[test]
fn helper_approval_spec_defaults() {
    assert!(!ApprovalSpec::default().sequential);
    assert_eq!(ApprovalSpec::default().strategy, Strategy::All);
    assert_eq!(ApprovalSpec::default().reject_mode, RejectMode::Terminate);
    let _ = NodeType::UserTask;
    let _ = ApproverKind::User;
    let _ = ApproverRule {
        kind: ApproverKind::User,
        value: "x".into(),
    };
    let _ = ApproverSpec::default();
    let _ = TokenStatus::Running;
}
