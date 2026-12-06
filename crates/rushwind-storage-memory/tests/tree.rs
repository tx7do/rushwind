//! The in-memory recursive-CTE face: the tree fast path runs natively
//! here, so the ordering, depth cap, cycle detection and scope
//! enforcement are pinned directly.

use std::sync::Arc;

use rushwind_storage::{
    ColumnKind, DataRange, QueryCtx, Record, Repository, Schema, StorageError, Value, Viewer,
};

fn schema() -> Schema {
    Schema::builder("widgets", "id")
        .column("name", ColumnKind::Text)
        .column("parent_id", ColumnKind::Int)
        .column(Viewer::OWNER_COLUMN, ColumnKind::Int)
        .build()
        .expect("schema")
}

fn repo() -> Arc<dyn Repository> {
    Arc::new(rushwind_storage_memory::MemoryRepo::new(schema()).expect("repo"))
}

/// An unrestricted viewer: the tree walk itself is what is under
/// test here, not the scope.
fn ctx() -> QueryCtx {
    QueryCtx::new(Viewer {
        range: DataRange::All,
        ..Viewer::default()
    })
}

fn row(id: i64, parent: Option<i64>) -> Record {
    let mut record = Record::new();
    record.insert("id", Value::Int(id));
    record.insert("name", Value::Text(format!("n{id}")));
    record.insert("parent_id", parent.map(Value::Int).unwrap_or(Value::Null));
    record
}

/// Plants a fixed tree: 1 → {2, 3}, 2 → {4}, 4 → {5}.
async fn planted() -> Arc<dyn Repository> {
    let repo = repo();
    for (id, parent) in [
        (1, None),
        (2, Some(1)),
        (3, Some(1)),
        (4, Some(2)),
        (5, Some(4)),
    ] {
        repo.upsert(ctx(), row(id, parent)).await.expect("upsert");
    }
    repo
}

fn keys(rows: &[(Record, u32)]) -> Vec<(i64, u32)> {
    rows.iter()
        .map(|(r, d)| (r.get("id").and_then(Value::as_i64).expect("id"), *d))
        .collect()
}

#[tokio::test]
async fn descendants_come_out_breadth_first_in_key_order() {
    let repo = planted().await;
    let rows = repo
        .recursive_cte()
        .expect("the engine carries the face")
        .descendants(&ctx(), "parent_id", 1, None)
        .await
        .expect("descendants");
    assert_eq!(keys(&rows), vec![(2, 1), (3, 1), (4, 2), (5, 3)]);
}

#[tokio::test]
async fn the_depth_cap_truncates() {
    let repo = planted().await;
    let rows = repo
        .recursive_cte()
        .expect("face")
        .descendants(&ctx(), "parent_id", 1, Some(1))
        .await
        .expect("descendants");
    assert_eq!(keys(&rows), vec![(2, 1), (3, 1)]);
}

#[tokio::test]
async fn ancestors_run_root_first_and_skip_the_subject() {
    let repo = planted().await;
    let chain = repo
        .recursive_cte()
        .expect("face")
        .ancestors(&ctx(), "parent_id", 5)
        .await
        .expect("ancestors");
    let ids: Vec<i64> = chain
        .iter()
        .map(|r| r.get("id").and_then(Value::as_i64).expect("id"))
        .collect();
    assert_eq!(ids, vec![1, 2, 4]);
}

#[tokio::test]
async fn a_dangling_parent_ends_the_chain() {
    let repo = repo();
    repo.upsert(ctx(), row(1, Some(99))).await.expect("upsert");
    let chain = repo
        .recursive_cte()
        .expect("face")
        .ancestors(&ctx(), "parent_id", 1)
        .await
        .expect("ancestors");
    assert!(chain.is_empty());
}

#[tokio::test]
async fn a_parent_cycle_is_an_invalid_query() {
    let repo = repo();
    repo.upsert(ctx(), row(1, Some(2))).await.expect("upsert");
    repo.upsert(ctx(), row(2, Some(1))).await.expect("upsert");
    let cte = repo.recursive_cte().expect("face");
    assert!(matches!(
        cte.descendants(&ctx(), "parent_id", 1, None).await,
        Err(StorageError::InvalidQuery(_))
    ));
    assert!(matches!(
        cte.ancestors(&ctx(), "parent_id", 1).await,
        Err(StorageError::InvalidQuery(_))
    ));
}

#[tokio::test]
async fn out_of_scope_rows_are_skipped_but_the_walk_continues() {
    let repo = repo();
    // 2 belongs to owner 7 and is out of scope; its child 3 is in
    // scope and must still be reached through it.
    let mut hidden = row(2, Some(1));
    hidden.insert(Viewer::OWNER_COLUMN, Value::Int(7));
    repo.upsert(ctx(), row(1, None)).await.expect("upsert");
    repo.upsert(ctx(), hidden).await.expect("upsert");
    let mut visible_child = row(3, Some(2));
    visible_child.insert(Viewer::OWNER_COLUMN, Value::Int(1));
    repo.upsert(ctx(), visible_child).await.expect("upsert");

    // The viewer sees only its own rows (`SELF` scope on the owner
    // column).
    let viewer = Viewer {
        range: DataRange::Own,
        actor_id: Some(1),
        ..Viewer::default()
    };
    let scoped = QueryCtx::new(viewer);

    let rows = repo
        .recursive_cte()
        .expect("face")
        .descendants(&scoped, "parent_id", 1, None)
        .await
        .expect("descendants");
    assert_eq!(keys(&rows), vec![(3, 2)]);
}
