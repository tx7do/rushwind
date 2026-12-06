//! The hierarchy face against a stub Elasticsearch: the request shape
//! and the traversal contract (breadth-first order, depth cap, cycle
//! rejection, scope) pinned without a live cluster.

use std::sync::Arc;

use rushwind_storage::{
    ColumnKind, DataRange, QueryCtx, Record, Repository, Schema, StorageError, Value, Viewer,
};
use rushwind_storage_elasticsearch::ElasticRepo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// `(id, parent_id)` rows the stub serves.
type Rows = Arc<Vec<(i64, Option<i64>)>>;

fn schema() -> Schema {
    Schema::builder("widgets", "id")
        .column("name", ColumnKind::Text)
        .column("parent_id", ColumnKind::Int)
        .column(Viewer::OWNER_COLUMN, ColumnKind::Int)
        .build()
        .expect("schema")
}

fn ctx() -> QueryCtx {
    QueryCtx::new(Viewer {
        range: DataRange::All,
        ..Viewer::default()
    })
}

/// Serves `POST /_search`: reads the `term` on `parent_id` out of the
/// body and answers the matching rows in primary-key order.
async fn stub(rows: Rows) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let rows = rows.clone();
            tokio::spawn(async move {
                // Read until the declared body is complete: headers and
                // body may arrive in separate segments.
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let read = socket.read(&mut buf).await.unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..read]);
                    let text = String::from_utf8_lossy(&request).to_string();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let want = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if body.len() >= want {
                        break;
                    }
                }
                let request = String::from_utf8_lossy(&request).to_string();
                let body = request
                    .split("\r\n\r\n")
                    .nth(1)
                    .unwrap_or_default()
                    .to_string();
                let parent = serde_json::from_str::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|doc| {
                        doc.pointer("/query/bool/must/1/term/parent_id")
                            .and_then(serde_json::Value::as_i64)
                    });
                let hits: Vec<serde_json::Value> = rows
                    .iter()
                    .filter(|(_, p)| *p == parent)
                    .map(|(id, p)| {
                        serde_json::json!({
                            "_id": id.to_string(),
                            "_source": { "id": id, "parent_id": p, "name": format!("n{id}") },
                        })
                    })
                    .collect();
                let payload = serde_json::json!({ "hits": { "total": { "value": hits.len() }, "hits": hits } });
                let text = payload.to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    text.len(),
                    text
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

async fn repo(rows: Vec<(i64, Option<i64>)>) -> Arc<dyn Repository> {
    let base = stub(Arc::new(rows)).await;
    Arc::new(ElasticRepo::new(base, schema()))
}

fn keys(rows: &[(Record, u32)]) -> Vec<(i64, u32)> {
    rows.iter()
        .map(|(r, d)| (r.get("id").and_then(Value::as_i64).expect("id"), *d))
        .collect()
}

#[tokio::test]
async fn descendants_walk_breadth_first() {
    let repo = repo(vec![(1, None), (2, Some(1)), (3, Some(1)), (4, Some(2))]).await;
    let rows = repo
        .recursive_cte()
        .expect("the engine carries the face")
        .descendants(&ctx(), "parent_id", 1, None)
        .await
        .expect("descendants");
    assert_eq!(keys(&rows), vec![(2, 1), (3, 1), (4, 2)]);
}

#[tokio::test]
async fn the_depth_cap_truncates() {
    let repo = repo(vec![(1, None), (2, Some(1)), (3, Some(2))]).await;
    let rows = repo
        .recursive_cte()
        .expect("face")
        .descendants(&ctx(), "parent_id", 1, Some(1))
        .await
        .expect("descendants");
    assert_eq!(keys(&rows), vec![(2, 1)]);
}

#[tokio::test]
async fn a_parent_cycle_is_an_invalid_query() {
    let repo = repo(vec![(1, Some(2)), (2, Some(1))]).await;
    assert!(matches!(
        repo.recursive_cte()
            .expect("face")
            .descendants(&ctx(), "parent_id", 1, None)
            .await,
        Err(StorageError::InvalidQuery(_))
    ));
}
