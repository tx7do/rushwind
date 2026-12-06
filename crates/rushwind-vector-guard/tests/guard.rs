//! The guard's own pins: what it refuses, and what it must not touch.

use std::sync::Arc;

use rushwind_vector::{Payload, PayloadValue, VectorError, VectorIndex, VectorQuery};
use rushwind_vector_guard::Guard;
use rushwind_vector_memory::MemoryVectorIndex;

fn guarded() -> Guard {
    Guard::new(Arc::new(MemoryVectorIndex::new()))
}

fn query(field: &str, vector: Vec<f32>) -> VectorQuery {
    VectorQuery::new(field, vector, 1)
}

#[tokio::test]
async fn the_first_upsert_fixes_the_dimension() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits the first");
    assert_eq!(guard.dimension("docs", "embedding"), Some(2));
}

#[tokio::test]
async fn a_wider_vector_is_refused_as_a_dimension_mismatch() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits the first");
    assert!(matches!(
        guard
            .upsert("docs", "b", "embedding", &[1.0, 2.0, 3.0])
            .await,
        Err(VectorError::DimensionMismatch {
            expected: 2,
            got: 3
        })
    ));
}

#[tokio::test]
async fn a_narrower_vector_is_refused_too() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0, 3.0])
        .await
        .expect("admits the first");
    assert!(matches!(
        guard.upsert("docs", "b", "embedding", &[1.0]).await,
        Err(VectorError::DimensionMismatch {
            expected: 3,
            got: 1
        })
    ));
}

#[tokio::test]
async fn dimensions_are_per_collection_and_field() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits");
    guard
        .upsert("other", "a", "embedding", &[1.0, 2.0, 3.0])
        .await
        .expect("a separate collection has its own dimension");
    guard
        .upsert("docs", "a", "caption", &[1.0, 2.0, 3.0, 4.0])
        .await
        .expect("a separate field has its own dimension");
}

#[tokio::test]
async fn a_payload_upsert_is_checked_the_same_way() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits the first");
    let mut payload = Payload::new();
    payload.insert("kind".to_string(), PayloadValue::Text("note".to_string()));
    assert!(matches!(
        guard
            .upsert_with_payload("docs", "b", "embedding", &[1.0, 2.0, 3.0], &payload)
            .await,
        Err(VectorError::DimensionMismatch { .. })
    ));
}

#[tokio::test]
async fn an_empty_vector_is_refused() {
    let guard = guarded();
    let err = guard
        .upsert("docs", "a", "embedding", &[])
        .await
        .expect_err("refuses");
    assert!(matches!(err, VectorError::InvalidQuery(msg) if msg.contains("empty")));
}

#[tokio::test]
async fn a_non_finite_coordinate_is_refused() {
    let guard = guarded();
    let err = guard
        .upsert("docs", "a", "embedding", &[1.0, f32::NAN])
        .await
        .expect_err("refuses");
    assert!(matches!(err, VectorError::InvalidQuery(msg) if msg.contains("coordinate 1")));

    let err = guard
        .upsert("docs", "a", "embedding", &[f32::INFINITY])
        .await
        .expect_err("refuses");
    assert!(matches!(err, VectorError::InvalidQuery(_)));
}

#[tokio::test]
async fn a_zero_top_k_is_refused() {
    let guard = guarded();
    let mut query = query("embedding", vec![1.0, 2.0]);
    query.top_k = 0;
    let err = guard.search("docs", &query).await.expect_err("refuses");
    assert!(matches!(err, VectorError::InvalidQuery(msg) if msg.contains("top_k")));
}

#[tokio::test]
async fn a_query_fixes_the_dimension_as_an_upsert_would() {
    let guard = guarded();
    guard
        .search("docs", &query("embedding", vec![1.0, 2.0, 3.0]))
        .await
        .expect("a search on an empty collection is fine");
    assert_eq!(guard.dimension("docs", "embedding"), Some(3));
    assert!(matches!(
        guard.upsert("docs", "a", "embedding", &[1.0]).await,
        Err(VectorError::DimensionMismatch {
            expected: 3,
            got: 1
        })
    ));
}

#[tokio::test]
async fn a_query_of_the_wrong_width_is_refused() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits");
    assert!(matches!(
        guard.search("docs", &query("embedding", vec![1.0])).await,
        Err(VectorError::DimensionMismatch {
            expected: 2,
            got: 1
        })
    ));
}

#[tokio::test]
async fn a_refused_call_does_not_reach_the_engine() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits");
    // Refused locally, so nothing is stored under `b`.
    let _ = guard
        .upsert("docs", "b", "embedding", &[1.0, 2.0, 3.0])
        .await;
    let found = guard
        .search("docs", &query("embedding", vec![1.0, 2.0]))
        .await
        .expect("searches");
    assert_eq!(found.total, 1);
}

#[tokio::test]
async fn delete_and_close_forward() {
    let guard = guarded();
    guard
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("admits");
    guard.delete("docs", "a").await.expect("forwards");
    assert_eq!(
        guard
            .search("docs", &query("embedding", vec![1.0, 2.0]))
            .await
            .expect("searches")
            .total,
        0
    );
    guard.close().await.expect("forwards");
}

#[tokio::test]
async fn the_inner_engine_stays_reachable() {
    let guard = guarded();
    assert!(Arc::strong_count(guard.inner()) >= 1);
}
