//! In-memory reference engine for the RushWind vector contract.
//!
//! Brute-force top-k over upserted vectors — the semantic baseline the
//! external engine adapters (qdrant/milvus/weaviate-class systems, the
//! vector-capable faces of the storage engines) are judged against.
//! Every operation completes synchronously behind the contract's
//! future face; nothing here ever yields.
//!
//! Dimension discipline matches the contract: the first vector
//! upserted into a `(collection, field)` fixes its dimension, and
//! later upserts or queries that disagree refuse with
//! [`VectorError::DimensionMismatch`].

#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::collections::HashMap;
use std::future::ready;
use std::sync::Mutex;

use rushwind_vector::{
    score, BoxFuture, Hit, Payload, PayloadFilter, PayloadValue, SearchResult, VectorError,
    VectorIndex, VectorQuery,
};

/// One collection's fields: field → id → vector.
type Fields = HashMap<String, HashMap<String, Vec<f32>>>;

/// The in-memory vector index.
///
/// Construct with [`MemoryVectorIndex::new`]; share it by `Arc`.
#[derive(Debug, Default)]
pub struct MemoryVectorIndex {
    /// collection → field → id → vector.
    collections: Mutex<HashMap<String, Fields>>,
    /// collection → id → payload (id-scoped, not field-scoped).
    payloads: Mutex<HashMap<String, HashMap<String, Payload>>>,
}

/// The in-memory engine's settings — none today; the type exists so
/// the settings wire stays parseable.
#[derive(Debug, Default, serde::Deserialize)]
struct MemoryVectorSettings {}

impl MemoryVectorIndex {
    /// An empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Constructs from the bootstrap factory's settings wire shape:
    /// the in-memory engine has no knobs — `{}` (unknown fields are
    /// ignored, matching serde's default).
    pub fn from_settings(settings: serde_json::Value) -> Result<Self, VectorError> {
        let _settings: MemoryVectorSettings = serde_json::from_value(settings)
            .map_err(|e| VectorError::Failed(format!("settings parse: {e}")))?;
        Ok(Self::new())
    }

    /// Reads the fixed dimension of `field` — the length of any stored
    /// vector, `None` when the field holds nothing yet.
    fn dimension_of(fields: &Fields, field: &str) -> Option<usize> {
        fields
            .get(field)
            .and_then(|ids| ids.values().next())
            .map(Vec::len)
    }
}

impl VectorIndex for MemoryVectorIndex {
    fn upsert<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
        field: &'a str,
        vector: &'a [f32],
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        Box::pin(ready(self.upsert_now(collection, id, field, vector)))
    }

    fn upsert_with_payload<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
        field: &'a str,
        vector: &'a [f32],
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        let result = self.upsert_now(collection, id, field, vector);
        if result.is_ok() {
            self.payloads
                .lock()
                .expect("payload lock poisoned")
                .entry(collection.to_string())
                .or_default()
                .insert(id.to_string(), payload.clone());
        }
        Box::pin(ready(result))
    }

    fn search<'a>(
        &'a self,
        collection: &'a str,
        query: &'a VectorQuery,
    ) -> BoxFuture<'a, Result<SearchResult, VectorError>> {
        Box::pin(ready(self.search_now(collection, query)))
    }

    fn delete<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        Box::pin(ready(self.delete_now(collection, id)))
    }

    fn close(&self) -> BoxFuture<'_, Result<(), VectorError>> {
        self.collections
            .lock()
            .expect("index lock poisoned")
            .clear();
        self.payloads.lock().expect("payload lock poisoned").clear();
        Box::pin(ready(Ok(())))
    }
}

impl MemoryVectorIndex {
    /// The synchronous upsert the future face completes immediately.
    fn upsert_now(
        &self,
        collection: &str,
        id: &str,
        field: &str,
        vector: &[f32],
    ) -> Result<(), VectorError> {
        if vector.is_empty() {
            return Err(VectorError::InvalidQuery(
                "upserted vector is empty".to_string(),
            ));
        }
        let mut collections = self.collections.lock().expect("index lock poisoned");
        let fields = collections.entry(collection.to_string()).or_default();
        if let Some(expected) = Self::dimension_of(fields, field) {
            if expected != vector.len() {
                return Err(VectorError::DimensionMismatch {
                    expected,
                    got: vector.len(),
                });
            }
        }
        fields
            .entry(field.to_string())
            .or_default()
            .insert(id.to_string(), vector.to_vec());
        Ok(())
    }

    /// The synchronous search the future face completes immediately.
    fn search_now(
        &self,
        collection: &str,
        query: &VectorQuery,
    ) -> Result<SearchResult, VectorError> {
        query.validate()?;
        let collections = self.collections.lock().expect("index lock poisoned");
        let Some(fields) = collections.get(collection) else {
            return Ok(SearchResult::default());
        };
        let Some(ids) = fields.get(&query.field) else {
            return Ok(SearchResult::default());
        };
        if let Some(expected) = ids.values().next().map(Vec::len) {
            if expected != query.vector.len() {
                return Err(VectorError::DimensionMismatch {
                    expected,
                    got: query.vector.len(),
                });
            }
        }
        let payloads = self.payloads.lock().expect("payload lock poisoned");
        let empty = HashMap::new();
        let payloads = payloads.get(collection).unwrap_or(&empty);
        let mut scored: Vec<(f32, String, Vec<f32>)> = ids
            .iter()
            .filter(|(id, _)| match &query.filter {
                None => true,
                Some(filter) => {
                    let payload = payloads.get(*id);
                    filter_holds(filter, payload)
                }
            })
            .map(|(id, vector)| {
                (
                    score(query.metric, &query.vector, vector),
                    id.clone(),
                    vector.clone(),
                )
            })
            .collect();
        // Score descending; id ascending breaks ties deterministically.
        scored.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.1.cmp(&b.1))
        });
        scored.truncate(query.top_k);
        let hits = scored
            .into_iter()
            .map(|(s, id, vector)| Hit {
                id,
                score: s,
                vector,
            })
            .collect::<Vec<_>>();
        Ok(SearchResult {
            total: hits.len(),
            hits,
        })
    }

    /// The synchronous delete the future face completes immediately.
    fn delete_now(&self, collection: &str, id: &str) -> Result<(), VectorError> {
        let mut collections = self.collections.lock().expect("index lock poisoned");
        if let Some(fields) = collections.get_mut(collection) {
            for ids in fields.values_mut() {
                ids.remove(id);
            }
        }
        drop(collections);
        if let Some(payloads) = self
            .payloads
            .lock()
            .expect("payload lock poisoned")
            .get_mut(collection)
        {
            payloads.remove(id);
        }
        Ok(())
    }
}

/// Whether a payload satisfies the filter. An absent payload (or an
/// absent key) satisfies only a negated leaf, matching the contract's
/// "absent keys never satisfy a positive leaf".
fn filter_holds(filter: &PayloadFilter, payload: Option<&Payload>) -> bool {
    match filter {
        PayloadFilter::Eq { key, value } => payload.and_then(|p| p.get(key)) == Some(value),
        PayloadFilter::In { key, values } => payload
            .and_then(|p| p.get(key))
            .is_some_and(|found| values.contains(found)),
        PayloadFilter::Range { key, low, high } => {
            let Some(found) = payload.and_then(|p| p.get(key)) else {
                return false;
            };
            let above = match low {
                None => true,
                Some(low) => compare(found, low).is_some_and(|o| o.is_ge()),
            };
            let below = match high {
                None => true,
                Some(high) => compare(found, high).is_some_and(|o| o.is_le()),
            };
            above && below
        }
        PayloadFilter::Exists { key } => payload.is_some_and(|p| p.contains_key(key)),
        PayloadFilter::All(children) => children.iter().all(|c| filter_holds(c, payload)),
        PayloadFilter::Any(children) => children.iter().any(|c| filter_holds(c, payload)),
        PayloadFilter::Not(child) => !filter_holds(child, payload),
    }
}

/// Orders two payload values; unlike kinds have no order (`None`), so
/// a mixed range leaf never holds.
fn compare(left: &PayloadValue, right: &PayloadValue) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (PayloadValue::Text(a), PayloadValue::Text(b)) => Some(a.cmp(b)),
        (PayloadValue::Number(a), PayloadValue::Number(b)) => a.partial_cmp(b),
        (PayloadValue::Bool(a), PayloadValue::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rushwind_vector::DistanceMetric;

    /// A two-vector ranking under all three metrics: the aligned vector
    /// outranks the orthogonal one, scores descend.
    #[tokio::test]
    async fn aligned_outranks_orthogonal() {
        let index = MemoryVectorIndex::new();
        index
            .upsert("docs", "a", "embedding", &[1.0, 0.0])
            .await
            .expect("upsert");
        index
            .upsert("docs", "b", "embedding", &[0.0, 1.0])
            .await
            .expect("upsert");

        for metric in [
            DistanceMetric::Cosine,
            DistanceMetric::Euclidean,
            DistanceMetric::Dot,
        ] {
            let query = VectorQuery::new("embedding", vec![1.0, 0.0], 2).with_metric(metric);
            let result = index.search("docs", &query).await.expect("search");
            assert_eq!(result.hits.len(), 2, "{metric:?}");
            assert_eq!(result.hits[0].id, "a", "{metric:?}");
            assert_eq!(result.hits[1].id, "b", "{metric:?}");
            assert!(result.hits[0].score > result.hits[1].score, "{metric:?}");
            assert_eq!(result.total, 2);
        }
    }

    /// Upsert replaces: the same id re-upserted moves.
    #[tokio::test]
    async fn upsert_replaces() {
        let index = MemoryVectorIndex::new();
        index
            .upsert("docs", "a", "v", &[1.0, 0.0])
            .await
            .expect("upsert");
        index
            .upsert("docs", "a", "v", &[0.0, 1.0])
            .await
            .expect("replace");
        let query = VectorQuery::new("v", vec![0.0, 1.0], 1);
        let result = index.search("docs", &query).await.expect("search");
        assert_eq!(result.hits.len(), 1);
        assert_eq!(result.hits[0].id, "a");
    }

    fn payload(pairs: &[(&str, PayloadValue)]) -> Payload {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    /// Three points, the first two sharing a tenant, the third
    /// closest to the query — so a filter must beat raw distance.
    async fn seeded() -> MemoryVectorIndex {
        let index = MemoryVectorIndex::new();
        index
            .upsert_with_payload(
                "docs",
                "far-a",
                "v",
                &[1.0, 0.0],
                &payload(&[("tenant", PayloadValue::Text("a".into()))]),
            )
            .await
            .expect("upsert");
        index
            .upsert_with_payload(
                "docs",
                "far-b",
                "v",
                &[0.9, 0.1],
                &payload(&[
                    ("tenant", PayloadValue::Text("a".into())),
                    ("year", PayloadValue::Number(2020.0)),
                ]),
            )
            .await
            .expect("upsert");
        index
            .upsert_with_payload(
                "docs",
                "near",
                "v",
                &[0.0, 1.0],
                &payload(&[("tenant", PayloadValue::Text("b".into()))]),
            )
            .await
            .expect("upsert");
        index
    }

    #[tokio::test]
    async fn the_filter_narrows_before_the_top_k_truncation() {
        let index = seeded().await;
        let query = VectorQuery::new("v", vec![0.0, 1.0], 2).with_filter(PayloadFilter::Eq {
            key: "tenant".into(),
            value: PayloadValue::Text("a".into()),
        });
        let result = index.search("docs", &query).await.expect("search");
        let ids: Vec<&str> = result.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids, ["far-b", "far-a"], "the near tenant-b point is gone");
    }

    #[tokio::test]
    async fn the_combinators_and_ranges_hold() {
        let index = seeded().await;
        let by_year =
            VectorQuery::new("v", vec![1.0, 0.0], 5).with_filter(PayloadFilter::All(vec![
                PayloadFilter::Range {
                    key: "year".into(),
                    low: Some(PayloadValue::Number(2019.0)),
                    high: None,
                },
                PayloadFilter::Not(Box::new(PayloadFilter::Eq {
                    key: "tenant".into(),
                    value: PayloadValue::Text("b".into()),
                })),
            ]));
        let result = index.search("docs", &by_year).await.expect("search");
        let ids: Vec<&str> = result.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids, ["far-b"], "only the 2020 tenant-a point");

        let either =
            VectorQuery::new("v", vec![1.0, 0.0], 5).with_filter(PayloadFilter::Any(vec![
                PayloadFilter::In {
                    key: "tenant".into(),
                    values: vec![PayloadValue::Text("b".into())],
                },
                PayloadFilter::Exists { key: "year".into() },
            ]));
        let result = index.search("docs", &either).await.expect("search");
        assert_eq!(result.hits.len(), 2);
    }

    #[tokio::test]
    async fn an_absent_key_only_satisfies_a_negation() {
        let index = seeded().await;
        // No point carries "lang"; the positive leaf matches nothing.
        let positive = VectorQuery::new("v", vec![1.0, 0.0], 5).with_filter(PayloadFilter::Eq {
            key: "lang".into(),
            value: PayloadValue::Text("rust".into()),
        });
        assert!(index
            .search("docs", &positive)
            .await
            .expect("search")
            .hits
            .is_empty());

        // Negated, the same absent key matches every point.
        let negated = VectorQuery::new("v", vec![1.0, 0.0], 5).with_filter(PayloadFilter::Not(
            Box::new(PayloadFilter::Eq {
                key: "lang".into(),
                value: PayloadValue::Text("rust".into()),
            }),
        ));
        assert_eq!(
            index
                .search("docs", &negated)
                .await
                .expect("search")
                .hits
                .len(),
            3
        );
    }

    #[tokio::test]
    async fn delete_and_close_drop_the_payload() {
        let index = seeded().await;
        index.delete("docs", "far-a").await.expect("delete");
        let query = VectorQuery::new("v", vec![1.0, 0.0], 5).with_filter(PayloadFilter::Exists {
            key: "tenant".into(),
        });
        let result = index.search("docs", &query).await.expect("search");
        assert!(!result.hits.iter().any(|h| h.id == "far-a"));

        index.close().await.expect("close");
        let result = index.search("docs", &query).await.expect("search");
        assert!(result.hits.is_empty());
    }
}
