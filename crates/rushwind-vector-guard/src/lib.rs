//! A validating decorator for the RushWind vector contract.
//!
//! Vector engines answer a malformed call in their own words, late and
//! over the wire: a wrong-length vector comes back as a server-side
//! dimension error (or, worse, as a silently padded one), a zero
//! `top_k` as an empty result, a NaN coordinate as a miss. [`Guard`]
//! wraps any [`VectorIndex`] and rejects those locally, before the
//! engine is touched:
//!
//! - a `(collection, field)` fixes its dimension on the first upsert or
//!   search and every later vector must match it, so a mixed-dimension
//!   collection fails at the call that broke it rather than at a later
//!   search;
//! - vectors must be non-empty and every coordinate finite;
//! - queries must have a non-zero `top_k`.
//!
//! A violation answers [`VectorError::DimensionMismatch`] or
//! [`VectorError::InvalidQuery`] — the contract's own malformed-call
//! variants — so callers need no new error handling. Everything else
//! forwards untouched, and the decorator holds no state the engine does
//! not also hold: the dimension memory is per `Guard` instance, so one
//! `Guard` per deployment, not one per call.
//!
//! ```
//! # use std::sync::Arc;
//! # use rushwind_vector::{VectorIndex, VectorQuery, DistanceMetric};
//! # use rushwind_vector_guard::Guard;
//! # async fn run(engine: Arc<dyn VectorIndex>) -> Result<(), rushwind_vector::VectorError> {
//! let guarded = Guard::new(engine);
//! guarded.upsert("docs", "a", "embedding", &[1.0, 2.0]).await?;
//! // The field is two-dimensional now; a three-wide vector is refused.
//! assert!(guarded
//!     .upsert("docs", "b", "embedding", &[1.0, 2.0, 3.0])
//!     .await
//!     .is_err());
//! # Ok(())
//! # }
//! ```

#![deny(unsafe_code)]
#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use rushwind_vector::{
    BoxFuture, Payload, SearchResult, VectorError, VectorIndex, VectorQuery,
};

/// The dimension a `(collection, field)` pair already fixed.
type Dimensions = Mutex<HashMap<(String, String), usize>>;

/// A validating wrapper over another vector index.
pub struct Guard {
    inner: Arc<dyn VectorIndex>,
    dimensions: Dimensions,
}

impl Guard {
    /// Wraps `inner`.
    pub fn new(inner: Arc<dyn VectorIndex>) -> Self {
        Self {
            inner,
            dimensions: Mutex::new(HashMap::new()),
        }
    }

    /// The engine behind the guard.
    pub fn inner(&self) -> &Arc<dyn VectorIndex> {
        &self.inner
    }

    /// The dimension `(collection, field)` fixed, if any call has
    /// reached the engine for it yet.
    pub fn dimension(&self, collection: &str, field: &str) -> Option<usize> {
        self.dimensions
            .lock()
            .expect("vector guard dimension lock")
            .get(&(collection.to_string(), field.to_string()))
            .copied()
    }

    /// Checks `vector` and records its length as the pair's dimension.
    fn admit(&self, collection: &str, field: &str, vector: &[f32]) -> Result<(), VectorError> {
        if vector.is_empty() {
            return Err(VectorError::InvalidQuery(
                "the vector is empty".to_string(),
            ));
        }
        if let Some(index) = vector.iter().position(|value| !value.is_finite()) {
            return Err(VectorError::InvalidQuery(format!(
                "coordinate {index} is not finite"
            )));
        }
        let mut dimensions = self.dimensions.lock().expect("vector guard dimension lock");
        let expected = dimensions
            .entry((collection.to_string(), field.to_string()))
            .or_insert(vector.len());
        if *expected != vector.len() {
            return Err(VectorError::DimensionMismatch {
                expected: *expected,
                got: vector.len(),
            });
        }
        Ok(())
    }

    /// Checks `query` against the field's dimension and its own shape.
    fn admit_query(&self, collection: &str, query: &VectorQuery) -> Result<(), VectorError> {
        if query.top_k == 0 {
            return Err(VectorError::InvalidQuery("top_k is zero".to_string()));
        }
        self.admit(collection, &query.field, &query.vector)
    }
}

impl VectorIndex for Guard {
    fn upsert<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
        field: &'a str,
        vector: &'a [f32],
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        Box::pin(async move {
            self.admit(collection, field, vector)?;
            self.inner.upsert(collection, id, field, vector).await
        })
    }

    fn upsert_with_payload<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
        field: &'a str,
        vector: &'a [f32],
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        Box::pin(async move {
            self.admit(collection, field, vector)?;
            self.inner
                .upsert_with_payload(collection, id, field, vector, payload)
                .await
        })
    }

    fn search<'a>(
        &'a self,
        collection: &'a str,
        query: &'a VectorQuery,
    ) -> BoxFuture<'a, Result<SearchResult, VectorError>> {
        Box::pin(async move {
            self.admit_query(collection, query)?;
            self.inner.search(collection, query).await
        })
    }

    fn delete<'a>(
        &'a self,
        collection: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<(), VectorError>> {
        self.inner.delete(collection, id)
    }

    fn close(&self) -> BoxFuture<'_, Result<(), VectorError>> {
        self.inner.close()
    }
}
