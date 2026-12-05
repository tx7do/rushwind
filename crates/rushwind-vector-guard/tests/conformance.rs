//! The vector contract conformance suite, run through the validating
//! decorator: a guard must not change any answer the engine gives.

use std::sync::Arc;

use rushwind_vector::VectorIndex;
use rushwind_vector_guard::Guard;
use rushwind_vector_memory::MemoryVectorIndex;

async fn index() -> Arc<dyn VectorIndex> {
    Arc::new(Guard::new(Arc::new(MemoryVectorIndex::new())))
}

rushwind_testkit::rushwind_vector_conformance_suite!(crate::index);
