//! A token-based approval-flow engine.
//!
//! Definitions are graphs of nodes and edges imported from `wind-json-v2` (or
//! BPMN XML, see [`bpmn`]). A run creates an [`Instance`]; tokens walk the
//! graph and block at user tasks, timers, messages and subprocesses. Every
//! state change is persisted, so a crash resumes from the last write.
//!
//! The core has no I/O: persistence, identity, expressions, scripts and logging
//! all arrive through [`spi`] traits.
//!
//! ```
//! use rushwind_flow::{Engine, MemoryStore, WindJsonImporter};
//! use std::sync::Arc;
//!
//! let store = Arc::new(MemoryStore::new());
//! let engine = Engine::builder(store.clone())
//!     .importer(Arc::new(WindJsonImporter))
//!     .build();
//! # let _ = engine;
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs)]
#![deny(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

pub mod bpmn;
mod engine;
pub mod error;
pub mod importer;
pub mod memory;
pub mod model;
pub mod runtime;
pub mod simple_expr;
pub mod spi;
pub mod validate;
mod walker;
pub mod windjson;

pub use engine::{
    default_detector, CompleteTaskRequest, DeployRequest, Engine, EngineBuilder, StartRequest, SYSTEM_ACTOR,
    SYSTEM_ACTOR_SUBPROCESS, SYSTEM_ACTOR_SYSTEM,
};
pub use error::{FlowError, Result};
pub use memory::MemoryStore;
pub use model::{
    ApprovalSpec, ApproverKind, ApproverRule, ApproverSpec, Definition, Edge, Node, NodeType, RejectMode,
    ScriptSpec, Strategy, TimerAction, TimerSpec,
};
pub use runtime::{
    Event, EventType, HistoryEvent, Instance, InstanceStatus, Listener, Outcome, Task, TaskStatus, Token,
    TokenStatus, Vars,
};
pub use spi::{
    DefinitionStore, ExpressionEvaluator, HistoryStore, IdentityProvider, InstanceStore, ListenerSlot, Logger,
    ResolveRequest, ScriptRunner, Store, TaskStore, TokenStore,
};
pub use bpmn::{BpmnExporter, BpmnImporter};
pub use validate::validate_definition;
pub use windjson::WindJsonImporter;
