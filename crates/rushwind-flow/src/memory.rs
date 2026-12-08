//! An in-memory [`Store`], for tests and single-process hosts.
//!
//! Everything lives behind one `Mutex`, so the whole store is serialised — that
//! is enough for the engine's single-writer-per-instance contract. Durable
//! hosts implement [`Store`] over their own database instead.

use std::collections::BTreeMap;
use std::sync::Mutex;

use chrono::{DateTime, Utc};

use crate::error::{FlowError, Result};
use crate::runtime::{
    HistoryEvent, Instance, InstanceStatus, Task, TaskStatus, Token, TokenStatus,
};
use crate::spi::{DefinitionStore, HistoryStore, InstanceStore, Store, TaskStore, TokenStore};

#[derive(Debug, Default)]
struct Inner {
    definitions: BTreeMap<(String, String, i32), crate::model::Definition>,
    instances: BTreeMap<String, Instance>,
    tokens: BTreeMap<String, Token>,
    tasks: BTreeMap<String, Task>,
    history: Vec<HistoryEvent>,
}

/// An in-memory store. Cheap to clone by `Arc`, empty on [`MemoryStore::new`].
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: Mutex<Inner>,
}

impl MemoryStore {
    /// A new, empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Inner>> {
        self.inner
            .lock()
            .map_err(|_| FlowError::Store("memory store mutex poisoned".into()))
    }

    /// Every stored instance, oldest first. Handy in tests.
    ///
    /// # Errors
    ///
    /// A poisoned mutex.
    pub fn all_instances(&self) -> Result<Vec<Instance>> {
        Ok(self.lock()?.instances.values().cloned().collect())
    }
}

impl DefinitionStore for MemoryStore {
    fn save(&self, def: &crate::model::Definition) -> Result<()> {
        self.lock()?.definitions.insert(
            (def.tenant_id.clone(), def.key.clone(), def.version),
            def.clone(),
        );
        Ok(())
    }

    fn get(&self, tenant_id: &str, key: &str, version: i32) -> Result<crate::model::Definition> {
        let inner = self.lock()?;
        if version > 0 {
            return inner
                .definitions
                .get(&(tenant_id.to_owned(), key.to_owned(), version))
                .cloned()
                .ok_or_else(|| FlowError::NotFound(format!("definition {key} v{version}")));
        }
        inner
            .definitions
            .iter()
            .filter(|((t, k, _), _)| t == tenant_id && k == key)
            .max_by_key(|((_, _, v), _)| *v)
            .map(|(_, d)| d.clone())
            .ok_or_else(|| FlowError::NotFound(format!("definition {key}")))
    }

    fn max_version(&self, tenant_id: &str, key: &str) -> Result<i32> {
        Ok(self
            .lock()?
            .definitions
            .keys()
            .filter(|(t, k, _)| t == tenant_id && k == key)
            .map(|(_, _, v)| *v)
            .max()
            .unwrap_or(0))
    }

    fn list(&self, tenant_id: &str, key: &str) -> Result<Vec<crate::model::Definition>> {
        let mut out: Vec<_> = self
            .lock()?
            .definitions
            .iter()
            .filter(|((t, k, _), _)| t == tenant_id && (key.is_empty() || k == key))
            .map(|(_, d)| d.clone())
            .collect();
        out.sort_by(|a, b| (&a.key, a.version).cmp(&(&b.key, b.version)));
        Ok(out)
    }
}

impl InstanceStore for MemoryStore {
    fn save(&self, inst: &Instance) -> Result<()> {
        self.lock()?.instances.insert(inst.id.clone(), inst.clone());
        Ok(())
    }

    fn get(&self, id: &str) -> Result<Instance> {
        self.lock()?
            .instances
            .get(id)
            .cloned()
            .ok_or_else(|| FlowError::NotFound(format!("instance {id}")))
    }

    fn update(&self, inst: &Instance) -> Result<()> {
        let mut inner = self.lock()?;
        if !inner.instances.contains_key(&inst.id) {
            return Err(FlowError::NotFound(format!("instance {}", inst.id)));
        }
        inner.instances.insert(inst.id.clone(), inst.clone());
        Ok(())
    }

    fn list_by_status(&self, status: InstanceStatus) -> Result<Vec<Instance>> {
        let mut out: Vec<_> = self
            .lock()?
            .instances
            .values()
            .filter(|i| i.status == status)
            .cloned()
            .collect();
        out.sort_by_key(|i| i.created_at);
        Ok(out)
    }

    fn list(&self, tenant_id: &str) -> Result<Vec<Instance>> {
        let mut out: Vec<_> = self
            .lock()?
            .instances
            .values()
            .filter(|i| i.tenant_id == tenant_id)
            .cloned()
            .collect();
        out.sort_by_key(|i| i.created_at);
        Ok(out)
    }
}

impl TokenStore for MemoryStore {
    fn save(&self, token: &Token) -> Result<()> {
        self.lock()?.tokens.insert(token.id.clone(), token.clone());
        Ok(())
    }

    fn update(&self, token: &Token) -> Result<()> {
        let mut inner = self.lock()?;
        if !inner.tokens.contains_key(&token.id) {
            return Err(FlowError::NotFound(format!("token {}", token.id)));
        }
        inner.tokens.insert(token.id.clone(), token.clone());
        Ok(())
    }

    fn delete(&self, id: &str) -> Result<()> {
        self.lock()?.tokens.remove(id);
        Ok(())
    }

    fn get(&self, id: &str) -> Result<Token> {
        self.lock()?
            .tokens
            .get(id)
            .cloned()
            .ok_or_else(|| FlowError::NotFound(format!("token {id}")))
    }

    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<Token>> {
        let mut out: Vec<_> = self
            .lock()?
            .tokens
            .values()
            .filter(|t| t.instance_id == instance_id)
            .cloned()
            .collect();
        out.sort_by_key(|t| t.created_at);
        Ok(out)
    }

    fn list_due_timers(&self, now: DateTime<Utc>) -> Result<Vec<Token>> {
        let mut out: Vec<_> = self
            .lock()?
            .tokens
            .values()
            .filter(|t| t.status == TokenStatus::Waiting && t.due_at.is_some_and(|d| d <= now))
            .cloned()
            .collect();
        out.sort_by_key(|t| t.due_at);
        Ok(out)
    }
}

impl TaskStore for MemoryStore {
    fn save(&self, task: &Task) -> Result<()> {
        self.lock()?.tasks.insert(task.id.clone(), task.clone());
        Ok(())
    }

    fn update(&self, task: &Task) -> Result<()> {
        let mut inner = self.lock()?;
        if !inner.tasks.contains_key(&task.id) {
            return Err(FlowError::NotFound(format!("task {}", task.id)));
        }
        inner.tasks.insert(task.id.clone(), task.clone());
        Ok(())
    }

    fn get(&self, id: &str) -> Result<Task> {
        self.lock()?
            .tasks
            .get(id)
            .cloned()
            .ok_or_else(|| FlowError::NotFound(format!("task {id}")))
    }

    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<Task>> {
        let mut out: Vec<_> = self
            .lock()?
            .tasks
            .values()
            .filter(|t| t.instance_id == instance_id)
            .cloned()
            .collect();
        out.sort_by_key(|t| t.created_at);
        Ok(out)
    }

    fn list_by_token(&self, token_id: &str) -> Result<Vec<Task>> {
        let mut out: Vec<_> = self
            .lock()?
            .tasks
            .values()
            .filter(|t| t.token_id == token_id)
            .cloned()
            .collect();
        out.sort_by_key(|t| t.created_at);
        Ok(out)
    }

    fn list_pending_by_assignee(&self, tenant_id: &str, assignee: &str) -> Result<Vec<Task>> {
        let mut out: Vec<_> = self
            .lock()?
            .tasks
            .values()
            .filter(|t| {
                t.tenant_id == tenant_id
                    && t.assignee == assignee
                    && t.status == TaskStatus::Pending
            })
            .cloned()
            .collect();
        out.sort_by_key(|t| t.created_at);
        Ok(out)
    }

    fn list_unclaimed_by_groups(&self, tenant_id: &str, groups: &[String]) -> Result<Vec<Task>> {
        let mut out: Vec<_> = self
            .lock()?
            .tasks
            .values()
            .filter(|t| {
                t.tenant_id == tenant_id
                    && t.status == TaskStatus::Pending
                    && t.assignee.is_empty()
                    && t.candidate_groups.iter().any(|g| groups.contains(g))
            })
            .cloned()
            .collect();
        out.sort_by_key(|t| t.created_at);
        Ok(out)
    }

    fn list_due(&self, now: DateTime<Utc>) -> Result<Vec<Task>> {
        let mut out: Vec<_> = self
            .lock()?
            .tasks
            .values()
            .filter(|t| t.status == TaskStatus::Pending && t.due_at.is_some_and(|d| d <= now))
            .cloned()
            .collect();
        out.sort_by_key(|t| t.due_at);
        Ok(out)
    }
}

impl HistoryStore for MemoryStore {
    fn append(&self, event: &HistoryEvent) -> Result<()> {
        self.lock()?.history.push(event.clone());
        Ok(())
    }

    fn list_by_instance(&self, instance_id: &str) -> Result<Vec<HistoryEvent>> {
        let mut out: Vec<_> = self
            .lock()?
            .history
            .iter()
            .filter(|e| e.instance_id == instance_id)
            .cloned()
            .collect();
        out.sort_by_key(|e| e.created_at);
        Ok(out)
    }
}

impl Store for MemoryStore {
    fn definitions(&self) -> &dyn DefinitionStore {
        self
    }
    fn instances(&self) -> &dyn InstanceStore {
        self
    }
    fn tokens(&self) -> &dyn TokenStore {
        self
    }
    fn tasks(&self) -> &dyn TaskStore {
        self
    }
    fn history(&self) -> &dyn HistoryStore {
        self
    }
}
