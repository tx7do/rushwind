//! The recursive-CTE fast path for tree traversals — ClickHouse's
//! implementation of the contract's [`RecursiveCte`] capability.
//!
//! ClickHouse supports `WITH RECURSIVE`, but only when the recursive
//! member carries an explicit bound (its own `max_recursive_depth`
//! setting caps the walk at 100 by default and errors past it). The
//! shape therefore carries the same spin guard the seaorm engine uses:
//! the recursion admits a step only while the depth stays below the
//! viewer-scoped row count plus one — every acyclic path fits, a
//! parent cycle stops. Detection stays exact and cheap: under
//! one-parent-per-row data a repeated id in the result is precisely a
//! cycle.
//!
//! ```sql
//! WITH RECURSIVE rushwind_tree AS (
//!   SELECT `id`, 0 AS `depth` FROM `widgets` WHERE `id` = {root}
//!   UNION ALL
//!   SELECT t.`id`, r.`depth` + 1 FROM `widgets` AS t
//!     JOIN rushwind_tree AS r ON t.`parent_id` = r.`id`
//!     WHERE r.`depth` < {cap} [AND r.`depth` < {max_depth}]
//!       AND <scope> AND <tenant>          -- every surfaced row checked
//! )
//! SELECT t.*, r.`depth` AS `rushwind_depth` FROM `widgets` AS t
//!   JOIN rushwind_tree AS r ON t.`id` = r.`id`
//! WHERE t.`id` != {root}
//! ORDER BY r.`depth` ASC, t.`id` ASC
//! ```
//!
//! Scope mapping matches the seaorm engine: the downward anchor is
//! exempt (it only anchors, never surfaces); the upward seed row is
//! scope-checked because its composition reads `id` itself first.

use rushwind_storage::{
    QueryCtx, Record, RecursiveCte, RepoFuture, Repository, Scope, StorageError, Value, Viewer,
};

use crate::{sql, ClickHouseRepo};

/// The depth column alias on the final select — namespaced so a table
/// column can never collide with it.
const DEPTH_COLUMN: &str = "rushwind_depth";
/// The CTE's name.
const TREE_CTE: &str = "rushwind_tree";

impl RecursiveCte for ClickHouseRepo {
    fn descendants<'a>(
        &'a self,
        ctx: &'a QueryCtx,
        parent_column: &'a str,
        root: i64,
        max_depth: Option<u32>,
    ) -> RepoFuture<'a, Vec<(Record, u32)>> {
        Box::pin(async move {
            let Some(predicate) = self.tree_predicate(ctx)? else {
                return Ok(Vec::new());
            };
            let cap = self.count(ctx.clone(), None).await? as i64 + 1;
            let statement = descendants_sql(
                &self.schema,
                parent_column,
                root,
                max_depth,
                cap,
                &predicate,
            );
            let rows = self.tree_rows(&statement).await?;
            detect_cycle(&rows, &self.schema.primary_key)?;
            Ok(rows)
        })
    }

    fn ancestors<'a>(
        &'a self,
        ctx: &'a QueryCtx,
        parent_column: &'a str,
        id: i64,
    ) -> RepoFuture<'a, Vec<Record>> {
        Box::pin(async move {
            let Some(predicate) = self.tree_predicate(ctx)? else {
                return Ok(Vec::new());
            };
            let cap = self.count(ctx.clone(), None).await? as i64 + 1;
            let statement = ancestors_sql(&self.schema, parent_column, id, cap, &predicate);
            let rows = self.tree_rows(&statement).await?;
            detect_cycle(&rows, &self.schema.primary_key)?;
            Ok(rows.into_iter().map(|(record, _)| record).collect())
        })
    }
}

impl ClickHouseRepo {
    /// The scope + tenant predicate every surfaced row must satisfy;
    /// `None` is the deny shape.
    fn tree_predicate(&self, ctx: &QueryCtx) -> Result<Option<String>, StorageError> {
        let mut parts: Vec<String> = Vec::new();
        match ctx.viewer.scope(Viewer::OWNER_COLUMN, Viewer::UNIT_COLUMN) {
            Scope::Deny => return Ok(None),
            Scope::Unrestricted => {}
            Scope::Scoped(filter) => parts.push(sql::node_sql(filter.node())?),
        }
        if let Some(predicate) = self.tenant_rule(ctx)?.predicate() {
            parts.push(predicate);
        }
        Ok(Some(if parts.is_empty() {
            "1".to_string()
        } else {
            parts.join(" AND ")
        }))
    }

    /// Runs a mapped tree query: the base columns map through the
    /// schema, the aliased depth column rides alongside as an i64.
    async fn tree_rows(&self, statement: &str) -> Result<Vec<(Record, u32)>, StorageError> {
        let rows = self.execute(statement).await?;
        rows.iter()
            .map(|row| {
                let record = self.document_to_record(row)?;
                let depth = row
                    .get(DEPTH_COLUMN)
                    .and_then(|value| {
                        value
                            .as_u64()
                            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
                    })
                    .unwrap_or_default();
                Ok((record, u32::try_from(depth).unwrap_or(u32::MAX)))
            })
            .collect()
    }
}

/// Builds the downward recursive query: the anchor, the scoped
/// recursion, the depth-ordered final select with the root excluded.
pub(crate) fn descendants_sql(
    schema: &rushwind_storage::Schema,
    parent_column: &str,
    root: i64,
    max_depth: Option<u32>,
    cap: i64,
    predicate: &str,
) -> String {
    let table = sql::identifier(&schema.table);
    let pk = sql::identifier(&schema.primary_key);
    let parent = sql::identifier(parent_column);
    let mut step_where = format!("r.`depth` < {cap}");
    if let Some(max) = max_depth {
        step_where.push_str(&format!(" AND r.`depth` < {max}"));
    }
    format!(
        "WITH RECURSIVE {TREE_CTE} AS (\
SELECT {pk}, toUInt32(0) AS `depth` FROM {table} WHERE {pk} = {root} \
UNION ALL \
SELECT t.{pk}, r.`depth` + 1 FROM {table} AS t \
JOIN {TREE_CTE} AS r ON t.{parent} = r.{pk} \
WHERE {step_where} AND ({predicate})\
) \
SELECT t.*, r.`depth` AS `{DEPTH_COLUMN}` FROM {table} AS t \
JOIN {TREE_CTE} AS r ON t.{pk} = r.{pk} \
WHERE t.{pk} != {root} \
ORDER BY r.`depth` ASC, t.{pk} ASC"
    )
}

/// Builds the upward recursive query: the seed is the direct parent of
/// `id` (scope-checked — the composition reads `id` itself first).
/// A dangling parent never joins a base row, so the chain ends there.
pub(crate) fn ancestors_sql(
    schema: &rushwind_storage::Schema,
    parent_column: &str,
    id: i64,
    cap: i64,
    predicate: &str,
) -> String {
    let table = sql::identifier(&schema.table);
    let pk = sql::identifier(&schema.primary_key);
    let parent = sql::identifier(parent_column);
    format!(
        "WITH RECURSIVE {TREE_CTE} AS (\
SELECT {parent} AS `id`, toUInt32(0) AS `depth` FROM {table} \
WHERE {pk} = {id} AND {parent} IS NOT NULL AND ({predicate}) \
UNION ALL \
SELECT t.{parent}, r.`depth` + 1 FROM {table} AS t \
JOIN {TREE_CTE} AS r ON t.{pk} = r.`id` \
WHERE t.{parent} IS NOT NULL AND r.`depth` < {cap} AND ({predicate})\
) \
SELECT t.*, r.`depth` AS `{DEPTH_COLUMN}` FROM {table} AS t \
JOIN {TREE_CTE} AS r ON t.{pk} = r.`id` \
ORDER BY r.`depth` DESC"
    )
}

/// A repeated id in the result is a parent cycle.
fn detect_cycle(rows: &[(Record, u32)], pk: &str) -> Result<(), StorageError> {
    let mut seen = std::collections::BTreeSet::new();
    for (record, _) in rows {
        let Some(id) = record.get(pk).and_then(Value::as_i64) else {
            return Err(StorageError::Backend(
                "a tree row lost its primary key".into(),
            ));
        };
        if !seen.insert(id) {
            return Err(StorageError::InvalidQuery(format!(
                "parent cycle detected at id {id}"
            )));
        }
    }
    Ok(())
}
