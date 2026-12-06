//! The Elasticsearch engine for the [`Repository`] contract.
//!
//! A thin `reqwest` REST client: documents are the stored rows, `_source`
//! is the record, and every write carries `refresh=true` so reads-after-
//! writes hold (the conformance suite's expectations are immediate, and
//! near-real-time search would break them). Filter trees compile to bool
//! queries in [`query`]; SQL pattern operators transpose into wildcard
//! clauses.
//!
//! Engine truths that shape semantics:
//!
//! - **Numeric `_source` fidelity**: dynamic mapping infers `long`/
//!   `double`/`boolean`, matching the contract's scalar kinds; a column
//!   holding only `NULL` stays unmapped and simply reads back `NULL`.
//! - **There is no server-side visibility**: every read conjoins the
//!   viewer's scope *and* tenant predicate into the query DSL, and every
//!   mutation probes through that scoped read first — a document the
//!   viewer may not see behaves exactly like a missing one.
//! - **`upsert` is probe-then-write**: the scoped probe decides the face —
//!   a visible document takes the partial-update face, an invisible (or
//!   absent) one takes the insert face via `_create/{id}`, so the store
//!   itself rejects an occupied id with a version conflict instead of
//!   silently overwriting the occupant.
//! - **`create` is an indexed create**: `_create/{id}` (op_type=create),
//!   so an explicit-id create onto an existing document — any tenant's —
//!   conflicts rather than replacing it.
//! - **`batch_create` atomicity** comes from the `_bulk` API: one request
//!   reports per-item outcomes, and the adapter fails the batch if any
//!   item errored. The bulk items already use the `create` op, so a
//!   duplicate id lands as an item error, not a silent overwrite.
//!
//! # The JSON column's storage-only face
//!
//! A JSON column legally holds every JSON shape — arrays, documents,
//! scalars, NULL — and Elasticsearch has no static mapping that
//! indexes all of them (object mappings reject scalar arrays; dynamic
//! inference fights the mixed shapes). The declared mapping is
//! storage-only (`object`, `enabled: false`): reads and writes
//! round-trip through `_source` untouched, while the JSON query faces
//! (JSON_CONTAINS, ARRAY_CONTAINS, json_path, JSON-carrying operands)
//! refuse as `Unsupported` rather than silently matching nothing —
//! the live OpenSearch suite verified the round trip and the
//! refusals. The regex family rides Lucene's whole-value regexp
//! semantics: fully-anchored branches strip their anchors (the
//! whole-value match carries both), unanchored branches wrap in
//! `.*….*`, one-sided and mid-pattern anchors refuse.
//!
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod query;

use serde_json::{json, Value as Json};

use rushwind_storage::{
    AuditAction, AuditEntry, ColumnKind, FieldMask, FilterExpr, FilterNode, ListQuery, Page,
    Paging, QueryCtx, Record, RecursiveCte, RepoFuture, Repository, Schema, Scope, Sort,
    StorageError, TenancyDecision, Value, Viewer,
};

/// How many children one hierarchy request asks for.
const LEVEL_PAGE: u64 = 500;

/// Where `from` paging stops being reliable; a level this wide ends
/// there rather than paging past the cap.
const LEVEL_MAX_FROM: u64 = 10_000;

/// A parent cycle in the hierarchy column.
fn hierarchy_cycle(parent_column: &str) -> StorageError {
    StorageError::InvalidQuery(format!("cycle in the {parent_column:?} hierarchy"))
}

/// A [`Repository`] backed by an Elasticsearch (or OpenSearch) REST
/// endpoint.
pub struct ElasticRepo {
    schema: Schema,
    base: String,
    http: reqwest::Client,
}

/// The tenant-axis rule for one operation: the schema's tenant column
/// resolved against the viewer's tenancy — the same shape the in-memory
/// reference engine carries. Resolved once per path, *before* the store is
/// touched, so an unidentified viewer on a tenant-scoped table fails
/// closed ([`StorageError::MissingViewer`]) instead of silently losing the
/// tenant predicate.
#[derive(Clone, Debug)]
struct TenantRule {
    column: String,
    decision: TenancyDecision,
}

impl TenantRule {
    /// The predicate as a query-DSL clause: `Enforce(id)` pins the tenant
    /// column to exactly `id` — a tenant-scoped document with no tenant
    /// value is nobody's. `Pass`/`Unscoped` need no clause.
    fn term(&self) -> Option<Json> {
        match self.decision {
            TenancyDecision::Unscoped | TenancyDecision::Pass => None,
            TenancyDecision::Enforce(id) => {
                let column = self.column.clone();
                Some(json!({ "term": { column: id } }))
            }
        }
    }

    /// Force-stamps the tenant column when the viewer is a tenant business
    /// viewer — a tenant actor cannot address another tenant by writing
    /// the column itself. Platform and unscoped tables keep the payload's
    /// own value.
    fn stamp(&self, row: &mut Record) {
        if let TenancyDecision::Enforce(id) = self.decision {
            row.insert(&self.column, Value::Int(id));
        }
    }
}

impl ElasticRepo {
    /// Binds a repository to an endpoint (`http://host:9200`) and a schema.
    /// The index name is the schema's table.
    pub fn new(endpoint: impl Into<String>, schema: Schema) -> Self {
        let mut base = endpoint.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            schema,
            base,
            http: reqwest::Client::new(),
        }
    }

    fn index(&self) -> String {
        self.schema.table.clone()
    }

    /// The Elasticsearch field for a contract column: text columns are
    /// queried and sorted through their `.keyword` sub-field (exact, never
    /// analyzed); everything else keeps its name.
    fn field_of(&self, column: &str) -> String {
        match self.schema.column(column).map(|c| c.kind) {
            Some(ColumnKind::Text) => format!("{column}.keyword"),
            _ => column.to_owned(),
        }
    }

    /// Creates the index with an explicit mapping derived from the
    /// [`Schema`] — dynamic mapping would infer `text` for strings
    /// (analyzed, unsortable) and leaves empty indices unmapped
    /// (unsortable before the first document). Idempotent: an existing
    /// index is left alone.
    pub async fn ensure_index(&self) -> Result<(), StorageError> {
        let mut properties = serde_json::Map::new();
        for column in &self.schema.columns {
            let definition = match column.kind {
                ColumnKind::Bool => json!({ "type": "boolean" }),
                ColumnKind::Int => json!({ "type": "long" }),
                ColumnKind::Real => json!({ "type": "double" }),
                // A JSON column legally holds every JSON shape —
                // arrays, documents, scalars, NULL — and Elasticsearch
                // has no static mapping that indexes all of them
                // (object mappings reject scalar arrays; dynamic
                // inference fights the mixed shapes). The mapping is
                // storage-only: reads and writes round-trip through
                // _source untouched, and the JSON query faces refuse
                // rather than pretend an index exists.
                ColumnKind::Json => json!({ "type": "object", "enabled": false }),
                ColumnKind::Text => json!({
                    "type": "text",
                    "fields": { "keyword": { "type": "keyword" } }
                }),
            };
            properties.insert(column.name.clone(), definition);
        }
        let (status, body) = self
            .call(
                reqwest::Method::PUT,
                &format!("/{}", self.index()),
                Some(json!({ "mappings": { "properties": properties } })),
            )
            .await?;
        // 400 with resource_already_exists is fine; the index is there.
        if status != 200 && !(400..500).contains(&status) {
            return Err(StorageError::Backend(format!(
                "elasticsearch ensure_index failed ({status}): {body}"
            )));
        }
        Ok(())
    }

    /// `true` for the "row missing" status family.
    fn is_missing(status: u16) -> bool {
        status == 404
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Json>,
    ) -> Result<(u16, Json), StorageError> {
        let url = format!("{}{}", self.base, path);
        let mut request = self.http.request(method, &url);
        if let Some(body) = &body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|e| StorageError::Backend(format!("elasticsearch transport: {e}")))?;
        let status = response.status().as_u16();
        let json = response.json::<Json>().await.unwrap_or(Json::Null);
        Ok((status, json))
    }

    fn document_to_record(&self, id: &str, source: &Json) -> Result<Record, StorageError> {
        let map = source
            .as_object()
            .ok_or_else(|| StorageError::Backend("expected a JSON object _source".into()))?;
        let mut record = Record::new();
        for column in &self.schema.columns {
            let value =
                if column.name == self.schema.primary_key {
                    Value::Int(id.parse().map_err(|_| {
                        StorageError::Backend(format!("document id {id:?} is not an integer"))
                    })?)
                } else {
                    match map.get(&column.name) {
                        None | Some(Json::Null) => Value::Null,
                        Some(Json::Bool(b)) => Value::Bool(*b),
                        Some(Json::Number(n)) => match column.kind {
                            ColumnKind::Int => Value::Int(n.as_i64().ok_or_else(|| {
                                StorageError::Backend("int64 out of range".into())
                            })?),
                            _ => Value::Real(n.as_f64().unwrap_or_default()),
                        },
                        Some(Json::String(text)) => match column.kind {
                            ColumnKind::Text => Value::Text(text.clone()),
                            // A Json column's scalars read back native.
                            ColumnKind::Json => Value::Text(text.clone()),
                            ColumnKind::Bool => {
                                Value::Bool(rushwind_storage::parse_bool(text).ok_or_else(
                                    || StorageError::Backend(format!("bool from {text:?}")),
                                )?)
                            }
                            ColumnKind::Int => Value::Int(text.parse().map_err(|_| {
                                StorageError::Backend(format!("int64 from {text:?}"))
                            })?),
                            ColumnKind::Real => Value::Real(text.parse().map_err(|_| {
                                StorageError::Backend(format!("float from {text:?}"))
                            })?),
                        },
                        // A Json column's composites read back typed —
                        // arrays typed element-wise, objects as their
                        // canonical text (the storage-only mapping keeps
                        // _source verbatim, so the round trip holds).
                        Some(composite @ Json::Array(_)) if column.kind == ColumnKind::Json => {
                            Value::Array(
                                composite
                                    .as_array()
                                    .expect("matched")
                                    .iter()
                                    .map(json_element_to_value)
                                    .collect(),
                            )
                        }
                        Some(composite @ Json::Object(_)) if column.kind == ColumnKind::Json => {
                            Value::Json(composite.to_string())
                        }
                        Some(_) => {
                            return Err(StorageError::Backend(format!(
                                "column {:?} arrived as a composite JSON value",
                                column.name
                            )))
                        }
                    }
                };
            record.insert(column.name.as_str(), value);
        }
        Ok(record)
    }

    fn source_json(&self, row: &Record) -> Json {
        let mut map = serde_json::Map::new();
        for column in &self.schema.columns {
            // The primary key stays in _source as a real field (the _id
            // meta-field alone is not queryable by range/terms/sort).
            let json = match row.get(&column.name) {
                Some(Value::Null) | None => Json::Null,
                Some(Value::Bool(b)) => json!(b),
                Some(Value::Int(i)) => json!(i),
                Some(Value::Real(f)) => match serde_json::Number::from_f64(*f) {
                    Some(number) => Json::Number(number),
                    None => Json::Null,
                },
                Some(Value::Text(s)) => json!(s),
                Some(Value::Array(items)) => {
                    Json::Array(items.iter().map(crate::query::json_value).collect())
                }
                Some(Value::Json(text)) => {
                    serde_json::from_str(text).unwrap_or(Json::String(text.clone()))
                }
            };
            map.insert(column.name.clone(), json);
        }
        Json::Object(map)
    }

    /// The partial-update `doc` for a merge: only the fields the payload
    /// actually carries — absent fields keep their stored values, an
    /// explicit `Null` clears — with the primary key excluded (`_id`
    /// already pins it). The full-row [`Self::source_json`] would null
    /// every absent column, which is the insert face's job, not a
    /// merge's.
    fn partial_doc(&self, row: &Record) -> serde_json::Map<String, Json> {
        let pk = self.schema.primary_key.clone();
        let mut doc = serde_json::Map::new();
        for column in &self.schema.columns {
            if let Some(value) = row.get(&column.name) {
                if column.name != pk {
                    doc.insert(
                        column.name.clone(),
                        match value {
                            Value::Null => Json::Null,
                            Value::Bool(b) => json!(b),
                            Value::Int(i) => json!(i),
                            Value::Array(items) => {
                                Json::Array(items.iter().map(crate::query::json_value).collect())
                            }
                            Value::Json(text) => {
                                serde_json::from_str(text).unwrap_or(Json::String(text.clone()))
                            }
                            Value::Real(f) => match serde_json::Number::from_f64(*f) {
                                Some(number) => Json::Number(number),
                                None => Json::Null,
                            },
                            Value::Text(s) => json!(s),
                        },
                    );
                }
            }
        }
        doc
    }

    /// The tenant-axis rule for this index — the schema's tenant column
    /// resolved against the viewer, once per operation. Fails closed
    /// ([`StorageError::MissingViewer`]) when a tenant-scoped index is
    /// queried by a viewer without tenancy.
    fn tenant_rule(&self, ctx: &QueryCtx) -> Result<TenantRule, StorageError> {
        let column = self
            .schema
            .tenant_column
            .clone()
            .unwrap_or_else(|| Viewer::TENANT_COLUMN.to_owned());
        let decision = ctx
            .viewer
            .tenant_decision(self.schema.tenant_column.as_deref())?;
        Ok(TenantRule { column, decision })
    }

    fn scope_query(
        &self,
        ctx: &QueryCtx,
        tenant: &TenantRule,
    ) -> Result<Option<Json>, StorageError> {
        let scope = match ctx.viewer.scope(Viewer::OWNER_COLUMN, Viewer::UNIT_COLUMN) {
            Scope::Deny => return Ok(None),
            Scope::Unrestricted => json!({ "match_all": {} }),
            Scope::Scoped(filter) => {
                let mapper = |column: &str| self.field_of(column);
                query::node_json(filter.node(), &mapper)?
            }
        };
        // The tenant predicate rides beside the scope filter in the same
        // bool query: a foreign tenant's document is as invisible as a
        // foreign owner's, on every read and every mutation probe.
        Ok(Some(match tenant.term() {
            Some(term) => json!({ "bool": { "must": [scope, term] } }),
            None => scope,
        }))
    }

    /// The viewer scope (plus the tenant predicate) conjoined with the
    /// query's own filter; `None` means the scope denies everything and
    /// the caller short-circuits.
    fn combined_query(
        &self,
        ctx: &QueryCtx,
        tenant: &TenantRule,
        filter: Option<&FilterExpr>,
    ) -> Result<Option<Json>, StorageError> {
        let scope = match self.scope_query(ctx, tenant)? {
            Some(scope) => scope,
            None => return Ok(None),
        };
        let filter_json = match filter {
            Some(filter) => {
                // The tree gate: JSON-carrying operands have no index
                // face (the JSON column is storage-only) — a pushed-down
                // query would silently match nothing, so the refusal
                // names the operator instead.
                if carries_json_operand(filter.node()) {
                    return Err(StorageError::Unsupported(
                        "queries over JSON-carrying operands have no Elasticsearch face — the JSON column is storage-only".into(),
                    ));
                }
                let mapper = |column: &str| self.field_of(column);
                query::node_json(filter.node(), &mapper)?
            }
            None => return Ok(Some(scope)),
        };
        if filter_json == json!({ "match_all": {} }) {
            return Ok(Some(scope));
        }
        Ok(Some(json!({ "bool": { "must": [scope, filter_json] } })))
    }

    fn audit(&self, ctx: &QueryCtx, action: AuditAction, target: Option<Value>) {
        ctx.audit(AuditEntry::now(
            action,
            self.schema.table.clone(),
            target,
            ctx.viewer.actor_id,
        ));
    }

    fn expect_id(&self, id: &Value) -> Result<i64, StorageError> {
        id.as_i64()
            .ok_or_else(|| StorageError::InvalidQuery("the primary key must be an integer".into()))
    }

    /// Every row whose `parent_column` is exactly `parent`, scope and
    /// tenant enforced by the query, primary key ascending.
    ///
    /// One level at a time, so the walk never pulls the whole index —
    /// each request is a `term` on the parent field.
    async fn children_of(
        &self,
        ctx: &QueryCtx,
        tenant: &TenantRule,
        parent_column: &str,
        parent: i64,
    ) -> Result<Vec<Record>, StorageError> {
        let scope = match self.scope_query(ctx, tenant)? {
            Some(scope) => scope,
            None => return Ok(Vec::new()),
        };
        let mapper = |column: &str| self.field_of(column);
        let query = json!({ "bool": { "must": [
            scope,
            { "term": { mapper(parent_column): parent } }
        ] } });

        let mut rows = Vec::new();
        let mut from = 0u64;
        loop {
            let body = query::search_body(
                &query,
                &Sort::default(),
                &self.schema.primary_key,
                &mapper,
                Some(from),
                LEVEL_PAGE,
                &self.select_columns(&None),
            );
            let (status, response) = self
                .call(
                    reqwest::Method::POST,
                    &format!("/{}/_search", self.index()),
                    Some(body),
                )
                .await?;
            if status == 404 {
                return Ok(rows);
            }
            if status != 200 {
                return Err(StorageError::Backend(format!(
                    "elasticsearch hierarchy search failed ({status}): {response}"
                )));
            }
            let hits = response
                .pointer("/hits/hits")
                .and_then(Json::as_array)
                .cloned()
                .unwrap_or_default();
            let fetched = hits.len() as u64;
            for hit in &hits {
                let id = hit
                    .get("_id")
                    .and_then(Json::as_str)
                    .ok_or_else(|| StorageError::Backend("hit without _id".into()))?;
                let source = hit.get("_source").cloned().unwrap_or(Json::Null);
                rows.push(self.document_to_record(id, &source)?);
            }
            // A short page is the end of the level; `from` paging stops
            // being usable past the index cap, so a full one at the cap
            // also ends it.
            if fetched < LEVEL_PAGE || from + fetched >= LEVEL_MAX_FROM {
                break;
            }
            from += fetched;
        }
        Ok(rows)
    }

    async fn descendants_async(
        &self,
        ctx: &QueryCtx,
        parent_column: &str,
        root: i64,
        max_depth: Option<u32>,
    ) -> Result<Vec<(Record, u32)>, StorageError> {
        let tenant = self.tenant_rule(ctx)?;
        let mut out = Vec::new();
        let mut seen: std::collections::BTreeSet<i64> = std::collections::BTreeSet::from([root]);
        let mut frontier = vec![root];
        let mut depth = 0u32;
        while !frontier.is_empty() {
            depth += 1;
            if max_depth.is_some_and(|cap| depth > cap) {
                break;
            }
            let mut next = Vec::new();
            for parent in frontier {
                for row in self
                    .children_of(ctx, &tenant, parent_column, parent)
                    .await?
                {
                    let Some(key) = row.get(&self.schema.primary_key).and_then(Value::as_i64)
                    else {
                        continue;
                    };
                    if !seen.insert(key) {
                        return Err(hierarchy_cycle(parent_column));
                    }
                    out.push((row, depth));
                    next.push(key);
                }
            }
            next.sort_unstable();
            frontier = next;
        }
        Ok(out)
    }

    async fn ancestors_async(
        &self,
        ctx: &QueryCtx,
        parent_column: &str,
        id: i64,
    ) -> Result<Vec<Record>, StorageError> {
        let tenant = self.tenant_rule(ctx)?;
        let mut chain = Vec::new();
        let mut seen: std::collections::BTreeSet<i64> = std::collections::BTreeSet::from([id]);
        let mut cursor = id;
        loop {
            let Some(row) = self.get_async(ctx, &tenant, Value::Int(cursor)).await? else {
                break; // dangling id: the chain ends here
            };
            let Some(parent) = row.get(parent_column).and_then(Value::as_i64) else {
                break; // a root
            };
            if !seen.insert(parent) {
                return Err(hierarchy_cycle(parent_column));
            }
            match self.get_async(ctx, &tenant, Value::Int(parent)).await? {
                Some(parent_row) => chain.push(parent_row),
                None => break, // dangling parent
            }
            cursor = parent;
        }
        chain.reverse();
        Ok(chain)
    }

    // ---- async implementations ----------------------------------------------

    async fn get_async(
        &self,
        ctx: &QueryCtx,
        tenant: &TenantRule,
        id: Value,
    ) -> Result<Option<Record>, StorageError> {
        let id = self.expect_id(&id)?;
        let (status, body) = self
            .call(
                reqwest::Method::GET,
                &format!("/{}/_doc/{}", self.index(), id),
                None,
            )
            .await?;
        match status {
            s if Self::is_missing(s) => return Ok(None),
            200 => {}
            other => {
                return Err(StorageError::Backend(format!(
                    "elasticsearch get failed ({other}): {body}"
                )))
            }
        }
        let source = body.get("_source").cloned().unwrap_or(Json::Null);
        let row = self.document_to_record(&id.to_string(), &source)?;
        // The viewer boundary applies to point reads too: re-check the
        // scope and tenant predicates against the stored document.
        match self.scope_query(ctx, tenant)? {
            None => Ok(None),
            Some(scope) if scope == json!({ "match_all": {} }) => Ok(Some(row)),
            Some(scope) => {
                let pk = self.schema.primary_key.clone();
                let pk_term = json!({ "term": { pk: id } });
                let (status, hits) = self
                    .call(
                        reqwest::Method::POST,
                        &format!("/{}/_search", self.index()),
                        Some(json!({
                            "query": { "bool": { "must": [scope, pk_term] } },
                            "size": 1,
                            "_source": false,
                        })),
                    )
                    .await?;
                if status != 200 {
                    return Err(StorageError::Backend(format!(
                        "elasticsearch scope re-check failed ({status}): {hits}"
                    )));
                }
                let matched = hits
                    .pointer("/hits/total/value")
                    .and_then(Json::as_u64)
                    .unwrap_or(0);
                Ok(if matched > 0 { Some(row) } else { None })
            }
        }
    }

    async fn list_async(
        &self,
        ctx: &QueryCtx,
        list_query: &ListQuery,
    ) -> Result<Page<Record>, StorageError> {
        list_query.validate(&self.schema)?;
        let tenant = self.tenant_rule(ctx)?;
        let query = match self.combined_query(ctx, &tenant, list_query.filter.as_ref())? {
            Some(query) => query,
            None => {
                return Ok(Page {
                    items: Vec::new(),
                    total: 0,
                    next_token: None,
                })
            }
        };
        let columns = self.select_columns(&list_query.mask);
        let size = u64::from(list_query.paging.limit());
        let (from, peek): (Option<u64>, bool) = match &list_query.paging {
            Paging::Token { .. } => (Some(0), true),
            Paging::Page { page, .. } => (Some((u64::from(*page - 1)) * size), false),
            Paging::Offset { offset, .. } => (Some(*offset), false),
        };
        let fetch = if peek { size + 1 } else { size };
        // Token paging streams in primary-key order: the cursor becomes a
        // range predicate conjoined with the rest of the query. A garbage
        // cursor is InvalidQuery, never an empty page.
        let mapper = |column: &str| self.field_of(column);
        let effective_query = match &list_query.paging {
            Paging::Token { token, .. } if !token.is_empty() => {
                let last = rushwind_storage::decode_cursor(token)?;
                let pk = self.schema.primary_key.clone();
                json!({ "bool": { "must": [
                    query,
                    { "range": { pk: { "gt": last } } }
                ] } })
            }
            _ => query,
        };
        let body = query::search_body(
            &effective_query,
            &list_query.sort,
            &self.schema.primary_key,
            &mapper,
            from,
            fetch,
            &columns,
        );
        let (status, response) = self
            .call(
                reqwest::Method::POST,
                &format!("/{}/_search", self.index()),
                Some(body),
            )
            .await?;
        // A missing index reads as an empty result set.
        if status == 404 {
            return Ok(Page {
                items: Vec::new(),
                total: 0,
                next_token: None,
            });
        }
        if status != 200 {
            return Err(StorageError::Backend(format!(
                "elasticsearch search failed ({status}): {response}"
            )));
        }
        let total = response
            .pointer("/hits/total/value")
            .and_then(Json::as_u64)
            .ok_or_else(|| StorageError::Backend("search response had no total".into()))?;
        let hits = response
            .pointer("/hits/hits")
            .and_then(Json::as_array)
            .cloned()
            .unwrap_or_default();
        let mut items = hits
            .iter()
            .map(|hit| {
                let id = hit
                    .get("_id")
                    .and_then(Json::as_str)
                    .ok_or_else(|| StorageError::Backend("hit without _id".into()))?;
                let source = hit.get("_source").cloned().unwrap_or(Json::Null);
                self.document_to_record(id, &source)
            })
            .collect::<Result<Vec<_>, StorageError>>()?;

        let mut next_token = None;
        if let Paging::Token { limit, .. } = &list_query.paging {
            if items.len() > usize::try_from(*limit).unwrap_or(usize::MAX) {
                items.pop();
                let last_id = items
                    .last()
                    .and_then(|row| row.get(&self.schema.primary_key))
                    .and_then(Value::as_i64)
                    .ok_or_else(|| {
                        StorageError::Backend("cursor page lost its primary key".into())
                    })?;
                next_token = Some(rushwind_storage::encode_cursor(last_id));
            }
        }

        let items = items
            .into_iter()
            .map(|row| self.project(&list_query.mask, row))
            .collect();
        Ok(Page {
            items,
            total,
            next_token,
        })
    }

    fn project(&self, mask: &Option<FieldMask>, row: Record) -> Record {
        let mut projected = row;
        if let Some(mask) = mask {
            projected.retain(|field| mask.allows(field));
        }
        projected
    }

    fn select_columns(&self, mask: &Option<FieldMask>) -> Vec<String> {
        match mask {
            None => self.schema.columns.iter().map(|c| c.name.clone()).collect(),
            Some(mask) => {
                let pk = self.schema.primary_key.clone();
                let mut cols: Vec<String> = mask
                    .paths()
                    .filter(|p| *p != pk && self.schema.column(p).is_some())
                    .map(str::to_owned)
                    .collect();
                cols.push(pk);
                cols
            }
        }
    }

    async fn count_async(
        &self,
        ctx: &QueryCtx,
        filter: Option<FilterExpr>,
    ) -> Result<u64, StorageError> {
        if let Some(filter) = &filter {
            filter.validate(&self.schema)?;
        }
        let tenant = self.tenant_rule(ctx)?;
        let query = match self.combined_query(ctx, &tenant, filter.as_ref())? {
            Some(query) => query,
            None => return Ok(0),
        };
        let (status, body) = self
            .call(
                reqwest::Method::POST,
                &format!("/{}/_count", self.index()),
                Some(json!({ "query": query })),
            )
            .await?;
        // A missing index counts as an empty table.
        if status == 404 {
            return Ok(0);
        }
        if status != 200 {
            return Err(StorageError::Backend(format!(
                "elasticsearch count failed ({status}): {body}"
            )));
        }
        Ok(body.get("count").and_then(Json::as_u64).unwrap_or(0))
    }

    /// `_search` with `size: 1` and `track_total_hits: false` — ES
    /// returns one hit instead of counting the whole set.
    async fn exists_async(
        &self,
        ctx: &QueryCtx,
        filter: Option<FilterExpr>,
    ) -> Result<bool, StorageError> {
        if let Some(filter) = &filter {
            filter.validate(&self.schema)?;
        }
        let tenant = self.tenant_rule(ctx)?;
        let query = match self.combined_query(ctx, &tenant, filter.as_ref())? {
            Some(query) => query,
            None => return Ok(false),
        };
        let (status, body) = self
            .call(
                reqwest::Method::POST,
                &format!("/{}/_search", self.index()),
                Some(json!({
                    "query": query,
                    "size": 1,
                    "track_total_hits": false,
                })),
            )
            .await?;
        // A missing index is an empty table.
        if status == 404 {
            return Ok(false);
        }
        if status != 200 {
            return Err(StorageError::Backend(format!(
                "elasticsearch exists failed ({status}): {body}"
            )));
        }
        Ok(body
            .get("hits")
            .and_then(|hits| hits.get("hits"))
            .and_then(Json::as_array)
            .is_some_and(|hits| !hits.is_empty()))
    }

    async fn create_async(&self, ctx: &QueryCtx, row: Record) -> Result<Record, StorageError> {
        self.validate_row(&row)?;
        let tenant = self.tenant_rule(ctx)?;
        let mut row = row;
        tenant.stamp(&mut row);
        let pk = self.schema.primary_key.clone();
        let id = match row.get(pk.as_str()) {
            Some(Value::Int(existing)) if *existing > 0 => *existing,
            _ => {
                let id = self.next_id().await?;
                // The assigned id rides the stored document too — an
                // _id alone is invisible to term queries over the pk
                // column, and every existence probe rides one.
                row = row.set(pk.as_str(), Value::Int(id));
                id
            }
        };
        let source = self.source_json(&row);
        // `_create` (op_type=create), never a plain indexed put: an
        // explicit-id create onto an existing document — any tenant's —
        // must conflict, not silently replace the occupant.
        let (status, body) = self
            .call(
                reqwest::Method::PUT,
                &format!("/{}/_create/{}?refresh=true", self.index(), id),
                Some(source),
            )
            .await?;
        match status {
            200..=299 => {}
            409 => {
                return Err(StorageError::Conflict(format!(
                    "primary key {id} already exists"
                )))
            }
            other => {
                return Err(StorageError::Backend(format!(
                    "elasticsearch create failed ({other}): {body}"
                )))
            }
        }
        let stored = self.materialize(&row, id);
        self.audit(ctx, AuditAction::Create, Some(Value::Int(id)));
        Ok(stored)
    }

    fn materialize(&self, row: &Record, id: i64) -> Record {
        let mut full = Record::new();
        for column in &self.schema.columns {
            let value = if column.name == self.schema.primary_key {
                Value::Int(id)
            } else {
                row.get(&column.name).cloned().unwrap_or(Value::Null)
            };
            full.insert(column.name.as_str(), value);
        }
        full
    }

    fn validate_row(&self, row: &Record) -> Result<(), StorageError> {
        for (field, value) in row.iter() {
            let column = self.schema.column(field).ok_or_else(|| {
                StorageError::InvalidQuery(format!("unknown column {field:?} in write payload"))
            })?;
            if !column.kind.accepts(value.type_name()) {
                return Err(StorageError::InvalidQuery(format!(
                    "column {field:?} does not accept a {} value",
                    value.type_name()
                )));
            }
        }
        Ok(())
    }

    /// `max(pk) + 1` via a max aggregation — a search engine has no
    /// identity columns.
    async fn next_id(&self) -> Result<i64, StorageError> {
        let (status, body) = self
            .call(
                reqwest::Method::POST,
                &format!("/{}/_search", self.index()),
                Some(json!({
                    "size": 0,
                    "aggs": { "max_id": { "max": { "field": self.schema.primary_key.clone() } } }
                })),
            )
            .await?;
        // A missing index means no rows yet; max is then 0.
        if status == 404 {
            return Ok(1);
        }
        if status != 200 {
            return Err(StorageError::Backend(format!(
                "max aggregation failed ({status}): {body}"
            )));
        }
        let max = body
            .pointer("/aggregations/max_id/value")
            .and_then(Json::as_f64)
            .unwrap_or(0.0);
        Ok(max as i64 + 1)
    }

    async fn batch_create_async(
        &self,
        ctx: &QueryCtx,
        rows: Vec<Record>,
    ) -> Result<Vec<Record>, StorageError> {
        for row in &rows {
            self.validate_row(row)?;
        }
        let tenant = self.tenant_rule(ctx)?;
        let pk = self.schema.primary_key.clone();
        let mut next_id = self.next_id().await?;
        let mut claimed = std::collections::BTreeSet::new();
        let mut ids = Vec::with_capacity(rows.len());
        let mut stamped_rows = Vec::with_capacity(rows.len());
        let mut ndjson = String::new();
        for row in &rows {
            // The stamp applies per row, before the source JSON is built —
            // a forged tenant column in a batch payload loses, same as the
            // single-item create.
            let mut stamped = row.clone();
            tenant.stamp(&mut stamped);
            let id = match stamped.get(pk.as_str()) {
                Some(Value::Int(existing)) if *existing > 0 => *existing,
                _ => {
                    let id = next_id;
                    next_id += 1;
                    // Same backfill as the single create: the assigned
                    // id must ride the stored document, not just the
                    // _id metadata.
                    stamped = stamped.set(pk.as_str(), Value::Int(id));
                    id
                }
            };
            if !claimed.insert(id) {
                return Err(StorageError::Conflict(format!(
                    "primary key {id} repeats within the batch"
                )));
            }
            ids.push(id);
            let source = self.source_json(&stamped);
            stamped_rows.push(stamped);
            // `create` (not `index`): an existing id must be an item error,
            // not a silent overwrite — conflict semantics depend on it.
            ndjson.push_str(&format!(
                "{{\"create\": {{\"_index\": {:?}, \"_id\": \"{}\"}}}}\n{}\n",
                self.index(),
                id,
                source
            ));
        }
        if !ndjson.is_empty() {
            let url = format!("{}/{}/_bulk?refresh=true", self.base, self.index());
            let response = self
                .http
                .post(&url)
                .header("content-type", "application/x-ndjson")
                .body(ndjson)
                .send()
                .await
                .map_err(|e| StorageError::Backend(format!("bulk transport: {e}")))?;
            let status = response.status().as_u16();
            let body: Json = response.json().await.unwrap_or(Json::Null);
            if status != 200 {
                return Err(StorageError::Backend(format!(
                    "bulk failed ({status}): {body}"
                )));
            }
            // The bulk API reports per-item outcomes; any item error fails
            // the whole batch (the contract's atomicity expectation), and
            // every item that succeeded is deleted — a failed batch lands
            // nothing.
            let items = body
                .get("items")
                .and_then(Json::as_array)
                .cloned()
                .unwrap_or_default();
            let failed: Vec<i64> = items
                .iter()
                .enumerate()
                .filter(|(_, item)| {
                    item.get("create")
                        .and_then(|create| create.get("error"))
                        .is_some()
                })
                .filter_map(|(position, _)| ids.get(position).copied())
                .collect();
            if !failed.is_empty() {
                for id in &ids {
                    if !failed.contains(id) {
                        let _ = self
                            .call(
                                reqwest::Method::DELETE,
                                &format!("/{}/_doc/{}?refresh=true", self.index(), id),
                                None,
                            )
                            .await;
                    }
                }
                return Err(StorageError::Conflict(
                    "bulk reported item errors (duplicate or invalid ids)".into(),
                ));
            }
        }
        let stored = stamped_rows
            .into_iter()
            .zip(ids)
            .map(|(row, id)| self.materialize(&row, id))
            .collect();
        self.audit(ctx, AuditAction::BatchCreate, None);
        Ok(stored)
    }

    async fn update_async(
        &self,
        ctx: &QueryCtx,
        id: Value,
        patch: Record,
    ) -> Result<Record, StorageError> {
        self.validate_row(&patch)?;
        let tenant = self.tenant_rule(ctx)?;
        let id = self.expect_id(&id)?;
        let pk = self.schema.primary_key.clone();
        if let Some(new_pk) = patch.get(pk.as_str()) {
            if new_pk != &Value::Null && new_pk.as_i64() != Some(id) {
                return Err(StorageError::InvalidQuery(
                    "update patches cannot move the primary key".into(),
                ));
            }
        }
        // Visibility probe BEFORE mutating: the scoped get (scope and
        // tenant conjoined) turns out-of-scope or foreign-tenant rows into
        // NotFound without touching the store.
        self.get_async(ctx, &tenant, Value::Int(id))
            .await?
            .ok_or(StorageError::NotFound)?;
        // The stamp rides the patch, so the merged document keeps the
        // probe-confirmed tenant: a tenant actor cannot migrate the row by
        // patching the tenant column itself.
        let mut patch = patch;
        tenant.stamp(&mut patch);
        let doc = self.partial_doc(&patch);
        let (status, body) = self
            .call(
                reqwest::Method::POST,
                &format!("/{}/_update/{}?refresh=true", self.index(), id),
                Some(json!({ "doc": Json::Object(doc) })),
            )
            .await?;
        match status {
            200..=299 => {}
            s if Self::is_missing(s) => return Err(StorageError::NotFound),
            other => {
                return Err(StorageError::Backend(format!(
                    "elasticsearch update failed ({other}): {body}"
                )))
            }
        }
        // The viewer boundary holds for updates too; the re-read through
        // the scoped path turns out-of-scope rows into NotFound.
        let updated = self
            .get_async(ctx, &tenant, Value::Int(id))
            .await?
            .ok_or(StorageError::NotFound)?;
        self.audit(ctx, AuditAction::Update, Some(Value::Int(id)));
        Ok(updated)
    }

    async fn upsert_async(&self, ctx: &QueryCtx, row: Record) -> Result<Record, StorageError> {
        self.validate_row(&row)?;
        let tenant = self.tenant_rule(ctx)?;
        let pk = self.schema.primary_key.clone();
        let id = match row.get(pk.as_str()) {
            Some(Value::Int(existing)) if *existing > 0 => *existing,
            _ => {
                return Err(StorageError::InvalidQuery(
                    "upsert requires an explicit primary key".into(),
                ))
            }
        };
        // The stamp applies to both faces before anything is written: the
        // update face re-pins the probe-confirmed tenant, the insert face
        // lands with the viewer's own.
        let mut row = row;
        tenant.stamp(&mut row);
        // Visibility probe decides the face: only a document visible
        // through the scope-and-tenant boundary is updated. An invisible
        // id is an INSERT — and inserting onto an occupied primary key
        // must conflict, never silently overwrite the invisible occupant.
        let visible = self.get_async(ctx, &tenant, Value::Int(id)).await?;
        if visible.is_some() {
            // Update face: a partial `_update` merges the payload over the
            // stored document (absent fields keep their values), the stamp
            // inside the payload re-pins the tenant column.
            let doc = self.partial_doc(&row);
            let (status, body) = self
                .call(
                    reqwest::Method::POST,
                    &format!("/{}/_update/{}?refresh=true", self.index(), id),
                    Some(json!({ "doc": Json::Object(doc) })),
                )
                .await?;
            match status {
                200..=299 => {}
                s if Self::is_missing(s) => return Err(StorageError::NotFound),
                other => {
                    return Err(StorageError::Backend(format!(
                        "elasticsearch upsert failed ({other}): {body}"
                    )))
                }
            }
            // Re-read through the boundary: the caller gets the merged row
            // as the store now holds it.
            let updated = self
                .get_async(ctx, &tenant, Value::Int(id))
                .await?
                .ok_or(StorageError::NotFound)?;
            self.audit(ctx, AuditAction::Upsert, Some(Value::Int(id)));
            Ok(updated)
        } else {
            // Insert face: `_create/{id}` (op_type=create) — if an
            // invisible document occupied the id between the probe and now,
            // the store rejects the write with a version conflict, which
            // maps to the contract's Conflict. A plain indexed put here
            // would overwrite any tenant's document.
            let source = self.source_json(&row);
            let (status, body) = self
                .call(
                    reqwest::Method::PUT,
                    &format!("/{}/_create/{}?refresh=true", self.index(), id),
                    Some(source),
                )
                .await?;
            match status {
                200..=299 => {}
                409 => {
                    return Err(StorageError::Conflict(format!(
                        "primary key {id} already exists"
                    )))
                }
                other => {
                    return Err(StorageError::Backend(format!(
                        "elasticsearch upsert failed ({other}): {body}"
                    )))
                }
            }
            let stored = self.materialize(&row, id);
            self.audit(ctx, AuditAction::Upsert, Some(Value::Int(id)));
            Ok(stored)
        }
    }

    async fn delete_async(&self, ctx: &QueryCtx, id: Value) -> Result<(), StorageError> {
        let tenant = self.tenant_rule(ctx)?;
        let id = self.expect_id(&id)?;
        // Probe through the scoped path first: out-of-scope (or missing)
        // rows are NotFound, and ES reports deletes of absent documents as
        // 200 with result=not_found — never trust the status alone.
        self.get_async(ctx, &tenant, Value::Int(id))
            .await?
            .ok_or(StorageError::NotFound)?;
        let (status, body) = self
            .call(
                reqwest::Method::DELETE,
                &format!("/{}/_doc/{}?refresh=true", self.index(), id),
                None,
            )
            .await?;
        let deleted = body.get("result").and_then(Json::as_str) == Some("deleted");
        match status {
            200 if deleted => {
                self.audit(ctx, AuditAction::Delete, Some(Value::Int(id)));
                Ok(())
            }
            _ => Err(StorageError::NotFound),
        }
    }
}

impl RecursiveCte for ElasticRepo {
    fn descendants<'a>(
        &'a self,
        ctx: &'a QueryCtx,
        parent_column: &'a str,
        root: i64,
        max_depth: Option<u32>,
    ) -> RepoFuture<'a, Vec<(Record, u32)>> {
        Box::pin(self.descendants_async(ctx, parent_column, root, max_depth))
    }

    fn ancestors<'a>(
        &'a self,
        ctx: &'a QueryCtx,
        parent_column: &'a str,
        id: i64,
    ) -> RepoFuture<'a, Vec<Record>> {
        Box::pin(self.ancestors_async(ctx, parent_column, id))
    }
}

impl Repository for ElasticRepo {
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn recursive_cte(&self) -> Option<&dyn RecursiveCte> {
        Some(self)
    }

    fn get(&self, ctx: QueryCtx, id: Value) -> RepoFuture<'_, Option<Record>> {
        Box::pin(async move {
            let tenant = self.tenant_rule(&ctx)?;
            self.get_async(&ctx, &tenant, id).await
        })
    }

    fn list<'a>(&'a self, ctx: QueryCtx, query: &'a ListQuery) -> RepoFuture<'a, Page<Record>> {
        Box::pin(async move { self.list_async(&ctx, query).await })
    }

    fn count(&self, ctx: QueryCtx, filter: Option<FilterExpr>) -> RepoFuture<'_, u64> {
        Box::pin(async move { self.count_async(&ctx, filter).await })
    }

    fn exists(&self, ctx: QueryCtx, filter: Option<FilterExpr>) -> RepoFuture<'_, bool> {
        Box::pin(async move { self.exists_async(&ctx, filter).await })
    }

    fn create(&self, ctx: QueryCtx, row: Record) -> RepoFuture<'_, Record> {
        Box::pin(async move { self.create_async(&ctx, row).await })
    }

    fn batch_create(&self, ctx: QueryCtx, rows: Vec<Record>) -> RepoFuture<'_, Vec<Record>> {
        Box::pin(async move { self.batch_create_async(&ctx, rows).await })
    }

    fn update(&self, ctx: QueryCtx, id: Value, patch: Record) -> RepoFuture<'_, Record> {
        Box::pin(async move { self.update_async(&ctx, id, patch).await })
    }

    fn upsert(&self, ctx: QueryCtx, row: Record) -> RepoFuture<'_, Record> {
        Box::pin(async move { self.upsert_async(&ctx, row).await })
    }

    fn batch_upsert(&self, ctx: QueryCtx, rows: Vec<Record>) -> RepoFuture<'_, Vec<Record>> {
        Box::pin(async move {
            let mut stored = Vec::with_capacity(rows.len());
            for row in rows {
                stored.push(self.upsert_async(&ctx, row).await?);
            }
            self.audit(&ctx, AuditAction::BatchUpsert, None);
            Ok(stored)
        })
    }

    fn delete(&self, ctx: QueryCtx, id: Value) -> RepoFuture<'_, ()> {
        Box::pin(async move { self.delete_async(&ctx, id).await })
    }
}

#[cfg(test)]
mod tests;

/// Whether any leaf of the tree carries a JSON-carrying operand (the
/// JSON column is storage-only on Elasticsearch — such queries refuse
/// instead of silently matching nothing).
fn carries_json_operand(node: &FilterNode) -> bool {
    match node {
        FilterNode::All(children) | FilterNode::Any(children) => {
            children.iter().any(carries_json_operand)
        }
        FilterNode::Cond(condition) => condition
            .values
            .iter()
            .any(|v| matches!(v, Value::Array(_) | Value::Json(_))),
    }
}

/// One JSON element inside a stored document — the read face of a
/// JSON column's typed array.
fn json_element_to_value(value: &Json) -> Value {
    match value {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => Value::Real(n.as_f64().unwrap_or_default()),
        },
        Json::String(s) => Value::Text(s.clone()),
        Json::Array(items) => Value::Array(items.iter().map(json_element_to_value).collect()),
        Json::Object(_) => Value::Json(value.to_string()),
    }
}
