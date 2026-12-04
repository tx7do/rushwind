//! The Postgres database sink plugin: batched inserts into a
//! configurable runtime-log table, over a dedicated logging-off
//! connection. The plugin creates the table (and indexes) at `start`
//! when `auto_create` is on; no migration ledger is involved.

use std::sync::atomic::AtomicU64;
use std::time::Duration;

use async_trait::async_trait;
use rushwind_logging::{
    de_duration, record_layer, warn_throttled, LogPlugin, LogRecord, OutputConfig, PluginHandle,
    PluginOutput, PluginRegistry, QueueReceiver, QueueSink, RuntimeContext, TaskHandle,
};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement,
    Value,
};
use serde::Deserialize;
use tokio::sync::watch;

static LAST_WARN: AtomicU64 = AtomicU64::new(0);

const COLUMNS: &str =
    "(created_at, level, target, message, fields, request_id, module_path, file, line, thread)";
const COLUMN_COUNT: usize = 10;
const RETENTION_BATCH: u64 = 10_000;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "default_table")]
    table: String,
    #[serde(default = "default_queue_capacity")]
    queue_capacity: usize,
    #[serde(default = "default_batch_size")]
    batch_size: usize,
    #[serde(default = "default_flush_interval", deserialize_with = "de_duration")]
    flush_interval: Duration,
    #[serde(default = "default_auto_create")]
    auto_create: bool,
    #[serde(default)]
    retention_days: Option<u64>,
    #[serde(
        default = "default_retention_interval",
        deserialize_with = "de_duration"
    )]
    retention_interval: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            table: default_table(),
            queue_capacity: default_queue_capacity(),
            batch_size: default_batch_size(),
            flush_interval: default_flush_interval(),
            auto_create: default_auto_create(),
            retention_days: None,
            retention_interval: default_retention_interval(),
        }
    }
}

/// The database sink plugin (`kind: database`).
pub struct DatabasePlugin;

impl LogPlugin for DatabasePlugin {
    fn kind(&self) -> &'static str {
        "database"
    }

    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String> {
        let settings: Settings = output.settings_as()?;
        validate_table(&settings.table)?;
        if settings.queue_capacity == 0 {
            return Err("queue_capacity must be > 0".to_owned());
        }
        if settings.batch_size == 0 {
            return Err("batch_size must be > 0".to_owned());
        }
        if settings.flush_interval.is_zero() {
            return Err("flush_interval must be > 0".to_owned());
        }
        if settings.retention_days == Some(0) {
            return Err("retention_days must be > 0".to_owned());
        }
        if settings.retention_interval.is_zero() {
            return Err("retention_interval must be > 0".to_owned());
        }

        let (sink, receiver) =
            QueueSink::channel(settings.queue_capacity, "database", output.label.clone());
        let layer = record_layer(sink, &["sqlx"], &output.redact_fields);
        Ok(PluginOutput {
            layer,
            handle: Some(Box::new(DatabaseHandle {
                receiver: Some(receiver),
                task: None,
                settings,
            })),
        })
    }
}

struct DatabaseHandle {
    receiver: Option<QueueReceiver>,
    task: Option<TaskHandle>,
    settings: Settings,
}

#[async_trait]
impl PluginHandle for DatabaseHandle {
    async fn start(&mut self, ctx: &RuntimeContext<'_>) -> Result<(), String> {
        let dsn = ctx
            .database_source
            .ok_or_else(|| "database sink requires RuntimeContext.database_source".to_owned())?;
        let mut options = ConnectOptions::new(dsn.to_owned());
        options
            .max_connections(2)
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .sqlx_logging(false);
        let database = Database::connect(options)
            .await
            .map_err(|error| format!("connect: {error}"))?;

        if self.settings.auto_create {
            create_schema(&database, &self.settings.table).await?;
        } else if !table_exists(&database, &self.settings.table).await? {
            return Err(format!(
                "table {} is missing and auto_create is off",
                self.settings.table
            ));
        }

        let receiver = self
            .receiver
            .take()
            .ok_or_else(|| "database sink started twice".to_owned())?;
        let (stop_tx, stop_rx) = watch::channel(false);
        let settings = self.settings.clone();
        let join = tokio::spawn(run(database, receiver, stop_rx, settings));
        self.task = Some(TaskHandle::new(stop_tx, join));
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(task) = self.task.take() {
            task.stop().await;
        }
    }
}

async fn create_schema(database: &DatabaseConnection, table: &str) -> Result<(), String> {
    let ddl = format!(
        "CREATE TABLE IF NOT EXISTS {table} (\
         id BIGSERIAL PRIMARY KEY, \
         created_at TIMESTAMPTZ NOT NULL, \
         level VARCHAR(8) NOT NULL, \
         target TEXT NOT NULL, \
         message TEXT NOT NULL, \
         fields JSONB NOT NULL, \
         request_id TEXT, \
         module_path TEXT, \
         file TEXT, \
         line BIGINT, \
         thread TEXT)"
    );
    database
        .execute_unprepared(&ddl)
        .await
        .map_err(|error| format!("create table {table}: {error}"))?;
    let created_at =
        format!("CREATE INDEX IF NOT EXISTS idx_{table}_created_at ON {table} (created_at)");
    database
        .execute_unprepared(&created_at)
        .await
        .map_err(|error| format!("create index on {table}: {error}"))?;
    let request_id =
        format!("CREATE INDEX IF NOT EXISTS idx_{table}_request_id ON {table} (request_id)");
    database
        .execute_unprepared(&request_id)
        .await
        .map_err(|error| format!("create index on {table}: {error}"))?;
    Ok(())
}

async fn table_exists(database: &DatabaseConnection, table: &str) -> Result<bool, String> {
    let statement = Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "SELECT to_regclass($1) IS NOT NULL AS present",
        [Value::String(Some(table.to_owned()))],
    );
    let row = database
        .query_one_raw(statement)
        .await
        .map_err(|error| format!("table probe: {error}"))?;
    Ok(row
        .map(|row| row.try_get::<bool>("", "present").unwrap_or(false))
        .unwrap_or(false))
}

async fn run(
    database: DatabaseConnection,
    mut receiver: QueueReceiver,
    mut stop: watch::Receiver<bool>,
    settings: Settings,
) {
    let mut batch = Vec::with_capacity(settings.batch_size);
    let mut ticker = tokio::time::interval(settings.flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut retention_ticker = tokio::time::interval(settings.retention_interval);
    retention_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let retention_days = settings.retention_days;

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            _ = ticker.tick() => flush(&database, &settings.table, &mut batch).await,
            _ = retention_ticker.tick() => {
                if let Some(days) = retention_days {
                    expire(&database, &settings.table, days).await;
                }
            }
            record = receiver.recv() => match record {
                Some(record) => {
                    batch.push(record);
                    if batch.len() >= settings.batch_size {
                        flush(&database, &settings.table, &mut batch).await;
                    }
                }
                None => break,
            },
        }
    }

    while let Ok(record) = receiver.try_recv() {
        batch.push(record);
        if batch.len() >= settings.batch_size {
            flush(&database, &settings.table, &mut batch).await;
        }
    }
    flush(&database, &settings.table, &mut batch).await;
}

async fn flush(database: &DatabaseConnection, table: &str, batch: &mut Vec<LogRecord>) {
    if batch.is_empty() {
        return;
    }
    let statement = build_insert(table, batch);
    let mut last_error = String::new();
    for attempt in 0..2 {
        match database.execute_raw(statement.clone()).await {
            Ok(_) => {
                batch.clear();
                return;
            }
            Err(error) => last_error = error.to_string(),
        }
        if attempt == 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    warn_throttled(
        &LAST_WARN,
        "database sink",
        &format!(
            "batch insert failed ({} records dropped): {last_error}",
            batch.len()
        ),
    );
    batch.clear();
}

fn build_insert(table: &str, batch: &[LogRecord]) -> Statement {
    let mut sql = format!("INSERT INTO {table} {COLUMNS} VALUES ");
    let mut values = Vec::with_capacity(batch.len() * COLUMN_COUNT);

    for (index, record) in batch.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push('(');
        for offset in 1..=COLUMN_COUNT {
            if offset > 1 {
                sql.push(',');
            }
            sql.push_str(&format!("${}", index * COLUMN_COUNT + offset));
        }
        sql.push(')');

        values.push(Value::ChronoDateTimeUtc(Some(record.timestamp)));
        values.push(Value::String(Some(record.level.clone())));
        values.push(Value::String(Some(record.target.clone())));
        values.push(Value::String(Some(record.message.clone())));
        values.push(Value::Json(Some(Box::new(serde_json::Value::Object(
            record.fields.clone(),
        )))));
        values.push(Value::String(record.request_id().map(str::to_owned)));
        values.push(Value::String(record.module_path.clone()));
        values.push(Value::String(record.file.clone()));
        values.push(Value::BigInt(record.line.map(i64::from)));
        values.push(Value::String(record.thread.clone()));
    }

    Statement::from_sql_and_values(DatabaseBackend::Postgres, sql, values)
}

async fn expire(database: &DatabaseConnection, table: &str, days: u64) {
    // `days` is a parsed integer, so inlining it cannot inject SQL. The
    // batched ctid delete keeps one transaction short on huge tables.
    loop {
        let statement =
            Statement::from_string(DatabaseBackend::Postgres, retention_sql(table, days));
        match database.execute_raw(statement).await {
            Ok(result) => {
                if result.rows_affected() < RETENTION_BATCH {
                    return;
                }
            }
            Err(error) => {
                warn_throttled(
                    &LAST_WARN,
                    "database sink",
                    &format!("retention cleanup failed: {error}"),
                );
                return;
            }
        }
    }
}

fn retention_sql(table: &str, days: u64) -> String {
    format!(
        "DELETE FROM {table} WHERE ctid IN (\
         SELECT ctid FROM {table} \
         WHERE created_at < NOW() - INTERVAL '{days} days' \
         LIMIT {RETENTION_BATCH})"
    )
}

fn validate_table(table: &str) -> Result<(), String> {
    if table.is_empty() || table.len() > 40 {
        return Err("table must be 1..=40 characters".to_owned());
    }
    let mut chars = table.chars();
    let first = chars.next().expect("non-empty checked");
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err("table must match [A-Za-z_][A-Za-z0-9_]*".to_owned());
    }
    Ok(())
}

/// Registers the database plugin.
pub fn register(registry: PluginRegistry) -> PluginRegistry {
    registry.register(DatabasePlugin)
}

fn default_table() -> String {
    "runtime_logs".to_owned()
}

fn default_queue_capacity() -> usize {
    8_192
}

fn default_batch_size() -> usize {
    100
}

fn default_flush_interval() -> Duration {
    Duration::from_secs(1)
}

fn default_auto_create() -> bool {
    true
}

fn default_retention_interval() -> Duration {
    Duration::from_secs(3_600)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn record() -> LogRecord {
        LogRecord {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_owned(),
            target: "rushwind.test".to_owned(),
            message: "hello".to_owned(),
            fields: Map::from_iter([(
                "http.request_id".to_owned(),
                serde_json::Value::String("rid-1".to_owned()),
            )]),
            module_path: Some("test".to_owned()),
            file: Some("test.rs".to_owned()),
            line: Some(42),
            thread: Some("main".to_owned()),
        }
    }

    #[test]
    fn insert_statement_uses_positional_parameters_per_row() {
        let statement = build_insert("sys_runtime_logs", &[record(), record()]);
        assert!(statement.sql.contains("INSERT INTO sys_runtime_logs"));
        assert!(statement.sql.contains("($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)"));
        assert!(statement
            .sql
            .contains("($11,$12,$13,$14,$15,$16,$17,$18,$19,$20)"));
        assert_eq!(
            statement.values.as_ref().map(|values| values.0.len()),
            Some(20)
        );
    }

    #[test]
    fn table_identifier_is_validated() {
        assert!(validate_table("sys_runtime_logs").is_ok());
        assert!(validate_table("_logs").is_ok());
        assert!(validate_table("").is_err());
        assert!(validate_table("logs; DROP TABLE x").is_err());
        assert!(validate_table("1logs").is_err());
    }

    #[test]
    fn retention_sql_batches_and_ages_by_days() {
        let sql = retention_sql("sys_runtime_logs", 30);
        assert!(sql.contains("DELETE FROM sys_runtime_logs"));
        assert!(sql.contains("created_at < NOW() - INTERVAL '30 days'"));
        assert!(sql.contains("LIMIT 10000"));
    }

    #[test]
    fn register_exposes_the_database_kind() {
        assert_eq!(register(PluginRegistry::new()).kinds(), vec!["database"]);
    }

    // ---- live suite (needs a real Postgres; run with `-- --ignored`) ----
    //
    // LIVE_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:15432/postgres

    #[tokio::test]
    #[ignore = "needs a live Postgres (LIVE_DATABASE_URL)"]
    async fn live_schema_insert_and_retention_round_trip() {
        use chrono::{Duration as ChronoDuration, Utc};
        use sea_orm::Database;

        let Ok(dsn) = std::env::var("LIVE_DATABASE_URL") else {
            return;
        };
        let database = Database::connect(&dsn).await.expect("connect");
        let table = "runtime_logs_live";

        database
            .execute_unprepared(&format!("DROP TABLE IF EXISTS {table}"))
            .await
            .expect("drop");
        create_schema(&database, table).await.expect("create");

        // Fresh inserts through the sink's own statement builder.
        let batch = vec![record(), record()];
        let statement = build_insert(table, &batch);
        database.execute_raw(statement).await.expect("insert");
        // One aged row the retention pass must remove.
        let cutoff = (Utc::now() - ChronoDuration::days(40)).format("%Y-%m-%d %H:%M:%S%z");
        database
            .execute_unprepared(&format!(
                "INSERT INTO {table} (created_at, level, target, message, fields)                  VALUES ('{cutoff}', 'WARN', 'rushwind.live', 'stale', '{{}}')"
            ))
            .await
            .expect("insert stale");

        let count = |database: &DatabaseConnection, table: &str| {
            let database = database.clone();
            let table = table.to_owned();
            async move {
                let statement = Statement::from_string(
                    DatabaseBackend::Postgres,
                    format!("SELECT count(*) AS n FROM {table}"),
                );
                let row = database.query_one_raw(statement).await.expect("count");
                row.map(|row| row.try_get::<i64>("", "n").expect("n"))
                    .unwrap_or(0)
            }
        };
        assert_eq!(count(&database, table).await, 3, "fresh inserts + stale");

        expire(&database, table, 30).await;
        assert_eq!(
            count(&database, table).await,
            2,
            "retention removes only the stale row"
        );

        database
            .execute_unprepared(&format!("DROP TABLE {table}"))
            .await
            .expect("cleanup");
    }
}
