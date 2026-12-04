# logging：可插拔的多路运行日志

本文是日志域（`rushwind-logging` + `rushwind-logging-<sink>` + bootstrap `logging-*` features）的权威设计文档：契约、插件模型、装配方式、生命周期与失败语义。

## 定位

框架各层只发 `tracing` 事件（`rushwind.http` 访问行、`rushwind.panic`、`rushwind.bootstrap`、`rushwind.storage` 等），**从不安装订阅者**。日志域提供的是：

- **一个订阅者骨架**：`Registry + EnvFilter`，`RUST_LOG` 是总闸；
- **一个 sink 插件注册表**：`kind` → `LogPlugin`，sink 实现全部在独立引擎 crate；
- **一个进程级生命周期**：`Logging::start`（DB 就绪后）与 `Logging::shutdown`（排空/冲刷）。

进程级安装是**显式的例外**：`rushwind-bootstrap` 的 `logging` 门面负责 `try_init`，因为它必须早于配置加载（否则启动期故障没有出口），且 `rushwind.panic` 的 `TracingReporter` 在 panic worker 线程上运行，只有全局订阅者能收到。核心（`rushwind-core`）仍然零日志。

## 形状

```text
rushwind-logging                 契约 + 运行时（无 sink 实现）
├── config.rs   logger.yaml 解析：kind/level/exclude_targets + settings 原样
├── record.rs   LogRecord + 字段/span 捕获
├── layer.rs    RecordLayer / RecordSink / filter_for
├── queue.rs    有界 mpsc QueueSink（try_send，满则丢；enqueued/dropped/queued 计数）
├── task.rs     TaskHandle + 限频 stderr 诊断
├── plugin.rs   LogPlugin / PluginRegistry / PluginHandle / RuntimeContext
└── lib.rs      layers / init / Logging::{start,shutdown}

rushwind-logging-stdout           kind: stdout / stderr（fmt text|json，非阻塞）
rushwind-logging-file             kind: file（时间滚动 + max_size_mb 切分 + max_files，非阻塞）
rushwind-logging-database         kind: database（Postgres 运行日志表，自动建表 + 保留期清理）
rushwind-logging-fluent           kind: fluent（TCP + MessagePack forward）
rushwind-logging-http             kind: http（批量 JSON 数组 POST）
rushwind-logging-syslog           kind: syslog（RFC 5424 UDP/TCP）
rushwind-logging-loki             kind: loki（Loki push，label 分组）
rushwind-logging-otlp             kind: otlp（OTLP/HTTP JSON logs）
rushwind-logging-journald         kind: journald（Unix 原生 journal 字段）
rushwind-logging-redis            kind: redis（Redis Streams XADD）
rushwind-logging-null             kind: discard（丢弃，测试/压测；`"null"` 需引号）
rushwind-logging-memory           kind: memory（最近 N 条 ring buffer，供诊断端点）
rushwind-logging-archive          kind: archive（JSONL + gzip/zstd 压缩、按天/时滚动）
rushwind-logging-nats             kind: nats（NATS core 协议 PUB）
rushwind-logging-kafka            kind: kafka（经 rushwind-broker-kafka 引擎；request_id 作分区键）
rushwind-logging-amqp             kind: amqp（RabbitMQ amq.topic，经 rushwind-broker-rabbitmq 引擎）
rushwind-logging-pulsar           kind: pulsar（经 rushwind-broker-pulsar 引擎；request_id 作分区键）
rushwind-logging-eventlog         kind: eventlog（Windows Event Log，classic ReportEvent；仅 Windows）
rushwind-logging-governor         kind: sampling / rate_limit（包装 inner sink）
```

## 插件契约

```rust
pub trait LogPlugin: Send + Sync {
    fn kind(&self) -> &'static str;
    fn build(&self, output: &OutputConfig) -> Result<PluginOutput, String>;
}

pub struct PluginOutput {
    pub layer: Box<dyn Layer<Registry> + Send + Sync>,
    pub handle: Option<Box<dyn PluginHandle>>,
}

#[async_trait]
pub trait PluginHandle: Send {
    async fn start(&mut self, ctx: &RuntimeContext<'_>) -> Result<(), String> { Ok(()) }
    async fn shutdown(&mut self);
}
```

- `OutputConfig.settings` 是 YAML 映射原样（含 `kind/level/exclude_targets`）；插件用 `settings_as::<T>()` 只反序列化自己认识的字段。
- 运行时对每个 output 额外套一层 `filter_for(level, exclude_targets)`；插件可声明 sink 专属排除（database 固定排除 `sqlx`，防递归）。
- 第三方 sink：实现 `LogPlugin`，用 `PluginRegistry::new().register(...)` 组合，再 `rushwind_logging::init(config, registry)`。

## 配置

```yaml
logger:
  reload_interval: 5s   # 每路 level/exclude_targets 热更新轮询间隔；0s 关闭
  outputs:
    - kind: stdout
      level: info
      format: text          # text | json
      ansi: false
    - kind: file
      level: info
      dir: ./logs
      filename_prefix: rushwind
      filename_suffix: .log
      rotation: daily       # minutely | hourly | daily | never
      max_files: 14
      max_size_mb: 100      # 可选：同一时间键内按大小切分 .001/.002…
    - kind: database
      level: warn
      redact_fields: [password, token, authorization]
      table: runtime_logs   # 默认；应用可配自己的表名
      auto_create: true     # start 时建表+索引
      queue_capacity: 8192
      batch_size: 100
      flush_interval: 1s
      retention_days: 30    # 可选：start 后按小时分批 DELETE 更早的行
      retention_interval: 1h
    - kind: fluent
      endpoint: "tcp://127.0.0.1:24224"
      tag: rushwind
    - kind: http
      endpoint: "https://collector.example/ingest"
      headers:
        Authorization: "Bearer <token>"
      batch_size: 50
      flush_interval: 2s
    - kind: otlp
      endpoint: "http://127.0.0.1:4318/v1/logs"
      service_name: my-service
    - kind: syslog
      endpoint: "udp://127.0.0.1:514"
      app_name: my-service
    - kind: loki
      endpoint: "http://127.0.0.1:3100/loki/api/v1/push"
      labels: { job: my-service }
    - kind: redis
      endpoint: "redis://127.0.0.1:6379"
      stream: rushwind:logs
    - kind: archive
      dir: ./logs/archive
      rotation: daily
      compression: gzip
      upload:
        endpoint: "http://127.0.0.1:9000"
        bucket: rushwind-logs
        prefix: admin
        path_style: true
    - kind: nats
      endpoint: "nats://127.0.0.1:4222"
      subject: rushwind.logs
    - kind: kafka
      endpoint: "broker1:9092,broker2:9092"
      topic: rushwind.logs
      timeout: 5s
    - kind: amqp
      endpoint: "amqp://guest:guest@127.0.0.1:5672"
      topic: rushwind.logs       # amq.topic 的 routing key
    - kind: pulsar
      endpoint: "pulsar://127.0.0.1:6650"
      topic: persistent://public/default/rushwind-logs
    - kind: eventlog            # 仅 Windows
      level: warn
      source: rushwind
      register: false           # true 时尝试一次性注册源（需管理员）
    - kind: sampling
      probability: 0.1
      rules:
        rushwind.http: { probability: 0.5 }
        rushwind.storage: { every: 100 }
      inner:
        kind: file
        dir: ./logs
    - kind: rate_limit
      max_per_second: 200
      burst: 400
      inner:
        kind: http
        endpoint: "https://collector.example/ingest"
```

- `logger` 缺节 / `outputs` 为空 → 归一为 `stdout`（要求 stdout 插件已注册）。
- 缺省 `logger.yaml` 由应用传入 `None`；存在但损坏 = 启动失败。
- `RUST_LOG` 语义不变：未设=`info`，空串=全关，非法=回退 `info`；每路 `level` 只能收紧。
- **热更新**：文件入口（`init_from_file`）按 `reload_interval`（默认 5s，`0s` 关闭）轮询文件 mtime；每路 `level`/`exclude_targets` 改文件即生效（成功打一行 `rushwind.logging` INFO）。**输出拓扑**（增删路/换 `kind`）仍需重启；`RUST_LOG` 与 sink 设置仍是启动时读一次。
- `redact_fields`（每路可选）把同名字段值替换为 `[REDACTED]`：record sinks 在入队前脱敏；stdout/file 的 text 格式用自定义 `FormatFields`，JSON 格式用 `RedactingJson` 事件格式化器（同时脱敏 `span`/`spans` 里的字段）。只匹配顶层字段名，不递归；message 不脱敏。
- `label`（每路可选）是诊断与 `sink_stats()` 里的输出名；缺省等于 `kind`，同一 kind 多路时建议显式区分。
- 插件设置**拒绝未知键**（公共键 `kind`/`label`/`level`/`exclude_targets`/`redact_fields` 先剥离）：拼错字段名是启动错误，而不是静默忽略。

## 装配（bootstrap features）

`rushwind-bootstrap` 用可选依赖 + feature 门提供默认 registry：

| feature | 注册的 sinks |
|---|---|
| `logging` | core + `stdout`/`stderr` |
| `logging-file` | + `file` |
| `logging-database` | + `database` |
| `logging-fluent` | + `fluent` |
| `logging-http` | + `http` |
| `logging-syslog` | + `syslog` |
| `logging-loki` | + `loki` |
| `logging-otlp` | + `otlp` |
| `logging-journald` | + `journald`（Unix） |
| `logging-redis` | + `redis` |
| `logging-null` | + `discard`/`"null"` |
| `logging-memory` | + `memory`（bootstrap 重导出 `recent`/`snapshot`） |
| `logging-archive` | + `archive` |
| `logging-nats` | + `nats` |
| `logging-kafka` | + `kafka` |
| `logging-amqp` | + `amqp` |
| `logging-pulsar` | + `pulsar` |
| `logging-eventlog` | + `eventlog`（Windows） |
| `logging-governor` | + `sampling` / `rate_limit` 装饰器 |
| `logging-all` | 全部 |

应用入口：

```rust
let mut logging = rushwind_bootstrap::logging::init_from_file(
    config_dir.join("logger.yaml"),
)?;
// … 应用装配 …
logging
    .start(&rushwind_bootstrap::logging::RuntimeContext {
        database_source: Some(database_source),
    })
    .await;
// … 运行 …
logging.shutdown().await;
```

- `init_from_file` / `init_from_optional_yaml` 安装全局订阅者（`try_init`）；需要与 OTel/tracer 共存的应用用 `rushwind_logging::layers(config, registry)` 自行组合订阅者。
- `RuntimeContext.database_source` 是 database 插件唯一的运行时输入；其他插件忽略。
- 未注册的 `kind` 启动报错并列出已注册 sinks（响亮失败，不静默回退）。

## 生命周期与失败语义

| 阶段 | 行为 |
|---|---|
| 构建（init） | 插件 `build` 只做静态装配（打开文件、建队列）；错误 = 启动失败 |
| `start` | database 连接/建表、fluent/http 建 client/spawn writer；单个插件失败只禁用该路（stderr 一行），其他路与主进程继续 |
| 发射 | `RecordLayer` 只采集字段 + `try_send`，永不 await/阻塞 |
| 队列满 | 丢弃；每路首次丢弃 stderr 一行 |
| 网络/DB 失败 | 重连/重试一次后丢弃；stderr 限频 60s；不回到 tracing（防递归） |
| `shutdown` | 逐插件 drain/停 writer（每路 ≤2s），再 drop 非阻塞 guard（stdout/stderr/file 冲刷） |
| 热更新 | 文件入口按 `reload_interval` 轮询 mtime；解析失败/拓扑变化 → stderr 一行跳过并继续，不影响现有输出 |

## database 插件

- 只支持 **Postgres**（本轮边界）；`table` 默认 `runtime_logs`，校验 `[A-Za-z_][A-Za-z0-9_]*` 且 ≤40 字符。
- 独立 sea-orm 连接：池 1–2、`sqlx_logging(false)`；database sink 的 layer 再硬性排除 `sqlx` target——日志 INSERT 不会递归成新日志。
- `auto_create: true` 时在 `start` 执行 `CREATE TABLE IF NOT EXISTS` + `created_at`/`request_id` 索引；`auto_create: false` 时要求表已存在，否则禁用该路。
- 列：`id BIGSERIAL`、`created_at TIMESTAMPTZ`、`level`、`target`、`message`、`fields JSONB`、`request_id`、`module_path`、`file`、`line`、`thread`。`fields` 合并事件字段与父 span 字段；`request_id` 从 `http.request_id`/`request_id` 提取。
- 批量 INSERT `batch_size`/`flush_interval`；失败重试一次，仍失败丢弃该批。
- `retention_days`（可选）开启保留期：`start` 后立即执行一次、之后每 `retention_interval`（默认 1h）按 `created_at` 分批（每批 1 万行）`DELETE` 更早的行。清理失败只影响清理（限频 stderr），不阻塞写入。

## 其余内置 sink

| kind | 行为 |
|---|---|
| `syslog` | RFC 5424，`udp://`、`tcp://` 或 `tls://`（系统根/可选 `ca_file`）；PRI/severity 按 facility+level，MSG 是结构化 JSON |
| `loki` | Loki push API，按配置 labels + `level` 分组成 streams，line 是 JSON record |
| `otlp` | OTLP/HTTP JSON `resourceLogs`；service.name/resource attributes、severity 映射、字段转 AnyValue |
| `journald` | Unix 原生 journal 字段（PRIORITY/SYSLOG_IDENTIFIER/MESSAGE/RUSHWIND_*）；非 Unix 构建报错 |
| `redis` | Redis Streams `XADD`，可选 `MAXLEN ~`，批量 pipeline |
| `memory` | 进程内最近 N 条 ring buffer；bootstrap `logging-memory` 重导出 `recent`/`snapshot` |
| `archive` | JSONL 归档：gzip/zstd/plain、按天/时滚动、`max_files`、`max_size_mb` 按大小切分；可选 `upload` 把完成文件上传 S3/MinIO（SigV4 PutObject）；writer 用 `block_in_place`，需 multi-thread runtime |
| `nats` | NATS core 协议 `CONNECT`+`PUB`，JSON payload；无 TLS（本轮边界） |
| `kafka` | 复用 `rushwind-broker-kafka` 引擎：bootstrap 列表 `endpoint`，每条记录一个 JSON 消息；`request_id` 作 Kafka 分区键（同请求同分区有序）；publish 失败重试一次（重试前重连）仍失败丢弃 + 限频 stderr |
| `amqp` | 复用 `rushwind-broker-rabbitmq` 引擎：JSON 记录发到 `amq.topic` 交换机，`topic` 是 routing key；断线由引擎后台重拨，重试一次后丢弃 + 限频 stderr |
| `pulsar` | 复用 `rushwind-broker-pulsar` 引擎：JSON 记录发到 `topic`（`persistent://tenant/namespace/name`）；`request_id` 作分区键；失败重试一次（重试前重连）仍失败丢弃 + 限频 stderr |
| `eventlog` | Windows Event Log（Application 日志）classic `RegisterEventSource`/`ReportEvent`，经安全封装 `eventlog` crate；每条记录一行 `target: message {fields}`（超 31.8K 截断）；level 映射 Error/Warn/Informational；`register: true` 时 start 尝试注册源（需管理员，失败仅告警）。未注册源的显示面：事件在日志里、ProviderName 正确，但查看器无法渲染消息文本（系统限制）。非 Windows 构建明确报错 |
| `sampling` | 包装 `inner` sink：`every: N` 保留 1/N（第一事件保留）或 `probability: 0.0..=1.0` 概率采样；`every`/`probability` 只能设一个。`rules` 按 target 前缀给专属策略（最长前缀优先），未命中用顶层策略；顶层策略与 `rules` 都缺时默认 `every: 10`。`targets`（可选）只治理匹配前缀，其余透传 |
| `rate_limit` | 包装 `inner` sink：token bucket，`max_per_second` 补充速率，`burst` 桶容量（默认等于速率）；`rules` 按 target 前缀给专属桶（最长前缀优先），未命中用顶层策略；顶层与 `rules` 至少要有一处 `max_per_second`。`targets`（可选）只治理匹配前缀，其余透传 |
| `discard` / `"null"` | 丢弃所有事件（测试/压测/临时关一路；`null` 在 YAML 里必须加引号） |

### archive 的 S3/MinIO 上传

`archive` 的 `upload` 段可选；配置后每个文件在轮转（时间跨界或 `max_size_mb` 切分）时向 S3/MinIO 发一个 SigV4 签名的 `PutObject`：

```yaml
- kind: archive
  dir: ./logs/archive
  rotation: daily
  max_size_mb: 100
  upload:
    endpoint: "http://127.0.0.1:9000"   # MinIO；AWS 用区域端点
    bucket: rushwind-logs
    region: us-east-1                   # 缺省 us-east-1，也读 AWS_REGION / AWS_DEFAULT_REGION
    prefix: admin                       # 对象键 = {prefix}/{归档文件名}
    access_key: minioadmin              # 缺省读 AWS_ACCESS_KEY_ID
    secret_key: minioadmin              # 缺省读 AWS_SECRET_ACCESS_KEY
    session_token: ""                   # 可选，缺省读 AWS_SESSION_TOKEN
    path_style: true                    # true 走 /bucket/key（MinIO）；false 走 bucket.host（AWS virtual-host）
    backfill: true                      # 启动时补传本地未标记文件
    retry_interval: 5m                  # 周期重扫未上传文件的间隔
    delete_after_upload: false          # true 时成功上传后删除本地文件（对象键加 run 后缀）
    server_side_encryption: AES256      # 可选：AES256 | aws:kms
    sse_kms_key_id: ""                  # 可选：aws:kms 的 key id
    timeout: 10s
```

- 对象键固定 `{prefix}/{归档文件名}`；`Content-Type` 按压缩格式给 `application/gzip` / `application/zstd` / `application/octet-stream`。
- 成功上传后写 `<dir>/.uploaded/<文件名>` 标记；启动扫描（`backfill: true`）与每 `retry_interval` 的重扫只补传没有标记的文件，`max_files` 清理旧文件时一并删除标记。正在追加的活动文件不会被重扫上传。
- `delete_after_upload: true` 时上传成功后删除本地文件；为避免重启后同名归档覆盖旧对象，对象键追加进程级 `.run_id` 后缀。
- `server_side_encryption`（`AES256`/`aws:kms`）与 `sse_kms_key_id` 透传为 S3 SSE 头。单文件超过 5 GiB 会明确报错并保留本地文件（不做 multipart，用 `max_size_mb` 控制）。
- 上传失败重试一次（200ms），仍失败则保留本地文件 + stderr 限频告警，等待下一轮重扫；停止时最后一个文件只给 2s 上传预算，超时同样保留本地、下次启动补传。
- 本地文件不因上传删除，保留期仍由 `max_files` 管；不自动建桶、不做 multipart（单文件需低于 S3 PutObject 的 5GB 上限，用 `max_size_mb` 控制）。
- 不跟随重定向：endpoint 与 `region` 不匹配时 AWS 的 301 会作为错误暴露，而不是把 PUT 重放。
- 凭据只从配置或环境读取，不实现实例角色/SSO 链。

## 可观测性

`rushwind_logging::sink_stats()`（bootstrap 重导出 `rushwind_bootstrap::logging::sink_stats`）返回所有存活 sink 的 `SinkStats` 快照，按 `label` 再按 `name` 排序：

| 字段 | 含义 |
|---|---|
| `name` / `label` | sink kind 与输出标签（`label` 缺省等于 kind；同名 kind 多路时建议显式设 `label`） |
| `capacity` | 队列容量或非阻塞缓冲行数 |
| `queued` | 当前排队记录数（仅队列型 sink；流式 sink 为 `null`） |
| `enqueued` | 进程启动以来入队数（仅队列型 sink） |
| `dropped` | 因队列/缓冲满而丢弃的记录数 |

队列型 sink 覆盖 database、archive、fluent、http、syslog、loki、otlp、journald、redis、nats；stdout/file 通过 `tracing-appender` 的 `error_counter` 上报 `capacity` + `dropped`。应用可把该快照挂到自己的 metrics/health 面。

## 写一个 sink 插件

1. 新建 `crates/rushwind-logging-<name>`，依赖 `rushwind-logging` 与协议栈；
2. 实现 `LogPlugin::build`：解析 `OutputConfig`，返回 `PluginOutput { layer, handle }`；
3. 需要异步资源时实现 `PluginHandle::start/shutdown`（队列 receiver 放 handle，start 里 spawn）；
4. `pub fn register(registry: PluginRegistry) -> PluginRegistry` 暴露注册入口；
5. 在 bootstrap 加 `logging-<name>` feature + 可选依赖 + `default_registry` 一行（或应用显式注册）。

## 测试锚点

- `crates/rushwind-logging`：配置解析（含未知键拒绝）、字段/span 捕获、level/target 过滤、text/JSON 脱敏、队列计数。
- 各插件 crate：默认值/注册表、Fluent MessagePack 帧、HTTP 批量体、Database 占位符/表名校验/保留期 SQL、file 大小切分与命名、archive 标记与补传扫描、SigV4 签名向量。
- `crates/rushwind-bootstrap/tests/logging.rs`（`--features logging-all`）：file sink 落盘 + shutdown 冲刷 + unknown kind 列出已注册 sinks。
