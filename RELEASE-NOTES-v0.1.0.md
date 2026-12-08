# v0.1.0 — 框架仓首个版本，随 `rushwind-flow` 审批引擎内核首发

这是 `rushwind` 框架仓的第一个 tag。此前 249 个提交一直无版本锚，下游只能钉
裸 rev；本 tag 让下游有可读的引用点。

**scope 说明**：本版本的全部增量就是最后一条提交（`243d51b`）——新增
`crates/rushwind-flow`。其余 249 个提交是 tag 之前的历史，已随此前的裸 rev
被下游使用，这里只做锚定，不逐条复述。

## 新增 crate：`rushwind-flow`

审批流内核与 SPI。7,432 行（src + 集成测试），51 项测试全绿。

- **零第三方依赖**：只用 `serde` / `serde_json` / `chrono`。不引 async
  runtime，宿主自选驱动方式。
- **`#![forbid(unsafe_code)]` + `#![deny(missing_docs)]` +
  `#![deny(clippy::pedantic)]`**：内核不含 `unsafe`，公共面全文档。
- **SPI 全同步**：`Store`（定义 / 实例 / 令牌 / 任务 / 历史五个 trait 的
  组合）、`IdentityProvider`（办理人解析）、`ExpressionEvaluator`、
  `ScriptRunner`、`Logger`、`Listener`（事件回调）、`Importer` /
  `Exporter`（格式编解码）。宿主实现这些即可，内核不假设任何持久化、身份
  或表达式模型，也不假设运行方式。
- **引擎无锁**：宿主按 instance id 串行化，状态机靠持久化驱动，进程重启
  可从存储恢复。
- **语义**：BPMN 子集（开始 / 结束 / 用户任务 / 排他·并行·包容网关 / 定时
  与边界事件 / 脚本·服务任务 / 子流程），令牌状态机 + 图遍历，定义发布前
  全量校验。`windjson`（go-wind 设计器格式）与 BPMN XML 两个内置导入器。
- **审批人类型**：`USER` / `STARTER` / `LEADER` / `POSITION` / `ROLE` 已由
  上游宿主接上；`EXPR` / `GROUP` 有枚举、宿主侧未实现（命中 fail-closed）。

## 已知边界

- `EXPR` / `GROUP` 只到枚举层，无表达式求值器、无候选组模型（任务必落到
  具体人，无「领取」态）。
- 无 async API，宿主需自备线程 / runtime 适配。
- 未发布到 crates.io，走 git 依赖。

## 下游

`rushwind-admin` v0.3.0 起钉 `rev = "243d51b"`，可直接换成
`tag = "v0.1.0"`。
