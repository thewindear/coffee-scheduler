# Change: 优化 Redis 任务 Hash (`cs:task:<task_id>`) 字段与终态内存占用

## Why

当前每个任务在 Redis 中对应的 `cs:task:<task_id>` Hash 存在以下内存浪费问题：

1. **运行中写入大量冗余与空值字段**：包括 key 名已包含的 `task_id`、UUIDv7 可反解的 `created_at_ms`、大量空字符串占位（`idempotency_key=""`、`business_id=""`、`task_type=""`、`business_request_id=""`），以及默认即可推导的 `task_kind="normal"`、`retry_count="0"`、`lease_generation="0"`。
2. **终态仍长期保留大体积字段**：任务进入 `SUCCEEDED` 或 `DEAD` 后，仍然完整保留 `payload`、`receipt`（单条最高 16KB）及全部调度期字段，且默认 `TASK_HASH_TTL_SECONDS` 高达 `86400` 秒（24 小时）。在日均千万级任务规模下，Redis 仅终态任务就可能占用数十 GB 内存。

本项目为全新项目，无历史存量数据兼容包袱，应直接精简 `cs:task:<task_id>` 在运行中与终态的数据结构，并收紧默认终态 TTL，显著降低 Redis 内存占用。

## What Changes

- **运行中任务字段安全精简**：在任务提交（`dispatcher.submit_task`）、重试入队（`dispatcher._retry_task`）及派发投影（`delivery_dispatcher.project_task`）中，移除 `task_id`、`created_at_ms`，跳过所有空字符串字段，并省略默认值字段（`task_kind == "normal"`、`retry_count == 0`、`lease_generation == 0`），保留可读字段名。
- **终态任务转为极简存根（Tombstone）**：任务进入 `SUCCEEDED` 或 `DEAD` 时，不再向 Redis Hash 写入大字段 `receipt`（`ack` 仅保留 `receipt_hash` 用于幂等校验），并清理 `payload`、`receipt`、`lease_ttl`、`max_retries`、`priority`、`scheduled_at`、`idempotency_key`、`business_request_id`、`artifacts`、`source_task_id`、`completion_id`、`step`、`parent_task_id`、`rerun_of_task_id` 等非必要字段；仅保留 `ack` 幂等与鉴权必需的极小字段集合。
  - `ack.lua` 与 `nack.lua` 在脚本内直接 `HDEL` 清理（调用方在执行 Lua 前已完成 `snapshot` 读取与异步刷盘准备）。
  - `reap_lease.lua` 进入 `DEAD` 时由 `scheduler_loop.py` 在读取 `snapshot` 并入队 `AsyncFlusher` 后完成清理，确保 `normal` 任务超时进死信时 `payload` 仍能完整落库 MySQL。
- **终态查询回源 MySQL 策略**：`dispatcher._get_task` 读到 Redis 中 `status in ("SUCCEEDED", "DEAD")` 时，优先查询 MySQL 返回包含完整 `payload` 与 `receipt` 的详情（同时保证死信 `retry_task` 拿回完整 `payload`）；若 MySQL 尚未落盘最新终态（如 `normal` 任务处于异步刷盘窗口内），则回退使用 Redis 终态存根兜底返回最新状态。
- **默认 TTL 调整**：将 `app/core/config.py` 中 `task_hash_ttl_seconds` 的默认值从 `86400` 调整为 `300`（5 分钟），仍支持通过环境变量 `TASK_HASH_TTL_SECONDS` 按需配置。
- **补充自动化测试**：验证运行中 Hash 字段精简、终态存根字段清理、`ack` 幂等重试、终态查询回源 MySQL 与异步窗口兜底、死信重试恢复完整 `payload` 以及默认 TTL 生效。

## 不包含 / Non-goals

- 不改变任何对外 REST API 路径、请求/响应数据结构或状态机语义。
- 不将 Hash 字段名改为单字母缩写（保持字段名可读便于排查）。
- 不移除运行中任务在 Redis 中的 `payload`（`pull` 仍直接从 Redis 返回 `payload`，避免增加 MySQL 读压力）。
- 不调整 `idempotency_ttl_seconds` 默认值或 `cs:idemp:*` 防重机制。
- 不修改 MySQL 表结构或 `AsyncFlusher` 异步落库模型。

## Impact

- 涉及 `app/core/config.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/scheduler_loop.py`、`app/lua/ack.lua`、`app/lua/nack.lua`、`app/lua/reap_lease.lua` 及相关单元测试。
- 在日均千万级任务规模下，单条终态存根体积可从 1–2KB+ 降至 ~200B，配合 300 秒默认 TTL，Redis 终态内存占用可降低两个数量级以上。
