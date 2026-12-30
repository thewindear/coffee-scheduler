[简体中文](02-architecture-and-concepts.md) | [English](../en/02-architecture-and-concepts.md)

# 02. 核心概念与架构

本章介绍 Coffee Scheduler 的系统架构、双存储设计、统一 `Task + Event` 正交模型、生命周期状态机以及保证高可靠调度的核心机制。

---

## 1. 架构概览（Pull 模式）

Coffee Scheduler 采用 **Pull（拉取）模式**：调度器不主动向 Worker 推送 HTTP 请求，而是由 Worker 主动调用 `/api/v1/tasks/pull` 领取任务，从而天然支持负载均衡、弹性扩缩容和防火墙隔离。

```mermaid
flowchart LR
    P["业务生产端 / Cron"] -->|"POST /api/v1/tasks"| API["FastAPI 无状态网关"]
    C["自驱采集端"] -->|"POST /api/v1/events(/batch)"| API
    W["Worker 集群（Pull / Heartbeat / ACK+emit_event / NACK）"] <-->|"HTTP + Bearer Token"| API
    API <-->|"Lua 原子脚本（热路径）"| R["Redis（Delay / Ready / Lease / DLQ）"]
    API <-->|"强同步 / 异步刷盘"| M["MySQL（按天 RANGE 分区 + 事件/订阅表）"]
    S["Scheduler Engine"] -->|"Delay Pump（到期搬运）"| R
    S -->|"Lease Reaper（过期租约回收）"| R
    S -->|"Retention Cleaner（超期淘汰）"| R
    S -->|"Cron Scanner（定时生成）"| R
    S -->|"Async Flusher（批量刷盘）"| M
    S -->|"Delivery Dispatcher（事件订阅派发）"| M
```

### 为什么是 Redis + MySQL 双存储？

- **Redis（热路径调度）**：所有高频调度动作（`enqueue`、`pull`、`heartbeat`、`ack`、`nack`、`pump`、`reap_lease`、`expire_task`）均通过 **Redis Lua 脚本**原子执行，无锁竞争、延迟极低。
- **MySQL（持久化与查询）**：`task_records` 使用 **按天 RANGE 分区 + UUIDv7**，配合 `Async Flusher` 批量落盘（普通任务）或状态强同步（派发链路任务），兼顾海量历史查询与审计能力。

### Redis 核心数据结构

| Key | 类型 | 说明 |
|---|---|---|
| `cs:task:{task_id}` | Hash | 运行中存最小必要调度字段；进入 `SUCCEEDED` / `DEAD` 终态后清理 `payload`、`receipt` 等大字段，仅保留极简存根（默认 TTL 300s），完整详情回源 MySQL |
| `cs:idemp:{key}` | String | 幂等去重键（`SET NX EX`） |
| `cs:delay:{shard}` | ZSET | 延迟队列（score = 执行时间戳），默认 16 片分片 |
| `cs:ready:{queue}` | ZSET | 就绪优先级队列（score = 优先级与时间复合分值） |
| `cs:lease:{queue}` | ZSET | 执行中租约集合（score = 过期时间戳） |
| `cs:dlq:{queue}` | List | 死信队列（存放 `DEAD` 任务的 `task_id`） |
| `cs:queue_cfg:{queue}` | Hash | 队列运行时配置缓存（`paused`、`default_max_retries`、`default_lease_seconds`） |
| `cs:worker_activity:{queue_hash}:{worker_hash}` | String | 在线 Worker 活跃状态快照（JSON，含 `EX` 心跳 TTL） |
| `cs:worker_index` | ZSET | 在线 Worker 活跃键索引（score = 过期时间戳 ms），供队列与 Worker 监控 O(活跃 Worker 数) 检索，避免全库 `SCAN` |

---

## 2. 统一 `Task + Event` 正交模型

Coffee Scheduler 将**任务执行调度（Task）**与**业务结果传播（Event）**彻底解耦为正交的两层，不再区分 `normal` / `source` / `processing`：

| 概念 | 职责与核心字段 | 创建与触发方式 |
|---|---|---|
| **Task（`task_records`）** | 统一的可执行任务单元，共享同一套生命周期（`enqueue -> pull -> heartbeat -> ack/nack`、重试、DLQ、租约代次）。携带血缘字段 `trace_id`、`trigger_event_id`、`depth`、`step`、`recipient_service` | 1. 业务通过 `POST /api/v1/tasks` 直接向指定 `queue` 提交<br/>2. 调度器在收到事件后按订阅自动派发到下游 `target_queue` |
| **Event（`event_records`）** | 不可变的业务产出事件，记录 `event_id`、`event_type`、`business_id`、`trace_id`、`parent_event_id`、`source_task_id`、`depth`、`summary`、`artifacts`、`extra` 与 `idempotency_key` | 1. **自驱直接上报**：`POST /api/v1/events` 或 `POST /api/v1/events/batch`（单次最多 500 条）<br/>2. **任务 ACK 顺带发射**：`POST /api/v1/tasks/{task_id}/ack` 携带可选 `emit_event` |
| **EventTypeConfig（`event_type_configs`）** | 以 `(business_id, event_type)` 为主键配置事件策略（`enabled`、`kafka_topic`、`kafka_partitions`、`artifact_retention_seconds`、`e2e_timeout_seconds`），**不强制绑定队列** | 通过 `/api/v1/admin/event-types` 或 `python -m app.admin upsert-event-type` 热更新 |
| **EventSubscription（`event_subscriptions`）** | 定义 `(business_id, event_type, recipient_service, step)` 的下游路由，派发到目标队列 `target_queue` | 通过 `/api/v1/admin/subscriptions` 或 `python -m app.admin open-subscription` 热更新 |

> [!TIP]
> **原生多层 DAG 与防环保护**：任何队列中的任务在 ACK 时都可以再次发射新事件（继承 `trace_id`、`parent_event_id = task.trigger_event_id`、`depth = task.depth + 1`），从而自然串联多层流水线；系统通过 `MAX_EVENT_DEPTH`（默认 `8`）强制拦截环路死循环。下游单步失败时，可通过 `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` 复用已存事件摘要与产物直接补跑。

---

## 3. 任务生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> DELAYED: "delay_seconds > 0 或 run_at_ms 在未来"
    [*] --> READY: "立即就绪"
    DELAYED --> READY: "Delay Pump 搬运到期任务"
    READY --> RUNNING: "Worker Pull 领取并签发租约"
    RUNNING --> SUCCEEDED: "Worker ACK（校验 lease_generation）"
    RUNNING --> DELAYED: "Worker NACK（retryable=true 且未超重试上限）"
    RUNNING --> DELAYED: "Lease Reaper 租约超时回收（未超重试上限）"
    RUNNING --> DEAD: "NACK（retryable=false）或重试耗尽"
    DEAD --> READY: "人工重试（单任务 retry 或 DLQ 批量 retry）"
    DELAYED --> EXPIRED: "超过保留时长（expire 策略）"
    READY --> EXPIRED: "超过保留时长（expire 策略）"
    DEAD --> EXPIRED: "超过保留时长（expire 策略）"
```

---

## 4. 核心调度机制

### 4.1 优先级队列（0–9）
- `priority` 取值 `0`（最低）到 `9`（最高），默认 `5`。
- 同一队列内高优先级任务优先被 `pull`；同优先级严格按照入队时间 FIFO 出队。

### 4.2 延迟与定时投递
- **`delay_seconds`**：相对当前时间延迟 N 秒投递。
- **`run_at_ms`**：指定 Unix 毫秒级精确执行时间戳。
- 任务先进入 `cs:delay:{shard}` 分片 ZSET，由调度引擎的 **Delay Pump**（默认每 `50ms`）批量搬运到 `cs:ready:{queue}`。

### 4.3 幂等投递（`idempotency_key`）
- 传入 `idempotency_key` 后，在 `IDEMPOTENCY_TTL_SECONDS`（默认 24 小时）窗口内重复提交相同 Key 会直接返回原 `task_id`，且响应中 `deduplicated: true`，不会重复入队。

### 4.4 租约（Lease）、心跳与代次（`lease_generation`）
- 每次 `pull` 都会为任务分配一个租约过期时间（`lease_expire_at_ms`）并递增 **`lease_generation`**（首次领取为 `1`）。
- 若任务耗时较长，Worker 应在到期前调用 `/heartbeat` 续租（Python SDK `Worker(..., auto_renew=True)` 会自动在剩余租约的 `1/3` 处续租）。
- **防脑裂保护**：若 Worker A 宕机或卡顿导致租约超时，**Lease Reaper** 会将任务回收重投；Worker B 领取后 `lease_generation` 变为 `2`。此时若恢复过来的 Worker A 仍持 `lease_generation=1` 提交 ACK，服务端会直接返回 **`409 Conflict`**，防止旧实例覆盖新实例的结果。

### 4.5 指数退避重试与死信队列（DLQ）
- 发生可重试失败（`NACK retryable=true` 或租约超时）时，调度器按 `RETRY_BASE_DELAY_MS * 2^(retry_count - 1)` 计算退避时间后重新放回延迟队列。
- 当 `retry_count >= max_retries` 或 Worker 显式上报 `retryable=false` 时，任务进入 `DEAD` 状态并写入 `cs:dlq:{queue}`，等待人工排查后通过单任务重试或批量重跑恢复。
- **计数区分**：`retry_count` 记录单轮执行中的 Worker 自动重试次数，任务重跑时会清零；`dlq_retry_count` 记录任务累计从 `DEAD` 状态触发重跑的次数，以 MySQL `task_records` 为持久真相源并跨再次失败保留，对 `SUCCEEDED` 任务的手动补跑不递增该计数。
- **DLQ 索引自愈与对账**：`cs:dlq:{queue}` 仅作为 `DEAD` 任务的 Redis 索引列表。读取或批量重试 DLQ（含自动重试）时会惰性剔除已失效（404 / 非 `DEAD` / 跨队列）或重复的指针；同时调度器内置后台对账循环 `sched-dlq-reconcile`（默认每 5 分钟，分布式锁保护）并在历史任务清理删除 `DEAD` 记录后立即触发，所有移除均通过原子 Lua 脚本校验，绝不删除真实 `DEAD` 任务。

### 4.6 队列任务保留期与自动清理（Retention）
- 全局默认保留时长为 **3 天（`259200` 秒）**，可在管理端按队列通过 `task_retention_seconds` 覆盖（`0` 表示永不过期）并通过 `task_retention_action` 选择超期处理策略：
  - `expire`（默认）：清理 Redis 后将 MySQL `task_records.status` 更新为 `EXPIRED`，并写入 `{"error_code": "RETENTION_EXPIRED", ...}` 回执以便排查。
  - `delete`：清理 Redis 后分批物理删除对应的 `task_records` 行（不删除 `event_records` 或 `delivery_dispatches`）。
- 后台 `sched-retention` 循环通过原子脚本 `app/lua/expire_task.lua` 移除超龄的 `READY` / `DELAYED` / `DEAD` 任务，并严格跳过正在执行中（`RUNNING`）的任务。

---

- 上一章：[01. 快速开始](./01-quickstart.md)
- 下一章：[03. 服务接入、凭证与权限模型](./03-auth-and-rbac.md)
