[简体中文](02-architecture-and-concepts.md) | [English](../en/02-architecture-and-concepts.md)

# 02. 核心概念与架构

本章介绍 Coffee Scheduler 的系统架构、双存储设计、`task_kind` 任务分类、生命周期状态机以及保证高可靠调度的核心机制。

---

## 1. 架构概览（Pull 模式）

Coffee Scheduler 采用 **Pull（拉取）模式**：调度器不主动向 Worker 推送 HTTP 请求，而是由 Worker 主动调用 `/api/v1/tasks/pull` 领取任务，从而天然支持负载均衡、弹性扩缩容和防火墙隔离。

```mermaid
flowchart LR
    P["业务生产端 / Cron"] -->|"POST /api/v1/tasks"| API["FastAPI 无状态网关"]
    W["Worker 集群（Pull / Heartbeat / ACK / NACK）"] <-->|"HTTP + Bearer Token"| API
    API <-->|"Lua 原子脚本（热路径）"| R["Redis（Delay / Ready / Lease / DLQ）"]
    API <-->|"强同步 / 异步刷盘"| M["MySQL（按天 RANGE 分区 + 配置表）"]
    S["Scheduler Engine"] -->|"Delay Pump（到期搬运）"| R
    S -->|"Lease Reaper（过期租约回收）"| R
    S -->|"Cron Scanner（定时生成）"| R
    S -->|"Async Flusher（批量刷盘）"| M
    S -->|"Result Delivery（结果派发）"| M
```

### 为什么是 Redis + MySQL 双存储？

- **Redis（热路径调度）**：所有高频调度动作（`enqueue`、`pull`、`heartbeat`、`ack`、`nack`、`pump`、`reap_lease`）均通过 **Redis Lua 脚本**原子执行，无锁竞争、延迟极低。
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

---

## 2. 三种任务类型：`normal`、`source`、`processing`

Coffee Scheduler 通过 `task_kind` 区分任务所处的业务模式：

| 维度 | `normal`（普通任务） | `source`（源任务） | `processing`（下游处理任务） |
|---|---|---|---|
| **提交方式** | `POST /api/v1/tasks` 传 **`queue`** | `POST /api/v1/tasks` 传 **`task_type`**（需启用结果派发） | **不由业务方提交**；当 `source` 任务 ACK 时由调度器自动派发 |
| **典型场景** | 独立异步任务（发邮件、单次抓取） | 上游采集/计算任务（如 `amz.collect.product`） | 下游清洗/入库/通知任务（如 `etl-amz` 的 `clean-and-load`） |
| **Payload** | 业务自定义 JSON | 业务原始输入（如 ASIN、URL） | 自动封装上游 ACK 的 `summary`、`artifacts`、`step`、`source_task_id`、`completion_id` |
| **ACK 产出** | 可选 `summary` / `artifacts` | 提交 `summary` + `artifacts`，触发下游派发并返回 `dispatch_count` | 提交 `processing_result`（下游处理回执），不再继续派发 |
| **持久策略** | 走 `Async Flusher` 异步批量刷盘 | 关键状态同步写入 MySQL，支持链路追踪 | 关键状态同步写入 MySQL，关联 `source_task_id` 与 `completion_id` |
| **补跑方式** | `POST /tasks/{id}/retry`（死信重试） | `POST /tasks/{id}/rerun`（重跑整条源任务） | `POST /tasks/{source_id}/deliveries/{svc}/{step}/rerun`（复用已存结果补跑单步） |

> [!IMPORTANT]
> 提交任务时，`queue` 与 `task_type` **必须二选一**，同时传入会被校验拦截（422）。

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

---

- 上一章：[01. 快速开始](./01-quickstart.md)
- 下一章：[03. 服务接入、凭证与权限模型](./03-auth-and-rbac.md)
