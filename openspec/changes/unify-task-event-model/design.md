# Design: 统一 Task 与 Event 正交调度模型

## 1. 领域模型与数据表设计

将原 `normal / source / processing` 三分法拆解为正交的 **Task（执行）** 与 **Event（结果与扇出）**。

### 1.1 `task_records`（统一任务表）
- 移除 `task_kind`、`source_task_id`、`completion_id`（关联产出事件改为从 `event_records.source_task_id` 反向关联，或在回执/响应中返回 `emitted_event_id`）、`processing_result` 字段限制。
- 保留通用调度字段：`task_id`、`queue`、`priority`、`status`、`idempotency_key`、`payload`、`receipt`、`retry_count`、`worker_id`、`worker_service`、`lease_seconds`、`max_retries`、`scheduled_at`、`pulled_at`、`finished_at`、`created_at`、`updated_at`、`lease_generation`、`rerun_of_task_id`。
- 新增/统一血缘与触发来源字段：
  - `trace_id`（`String(36)`，全局链路 ID；直接提交的任务若未指定则生成新的 UUIDv7；由事件派发的任务继承事件的 `trace_id`）。
  - `trigger_event_id`（`String(36)`，可空；由事件订阅派发时填入上游 `event_id`）。
  - `depth`（`Integer`，默认 `0`；直接提交的任务为 `0`，由事件派发的任务为 `event.depth + 1` 或保留事件当前深度并在发射下一事件时递增）。
  - `recipient_service`、`step`（可空；由订阅派发生成时记录目标服务与步骤名）。
- 索引保留按天 RANGE 分区与 `(status, created_at)` / `(trace_id, created_at)` 查询索引。

### 1.2 `event_records`（事件记录表，演进自 `task_completions`）
- `event_id`（`String(36)`，主键，UUIDv7）。
- `business_id`、`event_type`、`business_request_id`。
- `trace_id`（`String(36)`，非空；根事件自生成 UUIDv7，衍生事件继承父链路 `trace_id`）。
- `parent_event_id`（`String(36)`，可空；由任务 ACK 发射且该任务存在 `trigger_event_id` 时填入）。
- `source_task_id`（`String(36)`，可空；由 `POST /tasks/{id}/ack` 发射时填入且带唯一约束 `uk_event_source_task`，自驱 `POST /events` 上报时为 `NULL`）。
- `depth`（`Integer`，非空，默认 `0`）。
- `producer_service`（`String(64)`）、`producer_id`（`String(128)`）。
- `idempotency_key`（`String(128)`，可空；与 `(business_id, event_type)` 组成联合唯一索引 `uk_event_idempotency`，仅在非空时约束幂等去重）。
- `receipt_hash`（`String(64)`，SHA-256，校验同一 `idempotency_key` 或 ACK 重放的内容一致性）。
- `summary`、`artifacts`、`extra`、`recipient_snapshot`（JSON）。
- `artifact_expires_at_ms`、`artifact_deleted`、`emitted_at_ms`、`created_at`。

### 1.3 `event_type_configs` & `event_subscriptions` & `delivery_dispatches`
- **`event_type_configs`**（替代 `task_type_configs`）：主键 `(business_id, event_type)`，不再包含强制绑定的 `queue` 列；包含 `enabled`、`artifact_retention_seconds`、`e2e_timeout_seconds`、`default_services`、`shared_grants`。
- **`event_subscriptions`**（替代 `result_subscriptions`）：主键 `(business_id, event_type, recipient_service, step)`，字段包含 `queue`、`delivery_mode`（`http` / `kafka`）、`kafka_topic`、`enabled`。
- **`delivery_dispatches`**：将 `completion_id` / `source_task_id` 替换为 `event_id`、`trace_id`，其余状态机（`PENDING` / `DISPATCHED` / `KAFKA_PUBLISHED` / `FAILED`）、`normal_dedup_key`、`rerun_idempotency_key` 与 `processing_task_id`（可重命名为 `target_task_id`）完全沿用。

---

## 2. 核心流转与防环机制

### 2.1 深度计算与防环规则
- 自驱 `POST /api/v1/events`：生成新 `trace_id = event_id`，`depth = 0`，`parent_event_id = NULL`，`source_task_id = NULL`。
- 直接提交 `POST /api/v1/tasks`：生成新 `trace_id = task_id`，`depth = 0`，`trigger_event_id = NULL`。
- 事件派发生成下游 `Task`：`task.trace_id = event.trace_id`，`task.trigger_event_id = event.event_id`，`task.depth = event.depth + 1`。
- `Task` ACK 时附带 `emit_event`：
  - 若 `task.depth >= settings.max_event_depth`（默认 `8`），直接拒绝本次事件发射并返回 `422 Unprocessable Entity`（记录结构化告警日志 `event_depth_exceeded`），防止环路或无限裂变打满队列与数据库。
  - 否则新事件继承 `trace_id = task.trace_id`，`parent_event_id = task.trigger_event_id`，`depth = task.depth`。

### 2.2 高并发无锁发射与批量上报
1. **公共核心函数 `_emit_event_in_tx(session, ...)`**：
   - 从 `MetadataCache` 无锁读取 `(business_id, event_type)` 的配置与已启用订阅列表（绝不加 `SELECT ... FOR UPDATE`）。
   - 计算 `receipt_hash`、写入 `EventRecord` 并批量生成 `DeliveryDispatch(status="PENDING")`。
2. **批量上报 `POST /api/v1/events/batch`（最多 500 条）**：
   - 先批量校验权限与 `EventTypeConfig`（走缓存）。
   - 在**单个 MySQL 事务**内先按 `(business_id, event_type, idempotency_key)` 批量 `SELECT` 已存在事件以处理幂等命中；对未命中的事件批量构造 `EventRecord` 与 `DeliveryDispatch`，通过 `session.add_all()` 一次事务提交。
   - 若并发请求命中同一 `idempotency_key` 触发 `IntegrityError`，回滚后按唯一键查回已存在记录并比对 `receipt_hash`（一致则返回 `deduplicated: true`，冲突则返回 `409 Conflict`）。
3. **后台派发（`DeliveryDispatcher`）**：
   - 保持现有连续排空循环、`WHERE event_id IN (...)` 批量预加载以及 Redis Pipeline 批量入队投影，零 N+1 查询。

---

## 3. API 契约概览

| 接口 | 方法 | 说明 |
|---|---|---|
| `/api/v1/tasks` | `POST` | 仅按 `queue` 提交执行任务（移除 `task_type` 分支） |
| `/api/v1/tasks/{task_id}/ack` | `POST` | 完成任务；可选传 `emit_event` 顺带发射新事件 |
| `/api/v1/events` | `POST` | 自驱上报单条事件并触发订阅派发 |
| `/api/v1/events/batch` | `POST` | 高并发批量上报事件（单事务，最多 500 条） |
| `/api/v1/events/{event_id}` | `GET` | 查询事件详情、摘要、产物与接收方快照 |
| `/api/v1/events/{event_id}/deliveries` | `GET` | 查询该事件派发到各下游的执行状态 |
| `/api/v1/events/{event_id}/artifacts` | `GET` | 查询该事件关联的产物列表 |
| `/api/v1/events/{event_id}/deliveries/{svc}/{step}/rerun` | `POST` | 复用该事件产物单步补跑指定下游 |
| `/api/v1/traces/{trace_id}` | `GET` | 按 `trace_id` 查询多跳事件与任务血缘树 |
| `/api/v1/admin/event-types/...` | `PUT/GET/DELETE` | 管理 `EventTypeConfig`（无需配置队列） |
| `/api/v1/admin/subscriptions` | `POST/GET/PATCH` | 管理绑定到 `event_type` 的下游订阅 |

---

## 4. 验证方案

1. **自驱上报与并行扇出**：调用 `POST /api/v1/events` 上报 `feed.raw`，验证无采集队列/租约开销，直接写入 `EventRecord(source_task_id=NULL)` 并由 `DeliveryDispatcher` 并行派发到 `feed.etl` 与 `feed.qa` 两个队列的 `Task`。
2. **多层 DAG 链路与深度防环**：`feed.etl` Worker ACK 时附带 `emit_event(event_type="feed.cleaned")`，验证下游质检收到 `parent_event_id` 与同 `trace_id`；构造超过 `max_event_depth` 的循环发射，验证被 `422` 拦截。
3. **高并发批量上报与幂等冲突**：并发调用 `POST /api/v1/events/batch` 与重复 `idempotency_key`，验证无锁等待、相同内容返回 `deduplicated=True`、不同内容返回 `409`。
4. **单步补跑与链路查询**：验证 `GET /api/v1/traces/{trace_id}` 返回完整多跳节点，且对自驱事件执行 `POST /api/v1/events/{event_id}/deliveries/{svc}/{step}/rerun` 成功生成新任务。
