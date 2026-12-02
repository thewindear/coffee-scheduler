# Change: 统一 Task 与 Event 正交调度模型

## Why

当前系统将任务硬拆分为 `normal`、`source` 与 `processing` 三种 `task_kind`，并把下游订阅派发（Result Delivery）强绑定在“`source` 任务被 `pull` 后调用 `ack`”这一条路径上，导致两类典型生产需求受阻：

1. **自驱采集无法接入订阅派发**：推荐流采集、长连接监听等自主运行服务没有上游下发和 `pull` 阶段，无法在不伪造队列和 `source` 任务的前提下触发并行下游（如同时派发给 ETL 与质检）。
2. **多层流水线被固定两层模型锁死**：`processing` 任务完成后无法继续触发下一跳订阅，且 `task_type` 强绑定单一采集队列，在全新项目无历史兼容包袱的情况下带来了不必要的复杂度与概念割裂。

将系统重构为正交的 **Task（执行调度）+ Event（结果事件与订阅扇出）** 统一模型后，既能以极低心智负担覆盖“自驱上报”“有上游任务触发”与“任意多层 DAG 串联/并行”，又能完全继承现有的高并发无锁热路径与批量派发基础设施。

## What Changes

- **模型正交化重构（移除 `normal` / `source` / `processing` 三分法）**：
  - **统一 `Task`（`task_records`）**：所有队列中的可执行任务共享同一套生命周期（`enqueue -> pull -> heartbeat -> ack/nack`、重试、DLQ、租约代次保护）。新增血缘字段 `trace_id`、`trigger_event_id`、`depth`（默认 `0`）、`step`、`recipient_service`，移除 `task_kind`、`source_task_id`、`processing_result` 等人工限制字段。
  - **独立 `Event`（`event_records`，由 `task_completions` 演进）**：记录不可变业务产出事件，包含 `event_id`（UUIDv7）、`event_type`、`business_id`、`business_request_id`、`trace_id`、`parent_event_id`（可空）、`source_task_id`（可空：自驱上报为 `NULL`，Task ACK 发射时填入）、`depth`（根事件为 `0`）、`producer_service`、`producer_id`、`idempotency_key`（可空，按 `(business_id, event_type, idempotency_key)` 唯一去重）、`summary`、`artifacts`、`extra`、`recipient_snapshot`、`artifact_expires_at_ms`、`artifact_deleted`、`emitted_at_ms`。
  - **`EventTypeConfig`（`event_type_configs`，替代 `task_type_configs`）**：以 `(business_id, event_type)` 为主键，**彻底解耦强制队列绑定**，保留 `enabled`、`artifact_retention_seconds`、`e2e_timeout_seconds`、`default_services`、`shared_grants`。
  - **`EventSubscription`（`event_subscriptions`，替代 `result_subscriptions`）**：以 `(business_id, event_type, recipient_service, step)` 订阅事件类型并路由至 `target_queue` 或 Kafka `kafka_topic`。
  - **`DeliveryDispatch`（`delivery_dispatches`）**：关联 `event_id` 与 `trace_id`（替代 `completion_id` / `source_task_id`），派发生成统一的下游 `Task`（携带 `trigger_event_id = event_id`、`trace_id = event.trace_id`、`depth = event.depth + 1`）。
- **两种统一的事件发射入口**：
  1. **自驱直接上报**：新增 `POST /api/v1/events`（单条）与 `POST /api/v1/events/batch`（单次最多 500 条，单 MySQL 事务批量落库），要求对 `(business_id, event_type)` 具备 `event_emit`（或 `submit`）权限；基于 `idempotency_key` 幂等去重并返回既有 `event_id`、`trace_id`、`dispatch_count` 与 `deduplicated` 标记。
  2. **任务 ACK 顺带发射**：`POST /api/v1/tasks/{task_id}/ack` 接收可选的 `emit_event`（含 `event_type`、`summary`、`artifacts`、`extra`、`recipient_services`），任何队列中的任务（无论是直接提交还是由上游事件触发）均可在完成时发射新事件，从而原生支持多层流水线；同时透传 `trace_id`、设置 `parent_event_id = task.trigger_event_id`、`depth = task.depth + 1`（根任务为 `0`），并强制校验 `max_event_depth`（可配置，默认 `8`）以防环路死循环。
- **链路追踪、产物查询与单步补跑**：
  - 新增 `GET /api/v1/events/{event_id}`、`GET /api/v1/events/{event_id}/deliveries`、`GET /api/v1/events/{event_id}/artifacts` 与 `GET /api/v1/traces/{trace_id}`（返回同 `trace_id` 下的多跳事件与任务血缘树/列表）。
  - 下游单步补跑接口 `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` 统一复用已持久化 `summary` 与 `artifacts`，对自驱事件与任务发射事件一视同仁。
  - 管理端接口更新为 `/api/v1/admin/event-types` 与 `/api/v1/admin/subscriptions`（绑定 `event_type`），保留 `MetadataCache` Pub/Sub 失效通知。
- **高并发保障**：
  - 延续无锁 `MetadataCache` 订阅读取（零 `SELECT ... FOR UPDATE`）、`AsyncFlusher` 运行态异步批量刷盘、`DeliveryDispatcher` 连续排空与 `IN (...)` 批量预加载 + Redis Pipeline 投影，并通过单事务 `POST /api/v1/events/batch` 承接高并发自驱上报。

## 不包含 / Non-goals

- 不包含 Python Worker SDK 的接口与 Worker 封装改造（由独立 change `adapt-python-sdk-events` 承接）。
- 不包含 Web 管理台的页面、表单与多跳链路可视化改造（由独立 change `adapt-web-ui-events` 承接）。
- 不为旧版 `task_kind`（`source` / `processing`）、`task_type_configs` 或旧路由保留向后兼容垫片或双写逻辑（全新项目直接重构到位）。
- 不做跨服务代码级静态 DAG 环检测；运行时通过 `max_event_depth` 硬上限兜底防环。

## Impact

- 涉及数据库表结构与 Alembic 迁移脚本（`app/models/tables.py`、`alembic/versions/`）、权限与元数据缓存（`app/core/access.py`、`app/core/subscriptions.py`、`app/core/metadata_cache.py`、`app/core/delivery_config.py`）。
- 涉及调度核心与后台引擎（`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/flusher.py`、`app/services/scheduler_loop.py`、`app/schemas/`、`app/api/v1/`）及后端单元/集成测试（`tests/`）。
