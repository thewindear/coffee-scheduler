# Proposal: 队列绑定默认事件类型（ACK 自动触发事件）

## Why

当前系统中的「任务队列（Queue）」与「事件类型（EventType）」完全隔离：采集类或中间层 Worker 从某个队列拉取并执行完任务后，必须在业务代码里硬编码 `event_type` 并显式通过 `ack(..., emit_event=...)` 发射事件，导致 Worker 代码与下游事件路由强耦合。

通过允许在后台为队列配置一个可选的 `default_event_type`（默认事件类型），采集服务只需专注 `pull -> execute -> ack(TaskResult)`，无需感知事件名，也无需关心下游是走 Kafka 还是 Redis 调度队列（或同时扇出多路）；所有下游分发继续由该 `EventType` 下的多条 `EventSubscription` 统一承接，同时保留显式 `emit_event` 覆盖与 `suppress_default_event` 跳过能力。

## What Changes

- **队列元数据新增 `default_event_type` 与数据库迁移**：
  - 在 `app/models/tables.py` 的 `QueueRecord`（`queues` 表）新增可空列 `default_event_type: Mapped[str | None]`（含中文列注释），并新增 Alembic 迁移 `alembic/versions/0011_add_queue_default_event_type.py`。
- **MetadataCache 新增队列绑定缓存分区**：
  - 在 `app/core/metadata_cache.py` 新增 `"queue_bindings"` 分区（带 MySQL 回源与 Redis Pub/Sub 主动失效），确保 Redis 重启或 key 丢失时 ACK 不会静默漏发事件，同时未绑定默认事件的队列在 ACK 时仍保持纯 Redis 热路径。
- **管理端队列/事件绑定接口与完整性校验**：
  - `POST /api/v1/admin/queues`、`PATCH /api/v1/admin/queues/{queue}` 与 `AdminQueueResponse`（`app/api/v1/queues.py`）支持设置/清空 `default_event_type`；绑定时要求队列已配置 `business_id` 且 `(business_id, default_event_type)` 已存在，并返回该默认事件当前激活的投递通道列表 `default_event_delivery_modes`（`"kafka"` / `"queue"`，汇总自已启用的 `EventSubscription` 与 `EventTypeConfig.default_services`）。
  - `EventTypeConfigResponse`（`app/api/v1/event_types.py`）新增只读字段 `bound_queues: list[str]` 与 `delivery_modes: list[str]`，支持从事件视角反向查看绑定来源队列及投递通道类型。
  - 修改或清空队列 `business_id` 时，若队列仍绑定 `default_event_type`，须同时解绑或确认新 `business_id` 下对应 `EventType` 存在，否则返回 400/409。
  - `DELETE /api/v1/admin/event-types/{business_id}/{event_type}`（`app/api/v1/event_types.py`）若发现有队列仍绑定该事件，返回 `409 Conflict` 拒绝删除。
  - 队列绑定与 `EventSubscription` 创建/更新（`app/api/v1/subscriptions.py`）拦截直接自环（目标队列等于绑定该事件的源队列）。
  - 队列绑定响应中返回权限告警列表 `missing_event_emit_services`：检查当前拥有该队列 `pull` 权限的服务中，哪些缺少 `(business_id, default_event_type)` 的 `event_emit`（或 `submit`）权限，避免热绑定后线上 ACK 大面积 403。
- **ACK 自动发射事件、覆盖、跳过与幂等重放保护**：
  - `TaskAckRequest`（`app/schemas/tasks.py`）新增 `suppress_default_event: bool = False` 与可选 `business_request_id: str | None = None`。
  - `TaskDispatcher.ack_task`（`app/services/dispatcher.py`）按优先级解析事件发射：`emit_event` 显式覆盖 > `suppress_default_event=True` 跳过 > 队列 `default_event_type` 自动触发。
  - 自动触发时，事件载荷映射为 `summary = req.summary or req.receipt or {}`、`artifacts = req.artifacts`、`extra = req.extra`、`business_request_id = req.business_request_id`。
  - **严格 RBAC 双校验**：自动触发同样要求调用服务同时具备队列 `pull` 权限与 `(business_id, event_type)` 的 `event_emit`（或 `submit`）权限。
  - **事件停用优雅降级**：若绑定的 `EventType` 在后台被设为 `enabled=False`，自动触发路径下 ACK 正常成功并跳过发事件（记录 warning 日志，`event_id=None`、`dispatch_count=0`）；显式 `emit_event` 仍保持严格 `403`。
  - **重放安全**：`receipt_hash` 仅基于调用方原始请求（含 `suppress_default_event`）计算；重放时按 `source_task_id` 查询 `EventRecord`，即使原 ACK 因事件停用跳过了发射也不误报 `409`。
  - **深度防环**：自动触发同样受 `max_event_depth` 限制，超限时返回 `422`。
- **Python SDK `TaskResult` 适配**：
  - 在 `sdk/python/coffee_scheduler_worker/`（`client.py`、`worker.py`、`__init__.py`）新增结果类 `TaskResult(summary=..., artifacts=..., extra=..., business_request_id=None, suppress_default_event=False)`，Worker 无需硬编码 `event_type` 即可通过返回值提交结构化结果或跳过默认事件；`SchedulerClient.ack` 同步支持 `suppress_default_event` 与 `business_request_id`。
- **Web 管理后台 UI 适配**：
  - 更新 `web/src/api/queues.ts`、`web/src/features/queues/QueueFormDialog.tsx`、`web/src/features/queues/QueuesPage.tsx` 及 `zh-CN.json` / `en-US.json`：支持按队列 `business_id` 下拉选择/清空默认事件类型，列表展示绑定事件及 `Kafka` / `Redis 队列` 投递通道标签与订阅跳转入口，并在接口返回 `missing_event_emit_services` 时展示明确的权限告警提示。
  - 更新 `web/src/api/event-types.ts` 与 `web/src/features/event-types/EventTypesPage.tsx`：展示绑定到该事件的来源队列 `bound_queues` 与 `Kafka` / `Redis 队列` 投递通道标签，形成完整双向视图。

## Capabilities

### Modified Capabilities
- `queue-management`: 新增队列绑定 `default_event_type` 的元数据存储、缓存、引用完整性校验、权限告警与 Web UI 管理能力。
- `task-event-model`: 新增 ACK 阶段基于队列默认事件的自动发射、显式覆盖、显式跳过、事件停用优雅降级与重放安全保护。
- `python-sdk-events`: 新增 `TaskResult` 返回类及 `SchedulerClient.ack` / `Worker` 对 `suppress_default_event` 与 `business_request_id` 的支持。

## 不包含 / Non-goals

- 不支持单个队列绑定多个 `EventType`（1:N 绑定）；多下游分发（含同时投递 Kafka 与 Redis 队列）统一由单一 `EventType` 下的多条 `EventSubscription` 实现，不破坏 `1 Task -> 1 Event`（`uk_event_source_task`）约束。
- 不放宽 RBAC 权限校验（不做“队列绑定即隐式授予 `event_emit` 权限”）。
- 不在 `TaskResult` 中暴露 `recipient_services`（按需共享授权 `shared_grants` 定向派发仍由显式 `EmitEvent` 承担）。
- 不做多跳有向图的完整环路检测（配置期仅拦截直接自环，多跳环路继续由运行时 `MAX_EVENT_DEPTH` 兜底）。
- 不修改 `POST /api/v1/events` 与 `POST /api/v1/events/batch` 的自驱上报接口。

## Impact

- **数据模型与迁移**：`app/models/tables.py`、新增 `alembic/versions/0011_add_queue_default_event_type.py`。
- **后端核心与接口**：`app/core/metadata_cache.py`、`app/core/delivery_config.py`、`app/schemas/tasks.py`、`app/services/dispatcher.py`、`app/api/v1/queues.py`、`app/api/v1/event_types.py`、`app/api/v1/subscriptions.py`。
- **Python SDK**：`sdk/python/coffee_scheduler_worker/client.py`、`sdk/python/coffee_scheduler_worker/worker.py`、`sdk/python/coffee_scheduler_worker/__init__.py`。
- **Web 管理台**：`web/src/api/queues.ts`、`web/src/api/event-types.ts`、`web/src/features/queues/QueueFormDialog.tsx`、`web/src/features/queues/QueuesPage.tsx`、`web/src/features/event-types/EventTypesPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：`tests/test_queue_default_event.py`（或扩展现有队列/事件/SDK 测试套件）。
