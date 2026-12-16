# Design: 队列绑定默认事件类型（ACK 自动触发事件）

## Context

目前 `coffee-scheduler` 已具备完整的 `Task + Event` 正交模型：单个 `EventTypeConfig` 下可通过多条 `EventSubscription` 同时扇出至 Kafka 共享 Topic 与多个 Redis 下游队列。但 `QueueRecord`（`queues` 表）与 `EventTypeConfigRecord`（`event_type_configs` 表）之间没有关联，导致采集或中间层 Worker 必须在代码中硬编码 `event_type` 并通过 `emit_event` 显式提交。

本设计在队列元数据上增加可选的 `default_event_type` 字段，使调度器服务端在收到 ACK 时能够自动完成事件发射与下游派发，让 Worker 回归纯粹的 `pull -> execute -> ack(TaskResult)` 模式。

## Goals / Non-Goals

- **Goals**:
  - 队列可绑定 0..1 个 `default_event_type`，Worker 无需在代码里感知事件名即可自动触发下游事件（支持 Kafka 与 Redis 队列混合扇出）。
  - 保留显式 `emit_event` 覆盖、显式 `suppress_default_event=True` 跳过以及原有自驱 `POST /api/v1/events` 上报。
  - 提供专门的 SDK 返回对象 `TaskResult`，支持结构化返回 `summary`、`artifacts`、`extra`、`business_request_id` 与 `suppress_default_event`。
  - 保证热路径无损、缓存可靠不漏发、幂等重放安全、RBAC 严格双校验以及配置期引用完整性。
- **Non-Goals**:
  - 不支持 1 个队列绑定多个 `EventType`（1:N）。
  - 不做隐式授权（Worker 仍需显式拥有 `event_emit` 权限）。
  - 不在 `TaskResult` 中支持按需 `recipient_services`（保留在 `EmitEvent` 中）。
  - 不做多跳图的完整环路检测（配置期拦截直接自环，多跳靠 `MAX_EVENT_DEPTH` 兜底）。

## Decisions

### 1. 1 Queue → 0..1 `default_event_type`（而非 1:N）
- **决策**：在 `queues` 表新增可空列 `default_event_type`（配合 `queues.business_id` 唯一定位 `EventTypeConfig`）。
- **理由**：`event_records` 存在 `uk_event_source_task` 唯一约束（1 个 Task 最多发射 1 个 Event），且 `TaskAckResponse` 仅返回单个 `event_id`。多下游扇出与 Kafka/Redis 混合路由已经是 `EventSubscription` 的职责，保持 1:1 绑定最为正交。

### 2. ACK 事件解析优先级与数据映射
- **决策**：`TaskAckRequest` 新增 `suppress_default_event: bool = False` 与 `business_request_id: str | None = None`。服务端按以下优先级决定本次 ACK 是否发射事件：
  1. 若 `req.emit_event is not None`：按显式 `emit_event` 发射（覆盖队列默认事件）。
  2. 否则若 `req.suppress_default_event is True`：跳过默认事件，仅完成任务 ACK。
  3. 否则若队列绑定了 `default_event_type`：自动构建事件发射，映射关系为：
     - `event_type = queue_binding.default_event_type`
     - `business_id = queue_binding.business_id`（优先与队列绑定归属一致）
     - `summary = req.summary if req.summary else (req.receipt or {})`
     - `artifacts = req.artifacts`
     - `extra = req.extra`
     - `business_request_id = req.business_request_id`
- **SDK 契约**：Python SDK 新增 `TaskResult` dataclass，包含 `summary`、`artifacts`、`extra`、`business_request_id`、`suppress_default_event`。`resolve_result` 识别 `TaskResult` 后分别映射到 `ack_task(...)` 的对应参数，不传 `emit_event`。

### 3. 缓存架构：`MetadataCache` `"queue_bindings"` 分区（不单独依赖 `cs:queue_cfg:{queue}`）
- **决策**：在 `MetadataCache` 中新增 `"queue_bindings"` 分区，缓存 `queue -> (business_id, default_event_type)`，带 MySQL 回源与 Redis Pub/Sub 主动失效。
- **理由**：现有的 `_read_queue_config` 仅读取 Redis Hash `cs:queue_cfg:{queue}` 而不回源 MySQL；若 Redis 重启或 key 过期丢失，仅靠 Redis 会导致**静默漏发事件**。通过 `MetadataCache` 查询队列绑定，未绑定事件的普通队列可继续走纯 Redis ACK 快路径，而绑定了事件的队列在任何时候都能可靠回源 MySQL。

### 4. 严格 RBAC 双校验 + 管理端缺权限告警
- **决策**：自动发射事件路径与显式 `emit_event` 相同，要求 Worker 服务身份同时具备队列 `pull` 权限和 `(business_id, default_event_type)` 的 `event_emit`（或 `submit`）权限，否则返回 `403`。
- **缓解措施**：为防止运维热绑定后忘记给采集 Worker 授权导致线上 ACK 全量 403 进 DLQ，在 `POST / PATCH /api/v1/admin/queues` 绑定 `default_event_type` 时，服务端查询当前拥有该队列 `pull` 权限的 `ServiceGrant` 列表，检查是否缺失对应 `event_emit`/`submit` 权限，并在响应字段 `missing_event_emit_services: list[str]` 中返回缺失服务列表，Web 管理台据此展示醒目告警。

### 5. 事件停用（`enabled=False`）时的优雅降级
- **决策**：若队列绑定的 `default_event_type` 在后台被设为 `enabled=False`，自动触发路径下 **ACK 正常成功并跳过发射事件**（记录 `WARNING` 日志，`event_id=None`、`dispatch_count=0`），避免上游采集任务被卡死或打进 DLQ。显式传入 `emit_event` 时仍保持严格 `403`。

### 6. 幂等重放安全（Replay-Safe `receipt_hash`）
- **决策**：
  - `receipt_hash` 必须**仅对调用方原始请求字段**（`summary`、`artifacts`、`extra`、`receipt`、`emit_event`、`suppress_default_event`、`business_request_id`）计算，不能把服务端动态解析出来的 `default_event_type` 混入哈希。否则第一次 ACK 与网络超时重试之间若后台修改或解绑了默认事件，重放会误报 `409 Conflict`。
  - 重放分支（`row.status == "SUCCEEDED"`）查询 `EventRecord` 时，直接按 `source_task_id == task_id` 查询；若存在则填充 `event_id` / `trace_id` / `dispatch_count`，若不存在且非显式 `emit_event`（例如首次 ACK 因事件停用而跳过发射），则正常返回 `event_id=None`，不误报 `409 Event record is missing`。

### 7. 引用完整性与直接自环拦截
- **绑定校验**：设置 `default_event_type` 时，队列必须已设置 `business_id`，且 `(business_id, default_event_type)` 在 `event_type_configs` 中必须存在（否则返回 `400`/`404`）。
- **变更 `business_id` 保护**：更新队列修改或清空 `business_id` 时，若队列当前绑定了 `default_event_type` 且本次未同步清空 `default_event_type`，则校验新 `business_id` 下该事件是否存在（清空 `business_id` 时直接返回 `400`/`409` 拒绝）。
- **删除 `EventType` 保护**：`DELETE /api/v1/admin/event-types/{business_id}/{event_type}` 若检测到仍有 `QueueRecord` 绑定了该 `(business_id, event_type)`，返回 `409 Conflict` 拒绝删除。
- **直接自环拦截**：在绑定队列 `default_event_type` 以及创建/更新 `delivery_mode="queue"` 的 `EventSubscription` 时，校验目标队列不得等于绑定了该事件的源队列，防止配置期产生直接自环；多跳环路继续由运行时 `max_event_depth`（返回 `422`）兜底。

### 8. 双向绑定与投递通道（Kafka / Redis 队列）可视化
- **队列视角**：`AdminQueueResponse` 附带 `default_event_delivery_modes: list[str]`（汇总自该默认事件下已启用的 `EventSubscription.delivery_mode` 与 `EventTypeConfig.default_services`，值为 `"kafka"` / `"queue"`），`QueuesPage` 与 `QueueFormDialog` 直接展示绑定事件名称、`Kafka` / `Redis 队列` 标签以及跳转到订阅配置的快捷入口。
- **事件视角**：`EventTypeConfigResponse` 附带 `bound_queues: list[str]`（绑定了该事件的来源队列）与 `delivery_modes: list[str]`，`EventTypesPage` 同步展示来源队列标签与投递通道标签，使管理员在队列页和事件页都能一眼看清「来源队列 → 事件类型 → Kafka / Redis 队列订阅」的完整链路。

## Migration Plan

- 新增 Alembic 迁移 `alembic/versions/0011_add_queue_default_event_type.py`：
  - `upgrade()`: 在 `queues` 表新增可空列 `default_event_type`（`ScopeName` / `VARCHAR(64)`，MySQL 带中文注释）。
  - `downgrade()`: 删除 `queues.default_event_type` 列。
- 向后兼容：存量队列 `default_event_type` 均为 `NULL`，行为与变更前完全一致；SDK 旧版本不传 `suppress_default_event` 时默认按 `False` 处理。
