# task-event-model Specification

## Purpose

定义统一 Task（任务执行）与 Event（事件发射与结果派发）正交模型的核心数据结构、接口、状态机与调度行为。

## Requirements

### Requirement: Task 与 Event 正交模型及独立事件类型配置

系统 SHALL 将调度执行模型统一为正交的 `Task`（队列任务）与 `Event`（不可变结果事件），移除 `normal` / `source` / `processing` 任务分类限制；`EventTypeConfig` MUST 以 `(business_id, event_type)` 为标识且不强绑定任何执行队列，`EventSubscription` MUST 按 `(business_id, event_type, recipient_service, step)` 订阅事件并路由至目标队列或 Kafka Topic。

#### Scenario: 创建不绑定队列的事件类型与多条并行订阅
- **WHEN** 管理员通过管理接口创建 `event_type="feed.raw"` 的 `EventTypeConfig` 并配置 `etl-svc/clean`（队列 `feed.etl`）与 `qa-svc/inspect`（队列 `feed.qa`）两条订阅
- **THEN** 配置无需指定采集队列即可成功保存并写入缓存，两条订阅同时生效。

### Requirement: 自驱单条与批量事件上报

系统 SHALL 提供 `POST /api/v1/events` 与 `POST /api/v1/events/batch`（单次最多 500 条）接口，允许具备授权的外部自驱服务无需预先提交或拉取 `Task` 即直接上报事件并触发订阅派发；上报处理 MUST 基于无锁元数据缓存读取订阅规则、在单个事务内完成事件与派发记录写入，并支持基于 `(business_id, event_type, idempotency_key)` 的幂等去重与冲突检测。

#### Scenario: 自驱采集批量上报并并行派发多个下游任务
- **WHEN** 自驱采集服务调用 `POST /api/v1/events/batch` 上报 `event_type="feed.raw"` 事件并携带 `idempotency_key`
- **THEN** 服务端创建 `source_task_id=NULL`、`depth=0` 的 `EventRecord` 及对应的 `DeliveryDispatch` 记录，后台 `DeliveryDispatcher` 为 `feed.etl` 与 `feed.qa` 队列各生成一条携带相同 `trace_id` 与 `trigger_event_id` 的下游 `Task`。

#### Scenario: 重复 idempotency_key 幂等重放与内容冲突拦截
- **WHEN** 调用方使用相同 `(business_id, event_type, idempotency_key)` 重复上报相同摘要与产物时
- **THEN** 服务端返回既有 `event_id`、`trace_id` 与 `deduplicated=true` 且不重复派发下游任务；若携带不同内容，则拒绝并返回 `409 Conflict`。

### Requirement: 任意 Task ACK 顺带发射事件与深度防环

系统 SHALL 允许任何队列中的 `Task` 在调用 `POST /api/v1/tasks/{task_id}/ack` 时通过可选 `emit_event` 参数发射新 `Event`，继承原任务的 `trace_id` 并记录 `parent_event_id` 与 `source_task_id`；当 `task.depth` 达到或超过系统配置的 `max_event_depth` 上限时，服务端 MUST 拒绝发射新事件并返回 `422` 以防止环路死循环。

#### Scenario: 中间层 ETL 任务完成时发射新事件触发下一跳订阅
- **WHEN** `feed.etl` 中的任务（`depth=1`、`trace_id=T1`、`trigger_event_id=E1`）在 `ack` 时附带 `emit_event(event_type="feed.cleaned")`
- **THEN** 服务端创建 `trace_id=T1`、`parent_event_id=E1`、`source_task_id=task_id`、`depth=1` 的新事件 `E2`，并自动派发给订阅 `feed.cleaned` 的下游任务（`depth=2`）。

#### Scenario: 链路深度超过 max_event_depth 时阻止继续发射
- **WHEN** 处于 `depth >= max_event_depth` 的任务在 `ack` 时尝试携带 `emit_event`
- **THEN** 服务端拒绝本次请求并返回 `422`，不写入新 `EventRecord` 也不触发下游派发。

### Requirement: 多跳链路追踪与单步补跑

系统 SHALL 提供 `GET /api/v1/traces/{trace_id}` 查询同一链路下的全部事件与衍生任务，并支持通过 `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` 复用已持久化产物对任意事件（含自驱上报事件与任务发射事件）执行单步下游补跑。

#### Scenario: 对自驱上报事件执行单步下游补跑
- **WHEN** 运维人员对自驱采集产生的 `event_id` 调用 `POST /api/v1/events/{event_id}/deliveries/etl-svc/clean/rerun`
- **THEN** 服务端复用该事件的 `summary` 与 `artifacts` 在 `feed.etl` 队列生成新的补跑 `Task` 并保持同一 `trace_id`。
