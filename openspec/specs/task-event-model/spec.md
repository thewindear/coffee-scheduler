# task-event-model Specification

## Purpose

定义统一 Task（任务执行）与 Event（事件发射与结果派发）正交模型的核心数据结构、接口、状态机与调度行为。

## Requirements

### Requirement: Task 与 Event 正交模型及独立事件类型配置

系统 SHALL 将调度执行模型统一为正交的 `Task`（队列任务）与 `Event`（不可变结果事件），移除 `normal` / `source` / `processing` 任务分类限制；`EventTypeConfig` MUST 以 `(business_id, event_type)` 为标识且不强绑定任何执行队列、也不内联存储 `default_services` 或 `shared_grants` 派发规则，`EventSubscription` MUST 作为唯一路由配置按 `(business_id, event_type, recipient_service, step)` 订阅事件并路由至目标队列、Kafka Topic 或 Webhook。

#### Scenario: 创建不绑定队列的事件类型与多条并行订阅
- **WHEN** 管理员通过管理接口创建 `event_type="feed.raw"` 的 `EventTypeConfig` 并通过订阅管理配置 `etl-svc/clean`（队列 `feed.etl`）与 `qa-svc/inspect`（队列 `feed.qa`）两条订阅
- **THEN** 配置无需指定采集队列或内联派发规则即可成功保存并写入缓存，两条订阅同时生效。

### Requirement: 自驱单条与批量事件上报

系统 SHALL 提供 `POST /api/v1/events` 与 `POST /api/v1/events/batch`（单次最多 500 条）接口，允许具备授权的外部自驱服务无需预先提交或拉取 `Task` 即直接上报事件并触发订阅派发；上报处理 MUST 基于无锁元数据缓存读取 `EventSubscription` 规则、在单个事务内完成事件与派发记录写入，并支持基于 `(business_id, event_type, idempotency_key)` 的幂等去重与冲突检测；请求体不再接受 `recipient_services` 参数。

#### Scenario: 自驱采集批量上报并并行派发多个下游任务
- **WHEN** 自驱采集服务调用 `POST /api/v1/events/batch` 上报 `event_type="feed.raw"` 事件并携带 `idempotency_key`
- **THEN** 服务端创建 `source_task_id=NULL`、`depth=0` 的 `EventRecord` 及对应的 `DeliveryDispatch` 记录，后台 `DeliveryDispatcher` 为已启用的订阅分别生成派发记录或携带相同 `trace_id` 与 `trigger_event_id` 的下游 `Task`。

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

### Requirement: 队列绑定默认事件在 Task ACK 时自动发射及覆盖/跳过控制
当队列配置了 `default_event_type` 时，系统 SHALL 在 `POST /api/v1/tasks/{task_id}/ack` 按「显式 `emit_event` 覆盖 > `suppress_default_event=true` 跳过 > 自动发射 `default_event_type`」优先级处理；自动发射时事件归属队列 `business_id`，载荷依次映射 `req.summary`（空时回退 `req.receipt`）、`req.artifacts`、`req.extra` 与 `req.business_request_id`。

#### Scenario: 队列绑定默认事件后 Worker 仅提交结果即自动触发多路下游
- **WHEN** 队列 `amz.crawl` 绑定了 `default_event_type="crawl.done"`，拥有 `pull` 与 `event_emit` 权限的采集 Worker 调用 `POST /api/v1/tasks/{task_id}/ack` 提交 `summary`、`artifacts` 且不传 `emit_event`
- **THEN** 服务端在单事务内将任务置为 `SUCCEEDED`，自动创建 `event_type="crawl.done"` 的 `EventRecord`（`source_task_id=task_id`），并按 `crawl.done` 的订阅规则同时派发至配置的 Kafka Topic 与 Redis 下游队列。

#### Scenario: 显式 emit_event 覆盖队列默认事件，suppress_default_event 跳过默认事件
- **WHEN** 队列绑定了 `default_event_type="crawl.done"`，Worker 在 ACK 时传 `emit_event={"event_type": "crawl.partial", ...}` 或传 `suppress_default_event=true`
- **THEN** 前者发射 `crawl.partial` 覆盖默认事件；后者仅完成任务 ACK 而不创建 `EventRecord`（`event_id=null`、`dispatch_count=0`）。

### Requirement: 自动发射事件的权限、深度防环与停用降级
自动发射事件 MUST 执行严格 RBAC 双校验（`pull` 与 `event_emit`/`submit` 权限）与 `max_event_depth` 深度拦截（超限返回 `422`）；当绑定的 `EventType` 处于 `enabled=false` 停用状态时，自动触发路径 MUST 允许任务 ACK 成功并跳过事件发射（记录 `WARNING` 日志，返回 `event_id=null`、`dispatch_count=0`），显式 `emit_event` 仍维持严格 `403`。

#### Scenario: 缺失 event_emit 权限时拒绝自动发射
- **WHEN** Worker 仅拥有队列 `pull` 权限而没有 `(business_id, default_event_type)` 的 `event_emit`/`submit` 权限时提交普通 ACK
- **THEN** 服务端拒绝本次 ACK 并返回 `403 Forbidden`，不标记任务完成也不发射事件。

#### Scenario: 绑定的默认事件被停用时 ACK 成功并跳过发射
- **WHEN** 队列绑定的 `default_event_type` 被管理员设为 `enabled=false`，Worker 提交普通 ACK（未显式传 `emit_event`）
- **THEN** 任务正常标记为 `SUCCEEDED`，服务端跳过发射事件并记录 `WARNING` 日志，响应 `event_id=null`、`dispatch_count=0`。

### Requirement: 队列默认事件场景下的 ACK 幂等重放安全
系统 SHALL 仅依据调用方原始 ACK 请求内容（含 `suppress_default_event` 与 `business_request_id`）计算 `receipt_hash`，不得将服务端动态解析的 `default_event_type` 混入哈希；重放已完成的 ACK 时 MUST 按 `source_task_id` 查询关联 `EventRecord`，若首次 ACK 因事件停用跳过了发射则正常返回 `event_id=null` 与 `replayed=true`，不误报 `409 Conflict`。

#### Scenario: 绑定配置变更或首次跳过发射后的 ACK 超时重试
- **WHEN** Worker 首次 ACK 成功后因网络超时以完全相同的请求体重试 `POST /api/v1/tasks/{task_id}/ack`，即使期间后台修改了队列的 `default_event_type` 或首次因事件停用跳过了发射
- **THEN** 服务端校验原始请求哈希一致后返回 `replayed=true` 与首次一致的结果，不报错 `409 Conflict`。

### Requirement: 事件发射与单步补跑兼容 Webhook 交付模式
当事件存在启用的 `delivery_mode="webhook"` 订阅时，系统 SHALL 在事件发射事务内写入 `DeliveryDispatch(delivery_mode="webhook", webhook_url=..., status="PENDING")`，与同事件的 `queue`、`kafka` 订阅并行生效且互不阻塞；单步补跑接口 MUST 支持为 `webhook` 订阅生成 `dispatch_kind="rerun"` 的新派发记录。

#### Scenario: 同一事件同时扇出至队列、Kafka 与 Webhook
- **WHEN** 某事件类型同时配置了 `queue`、`kafka` 与 `webhook` 三条启用订阅并触发事件发射
- **THEN** 服务端在同一事务内为三条订阅分别生成对应模式的 `DeliveryDispatch` 记录，并由各自的后台循环独立完成投递。

### Requirement: 管理员可删除事件订阅并自动解绑孤儿队列资源

系统 SHALL 提供 `DELETE /api/v1/admin/subscriptions/{business_id}/{event_type}/{recipient_service}/{step}` 接口（仅管理员可调用），支持可选查询参数 `cleanup_queue`（默认 `false`）。删除订阅 MUST 保留历史 `DeliveryDispatch`、`EventRecord` 与 `TaskRecord`。当被删除的订阅为 `queue` 模式且该队列无其他 `EventSubscription` 引用时，系统 MUST 自动清理对应的 `SubscriptionQueue` 并回收该订阅自动授予的 `pull` 权限；若同时指定 `cleanup_queue=true`，系统 SHALL 在确认队列为空且无 `CronJob` 引用后一并删除 `QueueRecord` 与 Redis 队列配置，否则 MUST 原子回滚并返回 `409 Conflict`。

#### Scenario: 删除 queue 订阅并清理孤儿绑定与授权
- **WHEN** 管理员删除某个 `queue` 模式订阅，且该 `queue` 没有其他 `EventSubscription` 引用（`cleanup_queue=false`）
- **THEN** 系统删除该 `EventSubscription`、`SubscriptionQueue` 并回收 `recipient_service` 对该 `queue` 的 `pull` 授权，保留 `QueueRecord` 与历史投递记录，返回 `200 OK` 且响应中 `queue_unbound=true`、`queue_deleted=false`。

#### Scenario: 多订阅共享同一队列时删除其中一条保留共享绑定
- **WHEN** 同一 `(business_id, recipient_service)` 下有两条订阅指向同一个 `queue`，管理员删除其中一条
- **THEN** 系统仅删除目标 `EventSubscription`，保留 `SubscriptionQueue`、`pull` 授权与 `QueueRecord`，响应中 `queue_unbound=false`、`queue_deleted=false`。

#### Scenario: cleanup_queue=true 时联动删除空队列
- **WHEN** 管理员删除最后一个引用某队列的订阅并传入 `cleanup_queue=true`，且该队列无 `ready`/`running`/`dlq` 任务与 `CronJob` 引用
- **THEN** 系统在同一事务内删除 `EventSubscription`、`SubscriptionQueue`、`pull` 授权与 `QueueRecord`，并在提交后清理 Redis 队列配置与发布 `queue_binding` 缓存失效通知，返回 `queue_deleted=true`。

#### Scenario: cleanup_queue=true 遇队列阻塞时原子回滚
- **WHEN** 管理员传入 `cleanup_queue=true` 删除订阅，但目标队列仍存在待消费/在途/死信任务或 `CronJob` 引用
- **THEN** 系统拒绝请求并返回 `409 Conflict`（说明阻塞项），且订阅、`SubscriptionQueue`、授权与 `QueueRecord` 均保持原状不被部分删除。

#### Scenario: 删除 kafka/webhook 订阅及不存在订阅的处理
- **WHEN** 管理员删除已存在的 `kafka` 或 `webhook` 模式订阅
- **THEN** 系统删除该 `EventSubscription` 并失效订阅缓存，返回 `200 OK`；若目标订阅不存在，则返回 `404 Not Found`。
