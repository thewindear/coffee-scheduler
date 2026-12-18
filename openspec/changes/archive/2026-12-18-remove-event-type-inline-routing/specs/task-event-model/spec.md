## MODIFIED Requirements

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
