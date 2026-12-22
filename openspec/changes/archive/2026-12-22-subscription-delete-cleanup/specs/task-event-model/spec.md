## ADDED Requirements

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
