## ADDED Requirements

### Requirement: SchedulerClient 支持调用默认队列订阅自动开通接口

`coffee_scheduler_worker` SHALL 导出 `EnsureQueueSubscriptionResult` 数据类，并在 `SchedulerClient` 上提供 `ensure_queue_subscription(event_type, *, business_id=None, step=None) -> EnsureQueueSubscriptionResult` 方法调用 `POST /api/v1/sdk/queue-subscriptions/ensure`。

#### Scenario: 通过 SDK 自动开通并解析响应
- **WHEN** 调用 `await client.ensure_queue_subscription("media.asset.download.completed")`
- **THEN** 向 `POST sdk/queue-subscriptions/ensure` 发送请求并返回包含 `business_id`、`event_type`、`recipient_service`、`step`、`queue`、`enabled` 与 `created` 的 `EnsureQueueSubscriptionResult`。

## MODIFIED Requirements

### Requirement: 启动时自动解析事件绑定并执行严格 Fail-fast 校验

`WorkerApp` SHALL 提供 `auto_subscribe: bool = True` 配置项以及幂等的 `await app.resolve_event_subscriptions()`（并在 `WorkerApp.run()` 启动前按需调用）：仅在存在事件注册时请求 `GET /api/v1/sdk/queue-subscriptions`，按 `显式 business_id > 响应 business_id > 跨业务通配` 与 `event_type`、可选 `step` 匹配订阅，并在唯一匹配时绑定目标队列；对零匹配，当 `auto_subscribe=True` 时 SHALL 调用 `ensure_queue_subscription(...)` 自动开通默认 Redis 队列订阅（`created=True` 时记录 INFO 日志），当 `auto_subscribe=False` 时 MUST 抛出 `RuntimeError`；对多匹配歧义、`ensure` 返回 `409`/`400`/`404` 及目标队列冲突 MUST 在启动任何消费循环前快速失败。

#### Scenario: auto_subscribe=True 时零匹配自动开通并绑定队列
- **WHEN** `WorkerApp(client=client, auto_subscribe=True)` 注册 `@app.on_event("media.asset.download.completed")`，且首次查询返回 0 条匹配
- **THEN** `resolve_event_subscriptions()` 自动调用 `ensure_queue_subscription("media.asset.download.completed", business_id=..., step=...)`，记录 INFO 日志并绑定服务端返回的默认目标队列。

#### Scenario: auto_subscribe=False 时零匹配保持严格 Fail-fast
- **WHEN** `WorkerApp(client=client, auto_subscribe=False)` 注册 `@app.on_event("does.not.exist")` 且服务端返回 0 条匹配
- **THEN** `resolve_event_subscriptions()` 不调用 `ensure`，直接抛出包含服务名、查询条件及候选订阅信息的 `RuntimeError`。

#### Scenario: 目标事件已显式配置为 Kafka 时快速失败并给出清晰提示
- **WHEN** `auto_subscribe=True` 且调用 `ensure_queue_subscription` 返回 HTTP `409 Conflict`（已配置为 Kafka/Webhook）
- **THEN** `resolve_event_subscriptions()` 抛出包含服务端提示信息的 `RuntimeError`，阻止启动 Redis 队列消费循环。

#### Scenario: 多个不同服务各自自动开通独立队列实现扇出
- **WHEN** 两个不同服务 `svc-a` 与 `svc-b` 分别以各自 Token 启动并注册 `@app.on_event("media.asset.download.completed")`
- **THEN** 服务端分别为 `svc-a` 与 `svc-b` 自动创建各自独立的目标队列，后续发射的 1 条事件会同时派发给两个服务各一份；同一服务多副本启动则收敛到同一队列做负载均衡。

#### Scenario: 唯一匹配、停用告警、多匹配歧义与纯队列零请求保持既有语义
- **WHEN** 已有唯一匹配（含 `enabled=False` 告警排空）、存在多条匹配歧义、目标队列冲突，或仅使用 `@app.task` 注册队列
- **THEN** 行为与 `sdk-event-queue-binding` 规格保持完全一致，且纯 `@app.task` 应用不发起任何订阅查询或 `ensure` 请求。
