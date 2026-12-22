## ADDED Requirements

### Requirement: 服务端提供 Queue 模式订阅发现接口

系统 SHALL 提供 `GET /api/v1/sdk/queue-subscriptions` 接口（使用 `AuthenticatedRoute` 鉴权），仅返回当前认证身份 `identity.service_name` 名下 `delivery_mode="queue"` 且 `queue` 非空的 `EventSubscription` 记录，按 `(business_id, event_type, step)` 升序排列，并包含 `enabled` 状态、`service_name`、`business_id` 与 `config_version`。

#### Scenario: 返回当前服务的 Queue 订阅并隔离其他服务与交付模式
- **WHEN** 服务 `etl-service` 调用 `GET /api/v1/sdk/queue-subscriptions`，且数据库中同时存在 `etl-service` 的 `queue` 订阅、`etl-service` 的 `kafka`/`webhook` 订阅以及其他服务的 `queue` 订阅
- **THEN** 响应状态码为 `200`，仅包含 `etl-service` 的 `queue` 订阅项（含 `business_id`、`event_type`、`step`、`queue`、`enabled`），并附带 `service_name="etl-service"`、`business_id`（来自 `identity.business_id`）及 `config_version`。

#### Scenario: 保留已停用的 Queue 订阅用于排空历史任务
- **WHEN** 服务 `etl-service` 名下存在一条 `enabled=False` 的 `queue` 订阅
- **THEN** `GET /api/v1/sdk/queue-subscriptions` 仍返回该订阅项，且其 `enabled` 字段为 `false`。

#### Scenario: 版本号未变化时返回 304 Not Modified
- **WHEN** 客户端携带 `?version=<config_version>` 请求 `GET /api/v1/sdk/queue-subscriptions` 且与当前服务端计算的 `config_version` 一致
- **THEN** 服务端返回 HTTP `304 Not Modified` 并在响应头中包含 `ETag: <config_version>`。

### Requirement: SchedulerClient 支持查询 Queue 订阅列表

`coffee_scheduler_worker` SHALL 导出 `QueueSubscriptionItem` 与 `QueueSubscriptionsResponse` 数据类，并在 `SchedulerClient` 上提供 `get_queue_subscriptions(*, version: str | None = None) -> QueueSubscriptionsResponse | None`。

#### Scenario: 正常拉取与 304 响应解析
- **WHEN** 调用 `await client.get_queue_subscriptions()` 收到 `200` 响应
- **THEN** 返回包含 `service_name`、`business_id`、`config_version` 和 `QueueSubscriptionItem` 列表的 `QueueSubscriptionsResponse`；当携带匹配 `version` 收到 `304` 响应时返回 `None`。

### Requirement: WorkerApp 与 TaskRouter 支持按事件名注册处理器

`WorkerApp` SHALL 提供 `@app.on_event(event_type, *, business_id=None, step=None, ...)` 装饰器与 `app.add_event(...)` 方法，`TaskRouter` SHALL 提供对应的 `@router.on_event(...)` 与 `router.add_event(...)`；注册 MUST 校验处理器为异步函数、`event_type`（及非空的 `business_id`/`step`）为非空字符串、拒绝重复注册 `(business_id, event_type, step)` 键，复用 `@on_event` > `TaskRouter` > `WorkerApp` > `Worker` 默认值的三层参数继承，并在 `include_router` 时原子合并队列路由与事件路由。

#### Scenario: 通过 TaskRouter 按事件名注册并聚合到 WorkerApp
- **WHEN** 子模块使用 `@router.on_event("media.asset.download.completed")` 装饰异步函数 `handle_media`，入口模块调用 `app.include_router(router)`
- **THEN** `handle_media` 函数原样返回，且 `app` 原子合并该事件注册及 `router` 中的队列注册。

#### Scenario: 重复注册同一事件键或传入同步函数时立即报错
- **WHEN** 对同一个 `(business_id, event_type, step)` 键重复调用 `@app.on_event` / `add_event` / `include_router`，或装饰同步 `def` 函数
- **THEN** 重复注册抛出 `ValueError`，同步函数抛出 `TypeError`。

### Requirement: 启动时自动解析事件绑定并执行严格 Fail-fast 校验

`WorkerApp` SHALL 提供幂等的 `await app.resolve_event_subscriptions()` 并在 `WorkerApp.run()` 启动前自动调用：仅在存在事件注册时请求 `GET /api/v1/sdk/queue-subscriptions`，按 `显式 business_id > 响应 business_id > 跨业务通配` 与 `event_type`、可选 `step` 匹配订阅，并在唯一匹配时绑定目标队列；对零匹配、多匹配歧义及目标队列冲突 MUST 在启动任何消费循环前快速失败。

#### Scenario: 唯一匹配时自动绑定目标队列并支持单次调试
- **WHEN** `etl-service` 注册 `@app.on_event("media.asset.download.completed")` 且服务端返回唯一匹配的 `meta.etl-service.media_download.notify` 订阅
- **THEN** `resolve_event_subscriptions()` 将其绑定至 `meta.etl-service.media_download.notify`；重复调用不会重复注册；调用 `await app.run_once_event("media.asset.download.completed")` 可拉取并执行该队列中的单条任务。

#### Scenario: 匹配到已停用订阅时记录告警并允许继续排空
- **WHEN** 唯一匹配的订阅项 `enabled=False`
- **THEN** `resolve_event_subscriptions()` 记录 WARNING 日志并仍绑定其目标队列，以便消费历史已派发任务。

#### Scenario: 零匹配或多匹配歧义时抛出 RuntimeError
- **WHEN** 注册的事件条件在服务端返回 0 条匹配或超过 1 条匹配
- **THEN** `resolve_event_subscriptions()` 抛出包含服务名、查询条件及候选订阅信息的 `RuntimeError`，阻止 Worker 启动。

#### Scenario: 解析结果与现有队列注册冲突时抛出 ValueError
- **WHEN** 某事件解析出的目标队列与已注册的 `@app.task(queue)` 或另一条 `@app.on_event` 解析结果相同
- **THEN** `resolve_event_subscriptions()` 在注册任何新 Worker 前抛出 `ValueError`。

#### Scenario: 纯队列注册应用不触发订阅发现请求
- **WHEN** `WorkerApp` 仅通过 `@app.task(queue)` 注册队列处理器而未注册任何事件处理器即调用 `run()`
- **THEN** `WorkerApp` 不会向 `GET /api/v1/sdk/queue-subscriptions` 发起任何请求。

## MODIFIED Requirements

### Requirement: 多队列并发调度与现有 Worker 语义复用

`WorkerApp` SHALL 为每个已注册队列（含启动时由 `@app.on_event` 解析绑定的目标队列）启动独立的 `Worker` 轮询与执行循环，在同一事件循环中按各队列配置的 `capacity` 并发执行任务，并完全沿用现有 `Worker` 的租约续租、`execution_timeout`、`resolve_result`（含 `EmitEvent`）及 ACK/NACK 语义；当既未注册任何队列处理器也未注册任何事件处理器时调用 `run()` MUST 抛出 `RuntimeError`。

#### Scenario: 单进程同时消费多个队列
- **WHEN** `WorkerApp` 注册了 `"documents.inspect"`（`capacity=2`）与 `"documents.archive"`（`capacity=1`）并运行 `await app.run()`
- **THEN** 两个队列各自独立按自身 `capacity` 和 `poll_interval` 拉取并并发执行任务，互不阻塞。

#### Scenario: 空注册时调用 run() 报错
- **WHEN** `WorkerApp` 既未注册任何队列处理器也未注册任何事件处理器即调用 `await app.run()`
- **THEN** `run()` 立即抛出 `RuntimeError`。

#### Scenario: 使用 run_once 调试执行单个队列任务
- **WHEN** 调用 `await app.run_once("documents.inspect")` 且该队列存在待处理任务
- **THEN** SDK 拉取 1 个任务并通过对应队列配置的 `Worker.execute` 执行，返回 `TaskAckResult | TaskNackResult | None`；若队列未注册则抛出 `KeyError`。
