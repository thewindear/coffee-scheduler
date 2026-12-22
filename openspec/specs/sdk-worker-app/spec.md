# sdk-worker-app Specification

## Purpose

定义 Python SDK 基于装饰器的多队列 `WorkerApp` 与模块化 `TaskRouter` 运行时，提供多队列并发消费、三层参数继承、优雅停机及 Fail-fast 错误传播能力。

## Requirements

### Requirement: WorkerApp 支持客户端注入或托管及默认 worker_id 生成

`WorkerApp` SHALL 支持通过 `client` 注入已有 `SchedulerClient`，或通过 `base_url` 与 `token` 自动创建并托管 `SchedulerClient`；`worker_id` 可选，未指定时 MUST 默认生成 `f"{socket.gethostname()}-{os.getpid()}"`。

#### Scenario: 使用 base_url 和 token 初始化并自动关闭自建客户端
- **WHEN** 业务代码仅传入 `base_url` 与 `token` 创建 `WorkerApp`，并在运行结束后退出 `run()` 或 `async with app:` 上下文
- **THEN** `WorkerApp` 自动构造内部 `SchedulerClient`，并在退出时自动调用其 `aclose()` 释放连接资源。

#### Scenario: 注入外部 SchedulerClient 时不接管其关闭生命周期
- **WHEN** 业务代码通过 `client=external_client` 创建 `WorkerApp` 并退出 `run()` 或 `async with app:` 上下文
- **THEN** `WorkerApp` 复用该 `external_client`，且不会在退出时调用 `external_client.aclose()`。

#### Scenario: 初始化缺少客户端凭据时立即报错
- **WHEN** 调用 `WorkerApp()` 时既未提供 `client`，也未同时提供非空的 `base_url` 与 `token`
- **THEN** `WorkerApp.__init__` 立即抛出 `ValueError`。

### Requirement: 支持装饰器注册与 TaskRouter 模块化聚合

`WorkerApp` SHALL 提供 `@app.task(queue, ...)` 装饰器、`app.add_task(queue, handler, ...)` 方法及 `app.include_router(router)` 聚合方法；`TaskRouter` SHALL 提供 `@router.task(queue, ...)` 与 `router.add_task(...)` 用于跨模块声明队列处理器，且装饰器 MUST 原样返回原函数。

#### Scenario: 通过 TaskRouter 在独立模块声明并聚合到 WorkerApp
- **WHEN** 子模块使用 `@router.task("documents.inspect")` 装饰异步函数 `inspect_document`，入口模块调用 `app.include_router(router)`
- **THEN** `inspect_document` 函数本身保持原样可被直接调用单测，且 `app` 将其注册为 `documents.inspect` 队列的处理器。

#### Scenario: 同一队列重复注册时立即抛出 ValueError
- **WHEN** 对同一个 `queue` 名称通过 `@app.task`、`app.add_task` 或 `app.include_router(router)` 重复注册处理器
- **THEN** 注册调用立即抛出 `ValueError`，拒绝覆盖已有注册。

### Requirement: 严格校验异步处理器与三层运行参数继承

`@app.task`、`@router.task` 与 `add_task` MUST 仅接受异步协程函数（`async def`），并在注册时校验；运行参数（`worker_id`、`capacity`、`poll_interval`、`auto_renew`、`extend_seconds`、`execution_timeout`）SHALL 按 `@task(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` 默认值的优先级合并解析。

#### Scenario: 装饰同步函数时立即抛出 TypeError
- **WHEN** 开发者使用 `@app.task("q1")` 或 `@router.task("q1")` 装饰同步 `def` 函数
- **THEN** 装饰器在注册阶段立即抛出 `TypeError`。

#### Scenario: 三层配置继承与显式 None 覆盖
- **WHEN** `WorkerApp` 设置 `auto_renew=True, execution_timeout=30`，`TaskRouter` 设置 `capacity=4, execution_timeout=60`，而 `@router.task("q1", execution_timeout=None, worker_id="q1-custom")`
- **THEN** 队列 `"q1"` 最终生效配置为 `auto_renew=True`、`capacity=4`、`execution_timeout=None`、`worker_id="q1-custom"`。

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

### Requirement: 优雅停机与信号处理

`WorkerApp.run(*, install_signal_handlers=True, shutdown_timeout=30.0)` SHALL 默认监听 `SIGINT`/`SIGTERM`；收到停机信号或调用 `app.stop()` 后，各队列 MUST 立即停止拉取新任务，等待执行中的任务完成，并在超过 `shutdown_timeout` 后取消剩余任务。

#### Scenario: 停机时等待执行中任务完成后退出
- **WHEN** 某队列正在执行耗时任务期间调用 `app.stop()`（或收到 `SIGTERM`），且该任务在 `shutdown_timeout` 内结束
- **THEN** 所有队列立即停止继续 `pull`，等待该执行中任务完成 ACK 后安全退出 `run()`。

#### Scenario: 超过 shutdown_timeout 后取消剩余任务
- **WHEN** 触发停机后仍有任务阻塞超过 `shutdown_timeout`
- **THEN** `WorkerApp` 取消超时的执行中任务协程并完成退出，若内部自建了 `SchedulerClient` 则将其关闭。

### Requirement: 多队列 Fail-fast 错误传播

当任意队列在轮询过程中遇到不可恢复的异常（例如 HTTP `401`/`403` 鉴权失败或非瞬时错误）时，`WorkerApp` MUST 立即停止其余所有队列的拉取并向外传播该异常。

#### Scenario: 单个队列鉴权失败触发全局快速失败
- **WHEN** 两个队列并发运行期间其中一个队列在 `pull` 时收到 HTTP `401` 错误
- **THEN** `WorkerApp` 立即触发停机使另一个队列停止拉取，并将异常向上抛出给 `run()` 的调用方。

### Requirement: 保持现有单队列 Worker 向后兼容

现有 `Worker(client, queue, worker_id, ...)` 类的初始化签名、`execute(task, handler)` 与 `run(handler)` 公开行为 SHALL 保持 100% 向后兼容。

#### Scenario: 现有单队列 Worker 用法不受影响
- **WHEN** 既有业务代码或测试继续使用 `Worker(client, "feed.etl", "etl-1").run(handler)` 或 `Worker(...).execute(task, handler)`
- **THEN** 其参数签名、返回值与执行/续租/超时/ACK/NACK 行为与变更前完全一致。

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

### Requirement: SchedulerClient 支持调用默认队列订阅自动开通接口

`coffee_scheduler_worker` SHALL 导出 `EnsureQueueSubscriptionResult` 数据类，并在 `SchedulerClient` 上提供 `ensure_queue_subscription(event_type, *, business_id=None, step=None) -> EnsureQueueSubscriptionResult` 方法调用 `POST /api/v1/sdk/queue-subscriptions/ensure`。

#### Scenario: 通过 SDK 自动开通并解析响应
- **WHEN** 调用 `await client.ensure_queue_subscription("media.asset.download.completed")`
- **THEN** 向 `POST sdk/queue-subscriptions/ensure` 发送请求并返回包含 `business_id`、`event_type`、`recipient_service`、`step`、`queue`、`enabled` 与 `created` 的 `EnsureQueueSubscriptionResult`。

### Requirement: WorkerApp 与 TaskRouter 支持按事件名注册处理器

`WorkerApp` SHALL 提供 `@app.on_event(event_type, *, business_id=None, step=None, ...)` 装饰器与 `app.add_event(...)` 方法，`TaskRouter` SHALL 提供对应的 `@router.on_event(...)` 与 `router.add_event(...)`；注册 MUST 校验处理器为异步函数、`event_type`（及非空的 `business_id`/`step`）为非空字符串、拒绝重复注册 `(business_id, event_type, step)` 键，复用 `@on_event` > `TaskRouter` > `WorkerApp` > `Worker` 默认值的三层参数继承，并在 `include_router` 时原子合并队列路由与事件路由。

#### Scenario: 通过 TaskRouter 按事件名注册并聚合到 WorkerApp
- **WHEN** 子模块使用 `@router.on_event("media.asset.download.completed")` 装饰异步函数 `handle_media`，入口模块调用 `app.include_router(router)`
- **THEN** `handle_media` 函数原样返回，且 `app` 原子合并该事件注册及 `router` 中的队列注册。

#### Scenario: 重复注册同一事件键或传入同步函数时立即报错
- **WHEN** 对同一个 `(business_id, event_type, step)` 键重复调用 `@app.on_event` / `add_event` / `include_router`，或装饰同步 `def` 函数
- **THEN** 重复注册抛出 `ValueError`，同步函数抛出 `TypeError`。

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
