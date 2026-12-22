# Proposal: Queue 模式事件订阅自动发现与按事件名绑定

## Why

在 `delivery_mode="queue"` 下，调度中心为了支持事件的 1 对 N 扇出广播、按接收服务与步骤独立重试/死信以及单步重跑，必须为每条 `(business_id, event_type, recipient_service, step)` 订阅分配独立的目标队列（例如 `meta.etl-service.media_download.notify`）。

但从服务开发视角看，这带来了明显的体验割裂：
- **Kafka 模式**已提供 `GET /api/v1/sdk/kafka-config`，SDK 启动时会自动拉取当前服务的订阅列表，业务代码只需关心事件名与步骤名，无需手工拼装或记忆 Topic / Group ID。
- **Queue 模式**目前缺少对应的订阅发现接口与 SDK 封装，业务代码必须去管理后台查询并硬编码生成的长队列名（例如 `@app.task("meta.etl-service.media_download.notify")`），既难记忆又容易抄错，也违背了下游服务"我只关心订阅哪个事件"的直觉。

## What Changes

- **服务端新增 Queue 订阅发现接口（`app/api/v1/sdk.py`）**：
  - 新增 `GET /api/v1/sdk/queue-subscriptions`（挂载于 `AuthenticatedRoute`，严格限定在当前认证身份 `identity.service_name`）。
  - 支持可选查询参数 `version` 与 `304 Not Modified`（响应头 `ETag: <config_version>`），对齐 `GET /api/v1/sdk/kafka-config` 的版本协商风格。
  - 返回 `service_name`、`business_id`（取自 `identity.business_id`）、`config_version` 与 `subscriptions` 列表；每项包含 `business_id`、`event_type`、`step`、`queue`、`enabled`，涵盖当前服务名下 `delivery_mode="queue"` 且 `queue` 非空的全部 `EventSubscription` 记录（按 `business_id, event_type, step` 排序）。
- **Python SDK 客户端新增查询方法（`sdk/python/coffee_scheduler_worker/client.py`、`__init__.py`）**：
  - 新增 `QueueSubscriptionItem` 与 `QueueSubscriptionsResponse` 数据类，并在 `coffee_scheduler_worker.__init__` 中导出。
  - 新增 `SchedulerClient.get_queue_subscriptions(*, version: str | None = None) -> QueueSubscriptionsResponse | None`（遇到 `304` 返回 `None`）。
- **Python SDK `WorkerApp` / `TaskRouter` 支持按事件名绑定（`sdk/python/coffee_scheduler_worker/app.py`）**：
  - 新增 `@app.on_event(event_type, *, business_id=None, step=None, ...)`、`app.add_event(...)` 以及 `TaskRouter` 对应的 `@router.on_event(...)`、`router.add_event(...)`。
  - 复用现有异步处理器校验与三层运行参数继承规则（`@on_event(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` 默认值），装饰器原样返回原函数。
  - 扩展 `WorkerApp.include_router(router)`，原子合并 `router` 中的队列路由与事件路由。
  - 新增 `await app.resolve_event_subscriptions()`，在 `WorkerApp.run()` 启动前自动调用（仅当存在至少一个事件处理器时触发网络请求；纯 `@app.task` 应用零额外请求）。
  - 新增 `await app.run_once_event(event_type, *, business_id=None, step=None)` 便于单次调试与测试事件绑定处理器。
- **文档更新（`sdk/python/README.md`、`docs/zh/05-sdk-and-api-guide.md`、`docs/en/05-sdk-and-api-guide.md`、`sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`）**：
  - 补充 `GET /api/v1/sdk/queue-subscriptions`、`get_queue_subscriptions` 与 `@app.on_event(...)` / `@router.on_event(...)` 的接口说明与使用示例。

## Capabilities

### Modified Capabilities
- `sdk-worker-app`: 扩展 Python SDK `WorkerApp`、`TaskRouter` 与 `SchedulerClient`，支持通过服务端 `GET /api/v1/sdk/queue-subscriptions` 自动发现 Queue 模式事件订阅，并允许业务代码按 `event_type`（可选 `business_id` / `step`）声明事件处理器。

## 不包含 / Non-goals

- 不实现运行期后台轮询热重载（动态增删运行中的 Queue Worker）；本方案仅在启动阶段解析绑定，热重载后续按需独立演进。
- 不在 SDK 注册 `@on_event` 时自动在服务端创建 `EventSubscription` 或 `QueueRecord`（订阅仍由管理端按权限开通）。
- 不改动 `KafkaEventConsumer`、`GET /api/v1/sdk/kafka-config`、`webhook` 交付模式及单队列 `Worker` 类的既有行为。
- 不改动数据库表结构与 Web 管理端 UI（复用现有 `event_subscriptions` 表）。

## Impact

- **服务端接口**：`app/api/v1/sdk.py`
- **Python SDK**：
  - `sdk/python/coffee_scheduler_worker/client.py`
  - `sdk/python/coffee_scheduler_worker/app.py`
  - `sdk/python/coffee_scheduler_worker/__init__.py`
  - `sdk/python/README.md`
  - `sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`
- **双语文档**：
  - `docs/zh/05-sdk-and-api-guide.md`
  - `docs/en/05-sdk-and-api-guide.md`
- **测试**：`tests/`（新增或补充服务端接口与 SDK 事件绑定解析测试）
