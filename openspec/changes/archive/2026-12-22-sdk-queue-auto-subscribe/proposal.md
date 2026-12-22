# Proposal: 默认走 Redis 队列的 SDK 自动订阅（Auto-Ensure）

## Why

在完成 `sdk-event-queue-binding` 后，下游服务已经可以通过 `@app.on_event("meta.ad_library.advertiser_ad_list.completed")` 免去手写长队列名；但在当前版本中，每新增一个下游服务或步骤，管理员仍必须提前去后台「事件订阅管理」页面手动开通订阅、填写接收服务、步骤名与目标队列名，否则服务启动会直接报错。

在实际业务里，绝大多数下游消费希望遵循「**默认走 Redis 队列，只有显式指定了 Kafka（或 Webhook）才走对应通道**」的约定：
- 同一个服务多机扩容：共用同一 `service_name` Token，自动复用同一队列做竞争消费（负载均衡）；
- 多个不同服务各自接收一份通知：各自使用不同的 `service_name` Token（或同服务不同 `step`），启动时自动各自开通独立目标队列，实现 1 对 N 广播扇出。

通过提供幂等的自动订阅接口与 SDK 启动兜底，可以在保留底层队列隔离、权限边界与 Kafka/Webhook 显式覆盖能力的前提下，省去大量手工后台订阅配置。

## What Changes

- **服务端队列名生成与自动订阅接口（`app/core/subscriptions.py`、`app/api/v1/sdk.py`）**：
  - 在 `app/core/subscriptions.py` 新增 `suggest_subscription_queue_name(business_id, recipient_service, event_type, step)`，命名规范对齐 `web/src/features/subscriptions/queueNameUtils.ts`（长度 <= 64、不含 `/`、冲突时附加确定性短哈希后缀）。
  - 在 `app/api/v1/sdk.py` 新增 `POST /api/v1/sdk/queue-subscriptions/ensure`（挂载于 `AuthenticatedRoute`，严格限定在 `identity.service_name`），接收 `{ event_type, business_id?, step? }`：
    - `business_id` 默认取 `identity.business_id`；校验业务边界（仅允许 `identity.administrator` 或 `identity.business_id == resolved_business_id`）。
    - 校验 `(business_id, event_type)` 已存在且处于启用状态（防止代码拼写错误创建垃圾队列）。
    - 若已存在匹配的 `queue` 订阅则幂等返回（`created=False`）；若未传 `step` 且存在多条 `queue` 订阅则返回 `409 Conflict` 提示歧义。
    - 若已存在匹配的 `kafka` 或 `webhook` 订阅，返回 `409 Conflict` 明确提示该订阅已配置为 Kafka / Webhook，绝不重复创建或覆盖。
    - 若不存在任何订阅，则使用 `step or "default"` 自动生成合规队列名，复用 `open_subscription(..., delivery_mode="queue")` 在同一事务内自动创建 `QueueRecord`、`SubscriptionQueue`、`EventSubscription` 与 `Grant("pull", business_id, queue)`，同步 Redis 队列配置并失效相关元数据缓存，返回 `created=True`。
- **Python SDK 客户端（`sdk/python/coffee_scheduler_worker/client.py`、`__init__.py`）**：
  - 新增并导出 `EnsureQueueSubscriptionResult` 数据类与 `SchedulerClient.ensure_queue_subscription(event_type, *, business_id=None, step=None)`。
- **Python SDK `WorkerApp`（`sdk/python/coffee_scheduler_worker/app.py`）**：
  - `WorkerApp(...)` 新增 `auto_subscribe: bool = True` 参数。
  - 在 `resolve_event_subscriptions()` 中：当 `GET /api/v1/sdk/queue-subscriptions` 对某事件返回 0 条匹配且 `auto_subscribe=True` 时，自动调用 `ensure_queue_subscription(...)`，`created=True` 时记录 `INFO` 日志并绑定返回的目标队列；`auto_subscribe=False` 时保留严格 Fail-fast `RuntimeError`。
  - 当 `ensure` 返回 `409`（例如已配置为 Kafka/Webhook）或 `400`/`404`（事件类型不存在或未启用）时，转换为包含原因与建议操作的清晰 `RuntimeError`。
- **文档与测试**：
  - 同步更新 `sdk/python/README.md`、`docs/zh/05-sdk-and-api-guide.md`、`docs/en/05-sdk-and-api-guide.md`、`sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`。
  - 新增后端接口与 SDK 自动订阅测试。

## Capabilities

### Modified Capabilities
- `queue-management`: 新增 `suggest_subscription_queue_name` 规范命名与 `POST /api/v1/sdk/queue-subscriptions/ensure` 幂等自动开通默认 Redis 队列订阅能力。
- `sdk-worker-app`: 新增 `EnsureQueueSubscriptionResult`、`SchedulerClient.ensure_queue_subscription` 与 `WorkerApp(auto_subscribe=True)` 启动自动订阅兜底行为。

## 不包含 / Non-goals

- 不自动创建不存在或未启用的 `EventType`（事件类型必须先在管理端配置，防止拼写错误创建垃圾队列）。
- 不自动改写、覆盖或降级已配置为 `kafka` / `webhook` 模式的订阅（命中时返回 `409 Conflict`）。
- 不自动为无跨业务权限的服务开通其他业务的订阅。
- 不补发服务首次启动前已经发射的历史事件。
- 不实现运行期后台热重载，不改动数据库表结构与 Web 管理端 UI（自动开通的订阅与队列直接展示在现有管理端页面中）。

## Impact

- **服务端**：
  - `app/core/subscriptions.py`
  - `app/api/v1/sdk.py`
- **Python SDK**：
  - `sdk/python/coffee_scheduler_worker/client.py`
  - `sdk/python/coffee_scheduler_worker/app.py`
  - `sdk/python/coffee_scheduler_worker/__init__.py`
  - `sdk/python/README.md`
  - `sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`
- **双语文档**：
  - `docs/zh/05-sdk-and-api-guide.md`
  - `docs/en/05-sdk-and-api-guide.md`
- **测试**：
  - `tests/`（新增或补充自动订阅接口与 SDK 集成测试）
