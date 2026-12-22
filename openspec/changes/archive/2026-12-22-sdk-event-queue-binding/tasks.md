## 1. 服务端订阅发现接口

- [x] 1.1 在 `app/api/v1/sdk.py` 中新增 `SdkQueueSubscriptionItem` 与 `SdkQueueSubscriptionsResponse` 响应模型
- [x] 1.2 在 `app/api/v1/sdk.py` 中实现 `GET /api/v1/sdk/queue-subscriptions`（按 `identity.service_name` 过滤 `delivery_mode="queue"` 且 `queue` 非空的记录，保留 `enabled` 字段，按 `(business_id, event_type, step)` 排序，支持 `version` 与 `304 Not Modified` / `ETag`）

## 2. Python SDK 客户端能力

- [x] 2.1 在 `sdk/python/coffee_scheduler_worker/client.py` 中新增 `QueueSubscriptionItem` 与 `QueueSubscriptionsResponse` 数据类，并在 `sdk/python/coffee_scheduler_worker/__init__.py` 中导出
- [x] 2.2 在 `SchedulerClient` 中实现 `get_queue_subscriptions(*, version: str | None = None) -> QueueSubscriptionsResponse | None`

## 3. WorkerApp / TaskRouter 事件名绑定

- [x] 3.1 在 `sdk/python/coffee_scheduler_worker/app.py` 中新增 `_EventSpec` 与参数校验，在 `TaskRouter` 和 `WorkerApp` 上实现 `@on_event(...)` 与 `add_event(...)`（支持三层参数继承与重复注册校验）
- [x] 3.2 扩展 `WorkerApp.include_router(router)`，原子合并 `router` 的队列路由与事件路由
- [x] 3.3 实现幂等的 `WorkerApp.resolve_event_subscriptions()`（含 `business_id` 推断、零匹配/多匹配 `RuntimeError`、停用订阅告警、目标队列冲突原子 `ValueError`），并在 `WorkerApp.run()` 启动前按需调用
- [x] 3.4 实现 `WorkerApp.run_once_event(event_type, *, business_id=None, step=None)` 调试方法并更新空注册报错提示

## 4. 测试与文档

- [x] 4.1 为 `GET /api/v1/sdk/queue-subscriptions` 添加接口测试（服务隔离、模式过滤、保留停用项、`304 Not Modified`）
- [x] 4.2 为 Python SDK 添加 `get_queue_subscriptions`、`@on_event` / `TaskRouter` 聚合、启动解析各分支（唯一匹配、默认 `business_id`、停用告警、零匹配、多匹配、队列冲突、纯队列零请求）及 `run_once_event` 测试
- [x] 4.3 更新 `sdk/python/README.md`、`docs/zh/05-sdk-and-api-guide.md`、`docs/en/05-sdk-and-api-guide.md` 与 `sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`，补充 `GET /api/v1/sdk/queue-subscriptions` 与 `@app.on_event(...)` 说明并执行相关测试验证
