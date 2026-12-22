## 1. 服务端自动订阅能力

- [x] 1.1 在 `app/core/subscriptions.py` 中新增 `suggest_subscription_queue_name` 函数（对齐 `queueNameUtils.ts` 规则，<= 64 字符、不含 `/`、冲突时附加 6 位确定性哈希后缀）
- [x] 1.2 在 `app/api/v1/sdk.py` 中新增 `SdkEnsureQueueSubscriptionRequest` / `SdkEnsureQueueSubscriptionResponse` 与 `POST /api/v1/sdk/queue-subscriptions/ensure`
- [x] 1.3 在 `ensure` 接口中实现业务边界校验、`EventType` 启用校验、既有 `queue` 幂等复用、`kafka`/`webhook` `409` 保护、未传 `step` 歧义校验及自动调用 `open_subscription` + Redis 队列配置同步与元数据缓存失效

## 2. Python SDK 客户端与 WorkerApp

- [x] 2.1 在 `sdk/python/coffee_scheduler_worker/client.py` 中新增 `EnsureQueueSubscriptionResult` 与 `SchedulerClient.ensure_queue_subscription`，并在 `__init__.py` 中导出
- [x] 2.2 在 `sdk/python/coffee_scheduler_worker/app.py` 的 `WorkerApp.__init__` 中新增 `auto_subscribe: bool = True` 参数
- [x] 2.3 在 `WorkerApp.resolve_event_subscriptions()` 中接入零匹配自动 `ensure` 兜底（`created=True` 记录 INFO 日志、`auto_subscribe=False` 保持 Fail-fast、`409`/`400`/`404` 转为清晰 `RuntimeError`）

## 3. 测试与文档

- [x] 3.1 为 `suggest_subscription_queue_name` 与 `POST /api/v1/sdk/queue-subscriptions/ensure` 添加测试（首次创建、幂等复用、并发安全、`kafka`/`webhook` `409`、缺失/停用 `EventType`、跨业务 `403`、多服务各自独立队列）
- [x] 3.2 为 SDK `ensure_queue_subscription` 与 `WorkerApp(auto_subscribe=True|False)` 添加单元测试与端到端测试（含 `emit_event` 扇出到多个自动订阅服务）
- [x] 3.3 同步更新 `sdk/python/README.md`、`docs/zh/05-sdk-and-api-guide.md`、`docs/en/05-sdk-and-api-guide.md` 及 `sdk/python/skills/coffee-scheduler-sdk/references/worker-app.md`
