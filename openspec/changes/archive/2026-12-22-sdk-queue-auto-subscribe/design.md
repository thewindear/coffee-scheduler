# Design: 默认走 Redis 队列的 SDK 自动订阅（Auto-Ensure）

## Context

在 `sdk-event-queue-binding` 实现后，下游服务虽然免去了硬编码队列名，但仍需先在管理端为每个 `(business_id, event_type, recipient_service, step)` 手动开通订阅。本变更在此基础上引入「**默认走 Redis 队列，指定 Kafka 才走 Kafka**」的自动订阅流程：

- 管理员只需配置上游事件类型 `EventType`（及默认触发事件）；
- 普通下游服务直接写 `@app.on_event("事件名")`，首次启动即自动在后台登记 `delivery_mode="queue"` 订阅、创建并纳管目标队列、授予当前服务 `pull` 权限；
- 若某服务/步骤已在后台显式配置为 `kafka` 或 `webhook`，自动订阅会明确拒绝并提示走对应通道，避免双通道重复消费或误覆盖。

## Goals / Non-Goals

**Goals:**
- 将 90% 的 Queue 模式订阅接入简化为「只写 `@app.on_event(event_type)` 即可启动消费」。
- 复用 `open_subscription`、`QueueRecord`、`SubscriptionQueue` 与 `Grant("pull", ...)` 现有模型，确保自动开通的订阅在管理端完全可见、可停用、可监控、可单步重跑。
- 严格区分多服务扇出与同服务多副本负载均衡语义。
- 保证并发多副本同时首次启动时的幂等性，不产生重复订阅或半初始化状态。

**Non-Goals:**
- 见 `proposal.md` 的「不包含 / Non-goals」。

## Decisions

### 1. 服务端接口契约：`POST /api/v1/sdk/queue-subscriptions/ensure`

挂载于 `app/api/v1/sdk.py` 的 `router`（`AuthenticatedRoute`，严格绑定 `identity.service_name`）。

- **请求体（`SdkEnsureQueueSubscriptionRequest`）**：
  ```json
  {
    "event_type": "media.asset.download.completed",
    "business_id": null,
    "step": null
  }
  ```
- **响应体（`SdkEnsureQueueSubscriptionResponse`）**：
  ```json
  {
    "business_id": "meta",
    "event_type": "media.asset.download.completed",
    "recipient_service": "etl-service",
    "step": "default",
    "queue": "meta.etl.media.asset.download.default",
    "enabled": true,
    "created": true
  }
  ```
- **处理与状态码语义**：
  1. 解析 `resolved_business_id = req.business_id or identity.business_id`；若仍为空返回 `400 Bad Request`。
  2. 校验业务边界：若 `not identity.administrator` 且 `identity.business_id != resolved_business_id`，返回 `403 Forbidden`。
  3. 校验 `EventTypeConfigRecord`：`(resolved_business_id, req.event_type)` 必须存在且 `enabled=True`，否则返回 `404 Not Found`（不存在）或 `400 Bad Request`（未启用）。
  4. 查询当前 `(resolved_business_id, req.event_type, identity.service_name)` 下的既有订阅：
     - 若显式传了 `req.step`：
       - 已存在 `delivery_mode == "queue"` → 返回 `200 OK`（`created=False`）；
       - 已存在 `delivery_mode in ("kafka", "webhook")` → 返回 `409 Conflict`（说明该订阅已指定为 Kafka/Webhook，请使用对应消费方式）。
     - 若未传 `req.step`：
       - 仅存在 1 条 `queue` 订阅且无其他 `kafka`/`webhook` 冲突（或若无 `queue` 但存在 `kafka`/`webhook`）→ 唯一 `queue` 时返回 `200 OK`（`created=False`）；存在多条 `queue` 订阅时返回 `409 Conflict` 列出候选 `step`；无 `queue` 但存在 `kafka`/`webhook` 时返回 `409 Conflict` 提示已显式配置为其他交付模式。
  5. 若无匹配订阅：使用 `resolved_step = req.step or "default"`，调用 `suggest_subscription_queue_name(...)` 生成目标队列名，调用 `open_subscription(..., delivery_mode="queue")` 创建记录与 `pull` 授权。
     - 事务提交后调用 `dispatcher.sync_queue_config`（仅当新创建了 `QueueRecord`）并发布元数据缓存失效通知（`subscriptions`、`subscription_queues`、`queue_bindings`、`grants`）。
     - 返回 `201 Created`（`created=True`）。
  6. 并发安全：复用 `open_subscription` 内部的 `lock_subscription_scope` + `with_for_update=True`，多个副本同时首次启动时只有一个创建成功，其余命中已存在订阅并返回 `200 OK`（`created=False`）。

### 2. 队列名生成与碰撞兜底：`suggest_subscription_queue_name`

在 `app/core/subscriptions.py` 新增与前端 `web/src/features/subscriptions/queueNameUtils.ts` 对齐的函数：
- 对 `business_id`、`recipient_service`（去掉 `-service`/`_service` 后缀）、`event_type`（去掉末尾 `.completed`/`.complete`/`.created`/`.finished`/`.done`/`.succeeded`）、`step` 做规范化（替换 `/` 与空白为 `_`、折叠连续分隔符）。
- 拼接为 `{biz}.{service_short}.{event_topic}.{step}`；超长 64 字符时优先截断 `event_topic`。
- **碰撞兜底**：若候选队列名已被其他 `(business_id, recipient_service)` 的 `SubscriptionQueue` 占用，或被绑定了同名 `default_event_type` 的 `QueueRecord` 占用（避免直接自环），则在保留总长 <= 64 字符前提下附加 6 位确定性 SHA-256 短哈希后缀（如 `_{hash6}`）。

### 3. 多服务通知 vs 同服务多机扩容

- **同服务多副本（如 3 台机器共用 `etl-service` Token，同 `step`）**：启动时均解析/收敛到同一个目标队列，形成竞争消费（负载均衡），每条事件仅处理一次。
- **多服务广播通知（如 `svc-a` / `svc-b` / `svc-c` 各自使用独立 Token，或同服务不同 `step`）**：各自自动开通独立目标队列，1 条事件被扇出派发 3 份，互不抢消息。

### 4. Python SDK 行为

- `SchedulerClient.ensure_queue_subscription(event_type, *, business_id=None, step=None) -> EnsureQueueSubscriptionResult` 调用 `POST sdk/queue-subscriptions/ensure`。
- `WorkerApp.__init__` 新增 `auto_subscribe: bool = True`。
- `resolve_event_subscriptions()` 流程：
  1. 先调用一次 `GET /api/v1/sdk/queue-subscriptions`；
  2. 对已有 1 条匹配的事件直接绑定（零额外写入）；
  3. 对 0 条匹配的事件：
     - 若 `auto_subscribe=False`：保持原样抛 `RuntimeError`；
     - 若 `auto_subscribe=True`：调用 `ensure_queue_subscription(event_type, business_id=effective_biz, step=req_step)`；
       - 成功后若 `created=True` 打印 `INFO` 日志（提示已自动开通订阅与目标队列），并纳入 `pending_bindings`；
       - 若收到 HTTP `409`/`400`/`404`，转为包含服务端 `detail` 的 `RuntimeError` 快速失败。
  4. 多条匹配歧义与目标队列冲突校验保持不变。

## Risks / Trade-offs

- **首次启动前的历史事件不补发**：自动订阅在服务首次启动时创建，此前的事件 `dispatch_count=0`，需要历史事件时应提前在管理端开通订阅。
- **无消费服务遗留未拉取任务**：若服务首次启动自动开通订阅后长期下线停用，后续事件仍会派发到该 Redis 队列中；管理员可在后台「事件订阅管理」随时停用该订阅以停止新派发（与现有手工订阅运维方式一致）。
- **拼写错误防线**：依赖 `EventType` 必须在管理端预先存在且启用，防止业务代码拼错事件名而自动建出无用队列。
