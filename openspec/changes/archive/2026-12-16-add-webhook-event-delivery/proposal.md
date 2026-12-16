# Proposal: 事件订阅新增 Webhook HTTP 推送交付模式

## Why

当前 `EventSubscription` 仅支持 `queue`（Redis + MySQL 调度队列拉取）与 `kafka`（共享 Topic 广播）两种交付模式。然而大量下游集成方（如业务微服务回调、通知机器人、Serverless 函数、第三方 SaaS 接收端）更倾向于通过 HTTP Webhook 直接接收事件推送，而无需额外部署 Pull Worker 或 Kafka 消费者。

通过在 `EventSubscription` 中扩展 `delivery_mode="webhook"`，任意事件（无论是自驱上报事件还是队列绑定默认事件）均可同时扇出至 `queue`、`kafka` 与 `webhook` 三种通道，实现真正的全通道事件驱动。

## What Changes

- **数据模型与 Alembic 迁移**：
  - 在 `EventSubscription`（`event_subscriptions` 表）新增 `webhook_url`、`webhook_secret_encrypted`（复用 `app/core/crypto.py` Fernet 对称加密）、`webhook_headers`（JSON）、`webhook_timeout_seconds` 与 `webhook_max_retries`（含中文列注释）。
  - 在 `DeliveryDispatch`（`delivery_dispatches` 表）新增 `webhook_url`、`webhook_attempts`、`webhook_next_retry_at_ms` 与 `webhook_http_status`，支持状态 `PENDING`、`WEBHOOK_SUCCEEDED` 与 `WEBHOOK_FAILED`。
  - 新增 Alembic 迁移脚本（基于实施时的最新 Alembic head 链式升级）。
- **Webhook 配置与推送客户端（`app/core/config.py`, `app/services/webhook_publisher.py`）**：
  - 新增配置项：`WEBHOOK_ENABLED`、`WEBHOOK_DEFAULT_TIMEOUT_SECONDS`（默认 10）、`WEBHOOK_DEFAULT_MAX_RETRIES`（默认 5）、`WEBHOOK_RETRY_BASE_DELAY_MS`（默认 2000）、`WEBHOOK_CONCURRENCY`（默认 16）、`WEBHOOK_ALLOW_PRIVATE_NETWORKS`（默认 `false`）、`WEBHOOK_SECRET_ENCRYPTION_KEY`（未配置时回退 `KAFKA_CONFIG_ENCRYPTION_KEY`）。
  - 实现 `WebhookPublisherProtocol`、`HttpxWebhookPublisher` 与测试替身 `InMemoryWebhookPublisher`：以 `POST` 发送标准事件 JSON 信封，禁用重定向（`follow_redirects=False`），在配置期与投递期校验目标地址以拦截内网/回环/链路本地/元数据 IP（除非开启 `WEBHOOK_ALLOW_PRIVATE_NETWORKS`），并在配置密钥时生成 HMAC-SHA256 签名请求头（`X-Coffee-Timestamp`、`X-Coffee-Event-Id`、`X-Coffee-Dispatch-Id`、`X-Coffee-Signature`）。
- **订阅管理接口与事件派发写入（`app/api/v1/subscriptions.py`, `app/core/subscriptions.py`, `app/core/delivery_config.py`, `app/services/dispatcher.py`）**：
  - `SubscriptionCreateRequest` 与 `RecipientRule` 支持 `delivery_mode: Literal["queue", "kafka", "webhook"]`，校验 `webhook_url` 合法性与模式互斥字段（`webhook` 模式下禁止传入 `queue` 与 `kafka_group_id`）。
  - 接口响应不返回 `webhook_secret` 明文，仅返回 `has_webhook_secret: bool`。
  - 事件发射事务内为启用的 `webhook` 订阅写入 `DeliveryDispatch(delivery_mode="webhook", webhook_url=..., status="PENDING")`。
- **后台 Webhook 推送循环、单步补跑与监控（`app/services/delivery_dispatcher.py`, `app/worker_scheduler.py`, `app/core/metrics.py`）**：
  - 在 `DeliveryDispatcher` 新增 `deliver_webhooks_once()` 并注册到 `app/worker_scheduler.py` 后台循环。
  - HTTP 2xx 标记 `WEBHOOK_SUCCEEDED`（记录 `consumed_at_ms`、`duration_ms`、`webhook_http_status`）；可重试失败（5xx、429、超时、网络异常）递增 `webhook_attempts` 并按指数退避计算 `webhook_next_retry_at_ms`，达到上限后标记 `WEBHOOK_FAILED`；不可重试 4xx（除 429）直接标记 `WEBHOOK_FAILED`。
  - 单步补跑接口 `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` 支持对 `webhook` 订阅生成新的 `dispatch_kind="rerun"` 待推送记录。
  - 新增 Webhook 投递次数与耗时 Prometheus 指标。
- **Web 管理后台 UI 适配（`web/src/api/subscriptions.ts`, `web/src/features/subscriptions/CreateSubscriptionDialog.tsx`, `SubscriptionsPage.tsx`, `zh-CN.json`, `en-US.json`）**：
  - `CreateSubscriptionDialog` 支持选择 `webhook` 交付模式并配置 URL、签名密钥、自定义 Header（JSON）、超时时间与最大重试次数。
  - `SubscriptionsPage` 展示 Webhook 标签、目标 URL 与密钥已配置状态。

## Capabilities

### New Capabilities
- `webhook-event-delivery`: 事件订阅新增 Webhook HTTP 推送交付模式、HMAC-SHA256 签名、SSRF 防护、指数退避重试、单步补跑与 Web 后台配置。

### Modified Capabilities
- `task-event-model`: 事件派发与单步补跑支持 `delivery_mode="webhook"` 的 `DeliveryDispatch` 生命周期。

## 不包含 / Non-goals

- 不包含多集群 Kafka 或外部 Redis 实例连接配置。
- 不支持 Webhook 同步阻塞任务 ACK（所有 Webhook 推送均通过后台异步循环完成，避免慢接口拖垮任务 ACK 热路径）。
- 不支持自定义 HTTP Method（固定为 `POST`）或自定义请求体模板渲染（统一发送标准事件 JSON 信封）。
- 不自动跟随 HTTP 3xx 重定向（防止重定向绕过 SSRF 校验）。
- 不在管理端接口响应中回显已保存的 `webhook_secret` 明文。

## Impact

- **数据模型与迁移**：`app/models/tables.py`、新增 Alembic 迁移脚本。
- **后端核心与服务**：`app/core/config.py`、`app/core/crypto.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/core/metrics.py`、`app/api/v1/subscriptions.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/webhook_publisher.py`、`app/worker_scheduler.py`。
- **Web 管理台**：`web/src/api/subscriptions.ts`、`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`、`web/src/features/subscriptions/SubscriptionsPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
- **测试**：`tests/test_webhook_event_delivery.py`。
