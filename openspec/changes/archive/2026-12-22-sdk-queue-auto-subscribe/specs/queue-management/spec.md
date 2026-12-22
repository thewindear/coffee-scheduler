## ADDED Requirements

### Requirement: 服务端支持规范化生成订阅目标队列名

`app/core/subscriptions.py` SHALL 提供 `suggest_subscription_queue_name(business_id, recipient_service, event_type, step)` 函数，生成符合 1~64 字符且不含 `/` 的目标队列名（与管理端 `queueNameUtils.ts` 规则一致），并在与既有 `SubscriptionQueue` 归属冲突或与 `default_event_type` 自环时附加确定性短哈希后缀规避冲突。

#### Scenario: 正常生成规范化目标队列名并限制长度
- **WHEN** 输入 `business_id="meta"`、`recipient_service="etl-service"`、`event_type="media.asset.download.completed"`、`step="default"`
- **THEN** 返回不含 `/` 且长度不超过 64 字符的点分队列名（如 `meta.etl.media.asset.download.default`）。

#### Scenario: 候选队列名冲突时附加确定性短哈希
- **WHEN** 默认生成的候选队列名已被其他业务/服务占用或存在直接自环风险
- **THEN** 生成逻辑在 64 字符上限内附加 6 位确定性 SHA-256 后缀以避免冲突。

### Requirement: 服务端提供幂等默认 Redis 队列订阅自动开通接口

系统 SHALL 提供 `POST /api/v1/sdk/queue-subscriptions/ensure` 接口（使用 `AuthenticatedRoute` 鉴权，限定于 `identity.service_name`），允许已认证服务为已启用的 `EventType` 幂等获取或自动开通 `delivery_mode="queue"` 订阅、自动纳管 `QueueRecord` 并授予 `pull` 权限，同时保护已显式配置为 `kafka` 或 `webhook` 的订阅不被重复创建或覆盖。

#### Scenario: 首次调用自动开通默认 Queue 订阅与授权
- **WHEN** 归属 `meta` 业务的 `etl-service` 调用 `POST /api/v1/sdk/queue-subscriptions/ensure` 传入 `{"event_type": "media.asset.download.completed"}`，且 `(meta, media.asset.download.completed)` 已启用且该服务尚未订阅
- **THEN** 服务端使用 `step="default"` 创建 `QueueRecord`、`SubscriptionQueue`、`EventSubscription(delivery_mode="queue")` 及 `Grant("pull", "meta", queue)`，同步 Redis 队列配置并失效相关元数据缓存，返回 `201 Created` 且 `created=true`。

#### Scenario: 并发或重复调用幂等复用已有 Queue 订阅
- **WHEN** 同服务再次调用（或多副本并发调用）`ensure` 且对应 `queue` 订阅已存在
- **THEN** 服务端返回 `200 OK`、`created=false` 及既有目标队列名，不会产生重复订阅或冲突报错。

#### Scenario: 已显式配置为 Kafka 或 Webhook 时返回 409 拒绝自动建队列
- **WHEN** 该服务对目标事件已配置 `delivery_mode="kafka"` 或 `delivery_mode="webhook"` 订阅
- **THEN** 接口返回 `409 Conflict`，提示该订阅已指定为 Kafka/Webhook 模式，不会创建额外的 Redis 队列订阅。

#### Scenario: 事件类型不存在、未启用或跨业务越权时拒绝创建
- **WHEN** 目标 `event_type` 不存在、已停用，或非管理员服务尝试为非自身 `business_id` 开通订阅
- **THEN** 服务端分别返回 `404 Not Found`（不存在）、`400 Bad Request`（未启用）或 `403 Forbidden`（越权），不创建任何队列或订阅记录。
