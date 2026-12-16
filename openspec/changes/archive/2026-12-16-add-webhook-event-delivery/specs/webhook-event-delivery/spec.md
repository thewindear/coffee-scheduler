# webhook-event-delivery Specification

## Purpose

为 `coffee-scheduler` 的事件订阅机制增加 HTTP Webhook 推送交付模式（`delivery_mode="webhook"`），支持安全签名、SSRF 防护、异步重试、单步补跑与管理后台配置。

## ADDED Requirements

### Requirement: Webhook 订阅配置与密钥加密存储
系统 SHALL 在 `EventSubscription` 中支持 `delivery_mode="webhook"`，允许配置 `webhook_url`、可选 `webhook_secret`、可选 `webhook_headers`、超时与最大重试次数；`webhook_secret` MUST 使用 Fernet 对称加密存储，且管理端接口响应不得回显明文密钥（仅返回 `has_webhook_secret` 布尔标志）。

#### Scenario: 创建 Webhook 订阅并隐藏密钥明文
- **WHEN** 管理员调用 `POST /api/v1/admin/subscriptions` 创建 `delivery_mode="webhook"` 订阅并传入 `webhook_url` 与 `webhook_secret`
- **THEN** 订阅保存成功，数据库仅存 `webhook_secret_encrypted` 密文，接口返回 `has_webhook_secret=true` 且不包含密钥明文。

### Requirement: SSRF 防护与重定向拦截
系统 SHALL 在配置期与投递期校验 `webhook_url`，仅允许 `http` 与 `https` 协议并拦截回环、私有网段、链路本地及云元数据 IP（除非显式开启 `WEBHOOK_ALLOW_PRIVATE_NETWORKS=true`）；HTTP 推送客户端 MUST 禁用自动重定向（`follow_redirects=False`）。

#### Scenario: 默认拦截内网地址与 HTTP 重定向
- **WHEN** `WEBHOOK_ALLOW_PRIVATE_NETWORKS=false` 时管理员提交指向 `127.0.0.1` 或 `169.254.169.254` 的 Webhook URL，或目标站点返回 `302` 重定向
- **THEN** 创建请求返回 `422` 拒绝；投递期命中重定向或内网 IP 时直接标记为 `WEBHOOK_FAILED` 而不跟随跳转。

### Requirement: 异步 Webhook 推送、HMAC 签名与指数退避重试
后台 `DeliveryDispatcher.deliver_webhooks_once` SHALL 异步并发推送待处理的 Webhook 派发记录，配置了密钥时附带 `X-Coffee-Timestamp`、`X-Coffee-Event-Id`、`X-Coffee-Dispatch-Id` 与 `X-Coffee-Signature`（`sha256=` HMAC）；`2xx` 标记为 `WEBHOOK_SUCCEEDED`，`429`/`5xx`/网络超时按指数退避重试直至上限，其余 `4xx` 直接标记为 `WEBHOOK_FAILED`。

#### Scenario: 签名推送成功与 5xx 指数退避重试
- **WHEN** 发射事件后存在启用的 Webhook 订阅，首次推送返回 `503`，第二次重试返回 `200`
- **THEN** 首次推送后 `webhook_attempts` 递增并设置 `webhook_next_retry_at_ms` 保持 `PENDING`；到期重试返回 `200` 后更新为 `WEBHOOK_SUCCEEDED` 且请求头携带有效 HMAC 签名。

### Requirement: Webhook 单步补跑与监控指标
系统 SHALL 支持通过 `POST /api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` 对 `webhook` 订阅执行单步补跑（生成新的 `dispatch_kind="rerun"` 待推送记录），并暴露 Webhook 投递次数与耗时 Prometheus 指标。

#### Scenario: 对失败的 Webhook 派发执行单步补跑
- **WHEN** 运维对一条 `WEBHOOK_FAILED` 的订阅调用单步 `rerun` 接口
- **THEN** 服务端创建新的 `dispatch_kind="rerun"`、`status="PENDING"` 的派发记录，随后由后台循环重新推送。

### Requirement: Web 后台 Webhook 订阅配置与展示
Web 管理后台 `CreateSubscriptionDialog` 与 `SubscriptionsPage` SHALL 支持创建 `webhook` 模式订阅（输入 URL、密钥、自定义 Headers、超时与重试次数），并在订阅列表展示 Webhook 模式标签、目标 URL 与密钥配置状态（支持 `zh-CN` / `en-US` 双语）。

#### Scenario: 管理员在 Web 后台配置并查看 Webhook 订阅
- **WHEN** 管理员在 `CreateSubscriptionDialog` 选择 `webhook` 模式填写 URL 与密钥并提交
- **THEN** 订阅创建成功，列表页展示 `Webhook` 标签、脱敏密钥状态与目标 URL。
