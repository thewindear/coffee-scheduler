# Design: 事件订阅新增 Webhook HTTP 推送交付模式

## Context

`coffee-scheduler` 当前已具备基于 `EventSubscription` 与 `DeliveryDispatch` 的多路事件派发框架：同一事件在发射事务内写入 `EventRecord` 和多条 `DeliveryDispatch`，再由 `worker_scheduler.py` 中的后台循环分别处理 `queue` 投递与 `kafka` Outbox 发布。

在此基础上扩展第三种 `delivery_mode="webhook"`，无需修改上游事件发射协议与队列绑定机制，只需扩展订阅配置、后台异步推送循环、SSRF 安全校验及重试状态机。

## Goals / Non-Goals

- **Goals**:
  - 支持任意 `EventType` 开通 `delivery_mode="webhook"` 订阅，与 `queue`、`kafka` 订阅并存且互不干扰。
  - 异步后台并发推送，具备超时控制、指数退避重试、4xx/5xx 分类与单步补跑能力。
  - 具备生产级安全性：Fernet 加密存储签名密钥、HMAC-SHA256 防篡改签名、SSRF 防护与禁止重定向。
- **Non-Goals**:
  - 不在 ACK 热路径同步请求外部 Webhook。
  - 不支持自定义 HTTP Method 或自定义 Payload 模板。
  - 不支持多集群 Kafka 或外部业务 Redis 连接器。

## Decisions

### 1. 复用 `EventSubscription` 与 `DeliveryDispatch` 模型
- **决策**：在 `EventSubscription` 新增 `webhook_url`、`webhook_secret_encrypted`、`webhook_headers`、`webhook_timeout_seconds`、`webhook_max_retries`；在 `DeliveryDispatch` 新增 `webhook_url`、`webhook_attempts`、`webhook_next_retry_at_ms`、`webhook_http_status`。
- **理由**：与现有的 `queue` / `kafka` 模式保持同一抽象层，天然复用 `MetadataCache`、订阅启停控制、链路追踪 `trace_id` 以及 `rerun` 单步补跑入口。

### 2. 标准 JSON 信封与 HMAC-SHA256 签名
- **决策**：
  - 请求体为标准 JSON：`event_id`、`event_type`、`business_id`、`business_request_id`、`trace_id`、`parent_event_id`、`source_task_id`、`depth`、`emitted_at_ms`、`dispatch_id`、`dispatch_kind`、`recipient_service`、`step`、`summary`、`artifacts`、`extra`。
  - 若配置了 `webhook_secret`，使用 `app/core/crypto.py` 中的 `encrypt_secret` 加密存储；推送时解密并附加请求头：
    - `X-Coffee-Timestamp`: Unix 秒级时间戳字符串
    - `X-Coffee-Event-Id`: `event_id`
    - `X-Coffee-Dispatch-Id`: `dispatch_id`
    - `X-Coffee-Signature`: `sha256=<hex(HMAC-SHA256(secret, f"{timestamp}.{raw_body}"))>`
  - 管理端查询与创建响应永不回显明文密钥，仅返回 `has_webhook_secret: bool`。

### 3. 纵深 SSRF 防护与重定向拦截
- **决策**：
  - URL 仅允许 `http` / `https` scheme，禁止内嵌用户名/密码。
  - 在创建订阅（配置期）与实际发起 HTTP 请求前（投递期，解析 DNS IP）均校验目标 IP，默认拦截回环（`127.0.0.0/8`, `::1`）、私有网段（`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7`）、链路本地/云元数据地址（`169.254.0.0/16`, `fe80::/10`）及多播/保留地址。
  - 当内网微服务需要接收 Webhook 时，运维可通过 `WEBHOOK_ALLOW_PRIVATE_NETWORKS=true` 显式放行内网 IP。
  - HTTP 客户端强制 `follow_redirects=False`，将 3xx 响应视为非重试失败（防止通过 302 跳转绕过 SSRF 校验）。

### 4. 状态机、指数退避重试与并发隔离
- **决策**：
  - `deliver_webhooks_once()` 仅扫描 `delivery_mode="webhook"`、`status="PENDING"` 且 `(webhook_next_retry_at_ms IS NULL OR webhook_next_retry_at_ms <= now_ms)` 的记录。
  - 使用 `asyncio.Semaphore(settings.webhook_concurrency)` 控制并发度，避免慢 Webhook 阻塞 `queue` 或 `kafka` 派发循环。
  - 响应处理：
    - `2xx` → `status="WEBHOOK_SUCCEEDED"`, `consumed_at_ms=now_ms`, `duration_ms=...`, `webhook_http_status=code`。
    - `429` / `5xx` / 超时 / 连接异常 → `webhook_attempts += 1`；若 `webhook_attempts <= max_retries`，保持 `status="PENDING"` 并设置 `webhook_next_retry_at_ms = now_ms + base_delay_ms * 2^(attempts - 1)`；否则置为 `status="WEBHOOK_FAILED"`。
    - 其余 `4xx` / `3xx` / SSRF 校验失败 → 直接置为 `status="WEBHOOK_FAILED"`（不重试），记录 `last_error` 与 `webhook_http_status`。
- **单步补跑**：`rerun` 针对 `webhook` 订阅插入一条新的 `dispatch_kind="rerun"`、`status="PENDING"`、`webhook_attempts=0` 的 `DeliveryDispatch`，由后台循环自动推送。

## Migration Plan

- 新增 Alembic 迁移脚本（`down_revision` 指向实施时的最新 Alembic head）：
  - `event_subscriptions` 表新增 5 个可空列（`webhook_url`、`webhook_secret_encrypted`、`webhook_headers`、`webhook_timeout_seconds`、`webhook_max_retries`）。
  - `delivery_dispatches` 表新增 4 个可空/带默认值列（`webhook_url`、`webhook_attempts` 默认 `0`、`webhook_next_retry_at_ms`、`webhook_http_status`）及 `idx_dispatch_webhook_retry` 索引。
- 所有新增列均向后兼容，不影响存量 `queue` 与 `kafka` 订阅记录。
