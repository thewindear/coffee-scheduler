# Tasks

## 1. 数据模型、配置与迁移

- [x] 1.1 在 `app/core/config.py` 新增 Webhook 配置项（`webhook_enabled`、`webhook_default_timeout_seconds`、`webhook_default_max_retries`、`webhook_retry_base_delay_ms`、`webhook_concurrency`、`webhook_allow_private_networks`、`webhook_secret_encryption_key`）。
- [x] 1.2 在 `app/models/tables.py` 的 `EventSubscription` 与 `DeliveryDispatch` 新增 Webhook 相关字段（含中文注释），并创建 Alembic 迁移脚本（链式基于最新 head）；验证 SQLite 测试建表与 `alembic upgrade head --sql` 通过。

## 2. Webhook 推送客户端、签名与 SSRF 防护

- [x] 2.1 新增 `app/services/webhook_publisher.py`，实现 `WebhookPublisherProtocol`、`HttpxWebhookPublisher`（`POST`、`follow_redirects=False`、HMAC-SHA256 签名头）与 `InMemoryWebhookPublisher`（测试替身）。
- [x] 2.2 实现配置期与投递期 SSRF 校验（拦截私有/回环/链路本地/元数据 IP，支持 `WEBHOOK_ALLOW_PRIVATE_NETWORKS` 放行），并在单元测试中验证签名生成、重定向拦截与 SSRF 拦截。

## 3. 订阅管理接口与事件派发写入

- [x] 3.1 扩展 `app/core/delivery_config.py`、`app/core/subscriptions.py` 与 `app/api/v1/subscriptions.py` 支持 `delivery_mode="webhook"`，加密存储 `webhook_secret` 且响应仅返回 `has_webhook_secret`，校验模式互斥字段与 `webhook_url`。
- [x] 3.2 更新 `app/services/dispatcher.py` 的 `_emit_event_in_tx`，为启用的 `webhook` 订阅生成 `DeliveryDispatch(delivery_mode="webhook", status="PENDING")` 记录，验证与 `queue`/`kafka` 订阅混合扇出正常。

## 4. 后台 Webhook 推送循环、补跑与监控

- [x] 4.1 在 `app/services/delivery_dispatcher.py` 实现 `deliver_webhooks_once()` 并注册到 `app/worker_scheduler.py`，支持并发控制、`2xx` 成功标记、`429`/`5xx`/超时指数退避重试及非重试 `4xx`/`3xx` 失败标记。
- [x] 4.2 更新 `DeliveryDispatcher` 单步 `rerun` 逻辑支持 `delivery_mode="webhook"` 生成 `dispatch_kind="rerun"` 新记录，并在 `app/core/metrics.py` 新增 Webhook 投递计数与耗时指标。
- [x] 4.3 新增 `tests/test_webhook_event_delivery.py`，覆盖创建/查询/脱敏、混合扇出、HMAC 签名校验、5xx 退避重试、4xx 立即失败、SSRF 拦截与单步补跑。

## 5. Web 管理后台 UI 与双语适配

- [x] 5.1 更新 `web/src/api/subscriptions.ts` 与 `web/src/i18n/zh-CN.json`、`en-US.json`，补充 `webhook` 订阅字段类型与双语文案。
- [x] 5.2 更新 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 与 `SubscriptionsPage.tsx`，支持创建 `webhook` 订阅并展示 Webhook 标签、目标 URL 与密钥状态；验证 `tsc --noEmit` 与 `vite build` 成功。

## 6. 端到端回归验证

- [x] 6.1 运行全量后端 pytest 测试套件（`.venv/bin/pytest`）确认全部通过。
- [x] 6.2 运行前端类型检查与构建（`web/node_modules/.bin/tsc -p web/tsconfig.app.json --noEmit && web/node_modules/.bin/vite build web`）确认零报错。
