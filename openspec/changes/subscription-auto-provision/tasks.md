# Tasks: subscription-auto-provision

- [x] 1.1 在 `app/core/subscriptions.py` 扩展 `open_subscription`：当 `delivery_mode="queue"` 时检查 `QueueRecord`（校验跨业务归属冲突、保留既有记录不覆盖），若不存在则自动创建 `QueueRecord` 并支持传入可选的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds`。
- [x] 1.2 在 `app/api/v1/subscriptions.py` 为 `SubscriptionCreateRequest` 增加上述 3 个可选队列参数及模式互斥校验，在事务提交后对新创建的 `QueueRecord` 调用 `dispatcher.sync_queue_config` 并发布 `queue_binding` 缓存失效通知（同步检查并兼容 `app/admin.py` 等调用点）。
- [x] 1.3 在 `tests/` 中新增或补充订阅自动纳管队列的单元测试与 API 测试，覆盖新队列自动登记、可选参数透传、复用已登记队列保留原配置、跨业务归属冲突返回 `409` 及 `kafka`/`webhook` 拒绝队列参数。
- [x] 1.4 在 `web/src/api/subscriptions.ts` 的 `SubscriptionCreateRequest` 类型中补充可选的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 字段。
- [x] 1.5 在 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 中接入 `listServices` 为 `recipient_service` 提供优先按当前 `business_id` 过滤的下拉/搜索联想。
- [x] 1.6 在 `CreateSubscriptionDialog.tsx` 中新增规范队列名自动推荐逻辑与 `queueTouched` 状态（长度 ≤64、不含 `/`），未手动修改时随上下文联动，手动编辑后不再覆盖。
- [x] 1.7 在 `CreateSubscriptionDialog.tsx` 的 `queue` 模式下新增默认折叠的「队列配置（可选）」区块，填写后随订阅请求一次提交，并对已登记队列展示不覆盖提示。
- [x] 1.8 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补充服务联想、自动推荐提示及可选队列配置的中英文文案。
- [x] 1.9 运行相关 `pytest` 订阅与队列测试，以及在 `web/` 目录运行 `npm run typecheck && npm run build` 验证全部通过。
