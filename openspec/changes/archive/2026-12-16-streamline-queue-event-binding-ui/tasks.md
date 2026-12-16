# Tasks: streamline-queue-event-binding-ui

- [x] 1.1 在 `web/src/routes/router.tsx` 为 `/queues`、`/admin/event-types`、`/admin/subscriptions` 添加 `QueuesSearch`、`EventTypesSearch`、`SubscriptionsSearch` 类型定义与 `validateSearch` 解析。
- [x] 1.2 在 `web/src/features/queues/QueueFormDialog.tsx` 修复 `businessId` 变更时未清空 `defaultEventType` 的问题，并实现空态引导与行内快捷新建 `EventType` 面板（含重名保护、缓存即时更新与自动选中）。
- [x] 1.3 在 `web/src/features/queues/QueuesPage.tsx` 接入 `search.search` URL 筛选同步，并为「管理订阅」链接携带 `business_id` 与 `event_type` 参数。
- [x] 1.4 在 `web/src/features/event-types/EventTypesPage.tsx` 接入 URL search 筛选同步，使 `bound_queues` 徽章可点击跳转 `/queues?search=<queue>`，并在操作列与删除冲突弹窗提供携带上下文的「管理订阅」跳转。
- [x] 1.5 在 `web/src/features/subscriptions/SubscriptionsPage.tsx` 接入 URL search 筛选同步，并将当前筛选的 `business_id` 与 `event_type` 传递给 `CreateSubscriptionDialog`。
- [x] 1.6 在 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 支持 `initialBusinessId` 与 `initialEventType` 自动预填。
- [x] 1.7 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补充快捷新建事件、空态提示、校验错误与跨页操作文案。
- [x] 1.8 运行 `npm run typecheck` 与 `npm run build` 验证前端类型检查与生产构建全部通过。
