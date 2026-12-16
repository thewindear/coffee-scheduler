# Tasks: enhance-admin-binding-guardrails

- [x] 1.1 在 `app/api/v1/queues.py` 中新增批量查询辅助方法，使 `GET /api/v1/admin/queues` 为绑定 `default_event_type` 的队列返回 `missing_event_emit_services`（无 N+1 查询）。
- [x] 1.2 在 `tests/test_queue_default_event.py` 补充 `GET /api/v1/admin/queues` 返回 `missing_event_emit_services` 的单元测试。
- [x] 2.1 在 `web/src/features/queues/QueuesPage.tsx` 为存在 `missing_event_emit_services` 的队列行展示持久警示徽章与服务名提示，并提供跳转 `/admin/services` 的快捷入口。
- [x] 2.2 在 `web/src/features/queues/QueueFormDialog.tsx` 权限告警提示中补充前往服务权限页的引导入口。
- [x] 3.1 在 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 为 `queue` 交付模式的目标队列接入已注册队列候选列表（兼容自由输入）。
- [x] 3.2 在 `QueueFormDialog.tsx`、`EventTypeDrawer.tsx`、`CreateSubscriptionDialog.tsx` 为 `business_id` 输入框接入已有业务标识联想建议（`<datalist>`）。
- [x] 3.3 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补充持久权限警示与表单防错提示文案。
- [x] 3.4 运行后端 pytest 与前端 `npm run typecheck` / `npm run build` 验证全部通过。
