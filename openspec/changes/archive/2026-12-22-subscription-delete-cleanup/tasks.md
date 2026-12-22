# Tasks: subscription-delete-cleanup

- [x] 1.1 在 `app/core/subscriptions.py` 新增 `delete_subscription` 函数：按作用域加锁删除 `EventSubscription`（保留历史 `DeliveryDispatch`/`EventRecord`/`TaskRecord`），在无其他订阅引用时自动清理 `SubscriptionQueue` 并调用 `set_grant(..., revoke=True)` 回收 `pull` 授权。
- [x] 1.2 在 `delete_subscription` 中支持 `cleanup_queue`：当无其他订阅引用且无 `ready`/`running`/`dlq`/`cron_jobs` 阻塞项时删除 `QueueRecord`；存在阻塞项时整体回滚并抛出冲突异常。
- [x] 1.3 在 `app/api/v1/subscriptions.py` 新增 `DELETE /api/v1/admin/subscriptions/{business_id}/{event_type}/{recipient_service}/{step}` 接口（接收 `cleanup_queue: bool = False`），提交后发布相关缓存失效并调用 `dispatcher.delete_queue_config`（如删除了 `QueueRecord`），返回清理摘要。
- [x] 1.4 在 `tests/` 中新增或补充删除订阅测试，覆盖单订阅孤儿清理、多订阅共享队列保护、`cleanup_queue=true` 联动删除空队列、队列阻塞 `409` 原子回滚、`kafka`/`webhook` 删除以及 `404` / `403` 场景。
- [x] 1.5 在 `web/src/api/subscriptions.ts` 新增 `deleteSubscription` 方法与返回摘要类型（支持 `cleanup_queue` 参数）。
- [x] 1.6 新增共享组件 `web/src/features/subscriptions/DeleteSubscriptionDialog.tsx`，实现二次确认、`queue` 模式的「同时清理无引用的空队列」开关、`409 Conflict` 阻塞原因展示以及成功后统一 invalidate 查询缓存。
- [x] 1.7 在 `web/src/features/subscriptions/SubscriptionsPage.tsx` 新增操作列「删除」按钮接入 `DeleteSubscriptionDialog`，并将目标队列 Badge 改为可点击跳转至对应队列视图。
- [x] 1.8 在 `web/src/features/event-types/EventTypeDrawer.tsx` 的「已绑定订阅」列表中接入行内「删除」按钮与 `DeleteSubscriptionDialog`（确保弹窗与抽屉叠层和外部点击控制正常）。
- [x] 1.9 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补充删除订阅弹窗、清理空队列选项、冲突提示与操作文案。
- [x] 1.10 运行相关 `pytest` 订阅与队列测试，以及在 `web/` 目录运行 `npm run typecheck && npm run build` 验证全部通过。
