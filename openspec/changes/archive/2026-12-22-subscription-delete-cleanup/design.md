# Design: subscription-delete-cleanup

## 1. 后端删除事务、加锁顺序与原子性

在 `app/core/subscriptions.py` 中新增 `delete_subscription` 函数，保证与 `open_subscription`、`delete_admin_queue` 并发安全：

1. **前置检查（非破坏性）**：
   - 若请求 `cleanup_queue=True`，路由层可先在 `session` 中查询目标订阅及其 `queue`；若存在 `queue` 且需清理，在调用 `dispatcher.get_queue_stats(queue, identity)` 获取 Redis 实时水位（`ready_count`、`running_count`、`dlq_count`）时避免在数据库行锁内做长耗时网络 IO（与 `app/api/v1/queues.py` 既有删除队列模式对齐）。
2. **事务内加锁与引用校验**：
   - 调用 `lock_subscription_scope(session, business_id, event_type)` 序列化同一事件作用域内的订阅变更。
   - 查询 `sub = await session.get(EventSubscription, (business_id, event_type, recipient_service, step), with_for_update=True)`；不存在则返回 `404 Not Found`。
   - 先记录 `target_queue = sub.queue`、`delivery_mode = sub.delivery_mode`，执行 `await session.delete(sub)` 与 `await session.flush()`。
   - 若 `delivery_mode == "queue"` 且 `target_queue is not None`：
     - 统计是否还有其他 `EventSubscription` 指向 `target_queue`：
       `has_other_ref = await session.scalar(select(EventSubscription.step).where(EventSubscription.queue == target_queue).limit(1)) is not None`
     - 若 `has_other_ref` 为 `True`（多订阅共享队列）：保留 `SubscriptionQueue`、`pull` 授权与 `QueueRecord`，直接结束。
     - 若 `has_other_ref` 为 `False`（最后一个引用）：
       - 锁定并删除 `SubscriptionQueue(queue=target_queue)`；
       - 通过 `set_grant(session, recipient_service, Grant("pull", business_id, target_queue), revoke=True)` 回收该订阅自动授予的 `pull` 权限；
       - 若 `cleanup_queue=True`：
         - 检查 `blockers`（`ready_tasks`、`running_tasks`、`dlq_tasks`、`cron_jobs`）；
         - 若存在任意阻塞项，抛出冲突异常并**回滚整个事务**（订阅、`SubscriptionQueue` 与授权均保持不变），路由返回 `409 Conflict` 并附带 `blockers` 详情；
         - 若无阻塞项，锁定并删除 `QueueRecord(queue=target_queue)`（若存在）。
3. **提交后副作用**：
   - 发布缓存失效：
     - `cache.publish_invalidation(scope="subscription", business_id=business_id, event_type=event_type)`
     - 若清理了 `SubscriptionQueue`：`cache.publish_invalidation(scope="subscription_queue", queue=target_queue)` 与 `cache.publish_invalidation(scope="service", service_name=recipient_service)`
     - 若删除了 `QueueRecord`：`cache.publish_invalidation(scope="queue_binding", queue=target_queue)`，并调用 `await dispatcher.delete_queue_config(target_queue)`。
4. **响应格式**：
   - 返回 `200 OK` JSON 摘要（例如 `{ "deleted": true, "queue_unbound": bool, "queue_deleted": bool, "queue": str | None }`），方便前端准确弹出 toast 提示用户实际清理了哪些资源。

> 注：如果删除订阅的同时需要回收的 `pull` 权限是按 `(recipient_service, "pull", business_id, target_queue)` 精确匹配的，由于 `SubscriptionQueue` 独占绑定到 `(business_id, recipient_service)` 且在无其他订阅引用时才执行，回收是安全的；不涉及其他队列或其他服务的授权。

## 2. 前端共享弹窗与交互设计

### 2.1 `DeleteSubscriptionDialog` 共享组件
- 位置：`web/src/features/subscriptions/DeleteSubscriptionDialog.tsx`
- Props：
  - `open: boolean`
  - `onOpenChange: (open: boolean) => void`
  - `subscription: SubscriptionResponse | null`
- 行为：
  - 展示待删除订阅的 `business_id`、`event_type`、`recipient_service`、`step`、`delivery_mode` 与目标摘要，明确提示历史投递记录将被保留。
  - 当 `subscription.delivery_mode === 'queue'` 且 `subscription.queue` 非空时，展示 Checkbox「同时清理无引用的空队列（若无其他订阅且队列为空）」（默认勾选或默认不勾选均可，建议默认不勾选或明确提示安全校验，以降低误删预期；若勾选后遇到 `409 Conflict`，在弹窗内以警告框展示后端返回的 `blockers` 详情，方便用户取消勾选后再次点击「确认删除」）。
  - 成功删除后根据返回的 `queue_deleted` / `queue_unbound` 显示对应 toast，并 invalidate `['subscriptions']`、`['event-types']` 与 `['admin-queues']`。

### 2.2 复用与列表联动
- `SubscriptionsPage.tsx`：
  - 在操作列新增「删除」按钮打开 `DeleteSubscriptionDialog`。
  - 将目标队列 Badge 改为可点击跳转按钮/链接（跳转至 `/admin/queues` 或带队列筛选参数），并在按钮上阻止事件冒泡以防影响其他行操作。
- `EventTypeDrawer.tsx`：
  - 在编辑态的「已绑定订阅」列表中，每行启停开关旁新增轻量的「删除」图标按钮，点击后打开 `DeleteSubscriptionDialog`（注意与 `Sheet` 共存时复用 `suppressOutsideDismiss` 模式避免弹窗外点击误关闭抽屉）。
