# Proposal: 订阅解除与安全删除（含孤儿绑定清理与队列跳转）

## Why

当前系统在事件订阅的「解除 / 删除」与日常管理环节存在严重阻塞：

1. **后端没有删除订阅接口**：`app/api/v1/subscriptions.py` 仅提供 `GET / POST / PATCH`，订阅创建后只能通过 `enabled=false` 停用，无法真正删除。
2. **形成删除死锁**：`DELETE /api/v1/admin/queues/{queue}` 会检查 `event_subscriptions` 与 `subscription_queues` 引用；只要订阅记录还在（即使已停用），目标队列就会报 `409 Conflict` 无法删除，进而连带 `recipient_service` 也无法删除。
3. **前端管理操作缺少删除入口与队列联动**：订阅列表页（`SubscriptionsPage`）和事件类型抽屉（`EventTypeDrawer`）无法执行删除订阅操作，且订阅列表中的目标队列 Badge 只是纯文本展示，无法点击直达对应队列管理或任务列表排查。

## What Changes

- **后端删除订阅与孤儿资源清理**（`app/core/subscriptions.py`、`app/api/v1/subscriptions.py`）：
  - 新增 `delete_subscription` 服务函数与管理员接口 `DELETE /api/v1/admin/subscriptions/{business_id}/{event_type}/{recipient_service}/{step}`（支持可选查询参数 `cleanup_queue: bool = False`）。
  - 删除 `EventSubscription` 记录，**保留历史 `DeliveryDispatch`、`EventRecord` 与 `TaskRecord`** 以维持审计与链路追踪完整性。
  - 若被删订阅为 `queue` 模式，且删除后已无其他 `EventSubscription` 引用该 `queue`：
    - 自动删除 `SubscriptionQueue` 绑定记录，并通过 `set_grant(..., revoke=True)` 回收该订阅自动授予的 `pull` 权限；
    - 若同时传入 `cleanup_queue=true`，校验队列无在途/待消费/死信任务（`ready_count=0`、`running_count=0`、`dlq_count=0`）且无 `CronJob` 引用后，在同一事务内删除 `QueueRecord` 并在提交后调用 `dispatcher.delete_queue_config(queue)`；若存在任意阻塞项，则**原子回滚并返回 `409 Conflict`**（返回具体 `blockers` 列表），不误删订阅。
  - 若仍有其他订阅共享同一 `queue`，仅删除当前 `EventSubscription`，保留 `SubscriptionQueue`、`pull` 授权与 `QueueRecord`。
  - 事务提交后发布 `subscription`、`subscription_queue`、`service`（以及删除 `QueueRecord` 时的 `queue_binding`）缓存失效通知。
- **前端删除订阅与队列跳转**（`web/src/api/subscriptions.ts`、`web/src/features/subscriptions/DeleteSubscriptionDialog.tsx`、`web/src/features/subscriptions/SubscriptionsPage.tsx`、`web/src/features/event-types/EventTypeDrawer.tsx`）：
  - 新增 `deleteSubscription` API 方法，支持传递 `cleanup_queue` 查询参数。
  - 新增共享的 `DeleteSubscriptionDialog` 二次确认弹窗组件，并在 `SubscriptionsPage` 与 `EventTypeDrawer`（「已绑定订阅」区块）中复用：
    - 对 `queue` 模式订阅提供「同时清理无引用的空队列」勾选项（说明：仅在该队列无其他订阅引用且无待消费/在途/死信/Cron 任务时才会删除）；
    - 当 `cleanup_queue=true` 返回 `409 Conflict` 时，在弹窗内清晰展示阻塞原因并提供快捷提示让管理员取消勾选后仅删除订阅；
    - 删除成功后统一 invalidate `['subscriptions']`、`['event-types']` 与 `['admin-queues']` 缓存。
  - 在 `SubscriptionsPage` 中将 `queue` 模式的目标队列 Badge 改为可点击链接，跳转到队列监控或对应队列任务视图，便于排查积压与消费状态。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充删除按钮、确认弹窗、清理空队列选项、冲突提示与成功/失败反馈的中英文文案。

## Capabilities

### Modified Capabilities
- `task-event-model`: 新增管理员删除事件订阅接口，支持自动解绑孤儿 `SubscriptionQueue` 与回收自动授予的 `pull` 权限，并支持 `cleanup_queue` 原子联动清理空队列。
- `web-ui-events`: 在 `SubscriptionsPage` 与 `EventTypeDrawer` 中支持安全删除订阅（含可选清理空队列与阻塞提示）以及从订阅列表直达目标队列。

## 不包含 / Non-goals

- 不删除或级联清理任何历史 `DeliveryDispatch`、`EventRecord` 或 `TaskRecord` 数据。
- 不提供强制删除非空队列、在途任务、DLQ 死信或正在被 `CronJob` 引用的队列的能力。
- 不实现订阅配置的在线编辑（如修改 Webhook URL/Secret 或切换目标队列）。
- 不自动删除外部 Kafka Topic 或通知外部 Webhook 端点。

## Impact

- **后端代码与测试**：
  - `app/core/subscriptions.py`
  - `app/api/v1/subscriptions.py`
  - `tests/`（新增或补充删除订阅、孤儿清理、共享队列保护、冲突回滚等测试）
- **Web 前端组件与文案**：
  - `web/src/api/subscriptions.ts`
  - `web/src/features/subscriptions/DeleteSubscriptionDialog.tsx`（新增）
  - `web/src/features/subscriptions/SubscriptionsPage.tsx`
  - `web/src/features/event-types/EventTypeDrawer.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
