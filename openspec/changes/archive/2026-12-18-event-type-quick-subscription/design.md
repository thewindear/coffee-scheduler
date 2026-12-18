# Design: event-type-quick-subscription

## Context

`CreateSubscriptionDialog` 已支持 `initialBusinessId` 与 `initialEventType` 两个参数，且后端 `/api/v1/admin/subscriptions` 已支持按 `(business_id, event_type)` 精确过滤订阅列表。推荐在 `remove-event-type-inline-routing` 移除抽屉内冗余表单后实施本变更，使 `EventTypeDrawer` 保持紧凑清晰的视觉层次。

## Goals / Non-Goals

- **Goals**：
  - 在事件类型编辑抽屉内直观查看当前事件已绑定的全部订阅并支持行内启停。
  - 在事件类型列表行和编辑抽屉内都能一键弹出 `CreateSubscriptionDialog`，预填并锁定当前 `(business_id, event_type)`。
  - 订阅变更后即时刷新事件类型列表与队列交付模式视图。
- **Non-Goals**：
  - 不在前端复制一套独立的订阅创建表单，完全复用 `CreateSubscriptionDialog`。
  - 不在未保存的新建事件类型抽屉中提前触发订阅创建。

## Key Decisions

1. **复用 `CreateSubscriptionDialog` 并增加 `lockEventContext`**
   - 新增 `lockEventContext?: boolean`（默认 `false`），`SubscriptionsPage` 保持 `false` 可自由切换事件；从 `EventTypesPage` 或 `EventTypeDrawer` 传入 `lockEventContext={true}`，将 `business_id` 与 `event_type` 输入框置为只读/禁用，降低误操作风险。
2. **弹窗叠层与焦点管理**
   - `CreateSubscriptionDialog` 挂载在 `EventTypesPage`（或 `EventTypeDrawer` 同级）下，由状态 `quickSubTarget: { business_id: string; event_type: string } | null` 控制开关，避免嵌套在 Radix `SheetContent` 内部导致的焦点环或遮罩层异常。
3. **缓存失效联动**
   - 订阅创建（`CreateSubscriptionDialog`）与启停（`EventTypeDrawer` 内 `updateSubscription`）成功后，统一 invalidate `['subscriptions']`、`['event-types']` 与 `['admin-queues']`，确保页面上的交付模式标签与绑定状态即时更新。
4. **新建态隐藏订阅区块**
   - 仅当 `isEditing === true` 时在 `EventTypeDrawer` 中渲染「已绑定订阅」区块与「+ 添加订阅」按钮，新建事件类型保存前不展示该区块，避免订阅接口因事件尚未落库而报错。

## Risks / Trade-offs

- **Sheet 与 Dialog 共存交互**：当用户从已打开的 `EventTypeDrawer` 中点击「+ 添加订阅」弹出 `CreateSubscriptionDialog` 时，需实测确认按下 `Esc` 或点击遮罩仅关闭最上层的 `Dialog`，不会误关闭底层 `Sheet`（必要时在 `SheetContent` 上处理 `onInteractOutside` / `onEscapeKeyDown`）。
