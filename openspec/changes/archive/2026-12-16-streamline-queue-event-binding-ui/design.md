# Design: 打通队列与事件绑定的后台连续操作体验

## 1. QueueFormDialog 行内快捷新建事件与状态清理

### 1.1 为什么采用行内面板而非嵌套 `<form>` 或独立弹窗
- `QueueFormDialog` 本身包含 `<form onSubmit={handleSubmit}>`。在 HTML 中嵌套 `<form>` 会导致子表单提交意外触发外层队列保存。
- 复用现有 `Dialog` 内的一个受控 `<div>` 折叠面板（仅在点击「快捷新建事件」或空态引导按钮时展开），通过 `type="button"` 按钮与输入框 `Enter` 拦截（`e.preventDefault()`）独立调用 `quickCreateMutation`，可避免多层 Dialog 焦点竞争（Radix Dialog 嵌套焦点锁定问题），操作最轻量。

### 1.2 防止误覆盖既有事件配置
- 后端事件类型创建接口 `PUT /api/v1/admin/event-types/{business_id}/{event_type}` 为幂等 upsert 语义：若只传 `{ enabled: true }` 给一个已存在的事件，会把原有的 `default_services`、`shared_grants`、`kafka_topic` 等字段重置。
- 因此，前端在提交快捷新建前**必须**检查当前 `eventTypesQuery.data` 中是否已存在同名 `event_type`；若已存在则直接阻断并提示「该事件类型已存在，请直接在上方下拉框选择」，仅在确认不存在时调用 `upsertEventType(trimmedBiz, name, { enabled: true })`。
- 创建成功后，通过 `queryClient.setQueryData` 将新创建的 `EventTypeConfigResponse` 立即合入 `['event-types', { business_id: trimmedBiz }]` 缓存，同时触发 `invalidateQueries({ queryKey: ['event-types'] })`，并调用 `setDefaultEventType(created.event_type)` 自动选中，确保下拉框即时呈现新选项而无闪烁。

### 1.3 切换 `business_id` 时清理残留状态
- 在 `QueueFormDialog` 的 `businessId` `onChange` 中，只要 `nextBiz.trim() !== businessId.trim()`，立即重置 `defaultEventType` 为 `''` 并收起快捷新建面板与错误提示，防止旧业务下的事件名残留到新业务并导致后端返回 404/400。

## 2. TanStack Router Search 参数与跨页上下文串联

### 2.1 类型安全的 `validateSearch`
在 `web/src/routes/router.tsx` 中复用已有的 `normalizeSearchString`：
- `QueuesSearch`: `{ search?: string }`，挂载到 `queuesRoute` (`/queues`)
- `EventTypesSearch`: `{ business_id?: string; event_type?: string }`，挂载到 `eventTypesRoute` (`/admin/event-types`)
- `SubscriptionsSearch`: `{ business_id?: string; event_type?: string }`，挂载到 `subscriptionsRoute` (`/admin/subscriptions`)

### 2.2 三页联动链路
1. **队列页 → 订阅页**：`QueuesPage` 的「管理订阅」`<Link>` 传入 `search={{ business_id: row.original.business_id || undefined, event_type: evt }}`。
2. **事件类型页 → 订阅页**：`EventTypesPage` 在操作列新增「管理订阅」跳转按钮，并在删除冲突弹窗的「前往订阅管理」`<Link>` 中同样传入 `search={{ business_id, event_type }}`。
3. **事件类型页 → 队列页**：`EventTypesPage` 中 `bound_queues` 列将每个队列名 Badge 包裹为 `<Link to="/queues" search={{ search: q }}>`，`QueuesPage` 读取 `search.search` 并同步到 `searchText`。
4. **订阅页筛选与新建预填**：
   - `SubscriptionsPage` 从 `useSearch` 初始化并监听 `search.business_id` / `search.event_type` 变化，自动同步到筛选框与 `queryParams`；点击筛选/重置时通过 `navigate({ ..., replace: true })` 同步回 URL。
   - `SubscriptionsPage` 将当前已应用的 `appliedBusiness` 与 `appliedEventType` 作为 `initialBusinessId` / `initialEventType` 传入 `CreateSubscriptionDialog`，打开弹窗时自动预填，减少重复手填。
