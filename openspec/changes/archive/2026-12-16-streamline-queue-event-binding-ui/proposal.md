# Proposal: 打通队列与事件绑定的后台连续操作体验

## Why

在队列绑定默认事件类型（`bind-queue-default-event`）上线后，后台管理端虽然已具备基础的字段展示与编辑能力，但用户在「创建队列 → 绑定事件 → 管理/新建订阅」主链路上存在多处操作断点：

1. **创建队列时无法现场新建事件**：在 `QueueFormDialog` 中输入 `business_id` 后，「默认触发事件」下拉框仅列出已存在的 `EventType`；若该业务尚未创建事件，用户只能先保存一个未绑定事件的队列，切到「事件类型」页创建事件，再切回「队列」页点编辑重新绑定。
2. **切换 `business_id` 残留旧事件名**：`QueueFormDialog` 仅在 `businessId` 被完全清空时才清空 `defaultEventType`；若从 `biz-a` 改为 `biz-b`，状态中仍残留旧事件名，导致提交被后端校验拒绝。
3. **跨页跳转丢失上下文**：从队列页或事件类型页点击「管理订阅」只是裸跳到 `/admin/subscriptions`，未携带 `business_id` 与 `event_type` 筛选参数；在 `/admin/subscriptions` 点「新建订阅」时也不会自动预填当前筛选上下文；事件类型页的 `bound_queues` 也无法直接点击跳转到对应队列。

## What Changes

- **队列弹窗行内快捷新建事件与状态联动**（`web/src/features/queues/QueueFormDialog.tsx`）：
  - 在 `default_event_type` 区域支持**行内快捷新建事件类型**（当 `business_id` 非空时可一键展开快捷创建面板，调用 `PUT /api/v1/admin/event-types/{business_id}/{event_type}` 创建默认启用事件，并做前端重名校验避免误覆盖既有配置，创建成功后自动刷新列表并回填选中）。
  - 当该业务下尚无事件类型时展示空态引导提示，直接提供「快捷新建」入口。
  - 修复修改 `business_id`（即 `nextBiz.trim() !== businessId.trim()`）时同步清空已选 `defaultEventType` 及快捷新建状态。
- **路由 Search 参数与跨页上下文串联**（`web/src/routes/router.tsx`、`QueuesPage.tsx`、`EventTypesPage.tsx`、`SubscriptionsPage.tsx`、`CreateSubscriptionDialog.tsx`）：
  - 为 `/queues`（`search`）、`/admin/event-types`（`business_id`、`event_type`）、`/admin/subscriptions`（`business_id`、`event_type`）补充类型安全的 TanStack Router `validateSearch`。
  - `QueuesPage` 中「管理订阅」链接携带当前队列的 `business_id` 与 `default_event_type`；同时支持通过 URL `?search=...` 自动过滤队列列表。
  - `EventTypesPage` 中 `bound_queues` 徽章支持点击跳转到 `/queues?search=<queue>`；列表操作列及删除冲突提示弹窗中的「管理订阅」链接携带 `business_id` 与 `event_type`。
  - `SubscriptionsPage` 自动同步 URL `?business_id=...&event_type=...` 到筛选框与查询参数，并在点击「新建订阅」时将当前已应用的筛选上下文作为默认值传入 `CreateSubscriptionDialog` 自动预填。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充快捷新建事件、空态提示、重名校验与成功提示等中英文文案。

## Capabilities

### Modified Capabilities
- `queue-management`: 增强 Web 后台队列弹窗中的默认事件绑定交互（快捷新建事件、空态引导、切换业务清空旧事件）以及与订阅/事件页面的上下文跳转。
- `web-ui-events`: 为事件类型页、订阅管理页补充 URL query 上下文联动、反向跳转队列列表以及新建订阅弹窗的上下文预填。

## 不包含 / Non-goals

- 不改动「1 个队列最多绑定 1 个 `default_event_type`」的后端数据模型与 RBAC 权限校验逻辑。
- 不修改后端接口（`app/` 目录）及 `GET /api/v1/admin/queues` 的响应结构；队列列表持久权限告警与表单下拉联想属于 `enhance-admin-binding-guardrails` 范围。
- 不修改 `EventTypeDrawer` 中 `default_services` / `shared_grants` 的底层数据结构。
- 不涉及 `MAX_RECEIPT_BYTES`（16KB）或大体积 `payload` / `summary` 提交改造。

## Impact

- **Web 前端路由与页面**：
  - `web/src/routes/router.tsx`
  - `web/src/features/queues/QueueFormDialog.tsx`
  - `web/src/features/queues/QueuesPage.tsx`
  - `web/src/features/event-types/EventTypesPage.tsx`
  - `web/src/features/subscriptions/SubscriptionsPage.tsx`
  - `web/src/features/subscriptions/CreateSubscriptionDialog.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
