# Design: 增强后台队列与事件绑定的防错与权限闭环

## 1. `GET /api/v1/admin/queues` 批量解析 `missing_event_emit_services`

- 当前 `app/api/v1/queues.py` 的 `_find_missing_event_emit_services(session, queue, business_id, default_event_type)` 针对单个队列查询 `ServiceGrant`。
- 在 `list_admin_queues` 中，为避免对每个队列执行一次 SQL 查询（N+1）：
  1. 收集所有同时拥有 `business_id` 与 `default_event_type` 的队列集合 `bound_queues`。
  2. 若 `bound_queues` 非空，一次性查询所有相关 `ServiceGrant`（`permission IN ('pull', 'event_emit', 'submit')` 且 `service_name` 关联活跃服务或全表按需过滤），在内存中按队列计算每个绑定队列的 `missing_event_emit_services` 列表。
  3. 通过 `_merge_queue_view(..., missing_event_emit_services=...)` 写入 `AdminQueueResponse`。

## 2. 队列列表持久权限警示与跳转

- `QueuesPage` 在 `default_event_type` 列（或状态列）检测 `row.original.missing_event_emit_services.length > 0`：
  - 展示琥珀色警示徽章（含 `AlertTriangle` 图标），Tooltip/title 明确提示缺失 `event_emit` 权限的服务名列表。
  - 提供可点击的「去授权」链接至 `/admin/services`。

## 3. 表单防错与输入建议

- **目标队列选择**：`CreateSubscriptionDialog` 在弹窗打开且 `deliveryMode === 'queue'` 时请求 `listAdminQueues()`，使用原生 `<datalist>` 或组合输入框展示已注册队列，并可提示当前所选 `event_type` 已绑定的源队列（避免误填自环）。
- **`business_id` 联想**：利用 TanStack Query 已有缓存（`admin-queues`、`event-types`）汇总去重后的 `business_id` 列表，绑定到 `<input list="...">` 上，既支持一键选中已有业务，又不影响新建业务时自由输入。
