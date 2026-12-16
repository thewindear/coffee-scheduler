# Proposal: 增强后台队列与事件绑定的防错与权限闭环

## Why

在完成基础的队列-事件-订阅跨页串联后，管理后台在高频字段输入与权限告警闭环上仍存在以下易错点：

1. **缺权限告警仅在 Toast 一闪而过**：目前只有 `POST`/`PATCH /api/v1/admin/queues` 在保存瞬间返回 `missing_event_emit_services` 并弹一条 8 秒 `toast.warning`；`GET /api/v1/admin/queues` 列表不返回该字段，导致管理员在列表页无法持续感知哪些队列存在 `pull` 服务缺少 `event_emit` 权限的风险，也没有直达 `/admin/services` 补齐授权的入口。
2. **订阅目标队列纯手打易拼错**：在 `CreateSubscriptionDialog` 中选择 `queue` 交付模式时，目标队列仅支持手工文本输入，无法从已注册队列中选择，容易拼写错误或误填成绑定该事件的源队列（触发自环 400）。
3. **`business_id` 全链路纯手打**：队列弹窗、事件类型抽屉、订阅创建弹窗中的 `business_id` 均无已有业务提示，跨服务配置时容易因大小写或字符偏差导致绑定找不到对应事件。

## What Changes

- **队列列表接口批量返回 `missing_event_emit_services`**（`app/api/v1/queues.py`）：
  - 在 `GET /api/v1/admin/queues` 中为绑定了 `default_event_type` 的队列批量计算缺失 `event_emit`（或 `submit`）权限的 `pull` 服务列表，复用并批量化 `_find_missing_event_emit_services` 逻辑，避免 N+1 查询。
- **队列页持久权限告警与一键授权跳转**（`web/src/features/queues/QueuesPage.tsx`、`QueueFormDialog.tsx`）：
  - `QueuesPage` 列表中，当 `missing_event_emit_services.length > 0` 时展示持久警示徽章/Tooltip（列出缺失权限的服务名），并提供直达 `/admin/services` 的授权跳转入口。
  - `QueueFormDialog` 保存后触发权限告警 Toast 时补充前往服务权限页的引导。
- **订阅弹窗目标队列选择器**（`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`）：
  - 在 `deliveryMode === 'queue'` 时，基于 `listAdminQueues()` 提供已注册队列候选列表（支持直接选择或自由输入兼容），并过滤/标注可能构成自环的源队列。
- **`business_id` 已有业务联想建议**（`QueueFormDialog.tsx`、`EventTypeDrawer.tsx`、`CreateSubscriptionDialog.tsx`）：
  - 汇总现有队列与事件类型中的已知 `business_id`，通过 `<datalist>` 或轻量联想列表提供输入建议，保留任意新业务名称的自由输入能力。

## Capabilities

### Modified Capabilities
- `queue-management`: 队列列表接口返回 `missing_event_emit_services`，队列管理列表展示持久权限缺失警示与服务授权跳转。
- `web-ui-events`: 订阅创建弹窗支持已注册队列选择，事件与订阅表单支持已有 `business_id` 输入建议。

## 不包含 / Non-goals

- 不自动授予服务 `event_emit` 权限（仍由管理员显式在服务权限页授权，保持最小权限原则）。
- 不强制限制 `business_id` 或目标队列只能从已有列表选择（必须保留新业务与未注册队列的手工输入能力）。
- 不修改任务调度运行时热路径或 `EventTypeDrawer` 的 `default_services` / `shared_grants` 数据结构。
- 不修改 `MAX_RECEIPT_BYTES`（16KB）或大体积 `payload` 提交逻辑。

## Impact

- **后端**：`app/api/v1/queues.py`（`GET /api/v1/admin/queues` 批量权限检查）、`tests/test_queue_default_event.py`。
- **Web 前端**：`web/src/features/queues/QueuesPage.tsx`、`web/src/features/queues/QueueFormDialog.tsx`、`web/src/features/event-types/EventTypeDrawer.tsx`、`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`。
