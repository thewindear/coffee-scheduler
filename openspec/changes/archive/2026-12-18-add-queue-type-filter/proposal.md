# Proposal: 队列监控新增任务队列与事件队列类型标识及筛选

## Why

1. **监控页面无法区分队列用途**：目前 `/queues` 队列监控页（包含管理员视图与普通 `monitor` 视图）将普通任务队列和事件订阅下游消费队列混合展示，用户无法一眼辨别哪些是普通任务队列、哪些是事件队列，也无法按队列类型快速过滤。
2. **运行时已有硬隔离但未透出到监控层**：系统在运行时已通过 `subscription_queues` 表和 `event_type_configs.shared_grants`（`delivery_mode="queue"`）将事件订阅队列与普通任务队列做了严格隔离（禁止向事件订阅队列直接 `POST /api/v1/tasks`），但这一区分尚未透出到队列查询 API 和 Web 监控界面。

## What Changes

- **后端分类推导与公共辅助函数**（`app/core/delivery_config.py` 或 `app/core/subscriptions.py`）：
  - 基于现有数据库关系自动推导只读属性 `queue_type: Literal["task", "event"]`：凡出现在 `subscription_queues` 或 `event_type_configs.shared_grants`（`delivery_mode="queue"`）中的队列判定为 `"event"`（事件队列），其余队列判定为 `"task"`（任务队列），无需修改数据库表结构或新增迁移。
- **后端接口扩展（管理员与普通监控均支持）**（`app/schemas/tasks.py`、`app/services/dispatcher.py`、`app/api/v1/tasks.py`、`app/api/v1/queues.py`）：
  - `QueueStatsResponse` 与 `AdminQueueResponse` 新增 `queue_type: Literal["task", "event"] = "task"` 字段。
  - `TaskDispatcher.list_queues_stats` 与 `get_queue_stats` 计算并填充 `queue_type`。
  - `GET /api/v1/queues` 与 `GET /api/v1/admin/queues` 均新增可选查询参数 `queue_type: Literal["task", "event"] | None = Query(default=None)` 支持按类型筛选。
  - `GET /api/v1/admin/queues/{queue}`、`POST /api/v1/admin/queues`、`PATCH /api/v1/admin/queues/{queue}` 与 `GET /api/v1/queues/{queue}/stats` 同步返回准确的 `queue_type`。
- **Web 后台队列监控页**（`web/src/api/queues.ts`、`web/src/features/queues/QueuesPage.tsx`）：
  - 管理员视图与普通监控视图工具栏均新增「队列类型」下拉筛选（全部类型 / 任务队列 / 事件队列），与搜索框及管理员状态筛选（全部 / 已注册 / 未纳管 / 已暂停）并列组合，点击清空筛选时一并重置。
  - 管理员表格与普通监控表格均新增独立「类型」列，以 Badge 区分展示「任务队列」与「事件队列」。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充队列类型列标题、筛选项与类型 Badge 的中英文文案。

## Capabilities

### Modified Capabilities
- `queue-management`: 为管理端与普通监控队列接口补充只读 `queue_type` 字段与 `queue_type` 查询筛选，并在 Web 队列页提供类型列与筛选器。
- `add-web-monitoring-pages`: 更新 `/queues` 队列监控页要求，明确支持普通 `monitor` 用户与管理员按任务队列/事件队列筛选并展示类型徽标。

## 不包含 / Non-goals

- 不在 `queues` 表新增 `queue_type` 物理列，不新增 Alembic 数据库迁移，不提供手动修改队列类型的表单选项。
- 不将配置了 `default_event_type`（任务 ACK 时自动发事件）的普通任务队列归类为事件队列；其本质仍为接收任务的上游任务队列。
- 不改变 `subscription_queues` / `event_type_configs.shared_grants` 现有的生命周期与运行时提交隔离语义（即使某订阅已停用，只要仍存在于 `subscription_queues` 中即保持 `queue_type="event"`）。
- 不修改 Dashboard、Tasks、DLQ、Workers 等其他页面的展示与筛选逻辑。

## Impact

- **Backend**:
  - `app/schemas/tasks.py`
  - `app/core/delivery_config.py`（或 `app/core/subscriptions.py`）
  - `app/services/dispatcher.py`
  - `app/api/v1/tasks.py`
  - `app/api/v1/queues.py`
  - `tests/`
- **Frontend**:
  - `web/src/api/queues.ts`
  - `web/src/features/queues/QueuesPage.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
