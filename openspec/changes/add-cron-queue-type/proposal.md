# Proposal: 队列监控新增定时任务队列类型及筛选

## Why

1. **监控页面无法区分定时任务队列与普通任务队列**：目前 `/queues` 队列监控页（管理员视图与普通 `monitor` 视图）仅区分 `task`（任务队列）与 `event`（事件队列），被 `cron_jobs` 定时触发的队列混在「任务队列」中，运维与业务人员无法快速辨别哪些队列是普通任务队列、哪些是定时任务目标队列。
2. **已有明确数据关系可直接只读推导**：系统已通过 `cron_jobs` 表维护定时调度规则与目标队列的映射关系，可直接基于现有数据库关联只读推导 `cron` 队列类型，无需新增表字段或手工维护。

## What Changes

- **后端队列类型枚举扩展**（`app/schemas/tasks.py`）：
  - 将 `QueueType` 从 `Literal["task", "event"]` 扩展为 `Literal["task", "event", "cron"]`。
- **后端自动推导规则与优先级（互斥三分）**：
  - 优先级为 `event > cron > task`：
    - 出现在 `subscription_queues` 中的队列判定为 `"event"`（事件队列）；
    - 否则出现在 `cron_jobs.queue` 中的队列判定为 `"cron"`（定时任务队列，不论 `cron_jobs.enabled` 为 `true` 或 `false`）；
    - 其余队列判定为 `"task"`（任务队列）。
- **后端接口支持 `cron` 类型返回与筛选**（`app/services/dispatcher.py`、`app/api/v1/queues.py`、`app/api/v1/tasks.py`）：
  - `TaskDispatcher._resolve_queue_type`、`get_queue_stats`、`list_queues_stats` 与 `GET /api/v1/admin/queues`、`GET /api/v1/admin/queues/{queue}`、`POST/PATCH /api/v1/admin/queues`、`GET /api/v1/queues`、`GET /api/v1/queues/{queue}/stats` 均返回准确 `queue_type` 并支持 `queue_type=cron` 筛选（传入非法值仍返回 `422 Unprocessable Entity`）。
- **Web 后台队列监控页扩展**（`web/src/api/queues.ts`、`web/src/features/queues/QueuesPage.tsx`）：
  - 扩展前端 `QueueType = 'task' | 'event' | 'cron'`。
  - 工具栏「队列类型」下拉筛选新增「定时任务」（`cron`），保持无 URL `search` 参数时默认选中「任务队列」（`task`）、携带 `?search=` 时自动切换为「全部类型」（`all`）、点击清空筛选恢复默认「任务队列」（`task`）的现有行为。
  - 管理员视图与普通 `monitor` 视图表格的「类型」列均为 `cron` 队列展示独立样式的「定时任务」Badge。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充「定时任务」/ `Cron` 筛选项与类型 Badge 的中英文文案。

## Capabilities

### Modified Capabilities
- `queue-management`: 队列类型推导与筛选扩展为 `"task" | "event" | "cron"`（优先级 `event > cron > task`，`cron_jobs` 关联队列不论启用或停用均判定为 `"cron"`），并更新 Web 管理界面的类型 Badge、筛选项与默认选中行为要求。
- `add-web-monitoring-pages`: 更新 `/queues` 队列监控页要求，明确面向管理员与普通 `monitor` 用户展示三类 Badge（任务队列 / 定时任务 / 事件队列）、新增「定时任务」筛选，默认选中「任务队列」且带 `?search=` 跳转自动切换「全部类型」、清空筛选恢复「任务队列」。

## 不包含 / Non-goals

- 不在 `queues` 表新增 `queue_type` 物理列或新增 Alembic 数据库迁移，不提供手动修改队列类型的表单字段。
- 不区分 `cron_jobs.enabled` 启用/停用状态（只要 `cron_jobs` 存在该队列记录即归类为 `cron`）。
- 不在队列监控页表格新增跳转 `/cron-jobs` 的行操作按钮或额外统计列。
- 不修改 Dashboard、Tasks、DLQ、Workers、Cron Jobs 等其他页面的展示与筛选逻辑。

## Impact

- **Backend**:
  - `app/schemas/tasks.py`
  - `app/services/dispatcher.py`
  - `app/api/v1/queues.py`
  - `app/api/v1/tasks.py`
  - `tests/test_queue_management.py`
- **Frontend**:
  - `web/src/api/queues.ts`
  - `web/src/features/queues/QueuesPage.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
