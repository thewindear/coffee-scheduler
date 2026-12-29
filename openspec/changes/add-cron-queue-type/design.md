# Design: add-cron-queue-type

## Context

`coffee-scheduler` 当前已通过 `QueueType = Literal["task", "event"]` 区分普通任务队列与事件订阅下游队列（详见 `openspec/specs/queue-management/spec.md`）。动机见 [proposal.md](./proposal.md) - Why。

当前代码现状：
- `app/api/v1/queues.py` 的 `list_admin_queues` 与 `app/services/dispatcher.py` 的 `list_queues_stats` **均已查询** `select(CronJob.queue).distinct()` 用于队列发现，但未将该集合纳入 `queue_type` 分类。
- `TaskDispatcher._resolve_queue_type` 仅调用 `is_subscription_target_queue(...)`，返回 `"event"` 或 `"task"`。
- `web/src/features/queues/QueuesPage.tsx` 已实现无 URL `search` 参数时默认 `queueTypeFilter = 'task'`、携带 `?search=` 时自动切为 `'all'`、点击「清空」重置为 `'task'` 的交互逻辑；当前仅缺少 `'cron'` 选项与 Badge 渲染。
- `create_cron_job` 经由 `dispatcher.submission_route(...)` 校验目标队列，运行时已阻止向事件订阅队列创建 Cron 任务。

## Goals / Non-Goals

**Goals:**
- 以零数据库迁移、零额外批量 SQL 开销的方式，将 `queue_type` 扩展为互斥三分枚举 `"task" | "event" | "cron"`。
- 保证列表接口、单队列接口、管理员视图与普通 `monitor` 视图对队列类型的判定与筛选完全一致。
- 保持前端现有默认选中「任务队列」、`?search=` 跳转切「全部类型」、清空重置回「任务队列」的行为。

**Non-Goals:**
- 不在 `queues` 表新增物理列或提供手动修改队列类型的表单。
- 不根据 `cron_jobs.enabled` 动态切换队列类型。
- 不在 `/queues` 表格新增跳转 `/cron-jobs` 的行操作或额外聚合统计列。

## Decisions

### 1. 互斥三分推导规则与优先级 `event > cron > task`
- 统一分类逻辑：
  - 若 `queue in event_queues`（存在于 `subscription_queues`）→ `"event"`
  - 否则若 `queue in cron_queues`（存在于 `cron_jobs.queue`）→ `"cron"`
  - 否则 → `"task"`
- **Rationale**：与用户确认的互斥三分及现有 `event` 判定完全一致；虽然 `create_cron_job` 已阻止指向订阅队列，保留 `event > cron > task` 作为防御性优先级可确保任何存量或测试数据下结果确定。
- **Alternative considered**：叠加标签（`cron` 队列仍出现在 `task` 筛选下）——会削弱默认选中「任务队列」时的降噪效果，已由用户排除。

### 2. 停用 Cron 规则（`enabled=false`）仍归类为 `cron`
- 查询 `select(CronJob.queue).distinct()` 不加 `CronJob.enabled.is_(True)` 过滤。
- **Rationale**：避免临时停用定时规则导致队列类型在 `"cron"` 与 `"task"` 之间来回跳变，同时与 `delete_admin_queue` 检查 `cron_jobs` 引用的语义保持一致（也与 `event` 队列在订阅停用时保持 `"event"` 的语义一致）。

### 3. 批量查询复用与单队列判定
- 在 `app/services/dispatcher.py` 中抽离纯函数 `_classify_queue_type(queue: str, event_queues: set[str], cron_queues: set[str]) -> QueueType`。
- `list_queues_stats` 新增可选参数 `_cron_queues: set[str] | None = None`；当未传入时复用自身已查询的 `CronJob.queue` 集合构造 `cron_queues`，避免额外 SQL。
- `list_admin_queues`（`app/api/v1/queues.py`）复用已查询的 `cron_queues = {q for q in cron_queues_raw if q}` 并透传 `_cron_queues=cron_queues` 给 `dispatcher.list_queues_stats(...)`，同时用同一套 `event > cron > task` 逻辑过滤 `relevant_records` 与构造响应。
- 单队列 `_resolve_queue_type(queue)`：先调用 `is_subscription_target_queue(...)`；若为 `True` 直接返回 `"event"`；否则查询 `select(CronJob.id).where(CronJob.queue == queue).limit(1)`，存在则返回 `"cron"`，否则返回 `"task"`。
- **Rationale**：列表路径零新增 SQL；单队列管理/stats 接口低频调用且仅增加一次主键级 `LIMIT 1` 查询，避免引入额外缓存失效路径。

### 4. 前端类型、筛选与 Badge 视觉区分
- `web/src/api/queues.ts`：`export type QueueType = 'task' | 'event' | 'cron'`。
- `web/src/features/queues/QueuesPage.tsx`：
  - 工具栏 `Select` 选项顺序：`all`（全部类型）/ `task`（任务队列）/ `cron`（定时任务）/ `event`（事件队列）。
  - 维持现有 `queueTypeFilter` 默认值 `'task'`、`?search=` 跳转自动切 `'all'`、清空重置为 `'task'` 的逻辑不变。
  - 在管理员表格与普通 `monitor` 表格的「类型」列抽离或复用统一的 Badge 渲染：
    - `event`：现有 indigo 色系 `Badge`
    - `cron`：独立琥珀/蓝绿色系 `Badge`（如 `amber` 浅底深字，支持暗色模式）
    - `task`：现有 `outline` `Badge`
- `web/src/i18n/zh-CN.json` / `en-US.json`：新增 `queues.filters.cronQueue` 与 `queues.badges.cronQueue`（中文「定时任务」，英文 `Cron`）。

## Risks / Trade-offs

- **存量定时任务队列分类变化** → 升级后原被归类为 `task` 的定时任务队列将变为 `cron`，不再出现在默认选中的「任务队列」视图中，而是出现在「定时任务」和「全部类型」视图中；这正是本次需求的核心目标。
- **回滚成本** → 无数据库表结构或迁移变更，如需回滚仅需回退代码改动。
