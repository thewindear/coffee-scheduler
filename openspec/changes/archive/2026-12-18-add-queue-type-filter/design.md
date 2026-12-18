# Design: add-queue-type-filter

## Context

`coffee-scheduler` 中的逻辑队列在运行时存在两类不同用途，但都共用 Redis 队列键空间与 `queues` 元数据表：
- **事件队列（`event`）**：作为事件驱动链路的下游订阅消费队列，由 `subscription_queues`（持久订阅 `delivery_mode="queue"`）或 `event_type_configs.shared_grants`（`delivery_mode="queue"`）绑定。在 `TaskDispatcher._resolve_submit_target`（`app/services/dispatcher.py`）中，系统已通过 `is_subscription_target_queue(...) or get_subscription_queue(...)` 禁止向这类队列直接 `POST /api/v1/tasks`。
- **任务队列（`task`）**：不属于上述两类的所有其他队列（包括 `queues` 表中注册的普通队列、Cron 目标队列、配置了 `default_event_type` 的上游任务队列，以及仅在 Redis 活跃的未纳管队列）。

目前 `/api/v1/queues` 与 `/api/v1/admin/queues` 均未返回队列类型字段，前端 `/queues` 也无法按类型筛选或展示区分标识。

## Decisions

### 1. 队列类型自动推导规则（只读计算，无库表变更）
- 定义事件队列集合为：
  `event_queues = set(select(SubscriptionQueue.queue)) | {rule.queue for cfg in EventTypeConfigRecord.shared_grants for rule in cfg if rule.delivery_mode == "queue" and rule.queue}`
- 任意队列名 `q` 若在 `event_queues` 中，则 `queue_type = "event"`，否则为 `"task"`。
- 推导结果与运行时提交隔离判定完全一致，无需在 `queues` 表新增物理列或编写 Alembic 迁移，也不存在数据双写一致性问题。

### 2. 批量查询与单条查询路径优化
- 抽出公共只读辅助函数（如 `list_event_queues(session: AsyncSession) -> set[str]`），在 `list_queues_stats` 与 `list_admin_queues` 中通过一次批量元数据查询（读取 `SubscriptionQueue.queue` 与 `EventTypeConfigRecord.shared_grants`）构造 `event_queues` 集合，避免按队列逐条查询造成的 N+1 数据库开销。
- 在 `list_admin_queues` 中，对同时存在于 `stats_map` 中的队列可直接复用 `stats_map[name].queue_type`（或统一使用同一次查询得到的 `event_queues` 集合），确保已注册但暂无 Redis 活跃统计的队列也能准确得出 `queue_type`。
- 单队列接口（`get_queue_stats`、`get_admin_queue`、`create_admin_queue`、`update_admin_queue`）可复用 `get_subscription_queue` + `is_subscription_target_queue`（支持走 `MetadataCache`）或查询单个队列归属，保持热路径低开销。

### 3. API 兼容性与筛选参数设计
- `QueueStatsResponse` 与 `AdminQueueResponse` 新增 `queue_type: Literal["task", "event"] = "task"`；响应字段为增量只读字段，向后兼容现有 SDK 与调用方。
- `GET /api/v1/queues` 与 `GET /api/v1/admin/queues` 新增可选查询参数 `queue_type: Literal["task", "event"] | None = Query(default=None)`。
  - 未传时返回全部队列；
  - 传入 `"task"` 或 `"event"` 时仅返回匹配类型的队列；
  - 传入非法值时由 FastAPI / Pydantic 自动返回 `422 Unprocessable Entity`。

### 4. 前端交互与组件设计
- `web/src/api/queues.ts`：定义 `export type QueueType = 'task' | 'event'`，在 `QueueStatsResponse` 补充 `queue_type: QueueType`（`AdminQueueResponse` 继承获得），并在 `AdminQueueListParams` 与 `fetchQueues(params?)` 补充可选 `queue_type?: QueueType`。
- `web/src/features/queues/QueuesPage.tsx`：
  - 新增 `queueTypeFilter` 状态（`'all' | 'task' | 'event'`，默认 `'all'`），在管理员视图和普通监控视图的工具栏均渲染「队列类型」`Select` 下拉框，与 `searchText`、`statusFilter`（仅管理员）并列组合过滤，点击「清空」按钮时一并重置为 `'all'`。
  - 管理员表格与普通监控表格均新增独立的「类型」列，分别展示 `任务队列` / `事件队列`（`en-US`：`Task Queue` / `Event Queue`）Badge。

## Risks / Trade-offs

- **停用订阅的队列分类**：当某事件队列对应的 `event_subscriptions` 被停用但尚未删除时，`subscription_queues` 记录仍然保留，运行时仍禁止直接向其 `submit` 普通任务，因此本方案将其保持为 `queue_type="event"`，与运行时语义一致。
- **回滚成本**：无数据库结构变更，如需回滚仅需回退代码改动。
