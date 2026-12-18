# Tasks: add-queue-type-filter

- [x] 1.1 提取公共事件队列集合判定辅助函数（汇总 `subscription_queues` 与 `event_type_configs.shared_grants` 中 `delivery_mode="queue"` 的队列）。
- [x] 1.2 在 `app/schemas/tasks.py` 的 `QueueStatsResponse` 与 `app/api/v1/queues.py` 的 `AdminQueueResponse` 中新增 `queue_type: Literal["task", "event"] = "task"` 字段。
- [x] 1.3 更新 `TaskDispatcher.list_queues_stats` 与 `get_queue_stats`（`app/services/dispatcher.py`）计算并返回 `queue_type`，并在 `GET /api/v1/queues`（`app/api/v1/tasks.py`）支持可选 `queue_type` 查询筛选。
- [x] 1.4 更新 `app/api/v1/queues.py` 的列表、详情、创建与更新接口返回 `queue_type`，并在 `GET /api/v1/admin/queues` 支持可选 `queue_type` 查询筛选。
- [x] 1.5 在 `web/src/api/queues.ts` 补充 `QueueType`、`queue_type` 响应字段及列表筛选参数类型。
- [x] 1.6 在 `web/src/features/queues/QueuesPage.tsx` 为管理员视图与普通监控视图工具栏新增「队列类型」下拉筛选（支持组合筛选与清空重置），并在两套表格中新增独立「类型」列展示 Badge。
- [x] 1.7 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补充队列类型列标题、筛选项与 Badge 双语文本。
- [x] 1.8 补充后端单元测试，覆盖任务队列（含绑定 `default_event_type`）、持久订阅队列、`shared_grants` 队列判定以及管理员/普通监控接口的 `queue_type` 筛选与非法值校验。
- [x] 1.9 运行后端 `pytest` 与前端 `npm run typecheck && npm run build` 完成回归验证。
