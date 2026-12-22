## ADDED Requirements

### Requirement: 队列元数据支持配置任务保留时长与超期策略

系统 SHALL 在 `queues` 表（`QueueRecord`）中新增可空字段 `task_retention_seconds`（>= 0，单位秒）与 `task_retention_action`（`"expire" | "delete"`），附带 Alembic 迁移 `0014_add_queue_task_retention.py` 与中文列注释；`POST /api/v1/admin/queues`、`PATCH /api/v1/admin/queues/{queue}` 与 `AdminQueueResponse` SHALL 支持设置/清空这两项覆盖配置并返回解析后的 `effective_task_retention_seconds` 与 `effective_task_retention_action`。

#### Scenario: 未单独配置时继承全局默认 3 天与 expire 策略
- **WHEN** 管理员创建队列时未传入 `task_retention_seconds` 与 `task_retention_action`
- **THEN** 数据库中两者为 `null`，接口响应中 `effective_task_retention_seconds` 为 `259200`（3 天），`effective_task_retention_action` 为 `"expire"`。

#### Scenario: 队列级覆写保留时长为 7 天及 delete 策略
- **WHEN** 管理员调用 `PATCH /api/v1/admin/queues/{queue}` 设置 `task_retention_seconds=604800` 与 `task_retention_action="delete"`
- **THEN** 更新成功，响应中 `effective_task_retention_seconds` 为 `604800`，`effective_task_retention_action` 为 `"delete"`。

#### Scenario: 非法保留时长或动作被拒绝
- **WHEN** 管理员传入负数 `task_retention_seconds` 或非 `"expire" | "delete"` 的 `task_retention_action`
- **THEN** 接口返回 HTTP `422 Unprocessable Entity`。
