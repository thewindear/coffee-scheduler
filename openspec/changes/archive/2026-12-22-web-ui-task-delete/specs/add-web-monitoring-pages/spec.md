## ADDED Requirements

### Requirement: 任务监控页与详情抽屉支持单条物理删除

`TasksPage` 与 `TaskDetailDrawer` SHALL 仅在任务状态属于 `DELAYED`、`READY` 或 `DEAD` 且当前登录身份具备对应删除权限（`task_delete`，或 `DEAD` 状态下具备 `dlq_delete`）时展示单条删除按钮；点击后 MUST 弹出确认弹窗（说明物理删除不可恢复），确认后调用 `DELETE /api/v1/tasks/{task_id}` 并刷新任务与队列统计。

#### Scenario: 可删除状态与有权限时展示删除按钮并完成删除
- **WHEN** 具备 `task_delete` 权限的用户在 `TasksPage` 或 `TaskDetailDrawer` 查看 `DELAYED` / `READY` 任务并点击删除且在确认弹窗中确认
- **THEN** 前端调用 `DELETE /api/v1/tasks/{task_id}`，成功后关闭抽屉（若打开）并刷新任务列表与队列统计。

#### Scenario: RUNNING、SUCCEEDED、EXPIRED 任务不展示删除按钮
- **WHEN** 用户查看状态为 `RUNNING`、`SUCCEEDED` 或 `EXPIRED` 的任务
- **THEN** 列表行操作与详情抽屉均不显示删除按钮。

#### Scenario: 删除遇到 409 冲突时提示并刷新
- **WHEN** 用户确认删除后后端返回 `409 Conflict`（如任务已并发进入 `RUNNING`）
- **THEN** 前端展示明确的冲突错误提示（不可删除原因），并刷新列表数据以展示最新状态。

### Requirement: 死信队列页支持勾选批量删除与清空死信

`DlqPage` SHALL 在当前身份具备 `dlq_delete` 权限时提供「删除所选」批量删除按钮与「清空当前队列死信」按钮；操作前 MUST 弹出二次确认弹窗，调用 `POST /api/v1/dlq/{queue}/delete` 后展示 `deleted_count` 与 `skipped_count` 反馈并刷新死信列表及队列统计。

#### Scenario: 勾选多条死信执行批量删除
- **WHEN** 具备 `dlq_delete` 权限的用户在死信页勾选多条任务，点击「删除所选」并确认
- **THEN** 前端携带 `task_ids` 调用 `POST /api/v1/dlq/{queue}/delete`，展示已删除与跳过数量，清空勾选状态并刷新死信列表。

#### Scenario: 无 dlq_delete 权限时不展示死信删除操作
- **WHEN** 当前身份仅具备 `dlq_read` 而无 `dlq_delete` 权限（且非管理员）
- **THEN** 死信页不展示「删除所选」与「清空死信」按钮。
