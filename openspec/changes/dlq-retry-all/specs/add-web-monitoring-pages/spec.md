## MODIFIED Requirements

### Requirement: 死信队列排查与批量重跑

后台 UI SHALL 提供 `/dlq` 死信队列页面，按队列展示 `dlq_count` 徽标与死信任务错误摘要，支持单条排查、勾选批量重跑、按 Top N 上限重跑，以及在「重跑前 N 条」按钮旁提供单队列「全部重试」按钮（仅在具备 `dlq_retry` 权限时展示）。

#### Scenario: 勾选多条死信任务执行批量重跑
- **WHEN** 具备 `dlq_retry` 权限的用户在 `/dlq` 勾选多条死信记录并确认「批量重跑」
- **THEN** 前端调用 `POST /api/v1/dlq/{queue}/retry` 传入选中的 `task_ids`，展示成功重跑数量并刷新列表。

#### Scenario: 点击「全部重试」弹窗确认并执行单队列全部重跑
- **WHEN** 具备 `dlq_retry` 权限的用户在 `/dlq` 选中有死信任务的队列，点击「重跑前 N 条」旁的「全部重试」按钮
- **THEN** 页面弹出二次确认弹窗，明确展示目标队列名与当前死信总数（`dlqCount ?? dlqItems.length`）；确认后调用 `POST /api/v1/dlq/{queue}/retry-all`，成功后展示 `retried_count`（若 `skipped_count > 0` 一并展示）Toast 反馈，并刷新死信列表、队列统计与任务列表缓存。

#### Scenario: 无 dlq_retry 权限或无死信时控制「全部重试」按钮
- **WHEN** 当前身份无 `dlq_retry` 权限（且非管理员）
- **THEN** 不展示「全部重试」按钮；当队列当前无死信或存在进行中的重试/删除请求时，「全部重试」按钮保持禁用状态。
