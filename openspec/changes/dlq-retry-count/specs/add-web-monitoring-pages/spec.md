## ADDED Requirements

### Requirement: 死信列表与任务详情抽屉展示死信重试次数

`DlqPage` 的死信任务表格与 `TaskDetailDrawer` 的任务详情概览 SHALL 展示 `dlq_retry_count`（死信重试次数），使用等宽数字显示，并提供中英文双语文案。

#### Scenario: 在死信队列页查看任务死信重试次数
- **WHEN** 用户打开 `/dlq` 查看包含多次从死信重跑任务的队列
- **THEN** 表格的「死信重试次数」列准确展示每条任务的 `dlq_retry_count` 数值。

#### Scenario: 在任务详情抽屉查看死信重试次数
- **WHEN** 用户点击任意任务打开 `TaskDetailDrawer`
- **THEN** 详情概览区域准确展示该任务的 `dlq_retry_count` 数值。
