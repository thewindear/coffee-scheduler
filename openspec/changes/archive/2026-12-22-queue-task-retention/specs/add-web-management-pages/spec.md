## ADDED Requirements

### Requirement: 队列管理界面支持配置与展示任务保留天数及超期策略

管理端 `QueueFormDialog` SHALL 提供任务保留时长（支持按天/小时配置，留空继承全局默认 3 天，`0` 表示永不过期）与超期策略（继承默认 / `expire` 标记过期 / `delete` 物理删除）表单项；`QueuesPage` SHALL 展示各队列生效的保留天数与超期策略，且支持双语文案与 `EXPIRED` 状态徽章。

#### Scenario: 在队列编辑弹窗中设置保留 7 天并选择 delete 策略
- **WHEN** 管理员在 `QueueFormDialog` 中将保留时长设为 `7` 天、超期策略选为 `delete` 并保存
- **THEN** 前端调用队列创建/更新接口传入 `task_retention_seconds=604800` 与 `task_retention_action="delete"`，列表刷新后正确展示 `7 天` 与 `delete` 策略标签。

#### Scenario: 留空保留时长时展示继承的默认 3 天
- **WHEN** 某队列未配置自定义保留时长与策略
- **THEN** `QueuesPage` 列表展示其生效值（默认 `3 天` / `expire`）并标明继承自全局默认。
