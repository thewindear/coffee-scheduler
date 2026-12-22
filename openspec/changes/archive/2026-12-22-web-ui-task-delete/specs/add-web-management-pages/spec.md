## ADDED Requirements

### Requirement: 队列管理页支持管理员清空待执行任务

`QueuesPage` SHALL 仅对部署级管理员（`isAdmin`）展示「清空待执行任务」操作入口；点击后 MUST 弹出高危二次确认弹窗，要求手动输入与目标队列名完全一致的字符串后方可提交 `POST /api/v1/admin/queues/{queue}/purge`，并在成功后展示 `deleted_count` 与 `skipped_running_count` 并刷新队列列表。

#### Scenario: 管理员通过队列名二次确认后清空队列
- **WHEN** 管理员在队列管理页点击某队列的「清空待执行任务」，在弹窗中输入完全匹配的队列名并确认
- **THEN** 前端调用 `POST /api/v1/admin/queues/{queue}/purge`，展示已删除数量与跳过执行中数量，并刷新队列统计。

#### Scenario: 输入队列名不匹配时禁止提交
- **WHEN** 高危确认弹窗中输入的文本与目标队列名不完全一致
- **THEN** 确认清空按钮保持禁用状态，无法触发清空请求。

#### Scenario: 非管理员不展示清空入口
- **WHEN** 当前登录身份非管理员
- **THEN** 队列管理页不显示「清空待执行任务」按钮。

### Requirement: 服务授权管理支持配置 task_delete 与 dlq_delete 权限

`ServiceDetailDrawer` 的服务授权操作选项 SHALL 包含 `task_delete` 与 `dlq_delete`，支持管理员按 `business_id` / `queue` 作用域授予或吊销这两种删除权限。

#### Scenario: 管理员授予服务 task_delete 或 dlq_delete 权限
- **WHEN** 管理员在 `ServiceDetailDrawer` 中选择 `task_delete` 或 `dlq_delete` 并保存授权
- **THEN** 授权创建成功并在服务权限列表中正确展示。
