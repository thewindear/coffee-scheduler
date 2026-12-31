# Spec Delta

## ADDED Requirements

### Requirement: Cron 定时任务页面支持手动执行一次并跳转查看结果

后台 UI 的 `/cron-jobs` 页面 SHALL 在操作列面向同时具备 `cron_manage` 与 `submit` 权限的用户提供「执行一次」按钮。点击后 MUST 弹出轻量确认对话框，展示任务名、目标队列及格式化的当前 `payload` JSON 预览；确认后调用 `POST /api/v1/cron-jobs/{job_id}/trigger`。请求提交期间 MUST 禁用确认按钮以防重复点击。触发成功后 MUST 关闭弹窗并弹出包含 `task_id` 的成功 Toast；当当前用户具备 `task_read` 权限时，Toast MUST 附带「查看任务」操作按钮，点击跳转到 `/tasks?task_id=<task_id>` 打开对应任务详情抽屉。

#### Scenario: 有权限用户点击执行一次并预览确认后触发
- **WHEN** 同时具备 `cron_manage`、`submit`、`task_read` 权限的用户在 `/cron-jobs` 点击某条规则的「执行一次」按钮
- **THEN** 弹出确认对话框，展示该规则的名称、目标队列和格式化 `payload` 预览
- **AND** 点击确认后发起请求并在请求期间禁用按钮；成功后关闭弹窗，显示含 `task_id` 与「查看任务」按钮的 Toast，点击「查看任务」跳转至 `/tasks?task_id=<task_id>`

#### Scenario: 停用状态的定时任务同样可执行一次
- **WHEN** 用户在 `/cron-jobs` 对处于停用（`enabled=false`）状态的规则点击「执行一次」并确认
- **THEN** 触发成功并返回新任务 `task_id`，且列表上该规则的停用开关状态保持不变

#### Scenario: 无 submit 或无 cron_manage 权限时不展示入口
- **WHEN** 当前登录用户缺少 `cron_manage` 或 `submit` 权限
- **THEN** `/cron-jobs` 列表操作列不显示「执行一次」按钮

#### Scenario: 无 task_read 权限时 Toast 不提供跳转查看按钮
- **WHEN** 用户具备 `cron_manage` 与 `submit` 权限但不具备 `task_read` 权限，且成功触发「执行一次」
- **THEN** 成功 Toast 仅展示新生成的 `task_id`，不展示「查看任务」跳转按钮
