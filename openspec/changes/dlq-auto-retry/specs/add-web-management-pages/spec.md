## ADDED Requirements

### Requirement: 系统配置页支持管理死信自动重试策略

`/admin/settings` 系统配置页 SHALL 面向管理员新增「死信自动重试」卡片，支持配置启用开关（`enabled`）、每日执行时间（`HH:MM`）、全局最大死信自动重试次数（`max_dlq_retries`）与排除队列列表（`excluded_queues`），展示最近一次执行摘要（触发方式、时间、耗时、处理队列、跳过暂停/排除队列、重跑条数、跳过超限条数与错误信息），并提供带二次确认弹窗的「立即执行一次」按钮；页面顶部的刷新按钮 SHALL 同步刷新该卡片数据。

#### Scenario: 管理员保存死信自动重试配置
- **WHEN** 管理员在 `/admin/settings` 的「死信自动重试」卡片启用开关、设置 `04:00`、`max_dlq_retries=3` 并勾选/输入排除队列后点击保存
- **THEN** 前端调用 `PATCH /api/v1/admin/settings/dlq-auto-retry`，保存成功后展示成功 Toast 并刷新卡片状态。

#### Scenario: 管理员手动立即触发并查看冲突提示
- **WHEN** 管理员点击「立即执行一次」并在确认弹窗中确认
- **THEN** 前端调用 `POST /api/v1/admin/settings/dlq-auto-retry/run`，成功后展示重跑与跳过超限条数并刷新最近执行结果；若后端返回 `409 Conflict`，则展示明确的任务执行中冲突提示。
