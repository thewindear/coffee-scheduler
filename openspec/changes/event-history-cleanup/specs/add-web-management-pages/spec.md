# Spec Delta

## ADDED Requirements

### Requirement: 系统配置页历史事件清理可视化管理

后台 UI SHALL 在仅限管理员访问的 `/admin/settings` 页面提供「历史事件清理」卡片，支持配置启用开关、保留天数（`>= 1`）、每日执行时间（`HH:MM`），明确展示 `PENDING` 与引用完整性保护说明，展示最近一次清理结果（触发方式、开始时间、耗时、已删除 Outbox/派发/事件行数、跳过事件数、错误信息），并提供带二次确认的「立即执行一次」按钮。

#### Scenario: 管理员保存历史事件清理策略
- **WHEN** 管理员在 `/admin/settings` 修改「历史事件清理」的保留天数为 `14`、执行时间为 `04:30`、启用自动清理并保存
- **THEN** 前端调用 `PATCH /api/v1/admin/settings/event-cleanup`，保存成功后提示并刷新当前配置展示。

#### Scenario: 管理员二次确认后手动立即触发历史事件清理
- **WHEN** 管理员在 `/admin/settings` 点击「历史事件清理」卡片的「立即执行一次」并在确认弹窗中确认
- **THEN** 前端调用 `POST /api/v1/admin/settings/event-cleanup/run`，展示本次删除行数、跳过事件数与耗时，并更新最近一次执行结果。
