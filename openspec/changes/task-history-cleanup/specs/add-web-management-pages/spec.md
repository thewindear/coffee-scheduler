# Spec Delta

## ADDED Requirements

### Requirement: 系统配置页与历史任务清理可视化管理

后台 UI SHALL 仅对部署级管理员（`isAdmin`）展示侧边栏「系统配置」入口及 `/admin/settings` 页面。页面 SHALL 提供「历史任务清理」卡片，支持配置启用开关、保留天数（`>= 1`）、每日执行时间（`HH:MM`）、可清理终态复选框（`SUCCEEDED`、`EXPIRED`、`DEAD`，且明确提示 `DELAYED`、`READY`、`RUNNING` 始终受保护），展示最近一次清理结果（执行时间、删除分区数、删除行数、跳过分区数、耗时、错误信息），并提供带二次确认的「立即执行一次」按钮。

#### Scenario: 管理员保存历史任务清理策略
- **WHEN** 管理员在 `/admin/settings` 修改保留天数为 `14`、执行时间为 `04:00`、启用自动清理并保存
- **THEN** 前端调用 `PATCH /api/v1/admin/settings/task-cleanup`，保存成功后提示并刷新当前配置展示。

#### Scenario: 管理员二次确认后手动立即触发清理
- **WHEN** 管理员在 `/admin/settings` 点击「立即执行一次」并在确认弹窗中确认
- **THEN** 前端调用 `POST /api/v1/admin/settings/task-cleanup/run`，展示本次删除分区数、删除行数与耗时，并更新最近一次执行结果卡片。

#### Scenario: 非管理员访问限制
- **WHEN** 当前登录身份非管理员
- **THEN** 侧边栏不展示「系统配置」入口。
