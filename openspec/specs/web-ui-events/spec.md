# web-ui-events Specification

## Purpose

定义 Web 管理后台围绕统一 Task + Event 模型的事件列表、事件详情、派发追踪与手动补跑交互规范。

## Requirements

### Requirement: 管理台支持无队列绑定的事件类型与事件订阅配置

Web 管理台 SHALL 提供事件类型管理页面（`/admin/event-types`），允许管理员无需指定执行队列即可创建与编辑 `EventTypeConfig`，并在订阅管理页面（`/admin/subscriptions`）中按 `event_type` 绑定下游服务、步骤与目标队列。

#### Scenario: 创建不绑定队列的事件类型
- **WHEN** 管理员在事件类型抽屉中填写 `business_id` 与 `event_type` 并提交保存
- **THEN** 表单无需填写队列字段即可成功调用 `/api/v1/admin/event-types` 完成创建并刷新列表。

### Requirement: 统一任务视图、事件管理与多跳链路追踪

Web 管理台 SHALL 移除 `normal` / `source` / `processing` 三分法展示，提供独立的事件列表与详情视图（`/events`），并在任务与事件详情抽屉中基于 `GET /api/v1/traces/{trace_id}` 渲染多跳事件-任务血缘链路，同时支持对任意事件执行下游单步补跑。

#### Scenario: 在详情抽屉查看多跳血缘并执行单步补跑
- **WHEN** 运维人员打开某条自驱事件或衍生任务的详情抽屉
- **THEN** 抽屉展示同一 `trace_id` 下的完整多跳事件与任务节点，并允许点击任意订阅步骤触发单步补跑。
