## MODIFIED Requirements

### Requirement: 管理台支持无队列绑定的事件类型与事件订阅配置

Web 管理台 SHALL 提供事件类型管理页面（`/admin/event-types`），允许管理员无需指定执行队列或内联派发规则（已移除 `default_services` 与 `shared_grants` 编辑区）即可创建与编辑 `EventTypeConfig`，并在订阅管理页面（`/admin/subscriptions`）中按 `event_type` 绑定下游服务、步骤与交付通道。

#### Scenario: 创建不绑定队列的事件类型
- **WHEN** 管理员在事件类型抽屉中填写 `business_id` 与 `event_type` 并提交保存
- **THEN** 表单无需填写队列或内联派发规则即可成功调用 `/api/v1/admin/event-types` 完成创建并刷新列表。
