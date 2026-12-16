## ADDED Requirements

### Requirement: 队列列表接口与管理页持久展示缺失 event_emit 权限告警
`GET /api/v1/admin/queues` SHALL 为绑定了 `default_event_type` 的队列批量返回 `missing_event_emit_services`，且 `QueuesPage` SHALL 在列表行内持久展示权限缺失警示与前往服务授权页的入口。

#### Scenario: 队列列表展示缺失 event_emit 权限的服务警示
- **WHEN** 某队列已绑定 `default_event_type`，且拥有该队列 `pull` 权限的某服务缺少对应 `(business_id, default_event_type)` 的 `event_emit`（或 `submit`）权限
- **THEN** `GET /api/v1/admin/queues` 在该队列的 `missing_event_emit_services` 中返回该服务名，`QueuesPage` 在对应行展示警示标识并提供跳转 `/admin/services` 的入口
