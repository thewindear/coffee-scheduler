## ADDED Requirements

### Requirement: 支持 task_delete 与 dlq_delete 细粒度删除授权

`app/core/access.py` 的 `OPERATIONS` SHALL 新增 `task_delete` 与 `dlq_delete` 操作类型，并在 `ServiceGrant.operation` 模型注释中同步记录。两者按 `business_id` 与 `queue` 维度控制权限，与 `task_retry`、`dlq_retry` 对称；`validate_grant_scope` MUST 拒绝为 `task_delete` 或 `dlq_delete` 附加 `event_type` 维度。

#### Scenario: 为服务授予 task_delete 或 dlq_delete 权限
- **WHEN** 管理员为某服务身份授予指定 `business_id` 和 `queue` 的 `task_delete` 或 `dlq_delete` 权限
- **THEN** `validate_grant_scope` 校验通过，该服务可在授权范围内执行对应的单条删除或死信批量删除操作。

#### Scenario: 拒绝为 dlq_delete 附加 event_type 作用域
- **WHEN** 请求为 `dlq_delete`（或 `task_delete`）配置非空 `event_type` 作用域
- **THEN** `validate_grant_scope` 抛出 `ValueError`，拒绝该授权组合。

#### Scenario: 管理员自动拥有删除权限
- **WHEN** `administrator=True` 的身份执行单条删除或死信批量删除
- **THEN** 无需显式 `ServiceGrant` 记录即可通过权限校验。
