## ADDED Requirements

### Requirement: 队列默认事件绑定与引用完整性校验
系统 SHALL 在 `queues` 表新增可空字段 `default_event_type`（含 Alembic 迁移 `0011_add_queue_default_event_type.py` 与中文列注释），允许管理员通过 `POST /api/v1/admin/queues` 与 `PATCH /api/v1/admin/queues/{queue}` 为队列绑定或清空默认事件类型；绑定时 MUST 校验队列已配置 `business_id` 且 `(business_id, default_event_type)` 在 `event_type_configs` 中存在，同时 MUST 拦截直接自环（该事件的 `queue` 模式订阅不得指回同一队列）。

#### Scenario: 为已配置业务的队列绑定存在的事件类型
- **WHEN** 管理员对 `business_id="amz"` 的队列 `amz.crawl` 调用 `PATCH /api/v1/admin/queues/amz.crawl` 设置 `default_event_type="crawl.done"`，且 `(amz, crawl.done)` 已存在且未自环订阅 `amz.crawl`
- **THEN** 队列元数据保存成功，响应中的 `default_event_type` 为 `"crawl.done"`，并触发元数据缓存主动失效。

#### Scenario: 未配置 business_id 或事件类型不存在时拒绝绑定
- **WHEN** 管理员尝试为 `business_id=null` 的队列设置 `default_event_type`，或目标 `(business_id, default_event_type)` 不存在
- **THEN** 服务端拒绝本次创建或更新并返回 `400 Bad Request` 或 `404 Not Found`。

#### Scenario: 修改或清空队列 business_id 时保护已有事件绑定
- **WHEN** 队列当前绑定了 `default_event_type`，管理员调用 `PATCH /api/v1/admin/queues/{queue}` 清空 `business_id` 或修改为不存在该事件的 `business_id` 且未同步清空 `default_event_type`
- **THEN** 服务端拒绝更新并返回 `400` 或 `409 Conflict`。

#### Scenario: 队列默认事件与订阅目标队列直接自环时拒绝保存
- **WHEN** 管理员尝试将 `amz.crawl` 绑定到 `crawl.done`，而 `crawl.done` 已存在指向 `amz.crawl` 的 `queue` 模式订阅（或在已绑定后尝试新增指向 `amz.crawl` 的订阅）
- **THEN** 服务端拒绝该配置变更并返回 `400` 或 `409 Conflict`。

### Requirement: 队列绑定缓存与事件类型删除保护
系统 SHALL 在 `MetadataCache` 中维护 `"queue_bindings"` 分区（支持 MySQL 回源与 Redis Pub/Sub 主动失效）以供 ACK 热路径可靠读取队列默认事件绑定；当某 `(business_id, event_type)` 仍被任意队列作为 `default_event_type` 引用时，`DELETE /api/v1/admin/event-types/{business_id}/{event_type}` MUST 返回 `409 Conflict` 拒绝删除。

#### Scenario: 删除仍被队列绑定的事件类型被拒绝
- **WHEN** 队列 `amz.crawl` 绑定了 `(amz, crawl.done)`，管理员调用 `DELETE /api/v1/admin/event-types/amz/crawl.done`
- **THEN** 服务端返回 `409 Conflict` 并提示存在队列绑定引用，待解绑后方可删除。

### Requirement: 队列绑定时的 Worker 权限缺失告警
当管理员通过 `POST /api/v1/admin/queues` 或 `PATCH /api/v1/admin/queues/{queue}` 为队列设置非空 `default_event_type` 时，服务端 SHALL 检查当前拥有该队列 `pull` 权限的 `ServiceGrant` 服务列表，并在响应中返回 `missing_event_emit_services`（列出缺少对应 `(business_id, default_event_type)` 的 `event_emit` 或 `submit` 权限的服务名）。

#### Scenario: 绑定默认事件时发现拉取服务缺少 event_emit 权限
- **WHEN** 服务 `crawler-svc` 拥有队列 `amz.crawl` 的 `pull` 权限但缺少 `(amz, crawl.done)` 的 `event_emit` 权限，管理员为 `amz.crawl` 绑定 `default_event_type="crawl.done"`
- **THEN** 绑定保存成功，且响应中的 `missing_event_emit_services` 包含 `"crawler-svc"`。

### Requirement: Web 后台队列绑定默认事件管理与告警展示
`AdminQueueResponse` SHALL 返回 `default_event_delivery_modes`（`"kafka"` / `"queue"`），`QueueFormDialog` 与 `QueuesPage` SHALL 支持按队列所属 `business_id` 选择或清空 `default_event_type`、展示绑定事件及 `Kafka` / `Redis 队列` 投递通道标签与订阅跳转入口，并在返回非空 `missing_event_emit_services` 时展示权限缺失告警提示（支持双语）。

#### Scenario: 管理员在 Web 后台绑定默认事件并查看通道与缺权限提示
- **WHEN** 管理员在 `QueueFormDialog` 中选择 `default_event_type` 并保存，接口返回 `default_event_delivery_modes` 与非空 `missing_event_emit_services`
- **THEN** 界面保存成功并展示包含缺失服务名的权限告警提示，队列列表同步显示绑定的默认事件及 `Kafka` / `Redis 队列` 投递通道标签。

### Requirement: 事件类型列表反向展示来源队列与投递通道
`EventTypeConfigResponse` SHALL 返回只读字段 `bound_queues`（绑定该事件的队列名列表）与 `delivery_modes`（`"kafka"` / `"queue"`），Web 后台 `EventTypesPage` SHALL 在列表展示来源队列与投递通道标签，支持双向追溯「来源队列 → 事件类型 → Kafka / Redis 队列订阅」。

#### Scenario: 在事件类型列表查看来源队列与 Kafka/Redis 触发通道
- **WHEN** 事件 `(amz, crawl.done)` 被队列 `amz.crawl` 绑定且同时配置了 `kafka` 与 `queue` 订阅，管理员访问 `EventTypesPage`
- **THEN** 该事件行展示来源队列 `amz.crawl` 及 `Kafka`、`Redis 队列` 标签。
