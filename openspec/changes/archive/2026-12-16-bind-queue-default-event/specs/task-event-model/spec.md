## ADDED Requirements

### Requirement: 队列绑定默认事件在 Task ACK 时自动发射及覆盖/跳过控制
当队列配置了 `default_event_type` 时，系统 SHALL 在 `POST /api/v1/tasks/{task_id}/ack` 按「显式 `emit_event` 覆盖 > `suppress_default_event=true` 跳过 > 自动发射 `default_event_type`」优先级处理；自动发射时事件归属队列 `business_id`，载荷依次映射 `req.summary`（空时回退 `req.receipt`）、`req.artifacts`、`req.extra` 与 `req.business_request_id`。

#### Scenario: 队列绑定默认事件后 Worker 仅提交结果即自动触发多路下游
- **WHEN** 队列 `amz.crawl` 绑定了 `default_event_type="crawl.done"`，拥有 `pull` 与 `event_emit` 权限的采集 Worker 调用 `POST /api/v1/tasks/{task_id}/ack` 提交 `summary`、`artifacts` 且不传 `emit_event`
- **THEN** 服务端在单事务内将任务置为 `SUCCEEDED`，自动创建 `event_type="crawl.done"` 的 `EventRecord`（`source_task_id=task_id`），并按 `crawl.done` 的订阅规则同时派发至配置的 Kafka Topic 与 Redis 下游队列。

#### Scenario: 显式 emit_event 覆盖队列默认事件，suppress_default_event 跳过默认事件
- **WHEN** 队列绑定了 `default_event_type="crawl.done"`，Worker 在 ACK 时传 `emit_event={"event_type": "crawl.partial", ...}` 或传 `suppress_default_event=true`
- **THEN** 前者发射 `crawl.partial` 覆盖默认事件；后者仅完成任务 ACK 而不创建 `EventRecord`（`event_id=null`、`dispatch_count=0`）。

### Requirement: 自动发射事件的权限、深度防环与停用降级
自动发射事件 MUST 执行严格 RBAC 双校验（`pull` 与 `event_emit`/`submit` 权限）与 `max_event_depth` 深度拦截（超限返回 `422`）；当绑定的 `EventType` 处于 `enabled=false` 停用状态时，自动触发路径 MUST 允许任务 ACK 成功并跳过事件发射（记录 `WARNING` 日志，返回 `event_id=null`、`dispatch_count=0`），显式 `emit_event` 仍维持严格 `403`。

#### Scenario: 缺失 event_emit 权限时拒绝自动发射
- **WHEN** Worker 仅拥有队列 `pull` 权限而没有 `(business_id, default_event_type)` 的 `event_emit`/`submit` 权限时提交普通 ACK
- **THEN** 服务端拒绝本次 ACK 并返回 `403 Forbidden`，不标记任务完成也不发射事件。

#### Scenario: 绑定的默认事件被停用时 ACK 成功并跳过发射
- **WHEN** 队列绑定的 `default_event_type` 被管理员设为 `enabled=false`，Worker 提交普通 ACK（未显式传 `emit_event`）
- **THEN** 任务正常标记为 `SUCCEEDED`，服务端跳过发射事件并记录 `WARNING` 日志，响应 `event_id=null`、`dispatch_count=0`。

### Requirement: 队列默认事件场景下的 ACK 幂等重放安全
系统 SHALL 仅依据调用方原始 ACK 请求内容（含 `suppress_default_event` 与 `business_request_id`）计算 `receipt_hash`，不得将服务端动态解析的 `default_event_type` 混入哈希；重放已完成的 ACK 时 MUST 按 `source_task_id` 查询关联 `EventRecord`，若首次 ACK 因事件停用跳过了发射则正常返回 `event_id=null` 与 `replayed=true`，不误报 `409 Conflict`。

#### Scenario: 绑定配置变更或首次跳过发射后的 ACK 超时重试
- **WHEN** Worker 首次 ACK 成功后因网络超时以完全相同的请求体重试 `POST /api/v1/tasks/{task_id}/ack`，即使期间后台修改了队列的 `default_event_type` 或首次因事件停用跳过了发射
- **THEN** 服务端校验原始请求哈希一致后返回 `replayed=true` 与首次一致的结果，不报错 `409 Conflict`。
