# queue-management Specification

## Purpose
为 `coffee-scheduler` 提供显式队列元数据管理、队列级默认参数覆盖、消费暂停/恢复控制与安全删除能力，同时保持对未注册活跃队列的向后兼容。

## ADDED Requirements

### Requirement: 队列元数据表与数据库注释规范
系统 SHALL 新增 `queues` 数据表及 Alembic 迁移脚本 `0005_queues.py`，满足 MySQL `utf8mb4_0900_bin` 排序规则、SQLite 测试兼容及全量表/列中文注释规范。

#### Scenario: 迁移与注释校验通过
- **WHEN** 执行 `alembic upgrade head --sql`（MySQL 方言）及 SQLite 升降级测试
- **THEN** `queues` 表及全部字段均包含非空且与 ORM 模型一致的中文注释，升降级正常完成

### Requirement: 宽松兼容的队列发现与 CRUD 管理
管理员 SHALL 能够查看已注册队列与未注册活跃队列的合并列表，并创建、纳管、编辑队列元数据与运行配置；普通 `monitor` 接口 `GET /api/v1/queues` 保持既有响应结构不变。

#### Scenario: 混合发现与一键纳管
- **WHEN** 存在未在 `queues` 表注册但已有任务的活跃队列
- **THEN** `GET /api/v1/admin/queues` 返回该队列并标记 `registered=false`，管理员可通过 `POST /api/v1/admin/queues` 将其纳管（`registered=true`）

#### Scenario: 显式置空与筛选
- **WHEN** 管理员通过 `PATCH /api/v1/admin/queues/{queue}` 将 `business_id`、`description`、`default_max_retries` 或 `default_lease_seconds` 显式设为 `null`
- **THEN** 对应字段被清空并在后续查询与运行时生效

### Requirement: 队列级默认参数三级回退
任务提交时 SHALL 按「请求显式值 → 队列默认值 → 全局 Settings」优先级解析 `max_retries` 与 `lease_seconds`，且热路径仅读取 Redis 缓存而不查询 MySQL。

#### Scenario: 未显式传参时采用队列默认值，显式传参时覆盖
- **WHEN** 队列配置了 `default_max_retries` 与 `default_lease_seconds`
- **THEN** 未显式传参的 `POST /api/v1/tasks` 使用队列默认值；显式传参的提交使用请求参数；清空队列默认值后回退全局配置

### Requirement: 队列暂停与恢复消费控制
当队列 `paused=true` 时，系统 SHALL 允许正常提交任务入队，但 Worker 拉取请求返回空列表并继续维持 Worker 在线心跳；恢复后可正常拉取消费。

#### Scenario: 暂停后可入队不可拉取，恢复后正常消费
- **WHEN** 管理员将队列 `paused` 设为 `true` 后提交任务并由 Worker 调用 `POST /api/v1/tasks/pull`
- **THEN** 任务成功入队，拉取返回 `tasks=[]` 且 Worker 仍在线；将 `paused` 改回 `false` 后再次拉取即可领取该任务

### Requirement: 严格安全删除校验
删除队列 SHALL 校验 Redis 实时任务积压与 MySQL 配置引用，存在任意阻塞项时拒绝删除并返回 `409 Conflict`。

#### Scenario: 存在积压或配置引用时拒绝删除，空闲无引用时清理
- **WHEN** 目标队列存在 `ready`/`running`/`dlq` 任务或被 `task_type_configs`/`cron_jobs`/`result_subscriptions`/`subscription_queues` 引用时调用 `DELETE /api/v1/admin/queues/{queue}`
- **THEN** 返回 `409 Conflict` 并列出阻塞项；当队列空闲且无引用时返回 `204 No Content` 并清理 Redis 配置与活跃队列集合

### Requirement: Web 后台队列管理界面与双语支持
Web 后台 `QueuesPage` SHALL 为管理员提供新建、纳管、编辑、暂停/恢复、安全删除与状态筛选操作，同时为非管理员保留只读监控视图，并支持 `zh-CN` / `en-US` 双语。

#### Scenario: 管理员与普通监控用户视角隔离
- **WHEN** 管理员或普通 `monitor` 用户访问 `/queues`
- **THEN** 管理员看到完整管理操作与筛选栏，普通 `monitor` 用户仅看到只读队列水位监控
