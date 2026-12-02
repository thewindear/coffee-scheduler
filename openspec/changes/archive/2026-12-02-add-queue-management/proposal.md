# Change: 为队列管理增加元数据持久化、运行控制与后台管理界面

## Why

当前 `coffee-scheduler` 中的逻辑队列（`queue`）是隐式存在的，仅在 Redis 活跃队列集合以及 `task_type_configs`、`result_subscriptions`、`cron_jobs` 等配置引用中动态发现；后台 `QueuesPage` 也仅提供只读水位监控，管理员无法：

1. **显式登记与管理队列元数据**：记录队列归属业务（`business_id`）、用途描述（`description`），并将存量未注册的活跃队列一键纳管。
2. **配置队列级默认参数**：为不同队列设置默认的 `default_max_retries` 和 `default_lease_seconds`，当任务提交方未显式传参时自动生效。
3. **暂停与恢复消费**：在故障排查或下游维护期间临时暂停指定队列的 Worker 拉取（`paused=true`），同时保持正常入队不丢失任务。
4. **安全删除废弃队列**：在确认队列无 `ready`/`running`/`dlq` 任务积压且无业务配置引用后，清理队列元数据与 Redis 活跃集合。

## What Changes

- **新增数据库模型与 Alembic 迁移（`app/models/tables.py`、`alembic/versions/0005_queues.py`、`tests/test_schema_comments.py`）**：
  - 新增 `QueueRecord`（表名 `queues`），包含完整表/列中文注释与 MySQL `utf8mb4_0900_bin` 排序规则。
- **Redis 热路径配置缓存与调度运行时集成（`app/core/redis_client.py`、`app/services/dispatcher.py`、`app/main.py`）**：
  - 新增 `cs:queue_cfg:{queue}` Hash 缓存队列的 `paused`、`default_max_retries`、`default_lease_seconds`，服务启动时全量同步，写操作实时同步，确保 `submit` / `pull` 热路径零 MySQL 额外查询。
  - `submit_task` 基于 `req.model_fields_set` 实现「请求显式值 → 队列默认值 → 全局 Settings」三级回退。
  - `pull_tasks` 在队列 `paused=true` 时保持 Worker 在线心跳并返回空列表。
  - `list_queues_stats` 合并 `QueueRecord` 候选队列，保持 `QueueStatsResponse` 契约向后兼容。
- **新增队列管理 Admin HTTP API（`app/api/v1/queues.py`、`app/main.py`）**：
  - 提供 `GET /api/v1/admin/queues`（合并已注册与未注册活跃队列并支持筛选）、`POST /api/v1/admin/queues`、`GET /api/v1/admin/queues/{queue}`、`PATCH /api/v1/admin/queues/{queue}`、`DELETE /api/v1/admin/queues/{queue}`（严格安全删除校验）。
- **升级 Web 后台队列管理页面与国际化（`web/src/api/queues.ts`、`web/src/features/queues/`、`web/src/i18n/`）**：
  - 普通 `monitor` 权限保持只读视图；管理员额外支持新建队列、一键纳管未注册队列、编辑配置、暂停/恢复消费、安全删除与状态筛选。
- **补充自动化测试（`tests/test_queue_management.py`）**：
  - 覆盖权限边界、混合发现、CRUD 与显式置空、默认参数三级优先级、暂停/恢复运行时行为及安全删除拦截。

## 不包含 / Non-goals

- 不实施队列白名单强校验：未在 `queues` 表注册的队列仍允许正常提交与拉取任务（宽松兼容模式）。
- 不提供批量清空 Ready 队列或 DLQ 的操作（需通过既有重试/消费流程处理）。
- 安全删除校验不对 Redis 延迟分片（`delay_shard`）做全量扫描；若存在未到期延迟任务，到期后仍可正常投递并在列表中以未注册队列形式重新显现。
- 不新增持久化管理操作审计日志表。

## Impact

- 涉及后端与迁移文件：`app/models/tables.py`、`alembic/versions/0005_queues.py`（新增）、`app/core/redis_client.py`、`app/services/dispatcher.py`、`app/api/v1/queues.py`（新增）、`app/main.py`。
- 涉及前端文件：`web/src/api/queues.ts`、`web/src/features/queues/QueueFormDialog.tsx`（新增）、`web/src/features/queues/QueuesPage.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`、`web/dist`。
- 涉及测试文件：`tests/test_schema_comments.py`、`tests/test_queue_management.py`（新增）。
- 向后兼容：`GET /api/v1/queues` 与 `GET /api/v1/queues/{queue}/stats` 响应结构保持不变，现有业务接入与测试零破坏。
