# Proposal: 队列任务默认保留天数与自动清理（支持超期策略配置）

## Why

当前系统中，消费完成（`ACK` / 死信）后的 Redis Task Hash 会在 `task_hash_ttl_seconds`（默认 300 秒）后自动过期；但**一直未被拉取的 `READY` / `DELAYED` 积压任务与 `DEAD` 死信任务在 Redis 中没有 TTL**，会无限期留存。

在高频事件（如每分钟 1 万条）或下游服务下线忘记停用订阅的场景下，未消费队列可能快速膨胀并撑爆 Redis 内存。参照 Kafka 的 `retention.ms` 机制，为队列引入**默认 3 天、后台按队列可配置、且超期处理策略（标记过期 `expire` 或物理删除 `delete`）可配置**的自动清理能力，可从根本上兜底积压风险。

## What Changes

- **全局默认配置（`app/core/config.py`）**：
  - `default_task_retention_seconds: int = Field(default=259200, ge=0)`：全局默认队列任务保留时长，默认 **3 天（259200 秒）**；`0` 表示默认永不过期。
  - `default_task_retention_action: Literal["expire", "delete"] = "expire"`：超期后的默认 MySQL 处理策略（`expire` 标记 `EXPIRED` 终态保留排查记录；`delete` 分批物理删除 `TaskRecord`）。
  - `task_retention_interval_ms: int = Field(default=60000, ge=1000)`：后台清理扫描间隔（默认 60 秒）。
  - `task_retention_batch_size: int = Field(default=200, ge=1, le=2000)`：单批清理上限，防止对 Redis / MySQL 造成尖峰压力。
- **队列元数据与数据库迁移（`app/models/tables.py`、`alembic/versions/0014_add_queue_task_retention.py`）**：
  - `QueueRecord`（`queues` 表）新增可空列 `task_retention_seconds: Mapped[int | None]` 与 `task_retention_action: Mapped[str | None]`（含中文列注释）。
  - 在 `TaskRecord.status` 列注释中补充 `EXPIRED`（超期清理终态）。
- **管理端队列接口（`app/api/v1/queues.py`）**：
  - `POST /api/v1/admin/queues`、`PATCH /api/v1/admin/queues/{queue}` 支持设置/清空 `task_retention_seconds`（>= 0，`null` 表示继承全局默认，`0` 表示永不过期）与 `task_retention_action`（`"expire" | "delete" | null`）。
  - `AdminQueueResponse` 返回原始配置字段以及计算后的 `effective_task_retention_seconds` 与 `effective_task_retention_action`。
- **Redis 原子淘汰脚本与后台定时清理（`app/lua/expire_task.lua`、`app/services/scheduler_loop.py`）**：
  - 新增 `app/lua/expire_task.lua`：原子检查任务状态，拒绝清理 `RUNNING` 在途任务，安全移除 `ready` / `delayed` / `dlq` 中的超龄任务并清理对应 Task Hash。
  - 在 `SchedulerLoop` 中新增周期任务 `sched-retention`（`expire_retention_once()`）：按每个队列的有效保留时长筛选超龄任务，先执行 Redis 原子淘汰，再按 `effective_task_retention_action` 将 MySQL `TaskRecord` 标记为 `EXPIRED`（`error_code="RETENTION_EXPIRED"`）或物理删除。
- **Web 管理端 UI（`web/src/api/queues.ts`、`web/src/features/queues/QueueFormDialog.tsx`、`QueuesPage.tsx`、`web/src/i18n/`）**：
  - `QueueFormDialog` 支持配置任务保留时长（按天/小时快捷输入，留空继承全局默认 3 天，填 `0` 表示永不过期）与超期策略（继承默认 / 标记过期 `expire` / 物理删除 `delete`）。
  - `QueuesPage` 列表展示队列生效的保留天数与超期策略，并支持 `EXPIRED` 任务状态徽章与双语文案。

## Capabilities

### Modified Capabilities
- `queue-management`: 新增队列级 `task_retention_seconds` 与 `task_retention_action` 元数据存储、迁移、校验与生效值返回。
- `task-scheduling`: 新增 `expire_task.lua` 原子淘汰脚本与 `SchedulerLoop` 周期清理循环（默认 3 天），支持 `expire` 与 `delete` 两种超期策略及 `0`（永不过期）开关。
- `add-web-management-pages`: 队列管理表单与列表支持配置和展示保留天数及超期策略，并支持 `EXPIRED` 状态展示。

## 不包含 / Non-goals

- 不强杀正在执行中（`RUNNING` 且租约有效）的任务；在途任务继续由现有租约与 `reap_lease` 机制管理。
- 不在本次变更中提供后台手动一键清空队列（`POST /api/v1/admin/queues/{queue}/purge`），手工清空可独立规划。
- 不自动删除 `event_records`、`delivery_dispatches` 或 OSS/S3 外部产物文件（事件产物保留窗口仍由 `default_artifact_retention_seconds` 控制）。
- 不改动 Kafka Topic 保留策略（由 Kafka Broker 自身 `retention.ms` 管理）。

## Impact

- **后端与迁移**：
  - `app/core/config.py`
  - `app/models/tables.py`
  - `alembic/versions/0014_add_queue_task_retention.py`
  - `app/api/v1/queues.py`
  - `app/lua/expire_task.lua`
  - `app/services/scheduler_loop.py`
- **Web 前端**：
  - `web/src/api/queues.ts`
  - `web/src/features/queues/QueueFormDialog.tsx`
  - `web/src/features/queues/QueuesPage.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
- **测试**：
  - `tests/`（新增保留配置 API、Lua 脚本、定时清理 `expire`/`delete` 及 `RUNNING` 跳过测试）
