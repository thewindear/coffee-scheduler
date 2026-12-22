# Design: 队列任务默认保留天数与自动清理

## Context

现有任务生命周期中：
- 已完成的任务（`SUCCEEDED` / `DEAD`）会通过 `task_hash_ttl_seconds`（300 秒）回收 Redis Hash；
- 未消费的 `READY` / `DELAYED` 任务和已进入 `dlq` 的 `DEAD` 任务没有任何自动淘汰机制，在消费者长期停机或高频事件无人拉取时会持续堆积。

本设计引入两层可配置的保留策略（类似 Kafka `retention.ms`）：默认 **3 天**，后台每个队列可覆盖为任意时长（如 7 天）或设为 `0`（永不过期），并可选择超期后在 MySQL 中是**标记 `EXPIRED`** 还是**物理删除**。

## Goals / Non-Goals

**Goals:**
- 零配置情况下即具备 **3 天**自动淘汰保护，防止单个僵尸订阅撑爆 Redis。
- 管理员可在后台针对单个队列调整保留天数与超期动作（`expire` / `delete`）。
- 清理过程原子安全，绝不破坏正在执行中（`RUNNING`）的任务，且分批执行避免尖峰抖动。

**Non-Goals:**
- 见 `proposal.md` 的「不包含 / Non-goals」。

## Decisions

### 1. 两层配置解析规则

| 配置项 | 队列级列（`queues`） | 全局默认（`Settings`） | 语义 |
| --- | --- | --- | --- |
| 保留时长（秒） | `task_retention_seconds` (`int \| None`) | `default_task_retention_seconds = 259200`（3 天） | `None` 继承全局默认；`0` 表示永不过期；`> 0` 为实际保留秒数 |
| 超期动作 | `task_retention_action` (`"expire" \| "delete" \| None`) | `default_task_retention_action = "expire"` | `None` 继承全局默认；`expire` 标记 `EXPIRED`；`delete` 物理删除 `TaskRecord` |

- `effective_task_retention_seconds = row.task_retention_seconds if row.task_retention_seconds is not None else settings.default_task_retention_seconds`
- `effective_task_retention_action = row.task_retention_action or settings.default_task_retention_action`

### 2. Redis 原子淘汰脚本：`app/lua/expire_task.lua`

输入：Task Hash Key、Ready/Delayed/DLQ 队列相关 Key、`task_id`、当前时间戳。
逻辑：
1. 读取 Task Hash 中的 `status`；若 Key 不存在，返回 `"MISSING"`。
2. 若 `status == "RUNNING"`，直接返回 `"SKIPPED_RUNNING"`，不做任何修改。
3. 从所属的 `ready` / `delayed` / `dlq` 集合/列表中移除 `task_id`（幂等操作）。
4. 删除 Task Hash（或设置极短 TTL），返回 `"EVICTED"`。

这样可以确保即便某个 Worker 恰好在清理前一毫秒 `pull` 走了该任务并把状态改为 `RUNNING`，Lua 的原子性也会安全跳过它，杜绝竞态误删。

### 3. 后台周期清理循环：`SchedulerLoop.expire_retention_once()`

- 注册为 `SchedulerLoop` 中的周期任务 `sched-retention`，间隔由 `task_retention_interval_ms`（默认 60 秒）控制，单批最多处理 `task_retention_batch_size`（默认 200）条。
- 扫描范围：
  1. 先加载 `queues` 表的保留配置覆盖映射；未登记在 `queues` 表的临时队列使用全局默认（3 天、`expire`）。
  2. 对每个有效保留时长 `> 0` 的队列，计算 `cutoff = now_utc - timedelta(seconds=effective_retention_seconds)`，按索引分批查询 `TaskRecord` 中 `status IN ("DELAYED", "READY", "DEAD")` 且 `created_at <= cutoff` 的记录（按 `created_at` 升序）。
  3. 对每条候选任务执行 `expire_task.lua`：
     - 返回 `"SKIPPED_RUNNING"`：跳过，不改 MySQL；
     - 返回 `"EVICTED"` 或 `"MISSING"`：
       - 若 `effective_task_retention_action == "expire"`：更新 `TaskRecord.status = "EXPIRED"`、`error_code = "RETENTION_EXPIRED"`、`error_message = "Task exceeded retention window"`；
       - 若 `effective_task_retention_action == "delete"`：执行 `DELETE FROM tasks WHERE task_id = ...`（分批提交）。
  4. 记录结构化日志 `tasks_retention_expired`（含 `queue`、`action`、`evicted_count`、`skipped_running_count`）。

### 4. 管理端表单与展示

- **表单（`QueueFormDialog`）**：
  - 保留时长支持按「天 / 小时」输入并自动换算为秒提交；留空提交 `null`（继承默认 3 天），填 `0` 提交 `0`（永不过期）。
  - 超期策略下拉选项：`继承全局默认`（`null`）、`标记为 EXPIRED（保留排查记录）`（`expire`）、`物理删除任务记录`（`delete`）。
- **列表（`QueuesPage`）**：
  - 展示生效的保留时长（如 `3 天`、`7 天`、`永不过期`）和策略标签（继承默认时给予浅色提示）。

## Risks / Trade-offs

- **存量积压首次开启时的清理速率**：若线上已有百万级超龄积压，默认每 60 秒 200 条的速率会平稳消耗而不会打满 Redis/MySQL；运维可通过调大 `task_retention_batch_size` 或调小 `task_retention_interval_ms` 加速清理。
- **`delete` 策略不可恢复**：选择 `delete` 后超龄 `TaskRecord` 会从 MySQL 中物理删除（但 `event_records` 仍保留）；因此全局默认采用更安全的 `expire`，仅对明确不需要留痕的高频队列按需切换为 `delete`。
- **与 `RUNNING` 并发安全**：通过 `expire_task.lua` 原子检查 `status == "RUNNING"` 规避误删正在执行的任务。
