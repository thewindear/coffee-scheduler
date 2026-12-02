# Design: Redis 任务 Hash (`cs:task:<task_id>`) 精简与终态存根设计

## 1. 运行中任务 Hash 字段精简

### 1.1 字段写入规则

在以下 3 处构建 Redis Hash 字段的位置统一收口（可抽为公共辅助方法，如 `build_task_hash_fields`）：
- `app/services/dispatcher.py`：`submit_task`
- `app/services/dispatcher.py`：`_retry_task`
- `app/services/delivery_dispatcher.py`：`project_task`

写入规则：
1. **不再写入的纯冗余字段**：
   - `task_id`：已包含在 key 名称 `cs:task:<task_id>` 中，任何 Lua 脚本与 Python 逻辑均已通过参数持有 `task_id`。
   - `created_at_ms`：所有 `task_id` 均为 UUIDv7，`_get_task`、`_enqueue_terminal_flush` 等读取处已通过 `extract_uuid7_timestamp_ms(task_id)` 反解。
2. **仅非空时写入的可选字段**：
   - `idempotency_key`、`business_id`、`task_type`、`business_request_id`、`source_task_id`、`completion_id`、`recipient_service`、`step`、`parent_task_id`、`rerun_of_task_id`、`artifacts`。
   - 空值 / `""` 不写入，消除空字符串占位开销。
3. **等于默认值时省略的字段**：
   - `task_kind`：等于 `"normal"` 时省略（读取侧默认 `"normal"`）。
   - `retry_count`：等于 `0` 时省略（Lua 与 Python 读取侧均默认 `0`）。
   - `lease_generation`：等于 `0` 时省略（`pull.lua` 的 `HINCRBY` 对缺失字段会自动初始化为 `0` 并递增至 `1`；读取侧均默认 `0`）。

### 1.2 运行中保留的必需字段（典型 `normal` 任务）

| 字段 | 用途 |
| :--- | :--- |
| `status` | 调度状态（`READY` / `DELAYED` / `RUNNING`） |
| `queue` | 所属队列，用于 `pump` / `pull` / 鉴权校验 |
| `priority` | 优先级，用于 `pump` 搬运到 ready 队列及 `pull` 返回 |
| `payload` | 任务载荷，用于 `pull` 直接返回，不回查 MySQL |
| `max_retries` | 最大重试次数，用于 `nack` / `reap_lease` 判断重试或死信 |
| `lease_ttl` | 租约秒数，用于 `pull` 计算过期时间 |
| `scheduled_at` | 计划调度时间戳，用于 `pull` 返回与查询 |
| `worker_id` / `worker_service` / `pulled_at` / `lease_generation` | 仅在 `pull` 进入 `RUNNING` 后写入 |

---

## 2. 终态任务极简存根（Tombstone）

### 2.1 清理字段清单

任务进入 `SUCCEEDED` 或 `DEAD` 后，清理以下不再需要的调度期与大体积字段：

```text
payload, receipt, lease_ttl, max_retries, priority, scheduled_at,
retry_count, pulled_at, idempotency_key, business_request_id,
artifacts, source_task_id, completion_id, step, parent_task_id, rerun_of_task_id
```

### 2.2 终态存根保留字段

仅保留 `ack` 幂等校验、鉴权校验与异步窗口兜底所需的极小字段：
- `status`（`SUCCEEDED` / `DEAD`）
- `queue`
- `worker_service`、`worker_id`、`lease_generation`（用于 `ack.lua` 幂等比对及鉴权）
- `receipt_hash`（仅 `SUCCEEDED` 时写入，用于 `ack.lua` 幂等比对，固定 64 字节）
- `finished_at`
- 若存在且非空：`task_kind`、`business_id`、`task_type`、`recipient_service`（用于 `_authorize_receipt` 鉴权）

### 2.3 三条终态路径的清理时机

1. **`ack`（`app/lua/ack.lua`）**：
   - `dispatcher.ack_task` 在调用 `ack.lua` 前已读取 `snapshot` 供 `_enqueue_terminal_flush` 使用。
   - `ack.lua` 写入 `status="SUCCEEDED"`、`finished_at`、`receipt_hash`（**不再写入 `receipt`**），随后直接 `HDEL` 清理上述非必要字段并 `EXPIRE`。
2. **`nack` 进入 `DEAD`（`app/lua/nack.lua`）**：
   - `dispatcher.nack_task` 在调用 `nack.lua` 前已读取 `snapshot` 供 `_enqueue_terminal_flush` 使用。
   - 当 `nack.lua` 判定进入 `DEAD` 时，写入 `status="DEAD"`、`finished_at`、`worker_id`（**不再写入 `receipt`**），随后直接 `HDEL` 清理上述非必要字段并 `EXPIRE`。
   - 注：当 `nack.lua` 判定进入 `RETRY`（`DELAYED`）时任务仍处于运行期，不清理 `payload` 等调度字段。
3. **租约超时回收进入 `DEAD`（`app/lua/reap_lease.lua` + `app/services/scheduler_loop.py`）**：
   - `scheduler_loop.py` 在 `reap_lease.lua` 返回之后才读取 `snapshot` 给 `normal` 任务调用 `_enqueue_terminal_flush`。
   - 因此 `reap_lease.lua` 在进入 `DEAD` 时不再写入 `receipt`，仍设置 `status="DEAD"`、`finished_at` 与 `EXPIRE`；由 `scheduler_loop.py` 读取 `snapshot` 并完成入队 `flusher`（或 DB 事务提交）后，立刻对对应 `task_key` 执行 `HDEL` 清理上述非必要字段。

---

## 3. 终态查询回源 MySQL（`dispatcher._get_task`）

修改 `app/services/dispatcher.py` 中的 `_get_task(task_id)`：
1. 读取 Redis `cs:task:<task_id>`。
2. 若 Redis 中存在且 `status in ("SUCCEEDED", "DEAD")`：
   - 优先查询 MySQL `TaskRecord`；
   - 若 MySQL 中存在记录且其状态已达到终态（`db_row.status in ("SUCCEEDED", "DEAD")` 且 `db_row.lease_generation >= redis_lease_generation`），直接返回 `self._row_to_detail(db_row)`（包含完整的 `payload`、`receipt`、元数据等）。
   - 若 MySQL 中尚未落盘最新终态（例如 `normal` 任务的 `AsyncFlusher` 处于 100ms 异步窗口内），则用 Redis 存根信息（如 `status`、`finished_at`、`worker_id`、`lease_generation`）兜底返回最新状态（若 MySQL 中已有提交期记录，可合并其 `payload`/`priority` 等基础字段，避免返回空 `payload`）。
3. 若 Redis 中不存在，保持原有逻辑直接回源 MySQL。

这样同时保障了：
- `GET /api/v1/tasks/{task_id}` 查询已完成/死信任务时返回完整的 `payload` 和 `receipt`。
- `POST /api/v1/tasks/{task_id}/retry` 内部调用 `get_task` 能拿到完整的 `payload` 重新入队。

---

## 4. 默认 TTL 配置（`app/core/config.py`）

- 将 `Settings.task_hash_ttl_seconds` 默认值从 `86400` 调整为 `300`（5 分钟）。
- 仍通过 `TASK_HASH_TTL_SECONDS` 环境变量 / `.env` 自由覆盖。

---

## 5. 验证方案

新增/更新测试覆盖：
1. 提交普通任务与源任务后，检查 Redis `HGETALL cs:task:<task_id>` 不含 `task_id`、`created_at_ms`、空字符串字段及默认值字段。
2. 任务 `ack` 成功后：
   - Redis Hash 中已清理 `payload`、`receipt`、`lease_ttl` 等大/调度字段，仅保留终态存根，且设置了 ~300s TTL；
   - 重复 `ack`（相同 `worker_id`、`lease_generation`、`receipt`）仍由 Redis 直接返回幂等成功，不报 409；
   - `GET /tasks/{id}` 能返回完整的 `payload` 与 `receipt`。
3. 任务 `nack` 进入 `DEAD` 及租约超时 `reap_lease` 进入 `DEAD` 后：
   - Redis Hash 已清理 `payload`/`receipt` 等字段；
   - MySQL 中仍完整持久化了 `payload` 与 `receipt`；
   - 调用 `retry` 接口能够完整恢复 `payload` 并重新调度成功。
4. 全量 `pytest` 与 `ruff check` 通过。
