# Design: 改造批量任务提交接口为真批量事务与 Redis Pipeline

## 1. 公共准备与队列配置去重

1. 抽离任务准备辅助函数 `_prepare_submission_item`，复用单条 `submit_task` 与批量 `submit_batch` 的参数默认值解析（`max_retries`、`lease_seconds`）、`scope_key` 计算、`build_task_hash_fields` 及 `row_fields` 构造逻辑，消除重复代码。
2. 在 `submit_batch` 中：
   - 批量解析所有 `items` 的 `route = (queue, business_id, kind)`。
   - 提取去重后的 `unique_queues`，通过 1 次 Redis Pipeline 批量 `HGETALL cs:queue_cfg:<q>` 获取所有涉及队列的配置映射 `queue_cfgs`。

---

## 2. `source` 任务单事务批量落库与幂等处理

### 2.1 批内重复去重
若同一批 `items` 中出现相同的非空 `scope_key`（例如批内连续两条相同 `idempotency_key`）：
- 仅将首次出现的项作为候选新建项；
- 批内后续重复项直接指向首次项的 `task_id`（若首次项最终命中 DB 已有记录，则两者共同指向 DB 原任务），且均标记 `deduplicated=True`。

### 2.2 单事务批量校验与插入
在 **1 个 `async with self.session_factory.begin()` 事务**内：
1. 收集所有去重后的 `scope_key` 列表：
   - 对 `source_submissions` 执行批量 `insert_once`（或 MySQL `INSERT IGNORE` / `ON DUPLICATE KEY UPDATE` 批量 `values([...])`）。
   - 执行 `SELECT * FROM source_submissions WHERE scope_key IN (...)`（必要时 `FOR UPDATE`）获取每条 `scope_key` 最终映射的 `task_id`。
2. 识别出哪些 `scope_key` 映射到了**DB 已存在的旧 `task_id`**（即 `mapped_task_id != candidate_task_id`）：
   - 对这些旧 `task_id` 一次性批量查询 `TaskRecord`（`WHERE task_id IN (...)` 附带 UUIDv7 时间范围提示），直接构造 `deduplicated=True` 的响应。
3. 收集所有真正需要新建的 `TaskRecord`，通过 `session.add_all(...)` 一次性批量写入。

### 2.3 事务提交后 Redis Pipeline 投影
- 事务提交成功后，将所有新建 `source` 任务的 `enqueue.lua`（`mode="project"`）加入 **1 个 Redis Pipeline** 一次性执行，随后统一更新 `TASKS_SUBMITTED` 指标。

---

## 3. `normal` 任务 Redis Pipeline 批量入队

1. 收集批次内所有 `normal` 任务（注意：`normal` 任务也可能在批内带相同 `idempotency_key`，通过 Redis `enqueue.lua` 的 `SET ... NX EX` 按顺序在单次 Pipeline 中依次执行，Redis 单线程保证批内后者自动拿到前者的 `original_task_id` 并返回 `created=0`！）。
2. 将所有 `normal` 任务的 `enqueue.lua` 放入 **1 个 Redis Pipeline** 一次性 `execute()`。
3. 遍历 Pipeline 返回结果，仅将 `created=True` 的任务统一投递到 `AsyncFlusher`（可提供 `enqueue_many` 或连续 `put_nowait` + 单次 `_wake.set()` 减少事件循环唤醒次数）。

---

## 4. 顺序还原与结果组装

按原请求 `items` 的下标顺序，将 `source` 组与 `normal` 组（包含批内重复项）的结果映射回 `responses[0..N-1]`，确保返回顺序与单条提交完全一致。

---

## 5. 验证方案

1. 混合批次测试：同一批提交包含 `normal` 任务与 `source` 任务，验证全部成功入队且响应顺序与输入严格一致。
2. 幂等测试：
   - 批内包含相同 `idempotency_key` 的两条 `source` 任务及两条 `normal` 任务，验证第一条 `deduplicated=False`，第二条 `deduplicated=True` 且 `task_id` 相同。
   - 批次中部分任务与数据库中已存在 `idempotency_key` 冲突、部分为新任务，验证各自返回正确的 `deduplicated` 标记与状态。
3. 性能断言测试：统计提交 50 条 `source` 任务时的 MySQL `begin/commit` 次数（应为常数级而非 50 次）与 Redis Pipeline 执行次数。
4. 全量 `pytest` 与 `ruff check` 通过。
