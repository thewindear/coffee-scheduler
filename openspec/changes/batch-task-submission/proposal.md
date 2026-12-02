# Change: 改造批量任务提交接口为真批量事务与 Redis Pipeline

## Why

当前 `TaskDispatcher.submit_batch`（`app/services/dispatcher.py`）仅是一个串行循环包装：在一次批量校验路由后，逐条调用 `submit_task`。

当大量 Worker 或业务生产端通过 `POST /api/v1/tasks/batch` 一次提交 50~100 条 `source` 或 `normal` 任务时：
1. 每条 `source` 任务都会单独开启并提交 1 次 MySQL 事务（含 `source_submissions` 幂等校验与 `TaskRecord` 插入），100 条任务即 100 次串行 DB 事务往返；
2. 每条任务都会单独等待 1 次 Redis `enqueue.lua` 网络 RTT（100 次串行 Redis RTT）以及重复读取相同队列的 `queue_cfg`。

在高并发批量投递场景下，这种“假批量”实现使 `/batch` 接口延迟成倍放大并严重占用数据库连接。

## What Changes

- **批量路由与队列配置去重读取**：
  - `submit_batch` 对同一批次内出现的唯一目标队列仅读取一次队列配置（`queue_cfg`），并结合路由缓存完成批量校验。
- **`source` 任务真批量幂等去重与单事务落库**：
  - 提取公共任务准备辅助逻辑，统一单条与批量提交的字段构造。
  - 针对批次内的 `source` 任务：首先在内存中按 `scope_key` 识别**批内重复幂等键**，再在**单个 MySQL 事务**内批量查询/插入 `source_submissions` 映射表（及反查已存在的 `TaskRecord`），并批量插入所有新创建的 `TaskRecord`；事务提交后通过**单次 Redis Pipeline** 批量投影所有新建 `source` 任务。
- **`normal` 任务 Redis Pipeline 批量入队**：
  - 针对批次内的 `normal` 任务：通过**单次 Redis Pipeline** 批量发送 `enqueue.lua` 脚本完成原子入队与 Redis 幂等检查，随后将实际新建的记录批量入队至 `AsyncFlusher`。
- **严格保持响应语义与顺序**：
  - 支持同一批次内混合 `normal` 与 `source` 任务、部分命中幂等去重（批内重复或库中已存在重复）、部分新创建的复杂情况，按请求原顺序返回完全一致的 `TaskSubmitResponse` 列表及 `TASKS_SUBMITTED` 指标计数。

## 不包含 / Non-goals

- 不修改 `POST /api/v1/tasks/batch` 的路由路径、请求校验规则（如最大批量条数）或响应 Schema。
- 不改变单条 `submit_task` 接口的对外行为或幂等语义。
- 不修改 `normal` 与 `source` 任务的持久化语义（`normal` 仍走 Redis + `AsyncFlusher`，`source` 仍同步写 MySQL）。

## Impact

- 涉及 `app/services/dispatcher.py` 及相关批量提交测试。
- 批量提交 100 条 `source` 任务的 MySQL 事务数从 100 次降至 1 次、Redis 网络往返从 ~200 次降至 1~2 次，大幅提升批量吞吐与降低连接池占用。
