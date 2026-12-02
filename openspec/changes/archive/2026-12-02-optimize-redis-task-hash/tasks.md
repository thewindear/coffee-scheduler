## 1. 配置与运行中 Hash 字段精简

- [x] 1.1 将 `app/core/config.py` 中 `task_hash_ttl_seconds` 默认值从 `86400` 调整为 `300`。
- [x] 1.2 在 `app/services/dispatcher.py` 中抽离或统一运行中 Hash 字段构造逻辑，并在 `submit_task`、`_retry_task` 以及 `app/services/delivery_dispatcher.py` 的 `project_task` 中移除 `task_id`、`created_at_ms`，跳过空字符串字段并省略默认值字段（`task_kind == "normal"`、`retry_count == 0`、`lease_generation == 0`）。

## 2. 终态极简存根清理

- [x] 2.1 更新 `app/lua/ack.lua` 与 `app/services/dispatcher.py` 中 `ack_task` 调用参数：终态不再写入 `receipt` 字段，在 `ack.lua` 写入 `status`/`finished_at`/`receipt_hash` 后立即 `HDEL` 清理 `payload`、`receipt` 等非必要字段并 `EXPIRE`。
- [x] 2.2 更新 `app/lua/nack.lua`：进入 `DEAD` 时不再写入 `receipt` 字段，立即 `HDEL` 清理 `payload`、`receipt` 等非必要字段并 `EXPIRE`（进入 `RETRY` 时保持调度字段不变）。
- [x] 2.3 更新 `app/lua/reap_lease.lua` 与 `app/services/scheduler_loop.py`：租约超时进入 `DEAD` 时不在 Lua 写入 `receipt`，并在 `scheduler_loop.py` 读取 `snapshot` 完成刷盘入队/DB 更新后对 `task_key` 执行 `HDEL` 清理非必要字段。

## 3. 终态查询回源 MySQL 与兜底

- [x] 3.1 更新 `app/services/dispatcher.py` 中的 `_get_task`：当 Redis 命中 `status in ("SUCCEEDED", "DEAD")` 时优先回源 MySQL 返回完整 `payload`/`receipt`，并在 `normal` 任务尚未完成异步刷盘时使用 Redis 存根兜底返回最新终态。

## 4. 测试与验收

- [x] 4.1 新增/更新自动化测试，验证运行中 Hash 字段精简、终态 `ack`/`nack`/`reap_lease` 存根清理与默认 300s TTL、重复 `ack` 幂等、终态查询回源 MySQL 及死信重试恢复完整 `payload`。
- [x] 4.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码风格检查通过。
