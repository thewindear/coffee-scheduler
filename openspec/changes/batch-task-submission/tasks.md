## 1. 公共准备与队列配置批量读取

- [x] 1.1 在 `app/services/dispatcher.py` 抽离任务提交准备辅助方法，复用 `submit_task` 与 `submit_batch` 的参数合并、幂等键与字段构造逻辑。
- [x] 1.2 在 `submit_batch` 中按唯一队列去重，使用 Redis Pipeline 批量读取所有涉及队列的配置。

## 2. `source` 与 `normal` 真批量实现

- [x] 2.1 在 `submit_batch` 中实现 `source` 任务的批内幂等去重、单 MySQL 事务批量 `source_submissions` 校验与 `TaskRecord` 批量写入，以及提交后 Redis Pipeline 批量投影。
- [x] 2.2 在 `submit_batch` 中实现 `normal` 任务的 Redis Pipeline 批量 `enqueue.lua` 执行，并在 `AsyncFlusher` 中支持批量入队唤醒。
- [x] 2.3 按原始请求下标还原 `TaskSubmitResponse` 顺序并正确记录 `TASKS_SUBMITTED` 指标与日志。

## 3. 测试与验收

- [x] 3.1 补充自动化测试，覆盖混合 `normal`/`source` 批次、批内重复幂等键、与 DB 已有记录幂等冲突以及常量级 DB 事务/Redis 往返次数验证。
- [x] 3.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码检查通过。
