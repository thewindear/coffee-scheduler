# delivery-background-loops Specification

## Purpose
TBD - created by archiving change optimize-delivery-background-loops. Update Purpose after archive.

## Requirements

### Requirement: 后台派发连续排空与批量查询投影

`DeliveryDispatcher.dispatch_once` 在处理 `PENDING` 状态的 HTTP 结果派发记录时，SHALL 在单次事务内批量加载关联的 `TaskCompletion` 与 `TaskRecord`，并在提交后使用 Redis Pipeline 批量投影新建任务；当待派发记录积压超过单批上限（`delivery_batch_size`）时，SHALL 连续排空后续批次而无需每次等待 `delivery_dispatch_interval_ms` 休眠。

#### Scenario: 高并发广播积压时单轮连续排空并批量投递
- **WHEN** 数据库中存在超过 `delivery_batch_size` 条 `PENDING` HTTP 派发记录
- **THEN** 派发循环连续处理多个批次直至清空或达到单轮安全上限，且每批内对 `TaskCompletion` 使用批量 `IN` 查询而非逐条 `get`，最终通过 Redis Pipeline 完成任务投影。

### Requirement: 对账补偿分区裁剪、索引支持与批量校验

`TaskRecord` SHALL 具备 `(task_kind, status, created_at)` 复合索引；`DeliveryDispatcher.reconcile_once` 默认每 `30000ms` 执行一次，SHALL 仅扫描最近 `DELIVERY_RECONCILE_WINDOW_HOURS`（默认 `24` 小时）内的非终态 `source`/`processing` 任务，并 SHALL 使用分块 Redis Pipeline 批量检查任务在 Redis 中的存在性与队列状态。

#### Scenario: 对账补偿忽略过期窗口记录并批量补齐近期缺失任务
- **WHEN** 数据库中存在超出 `delivery_reconcile_window_hours` 的历史非终态记录以及窗口内缺失 Redis 键的 `READY` 任务
- **THEN** `reconcile_once` 仅扫描时间窗口内的记录，通过分块 Redis Pipeline 识别出窗口内缺失任务并重新投影至 Redis，不触发全分区扫描。

### Requirement: 租约超时批量回收

`SchedulerEngine.reap_once` 在回收某队列的过期租约时，SHALL 使用 Redis Pipeline 批量读取过期任务元数据及批量清理 `DEAD` 任务非必要字段，并将同队列 `source`/`processing` 任务的 MySQL 状态更新合并为单次批量事务。

#### Scenario: 大量租约同时到期时批量完成回收
- **WHEN** 同一队列中有多条混合 `normal`、`source`、`processing` 任务的租约同时过期
- **THEN** `reap_once` 通过批量 Pipeline 读取任务元数据、在单个 DB 事务中批量更新 `source`/`processing` 任务状态，并将已达重试上限的 `DEAD` 任务批量清理 Redis 非必要字段。
