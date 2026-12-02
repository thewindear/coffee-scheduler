# batch-submission Specification

## Purpose
TBD - created by archiving change batch-task-submission. Update Purpose after archive.

## Requirements

### Requirement: 批量提交任务的单事务落库与 Redis Pipeline 投递

`TaskDispatcher.submit_batch` SHALL 将同批次内所有新建 `source` 任务的幂等校验（`source_submissions`）与 `TaskRecord` 写入合并到单个 MySQL 事务中执行，并在事务提交后使用 Redis Pipeline 批量投影至 Redis；同批次内的 `normal` 任务 SHALL 通过 Redis Pipeline 批量执行入队脚本并批量投递至 `AsyncFlusher`。

#### Scenario: 批量提交多条 source 任务仅使用单次 DB 事务与 Pipeline
- **WHEN** 调用方通过 `submit_batch` 一次提交多条 `source` 任务
- **THEN** 所有新建任务的 `source_submissions` 校验与 `TaskRecord` 插入在单个 MySQL 事务内完成，随后通过单次 Redis Pipeline 完成任务投影，不逐条开启串行事务。

### Requirement: 批量提交混合与部分幂等去重顺序一致

`submit_batch` SHALL 支持同一批次内混合 `normal` 与 `source` 任务，并准确处理批内重复 `idempotency_key` 及与历史已提交任务冲突的幂等去重，最终按输入列表的原始顺序返回对应的 `TaskSubmitResponse`。

#### Scenario: 批内与历史幂等冲突混合时返回正确顺序与去重标记
- **WHEN** 批量提交请求中同时包含新任务、批内重复 `idempotency_key` 的任务以及与历史记录重复的任务
- **THEN** 新任务返回 `deduplicated=False`，批内后续重复项与历史冲突项均返回 `deduplicated=True` 及对应的原 `task_id` 与状态，且返回列表顺序与请求完全一致。
