# source-hot-path Specification

## Purpose
TBD - created by archiving change unlock-source-hot-path. Update Purpose after archive.

## Requirements

### Requirement: source 任务 ACK 无锁快照读取

服务端在 `ack_task` 中完成 `source` 任务并固化下游接收方快照（`snapshot_recipients`）时，SHALL 不得对 `subscription_scopes` 或 `result_subscriptions` 加排他写锁，MUST 允许同一 `(business_id, task_type)` 下的多个不同 `source` 任务并发执行完成事务与快照读取。

#### Scenario: 同业务同类型多任务并发 ACK 互不阻塞
- **WHEN** 多个 Worker 同时对属于同一 `(business_id, task_type)` 的不同 `source` 任务发起 `ack`
- **THEN** 所有请求并发完成 `TaskCompletion` 与 `DeliveryDispatch` 写入，不因 `subscription_scopes` 或 `result_subscriptions` 行锁产生串行等待或死锁。

### Requirement: source 与 processing 任务拉取态异步批量落库及代次保护

`pull_tasks` 在 Redis 中原子领取 `source` 或 `processing` 任务并递增 `lease_generation` 后，SHALL 不得在拉取请求内逐条同步提交 MySQL `UPDATE` 事务，而 MUST 将运行态元数据交由 `AsyncFlusher` 异步批量更新至 `task_records`。该批量更新 MUST 携带 `status NOT IN ('SUCCEEDED', 'DEAD') AND lease_generation < :lease_generation` 条件保护，确保永不覆盖终态或更高代次租约；同时 `ack_task` 与 `nack_task` MUST 兼容异步 `RUNNING` 尚未刷盘的短暂窗口。

#### Scenario: 异步刷盘前快速 ACK 不丢失状态且不被覆盖
- **WHEN** Worker 拉取 `source` 或 `processing` 任务后，在 `AsyncFlusher` 尚未将 `RUNNING` 状态刷入 MySQL 前立即提交 `ack`
- **THEN** `ack` 基于 Redis 有效租约校验与 DB 非终态校验正常完成并持久化 `SUCCEEDED` 与 `lease_generation`；随后 `AsyncFlusher` 执行到期的 `RUNNING` 批量更新时自动跳过该任务，状态保持 `SUCCEEDED` 不回退。

#### Scenario: 过期租约代次无法通过 ACK 或异步更新回退状态
- **WHEN** 任务已被新 Worker 重新领取（`lease_generation` 递增）后，持有旧代次的 Worker 发起 `ack` 或 `nack`
- **THEN** 服务端拒绝该过期请求并返回 `409`，不会覆盖新代次状态。

### Requirement: 凭证回执鉴权按需读取与 pull.lua 扫描上限兜底

`_authorize_receipt` 在处理 `heartbeat`、`ack`、`nack` 鉴权时 SHALL 使用 `HMGET` 仅读取鉴权与路由必需字段，避免传输完整 `payload`；`pull.lua` 在执行带过滤条件的拉取时 SHALL 强制执行最大候选扫描上限（默认 `max(batch_size * 10, 512)`），防止单次拉取长时间阻塞 Redis 主线程。

#### Scenario: 过滤拉取达到扫描上限安全返回
- **WHEN** 队列头部积压超过最大扫描上限的不匹配任务，Worker 携带受限作用域发起 `pull`
- **THEN** `pull.lua` 在检查达到最大扫描上限后立即终止循环并返回已匹配的列表（可为空），不无限扫描整个队列。
