## ADDED Requirements

### Requirement: 单队列全部重试死信任务

系统 SHALL 提供 `POST /api/v1/dlq/{queue}/retry-all` 接口，校验调用方的 `dlq_retry` 权限与业务/队列作用域，对请求发起瞬间当前队列 Redis 死信列表中的可见 `DEAD` 任务执行快照式分批全部重跑，并返回 `DlqRetryAllResponse`（`{queue, retried_count, skipped_count}`）。

#### Scenario: 超过 500 条死信时分批全部重试
- **WHEN** 具备目标队列 `dlq_retry` 权限的调用方调用 `POST /api/v1/dlq/{queue}/retry-all`，且队列中存在超过 500 条可见的 `DEAD` 任务
- **THEN** 系统分批重试完本次快照中的全部可见 `DEAD` 任务，返回准确的 `retried_count`（大于 500）。

#### Scenario: 快照防死循环（重跑失败立即回流不重复触发）
- **WHEN** 在 `retry-all` 执行期间，已重试的任务立即失败并重新被 `RPUSH` 回同一队列的 Redis 死信列表
- **THEN** 接口通过本次请求的快照与 `seen_ids` 去重，确保每条快照任务在本次调用中最多重试一次，不会陷入死循环。

#### Scenario: 并发恢复或权限外任务安全跳过
- **WHEN** 快照中的部分任务在重跑前已变为非 `DEAD` 状态（触发 409），或不在调用方的 `business_id` 授权作用域内
- **THEN** 系统安全跳过这些任务并将非 `DEAD`/并发冲突任务计入 `skipped_count`，继续完成其余任务的重试。

#### Scenario: 无 dlq_retry 权限时拒绝访问
- **WHEN** 调用方不具备目标队列的 `dlq_retry` 权限
- **THEN** 接口返回 `403 Forbidden`。
