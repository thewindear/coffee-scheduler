## ADDED Requirements

### Requirement: 开通 queue 模式事件订阅时自动纳管队列

系统 SHALL 在开通 `delivery_mode="queue"` 的事件订阅时检查目标队列是否已登记于 `queue_records`；若尚未登记，系统 MUST 在同一事务内自动创建对应的 `QueueRecord`（归属订阅的 `business_id`），并在事务提交后同步 Redis 队列配置与发布缓存失效通知。`SubscriptionCreateRequest` SHALL 支持可选的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 参数用于初始化新纳管的队列；若目标队列已登记，系统 MUST 保留其既有配置不予覆盖，且 MUST 拒绝跨业务归属的冲突绑定。

#### Scenario: 开通订阅时自动创建未登记的队列记录
- **WHEN** 管理员调用 `POST /api/v1/admin/subscriptions` 开通 `delivery_mode="queue"` 的订阅，且目标 `queue` 在 `queue_records` 中不存在
- **THEN** 系统在同一事务内创建 `SubscriptionQueue`、`EventSubscription` 与 `QueueRecord`（`business_id` 等于订阅的 `business_id`，未提供描述时写入默认描述），事务提交后将队列配置同步到 Redis 并失效 `queue_binding` 缓存，队列管理页立即可见该队列为「已注册」状态。

#### Scenario: 开通订阅时透传可选队列默认参数
- **WHEN** 管理员为新队列开通 `queue` 模式订阅并同时提供 `queue_description`、`queue_default_max_retries` 与 `queue_default_lease_seconds`
- **THEN** 自动创建的 `QueueRecord` 与同步到 Redis 的队列配置使用上述传入值。

#### Scenario: 复用已登记的同业务队列时保留既有参数
- **WHEN** 管理员开通 `queue` 模式订阅指向同业务下已存在的 `QueueRecord`，即使请求中携带了新的可选队列参数
- **THEN** 订阅创建成功，但既有 `QueueRecord` 的描述、默认重试、默认租约与暂停状态均保持不变，不会被覆盖。

#### Scenario: 绑定其他业务的已登记队列返回冲突
- **WHEN** 管理员开通 `business_id="meta"` 的 `queue` 模式订阅，但目标 `queue` 已在 `queue_records` 中登记为 `business_id="amz"`
- **THEN** 系统拒绝请求并返回 `409 Conflict`，不写入订阅记录或修改原队列归属。
