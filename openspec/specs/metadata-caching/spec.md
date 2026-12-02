# metadata-caching Specification

## Purpose
TBD - created by archiving change cache-auth-routing-metadata. Update Purpose after archive.

## Requirements

### Requirement: 进程内短 TTL 元数据缓存与防击穿

服务端 SHALL 为热路径只读元数据（服务凭证与授权身份、`TaskTypeConfig`、派生 HTTP 处理队列集合、`SubscriptionQueue` 归属、`ResultSubscription` 列表）维护进程内短 TTL 内存缓存（默认 `15` 秒，可通过 `METADATA_CACHE_TTL_SECONDS` 配置），并在并发回源时合并相同 key 的数据库查询，避免每次 `submit`、`pull`、`heartbeat`、`ack`、`nack` 请求重复穿透查询 MySQL 或执行 `task_type_configs` 全表扫描。

#### Scenario: 高频并发请求命中元数据缓存不穿透 MySQL
- **WHEN** 大量 Worker 并发调用 `pull`、`heartbeat`、`ack` 或提交 `task_type` 任务，且元数据缓存尚未过期
- **THEN** 除首次加载外，同一 API 实例内的鉴权、路由解析、`is_processing_queue` 校验与队列归属校验均直接命中内存缓存，不额外占用 MySQL 连接池。

#### Scenario: 未知或已吊销凭证防止缓存穿透
- **WHEN** 客户端使用不存在的 `credential_id` 或已吊销凭证发起高频请求
- **THEN** 服务端将无效/吊销状态纳入短 TTL 缓存并在校验后立即拒绝，不反复回源查询 `service_credentials`。

### Requirement: 元数据变更的 Redis Pub/Sub 跨实例主动失效

当管理端 API 或 CLI（`services`、`task_types`、`subscriptions`、`admin.py`）修改服务凭证、吊销凭证、变更 `ServiceGrant`、增删改 `TaskTypeConfig` 或启停订阅规则并提交数据库事务后，服务端 SHALL 向 Redis Pub/Sub 失效频道（`{redis_key_prefix}:cache:invalidate`）发布对应作用域的失效消息；所有监听该频道的 API 实例 SHALL 立即驱逐本地对应缓存，保证凭证吊销与权限变更在多实例部署下亚秒级生效。

#### Scenario: 吊销凭证或收回授权后多实例立即生效
- **WHEN** 管理员通过管理接口或 CLI 吊销某服务凭证或移除某队列授权，并向 Redis Pub/Sub 发布失效消息
- **THEN** 集群内所有已订阅失效频道的 API 实例立即失效对应凭证/服务缓存，后续使用该凭证的请求立即返回 `401` 或 `403`，无需等待本地 TTL 自然过期。

#### Scenario: Pub/Sub 断连重连后兜底清理
- **WHEN** API 实例的 Redis Pub/Sub 订阅连接因网络抖动断开并重新建连成功
- **THEN** 该实例 SHALL 清空本地全部元数据缓存，防止断连期间漏收失效事件导致脏数据残留。

### Requirement: 数据库与 Redis 连接池高并发配置

服务端 SHALL 支持通过配置项调整数据库连接池回收时间（`DB_POOL_RECYCLE_SECONDS`）、借连接探活开关（`DB_POOL_PRE_PING`，默认关闭以消除高并发 `SELECT 1` 开销）以及 Redis 客户端最大连接数（`REDIS_MAX_CONNECTIONS`）。

#### Scenario: 关闭每次借连接的 pre-ping 探活
- **WHEN** 使用默认配置启动服务并执行高并发数据库操作
- **THEN** SQLAlchemy 连接池配置 `pool_recycle` 且不再在每次借出连接前固定发送 `SELECT 1` 探活查询。
