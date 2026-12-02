# Change: 鉴权与路由元数据内存缓存及 Redis Pub/Sub 主动失效

## Why

在大量 Worker 及其子进程高频并发调用 `submit`、`pull`、`heartbeat`、`ack`、`nack` 接口的场景下，当前每次 HTTP 请求都会实时穿透查询 MySQL：

1. **每次请求重复鉴权查库**：`app/api/deps.py` 中的 `get_identity` 在每个受保护接口都会调用 `app/core/access.py` 的 `authenticate`，对 `service_credentials`、`service_identities`、`service_grants` 执行 2 次 SQL 查询。
2. **提交与拉取热路径重复查路由配置**：
   - `TaskDispatcher.submission_route` 每次提交都会查询 `task_type_configs`、`subscription_queues`，并调用 `is_processing_queue` 对 `task_type_configs` 执行 `SELECT *` 全表扫描与逐行 Pydantic 反序列化。
   - `TaskDispatcher.pull_tasks` 每次轮询都会查询 `subscription_queues` 验证队列归属。
   - `TaskDispatcher._complete_source` 每次完成源任务都会再次查询 `task_type_configs` 与 `result_subscriptions`。
3. **连接池开销未针对高并发调优**：`app/core/db.py` 中 `create_db_engine` 固定开启 `pool_pre_ping=True`（每次借用连接额外执行 `SELECT 1`），且 `app/main.py` 与 `app/worker_scheduler.py` 创建 Redis 客户端时未显式配置连接池上限。

这些纯读且极少变更的元数据查询会迅速耗尽单主 MySQL 的连接池（默认 `db_pool_size=20`）与 CPU 资源，成为 API 多实例水平扩展的首要瓶颈。

## What Changes

- **进程内短 TTL 元数据缓存**：引入统一的异步元数据缓存组件，对以下高频只读元数据提供可配置的短 TTL（默认 `15` 秒）及容量上限保护：
  - **服务凭证与授权身份**（`authenticate`）：按 `credential_id` 缓存凭证摘要、吊销状态、`ServiceIdentity` 及 `Grant` 列表（含未命中/已吊销防穿透短缓存），请求时在内存中通过 `hmac.compare_digest` 校验 token 摘要。
  - **任务类型路由配置与处理队列集合**（`TaskTypeConfig` 与 `processing_queues`）：按 `(business_id, task_type)` 缓存 `TaskTypeConfig`，并维护从配置派生的 HTTP 下游处理队列集合，彻底消除 `is_processing_queue` 的全表扫描。
  - **订阅队列归属**（`SubscriptionQueue`）：按 `queue` 缓存所属 `business_id` 与 `recipient_service`（含不存在标记）。
  - **结果订阅快照**（`ResultSubscription`）：按 `(business_id, task_type)` 缓存启停订阅规则列表。
- **Redis Pub/Sub 多实例主动失效**：
  - 定义失效广播频道 `{redis_key_prefix}:cache:invalidate`，由各 API 实例（及有需要的调度进程）在 `lifespan` 启动后台订阅任务并在退出时优雅关闭。
  - 所有管理端写操作（`auth`/`services` 凭证签发/吊销与授权变更、`task_types` 增删改、`subscriptions` 启停/创建、`app/admin.py` CLI 管理命令）在数据库事务提交后向该频道发布对应维度的失效消息，实现凭证吊销、权限回收、路由变更的毫秒级全节点生效；短 TTL 作为 Pub/Sub 断连时的兜底机制。
- **连接池参数调优**：
  - 在 `app/core/config.py` 中新增元数据缓存与连接池配置项（`metadata_cache_ttl_seconds`、`metadata_cache_max_entries`、`db_pool_pre_ping`、`db_pool_recycle_seconds`、`redis_max_connections`）。
  - 更新 `create_db_engine` 与 Redis 客户端构建逻辑以应用上述连接池参数。

## 不包含 / Non-goals

- 不改变任何对外 REST API 路径、请求/响应数据结构或 Bearer Token 格式。
- 不将鉴权状态或路由配置永久迁移出 MySQL，MySQL 仍为唯一权威数据源。
- 不移除 `ack_task` 中原有的 `SubscriptionScope` 写锁逻辑（该锁竞争由独立 change `unlock-source-hot-path` 处理）。
- 不修改 `pull_tasks` 的任务状态写库逻辑、后台调度循环或批量提交逻辑。

## Impact

- 涉及 `app/core/config.py`、`app/core/db.py`、`app/core/access.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/main.py`、`app/worker_scheduler.py`、新增缓存模块（如 `app/core/metadata_cache.py`）以及管理端写接口（`app/api/v1/services.py`、`app/api/v1/task_types.py`、`app/api/v1/subscriptions.py`、`app/admin.py` 等）。
- 高并发下 API 热路径的鉴权与路由 MySQL 读 QPS 可降至接近零（仅缓存未命中或过期时回源），显著释放单主 MySQL 连接池压力。
