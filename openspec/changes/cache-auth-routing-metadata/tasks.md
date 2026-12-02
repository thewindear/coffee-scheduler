## 1. 配置与连接池调优

- [x] 1.1 在 `app/core/config.py` 新增 `metadata_cache_ttl_seconds`、`metadata_cache_max_entries`、`db_pool_pre_ping`、`db_pool_recycle_seconds`、`redis_max_connections` 配置项及校验。
- [x] 1.2 更新 `app/core/db.py` 的 `create_db_engine` 以及 `app/main.py`、`app/worker_scheduler.py` 的 Redis 客户端初始化逻辑，应用连接池大小、回收时间与 `pre_ping` 开关。

## 2. 元数据缓存与 Pub/Sub 失效基础设施

- [x] 2.1 新增 `app/core/metadata_cache.py`，实现支持短 TTL、容量上限、singleflight 防击穿及按维度失效的 `MetadataCache` 与 Redis Pub/Sub 监听器/发布器。
- [x] 2.2 在 `app/main.py` 与 `app/worker_scheduler.py` 的生命周期中接入 `MetadataCache` 与 Pub/Sub 失效监听任务，并支持优雅停机关闭。

## 3. 热路径接入缓存与管理端发布失效

- [x] 3.1 更新 `app/api/deps.py` 与 `app/core/access.py` 中的 `authenticate`，接入凭证与授权身份缓存（内存校验摘要，兼容吊销与未知凭证防穿透）。
- [x] 3.2 更新 `app/core/delivery_config.py`、`app/core/subscriptions.py` 与 `app/services/dispatcher.py`，接入 `TaskTypeConfig`、`processing_queues`（替代 `is_processing_queue` 全表扫描）、`SubscriptionQueue` 与 `ResultSubscription` 缓存。
- [x] 3.3 在 `app/api/v1/services.py`、`app/api/v1/task_types.py`、`app/api/v1/subscriptions.py` 及 `app/admin.py` 的所有元数据写操作提交后，发布对应的 Redis Pub/Sub 失效消息。

## 4. 测试与验收

- [x] 4.1 补充单元测试与集成测试，验证并发请求下的缓存命中与 DB 零穿透、凭证吊销/授权变更/路由修改的 Pub/Sub 秒级失效，以及 TTL 过期回源行为。
- [x] 4.2 运行全量 `pytest` 与 `ruff check`，确认所有测试与代码检查通过。
