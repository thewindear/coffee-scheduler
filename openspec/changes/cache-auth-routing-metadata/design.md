# Design: 鉴权与路由元数据内存缓存及 Redis Pub/Sub 主动失效

## 1. 元数据缓存结构与作用域

新增 `app/core/metadata_cache.py`（`MetadataCache`），按数据域划分 4 个独立的 TTL + 最大条目数受控的内存缓存分区：

| 缓存分区 | Key | Value | 说明 |
| :--- | :--- | :--- | :--- |
| `credentials` | `credential_id` | `(digest, revoked, Identity) \| _MISSING` | `authenticate` 命中后仅做内存 `hmac.compare_digest` 比对；`revoked=True` 或 `_MISSING` 同样缓存以防无效凭证打穿 DB |
| `task_types` | `(business_id, task_type)` | `TaskTypeConfig \| _MISSING` | 支撑 `get_task_type` 与 `resolve_submission` |
| `processing_queues` | 单例集合 key `"all"` | `frozenset[str]` | 从 `TaskTypeConfigRecord.shared_grants` 中提取 `delivery_mode == "http"` 的队列集合，替代 `is_processing_queue` 全表扫描 |
| `subscription_queues` | `queue` | `(business_id, recipient_service) \| _MISSING` | 支撑 `pull_tasks`、`submission_route` 队列归属校验 |
| `subscriptions` | `(business_id, task_type)` | `tuple[RecipientRule, ...]` | 支撑后续无锁读取启用的 HTTP 订阅规则 |

### 防缓存击穿（Singleflight）
对同一缓存 key 的并发回源查询，在进程内通过 `asyncio.Future` / key 级异步锁合并回源请求，避免缓存刚过期瞬间大量并发子进程同时穿透查库。

---

## 2. Redis Pub/Sub 主动失效机制

### 2.1 广播协议
- 频道名：`{redis_key_prefix}:cache:invalidate`
- 消息载荷（JSON）：
  - `{"scope": "credential", "credential_id": "<id>"}` 或 `{"scope": "service", "service_name": "<name>"}`
  - `{"scope": "task_type", "business_id": "<biz>", "task_type": "<type>"}`
  - `{"scope": "subscription", "business_id": "<biz>", "task_type": "<type>"}`
  - `{"scope": "subscription_queue", "queue": "<q>"}`
  - `{"scope": "all"}`

其中按 `service_name` 失效时（如修改 `ServiceGrant` 权限），会清理该服务名关联的所有本地 `credentials` 条目；修改 `task_type` 时同步失效 `processing_queues` 集合。

### 2.2 生命周期与断连兜底
- **订阅方**：API 实例在 `create_app` 的 `lifespan` 中启动后台 `asyncio.Task` 持续监听 `{prefix}:cache:invalidate`；收到消息立即同步驱逐本地对应分区缓存。若 Redis 连接短暂中断，监听器捕获异常后按指数退避重连，并在重连成功后主动清空本地全量缓存以防漏收失效事件。
- **发布方**：
  - 所有变更凭证/授权、任务类型配置、订阅规则的管理端 API（`app/api/v1/services.py`、`app/api/v1/task_types.py`、`app/api/v1/subscriptions.py` 等）在**数据库事务 commit 成功之后**，向 Redis 发布失效消息（本地缓存同步驱逐）。
  - `app/admin.py` CLI 命令执行变更后同样连接 Redis 发布失效消息（若 Redis 不可达则记录告警，依赖短 TTL 兜底）。
- **一致性窗口**：正常情况下通过 Pub/Sub 在数毫秒内全节点失效；极端网络分区下由 `metadata_cache_ttl_seconds`（默认 `15` 秒）兜底过期。

---

## 3. 连接池参数调优

在 `app/core/config.py` 新增配置：
- `metadata_cache_ttl_seconds: int = 15`（`0` 表示禁用缓存，便于排查或测试对照）
- `metadata_cache_max_entries: int = 10000`
- `db_pool_pre_ping: bool = False`（高并发下避免每次借连接发 `SELECT 1`）
- `db_pool_recycle_seconds: int = 1800`（配合 `pool_recycle` 主动淘汰服务端超时连接）
- `redis_max_connections: int = 200`（在 `Redis.from_url(..., max_connections=cfg.redis_max_connections)` 显式设置）

---

## 4. 验证方案

1. 单元测试验证 `authenticate`、`get_task_type`、`is_processing_queue`、`SubscriptionQueue` 在连续并发调用时仅触发 1 次 DB 查询。
2. 验证凭证吊销、授权变更、任务类型修改、订阅启停在提交 DB 后通过 Redis Pub/Sub 立即使其他缓存实例失效（含吊销后立刻返回 401/403）。
3. 验证 `metadata_cache_ttl_seconds` 到期自动回源及 Pub/Sub 断连重连后全量清缓存兜底。
4. 验证 `pytest` 与 `ruff check` 全部通过。
