[简体中文](07-deployment-and-operations.md) | [English](../en/07-deployment-and-operations.md)

# 07. 生产部署与运维排障

本章介绍 Coffee Scheduler 的生产高可用拓扑、全量配置项、并发压测、可观测性指标以及常见故障排查方法。

---

## 1. 生产部署拓扑（API 与调度引擎分离）

开发模式默认 `EMBEDDED_SCHEDULER=true`（单进程内嵌调度循环）。**生产环境建议将无状态 API 网关与 Scheduler 引擎分离部署**：

```bash
# 1. API 网关节点（无状态，可多副本水平扩展 + 多 worker）
EMBEDDED_SCHEDULER=false REQUIRE_HTTPS=true \
  uvicorn app.main:app --no-proxy-headers --host 0.0.0.0 --port 8000 --workers 4

# 2. 独立 Scheduler 引擎节点（可部署多副本，通过 Redis 分布式锁自动选主）
python -m app.worker_scheduler
```

> [!TIP]
> 若使用仓库根目录的 `Dockerfile`，镜像已集成 `web/` 多阶段构建与 Python 运行环境，可通过覆盖启动命令分别运行 API 容器与 Scheduler 容器。

### 1.1 单机 Docker 生产部署（云托管 MySQL / Redis / Kafka）

若依赖设施（MySQL、Redis、Kafka）均已使用外部云托管实例，单台服务器仅需运行一个一体化容器（`EMBEDDED_SCHEDULER=true`），仓库已提供 `docker-compose.prod.yml`、`.env.prod.example` 与 `scripts/deploy.sh`。

#### 首次上线步骤

```bash
# 1. 复制生产环境模板并填写云 MySQL / Redis / Kafka 连接凭证
cp .env.prod.example .env.prod

# 2. 生成 KAFKA_CONFIG_ENCRYPTION_KEY 并填入 .env.prod
./scripts/deploy.sh gen-kafka-key

# 3. 构建镜像、执行数据库迁移（alembic upgrade head）并启动容器
./scripts/deploy.sh deploy

# 4. 首次创建管理员身份并签发 Bearer Token（明文仅显示一次，请妥善保存）
./scripts/deploy.sh bootstrap-admin ops
```

#### 宿主机 Nginx 反向代理 HTTPS 配置示例

`docker-compose.prod.yml` 默认仅将容器端口绑定到 `127.0.0.1:8000`，且 `.env.prod.example` 默认开启 `REQUIRE_HTTPS=true` 与 `TRUSTED_PROXY_IPS=["127.0.0.1","172.16.0.0/12"]`。请在宿主机 Nginx 中配置 TLS 终止并透传代理头：

```nginx
server {
    listen 443 ssl http2;
    server_name scheduler.example.com;

    ssl_certificate     /path/to/fullchain.pem;
    ssl_certificate_key /path/to/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_read_timeout 60s;
        proxy_buffering off;
    }
}
```

#### 日常发版与运维速查

- **代码更新发版**：`git pull && ./scripts/deploy.sh deploy`（自动完成构建、迁移、平滑重启与 `/health` 校验）
- **查看实时日志**：`./scripts/deploy.sh logs`（生产默认 `LOG_FORMAT=json`，Compose 已配置单文件 `50m` × 5 份自动轮转）
- **查看容器状态**：`./scripts/deploy.sh status`
- **云 Kafka Topic 注意事项**：由于配置了 `KAFKA_AUTO_CREATE_TOPICS=false`，新增 Kafka 事件订阅前，请先按 Web 管理台提示的 Topic 名称与分区数在云 Kafka 控制台预建 Topic。

---

## 2. 全量环境变量参考

所有配置均支持通过环境变量或 `.env` 文件注入：

### 服务与安全
| 变量 | 默认值 | 说明 |
|---|---|---|
| `APP_ENV` | `dev` | 运行环境标识 |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | 监听地址与端口（`uvicorn` CLI 需显式传参） |
| `EMBEDDED_SCHEDULER` | `true` | 是否在 API 进程内嵌调度循环 |
| `REQUIRE_HTTPS` | `true` | 是否强制要求 HTTPS（本地调试可设 `false`） |
| `TRUSTED_PROXY_IPS` | `[]` | 受信任反向代理 IP / CIDR 列表，如 `["10.0.0.10","10.0.1.0/24"]` |
| `LOG_LEVEL` | `INFO` | 日志级别（`DEBUG` / `INFO` / `WARNING` / `ERROR` / `CRITICAL`） |
| `LOG_FORMAT` | `text` | 日志格式（`text` 或 `json`） |
| `WEB_DIST_DIR` | `web/dist` | 前端构建产物目录 |

### Redis & MySQL
| 变量 | 默认值 | 说明 |
|---|---|---|
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis 连接地址 |
| `REDIS_KEY_PREFIX` | `cs` | Redis Key 前缀 |
| `DELAY_SHARD_COUNT` | `16` | 延迟队列 ZSET 分片数 |
| `MYSQL_DSN` | `mysql+asyncmy://root:...@127.0.0.1:3306/coffee_scheduler` | MySQL 异步连接串 |
| `DB_POOL_SIZE` / `DB_MAX_OVERFLOW` | `20` / `20` | 连接池大小与最大溢出连接数 |

### 调度引擎与任务策略
| 变量 | 默认值 | 说明 |
|---|---|---|
| `PUMP_INTERVAL_MS` / `PUMP_BATCH_SIZE` | `50` / `200` | Delay Pump 扫描间隔与单批搬运上限 |
| `LEASE_REAP_INTERVAL_MS` | `500` | Lease Reaper 过期租约检查间隔 |
| `CRON_SCAN_INTERVAL_MS` | `1000` | Cron Scanner 扫描间隔 |
| `FLUSHER_BATCH_SIZE` / `FLUSHER_FLUSH_INTERVAL_MS` | `500` / `100` | Async Flusher 刷盘批量与间隔 |
| `DEFAULT_MAX_RETRIES` / `DEFAULT_LEASE_SECONDS` | `3` / `60` | 全局默认最大重试次数与租约时长（可被队列级配置覆盖） |
| `RETRY_BASE_DELAY_MS` | `1000` | 指数退避基数（毫秒） |
| `MAX_RECEIPT_BYTES` | `16384` | ACK/NACK 回执最大字节数（16KB） |
| `TASK_HASH_TTL_SECONDS` | `300` | Redis 终态存根保留时间（秒） |
| `DEFAULT_TASK_RETENTION_SECONDS` | `259200` | 全局默认队列任务保留时长（秒，默认 3 天，`0` 表示永不过期；可被队列级 `task_retention_seconds` 覆盖） |
| `DEFAULT_TASK_RETENTION_ACTION` | `expire` | 任务超期后的默认 MySQL 处理策略（`expire` 标记 `EXPIRED` 终态 / `delete` 物理删除 `task_records`；可被队列级 `task_retention_action` 覆盖） |
| `TASK_RETENTION_INTERVAL_MS` / `TASK_RETENTION_BATCH_SIZE` | `60000` / `200` | 后台保留期清理循环（`sched-retention`）扫描间隔（毫秒）与单批清理上限 |
| `DLQ_RECONCILE_INTERVAL_MS` / `DLQ_RECONCILE_MAX_SCAN_PER_QUEUE` | `300000` / `5000` | 后台 DLQ 索引对账循环（`sched-dlq-reconcile`）扫描间隔（毫秒）与单轮单队列最大扫描条数 |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | 幂等键保留时间（秒） |
| `WORKER_HEARTBEAT_TTL_SECONDS` | `60` | Worker 在线心跳统计窗口（秒） |
| `PARTITION_PRECREATE_DAYS` / `MAX_QUERY_SPAN_DAYS` | `7` / `7` | MySQL 按天分区预创建天数与单次查询最大时间跨度 |

### Kafka 事件交付（可选）
| 变量 | 默认值 | 说明 |
|---|---|---|
| `KAFKA_ENABLED` | `false` | 是否启用 Kafka 事件发布与消费配置下发 |
| `KAFKA_BOOTSTRAP_SERVERS` | `""` | 调度器生产端连接的 Kafka Broker 地址列表 |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | 生产端安全协议（`PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL`） |
| `KAFKA_SASL_MECHANISM` / `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | `None` | 生产端 SASL 认证机制与账密 |
| `KAFKA_SSL_CA_PEM` | `None` | 生产端 TLS CA 证书内容（PEM） |
| `KAFKA_AUTO_CREATE_TOPICS` | `true` | 首次开通 Kafka 订阅时是否自动创建缺失 Topic |
| `KAFKA_DEFAULT_PARTITIONS` / `KAFKA_DEFAULT_REPLICATION_FACTOR` | `3` / `1` | 自动创建 Topic 的全局默认分区数（可被事件类型 `kafka_partitions` 覆盖）与副本数 |
| `KAFKA_PUBLISH_INTERVAL_MS` | `100` | `EventKafkaOutbox` 后台发布轮询间隔（毫秒） |
| `KAFKA_CONFIG_ENCRYPTION_KEY` | `""` | 服务级 Kafka 消费密码对称加密密钥（Fernet 32-byte base64） |

---

## 3. 并发压测（`scripts/bench_local.py`）

```bash
# 1. 内存模式快速压测（FakeRedis + SQLite）
python -m scripts.bench_local --tasks 5000 --producers 16 --workers 16

# 2. 真实 Redis + MySQL 模式压测（请使用测试实例）
python -m scripts.bench_local --real --tasks 5000 --producers 16 --workers 16
```

压测脚本会自动核对全部任务的提交、拉取、终态、回执以及队列零残留。

---

## 4. 可观测性：Prometheus 与结构化日志

- **Prometheus 指标**：携带具备 `metrics` 权限的 Token 请求 `GET /metrics`，可直接接入 Grafana 监控各队列 Ready/Running/DLQ 水位、Lua 脚本耗时、刷盘延迟与结果派发计数。
- **结构化日志**：生产推荐配置 `LOG_FORMAT=json`。每条请求均支持并透传 `X-Request-ID` 响应头，且日志系统**严格脱敏，永不输出明文 Token、`payload` 与 `receipt`**。

---

## 5. 历史任务清理（`task_records`）

为了防止已进入终态的历史任务在 MySQL `task_records` 中无限累积，系统内置了基于 `system_settings` 表持久化的定时清理能力（管理接口：`/api/v1/admin/settings/task-cleanup`，可视化入口：`/admin/settings`）：

- **默认策略**：`enabled=false`、`retention_days=7`、`schedule_time="03:00"`（服务端本地时区 `HH:MM`）、`statuses=["SUCCEEDED", "EXPIRED"]`。
- **强制保护**：`DELAYED`、`READY`、`RUNNING` 活跃状态不可被配置或删除，仅允许配置 `{"SUCCEEDED", "EXPIRED", "DEAD"}` 的非空子集。
- **执行策略**：
  - **MySQL**：复用分区维护锁按 UTC 日界扫描过期分区 `pYYYYMMDD`（至少保留 1 个分区）。若分区内不含受保护状态记录，则执行 `ALTER TABLE task_records DROP PARTITION` 瞬时释放 `.ibd` 磁盘空间；若存在残留受保护记录，则跳过删分区并回退为该分区日界内的分批 `DELETE`。
  - **SQLite / 非分区库**：按 `created_at < cutoff` 且 `status IN statuses` 分批 `DELETE`。
- **单次执行保障**：Scheduler 每分钟轻量检查一次，到点后通过 Redis 分布式锁 `{prefix}:lock:task_history_cleanup` 与 `last_scheduled_date` 标记保证同一自然日最多自动执行一次；手动触发复用同一把锁，并发冲突时返回 `409 Conflict`。
- **Redis DLQ 联动对账**：当清理状态包含 `DEAD` 且实际删除了分区或记录时，清理完成后会自动触发一次全队列 Redis DLQ 索引对账（清理 `cs:dlq:{queue}` 中已失效的幽灵 ID），保证队列死信计数与明细一致。

### 上线步骤与应急回滚

1. **数据库迁移**：执行 `alembic upgrade head`（新增 `system_settings` 表，不修改现有大表结构，无锁表风险）。
2. **发布应用**：更新后端 API / Scheduler 与前端静态资源。因默认 `enabled=false`，上线后不会自动删除任何数据。
3. **低峰手动验证并开启**：登录 `/admin/settings` 核对默认策略，建议在业务低峰期先点击「立即执行一次」，确认页面展示的删除分区数、跳过分区数、删除行数与耗时无误后，再开启「启用自动清理」开关。
4. **应急回滚**：直接在 `/admin/settings` 关闭「启用自动清理」开关（或调用 `PATCH /api/v1/admin/settings/task-cleanup` 置 `enabled=false`）即可立即停止定时清理，无需回滚数据库结构。

---

## 6. 历史事件清理（`event_records` / `delivery_dispatches` / `event_kafka_outbox`）

系统复用 `system_settings` 表持久化历史事件清理策略（配置键：`event_history_cleanup` 与 `event_history_cleanup_last_run`；管理接口：`/api/v1/admin/settings/event-cleanup`；可视化入口：`/admin/settings`），无需额外数据库迁移：

- **默认策略**：`enabled=false`、`retention_days=30`、`schedule_time="03:30"`（服务端本地时区 `HH:MM`，默认与历史任务清理错开 30 分钟）。
- **分批删除顺序与保护机制**（每批默认 1000 行，独立短事务避免长锁）：
  1. `event_kafka_outbox`：仅删除 `created_at < cutoff_utc` 且 `status = 'PUBLISHED'` 的记录，强制保护 `PENDING`。
  2. `delivery_dispatches`：仅删除 `created_at < cutoff_utc` 且 `status != 'PENDING'` 的记录，强制保护 `PENDING`。
  3. `event_records`：仅删除 `created_at < cutoff_utc` 且不存在任何关联 `delivery_dispatches` 或 `event_kafka_outbox` 记录的事件；仍被 `PENDING` 或近期补跑子记录引用的事件会被跳过并计入 `skipped_event_rows`。
- **单次执行保障**：Scheduler 每分钟轻量检查一次，到点后通过 Redis 分布式锁 `{prefix}:lock:event_history_cleanup` 与 `last_scheduled_date` 保证同一自然日最多自动执行一次；手动触发复用同一把锁，并发冲突时返回 `409 Conflict`。

### 上线步骤与应急回滚

1. **发布应用**：直接滚动更新后端 API / Scheduler 与前端静态资源（复用 `system_settings`，无需迁移）。因默认 `enabled=false`，上线后不会自动删除任何数据。
2. **低峰手动验证并开启**：在 `/admin/settings` 的「历史事件清理」卡片点击「立即执行一次」，核对删除的 Outbox/派发/事件行数、跳过事件数与耗时无误后再开启自动清理开关。
3. **应急回滚**：关闭「启用自动清理」开关（或调用 `PATCH /api/v1/admin/settings/event-cleanup` 置 `enabled=false`）即可立即停止定时清理。

---

## 7. 死信自动重试（DLQ Auto-Retry）

系统复用 `system_settings` 表持久化死信自动重试策略（配置键：`dlq_auto_retry` 与 `dlq_auto_retry_last_run`；管理接口：`/api/v1/admin/settings/dlq-auto-retry`；可视化入口：`/admin/settings`），无需额外新增配置表：

- **前置依赖**：需先执行包含 `task_records.dlq_retry_count` 字段的数据库迁移（`alembic upgrade head`，来自 `dlq-retry-count`）。
- **默认策略**：`enabled=false`、`schedule_time="04:00"`（服务端本地时区 `HH:MM`）、`max_dlq_retries=3`、`excluded_queues=[]`。
- **执行与跳过规则**：
  - 自动跳过 `paused=true` 的队列（记入 `skipped_paused_queues`）与 `excluded_queues` 中的队列（记入 `skipped_excluded_queues`）。
  - 对其余存在死信的队列做 Redis DLQ `task_id` 快照并去重（`seen_ids`），防止重跑失败立即回流导致死循环。
  - 跳过 `dlq_retry_count >= max_dlq_retries` 的任务（记入 `skipped_max_retries_count`），其余 `DEAD` 任务直接重跑（不设单次条数上限、不做错误码过滤），每次重跑递增 `dlq_retry_count`；人工手动重试不受该上限拦截。
- **单次执行保障**：Scheduler 每分钟轻量检查一次，到点后通过 Redis 分布式锁 `{prefix}:lock:dlq_auto_retry` 与 `last_scheduled_date` 保证同一自然日最多自动执行一次；手动触发复用同一把锁，并发冲突时返回 `409 Conflict`。

### 上线步骤与应急回滚

1. **迁移并发布**：先确保已执行包含 `task_records.dlq_retry_count` 的迁移（`0017_add_task_dlq_retry_count.py`；由于 `task_records` 为按天分区表，大表环境请确认 MySQL 版本为 8.0+，以保证带 `DEFAULT 0` 的 `ADD COLUMN` 走 `ALGORITHM=INSTANT`），再滚动更新后端 API / Scheduler 与前端静态资源。默认 `enabled=false`，上线后不会自动重跑任何死信。
2. **低峰手动验证并开启**：在 `/admin/settings` 的「死信自动重试」卡片配置 `max_dlq_retries` 与 `excluded_queues`，点击「立即执行一次」核对已处理队列、跳过队列、重跑条数与跳过超限条数无误后再开启自动重试开关。
3. **应急回滚**：关闭「启用自动重试」开关（或调用 `PATCH /api/v1/admin/settings/dlq-auto-retry` 置 `enabled=false`）即可立即停止定时重试。

---

## 8. 常见问题排障（FAQ）

| 现象 / 状态码 | 常见原因 | 排查与解决方法 |
|---|---|---|
| `401 Unauthorized` | Token 错误、被吊销，或未携带 `Bearer ` 前缀 | 用管理员 Token 查 `GET /api/v1/admin/services/{name}/credentials` 确认凭证未 `revoked` |
| `403 Forbidden` | 缺少对应 `operation` 或作用域（`business_id`/`queue`/`event_type`）不匹配；或 HTTP 访问了开启 `REQUIRE_HTTPS=true` 的服务 | 检查授权；若经反代终止 TLS，确认 `TRUSTED_PROXY_IPS` 与 `--no-proxy-headers` 已配置 |
| `409 Conflict`（ACK 时） | 租约已过期被 Lease Reaper 回收并由其他 Worker 重新领取，`lease_generation` 已递增 | 属于正常防脑裂保护：增大 `lease_seconds` 或开启 SDK `auto_renew=True` |
| `413 Payload Too Large`（ACK 时） | 回执体超过 `MAX_RECEIPT_BYTES`（默认 16KB） | 将大结果存到 OSS/S3，`artifacts` 只传 URI，`summary` 只保留关键指标 |
| Worker `pull` 一直返回空 `[]` | 队列处于 `paused=true` 状态，或任务仍在 `DELAYED` 等待到期 | 检查 `GET /api/v1/admin/queues/{queue}` 的 `paused` 状态，必要时 `PATCH` 恢复消费 |
| 历史任务列表查询报错或跨度受限 | 查询时间跨度超过 `MAX_QUERY_SPAN_DAYS`（默认 7 天） | 缩小 `start_time` / `end_time` 范围，并使用 `next_cursor` 分页拉取 |

---

- 上一章：[06. Web 管理后台指南](./06-web-admin-ui.md)
- 返回目录：[教程首页](./README.md)
