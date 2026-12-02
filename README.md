# ☕ Coffee Scheduler

高吞吐、Pull 模式的 Python 异步任务调度器。基于 **Redis**（热路径调度）+ **MySQL**（持久化流水），适用于分布式爬虫调度、异步工作流、定时任务等场景。

## ✨ 核心特性

| 特性 | 说明 |
|------|------|
| **Pull 模式** | Worker 主动拉取任务，天然负载均衡，无需消息推送 |
| **优先级队列** | 10 级优先级（0–9），同级 FIFO |
| **延迟 & 定时** | 支持 `delay_seconds` 延迟投递和 `run_at_ms` 精确定时 |
| **Cron 定时任务** | 标准 Cron 表达式，自动生成任务实例 |
| **租约 & 心跳** | Lease 机制保护执行中任务，Worker 可续租 |
| **自动重试 & 死信** | 指数退避重试，超限进入死信队列（DLQ），支持批量重跑 |
| **幂等投递** | `idempotency_key` 防止重复投递 |
| **Redis Lua 原子操作** | pull / ack / nack / heartbeat / pump 均由 Lua 脚本保证原子性 |
| **MySQL 分区表** | 按天 `RANGE` 分区 + UUIDv7 自动裁剪，支持海量历史查询 |
| **动态任务类型与结果派发** | MySQL 持久化 `task_type_configs` 与 `result_subscriptions`，通过 Admin API / CLI 动态增删改，无需重启 |
| **分级结构化日志** | 支持 `text` / `json` 格式与 `X-Request-ID` 请求追踪，严格不输出 token、`payload` 与 `receipt` |
| **Prometheus 指标** | 内建 `/metrics` 端点，开箱即用 |
| **后台管理 UI** | 内置 `web/` 控制台（React 19 + TS + shadcn/ui + TanStack），支持总览、任务/投递排查、DLQ、队列管理（登记/纳管、默认参数、暂停/恢复消费、安全删除）、Worker 监控、Cron 预览、动态任务类型/订阅配置与服务账号/凭证/授权管理，支持单容器 `/` 托管与中英/时区/主题切换 |

## 🏗️ 架构概览

```
                     ┌─────────────────────────┐
                     │   业务生产端 / Cron 触发  │
                     └────────┬────────────────┘
                              │ POST /tasks
                              ▼
                     ┌────────────────────┐
                     │  FastAPI 无状态网关  │◄── Worker: pull / heartbeat / ack / nack
                     └───┬──────────┬─────┘
                         │          │
              ┌──────────▼──┐  ┌───▼──────────┐
              │    Redis    │  │    MySQL      │
              │  热路径调度  │  │  持久化流水    │
              │  Delay ZSET │  │  task_records │
              │  Ready ZSET │  │  cron_jobs    │
              │  Lease ZSET │  └──────────────┘
              │  DLQ List   │
              └──────┬──────┘
                     │
              ┌──────▼──────────────────┐
              │  Scheduler Engine       │
              │  ┌─────────────────┐    │
              │  │ Delay Pump      │    │  到期任务 → Ready
              │  │ Lease Reaper    │    │  过期租约 → 重试/DLQ
              │  │ Cron Scanner    │    │  Cron → 生成新任务
              │  │ Async Flusher   │    │  批量刷盘 → MySQL
              │  └─────────────────┘    │
              └─────────────────────────┘
```

## 🚀 快速开始

### 1. 启动依赖服务

```bash
docker compose up -d
```

这将启动 Redis 7.4 和 MySQL 8.0：

| 服务 | 端口 | 说明 |
|------|------|------|
| Redis | 6379 | 热路径调度存储 |
| MySQL | 3306 | 持久化流水存储（密码：`coffee_dev_password`） |

### 2. 安装项目

```bash
# 创建虚拟环境
python3 -m venv .venv
source .venv/bin/activate

# 安装项目及开发依赖
pip install -e ".[dev]"
```

### 3. 配置环境变量

```bash
cp .env.example .env
# 按需修改 .env 中的 MySQL 密码、Redis 地址等
```

### 4. 启动服务

```bash
alembic upgrade head
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --reload --host 127.0.0.1 --port 8000
```

服务启动后访问：
- **后台管理 UI**：http://localhost:8000 （需已构建 `web/dist`；前端热更新开发模式访问 http://localhost:5173）
- **API 文档**：http://localhost:8000/docs
- **健康检查**：http://localhost:8000/health
- **Prometheus 指标**：http://localhost:8000/metrics

## 🖥️ 后台管理 UI

`web/` 目录提供基于 `React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + shadcn/ui + TanStack Router/Query/Table + Axios` 的可视化管理后台：

- **Token 登录与权限隔离**：使用 `python -m app.admin issue <service>` 或后台「服务与权限管理」签发的 Bearer Token 登录（调 `GET /api/v1/auth/me` 校验），支持管理员与受限业务服务 Token，按权限动态显隐菜单与操作按钮。
- **核心模块**：总览 Dashboard、任务中心（多维筛选、游标分页、手动提交与 4 标签详情/回执/产物/投递抽屉）、死信队列（勾选批量重跑）、队列管理与监控（管理员支持新建/纳管、默认重试与租约覆盖、暂停/恢复消费及安全删除；普通监控保持只读水位视图）、Worker 监控、Cron 定时任务（实时语义与未来 5 次触发预览）、动态任务类型配置、结果订阅管理与服务/凭证/权限管理（`/admin/services`，含防自锁与一次性 Token 复制）。
- **体验特性**：支持中/英双语切换、本地/UTC 时区切换、浅色/深色主题切换与可配置自动轮询。

```bash
# 1. 前端开发模式（推荐 Node 20/22，自动代理 /api、/health、/metrics 到 127.0.0.1:8000）
cd web
npm install
npm run dev

# 2. 生产构建（构建产物输出至 web/dist，由 FastAPI 根路径 / 自动托管；Dockerfile 已集成多阶段构建）
npm run typecheck && npm run build
```

## 服务接入与授权

业务、管理和指标 HTTP 请求使用 `Authorization: Bearer <token>`。部署时使用 HTTPS，可由受信任的反向代理终止 TLS。用 `TRUSTED_PROXY_IPS` 配置代理的 IP 或 CIDR，例如 `["10.0.0.10","10.0.1.0/24"]`。用 Uvicorn 启动时添加 `--no-proxy-headers`，让服务按此配置校验转发信息。独立的 `/health` 返回最小存活状态。

在可连接 MySQL 的部署环境运行管理员 CLI（或通过已登录的管理员后台「服务与权限管理」页面操作）。`issue` 和 `rotate` 只在签发时显示凭证明文。保存到部署 Secret，切换实例后可用 `revoke-credential <credential_id>` 或后台吊销旧凭证。

```bash
python -m app.admin create-service submitter
python -m app.admin grant submitter submit --queue crawl
python -m app.admin issue submitter
python -m app.admin create-service crawler
python -m app.admin grant crawler pull --queue crawl
python -m app.admin issue crawler
python -m app.admin create-service ops --admin
python -m app.admin issue ops
```

以下普通任务示例使用 `SUBMIT_TOKEN`、`WORKER_TOKEN`、`OPS_TOKEN` 分别引用这三个凭证。操作授权支持按 `--business` 和 `--queue` 限定资源，提交、领取和任务读写还可按 `--task-type` 限定。省略某个范围时，该授权覆盖该维度的所有值。

| 授权 | 操作 |
|------|------|
| `submit`、`pull` | 提交任务，以及领取、续租、ACK 和 NACK |
| `task_read`、`task_retry`、`task_rerun` | 任务和结果查询，单任务重试及补跑。修改还需要读取源任务或目标任务的权限 |
| `dlq_read`、`dlq_retry` | 查看和批量重试授权范围内的死信 |
| `monitor`、`metrics` | 范围内的队列与投递统计，或部署级 Prometheus 指标 |
| `cron_read`、`cron_manage` | 定时规则的读写。规则归属创建服务，创建、启用和触发还校验目标队列的提交权限 |
| `create-service --admin` | 全局操作、管理员 Worker 查询、`/api/v1/admin/services` 服务与凭证授权、`/api/v1/admin/queues` 队列管理及 `/api/v1/admin/task-types` 动态配置管理 |

动态管理源任务类型（`task_type`）与下游订阅无需重启任何 API 或 Scheduler 进程：

```bash
# 1. 创建/更新源任务类型路由（等价于 PUT /api/v1/admin/task-types/{business}/{task_type}）
python -m app.admin upsert-task-type editorial document.inspect documents.inspect

# 2. 查询或删除任务类型（存在关联订阅时禁止删除）
python -m app.admin list-task-types --business editorial
python -m app.admin delete-task-type editorial document.inspect

# 3. 开通/停用/恢复下游 HTTP 结果订阅
python -m app.admin open-subscription editorial document.inspect archive archive documents.archive
```

数据库订阅按业务、类型、接收服务和步骤去重；`shared_grants` 仍可显式选择额外接收方，已停用的数据库绑定会屏蔽对应的默认规则，Kafka 默认接收规则可继续配在任务类型的 `default_services` 中。历史 Cron 规则由管理员通过启用操作领用后恢复触发。

停用订阅后可继续领取之前确认的任务。需要停止领取时，另行运行 `revoke-grant <service> pull --business <id> --queue <queue>`。使用 `list-subscriptions` 查看当前状态，使用 `enable-subscription` 恢复接收后续完成结果。

## 📡 API 参考

### 任务管理

| 方法 | 路径 | 说明 |
|------|------|------|
| `POST` | `/api/v1/tasks` | 提交单个任务 |
| `POST` | `/api/v1/tasks/batch` | 批量提交任务（最多 500 条） |
| `POST` | `/api/v1/tasks/pull` | Worker 拉取任务 |
| `POST` | `/api/v1/tasks/{task_id}/heartbeat` | Worker 心跳续租 |
| `POST` | `/api/v1/tasks/{task_id}/ack` | 任务完成确认 |
| `POST` | `/api/v1/tasks/{task_id}/nack` | 任务失败上报 |
| `GET`  | `/api/v1/tasks/{task_id}` | 查询任务详情 |
| `GET`  | `/api/v1/tasks` | 任务列表（游标分页，支持 `queue` / `status` / `worker_id` / `business_id` / `task_type` / 时间范围筛选） |
| `POST` | `/api/v1/tasks/{task_id}/retry` | 手动重试单个任务 |
| `GET` | `/api/v1/tasks/{task_id}/deliveries` | 查询源任务的投递链路 |
| `GET` | `/api/v1/tasks/{task_id}/artifacts` | 查询源任务的产物引用 |
| `POST` | `/api/v1/tasks/{task_id}/deliveries/{recipient_service}/{step}/rerun` | 用已保存结果补跑一个步骤 |
| `POST` | `/api/v1/tasks/{task_id}/rerun` | 创建关联的源任务，重新执行 |

### 死信队列

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/dlq/{queue}` | 查看授权范围内的死信任务 |
| `POST` | `/api/v1/dlq/{queue}/retry` | 批量重跑死信任务 |

### 队列监控

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/queues` | 汇总授权范围内的队列实时水位统计 |
| `GET` | `/api/v1/queues/{queue}/stats` | 队列实时水位统计 |
| `GET` | `/api/v1/deliveries/stats` | 结果投递和处理统计 |
| `GET` | `/api/v1/deliveries/backlog` | 源任务、待派发和处理任务积压 |
| `GET` | `/api/v1/admin/workers` | 按服务和队列查询近期活跃 Worker |

### 身份自省与结果订阅管理

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/auth/me` | 查询当前 Bearer Token 对应服务身份、`credential_id` 与授权列表 |
| `GET` | `/api/v1/admin/subscriptions` | 列出结果订阅（管理员，支持 `business_id` / `task_type` 筛选） |
| `POST` | `/api/v1/admin/subscriptions` | 开通下游 HTTP 结果订阅（管理员） |
| `PATCH` | `/api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}` | 启用或停用结果订阅（管理员） |

### 服务身份、凭证与授权管理（管理员）

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/admin/services` | 列出服务身份及凭证/授权统计（支持 `business_id` / `administrator` / `search` 筛选） |
| `POST` | `/api/v1/admin/services` | 创建服务身份 |
| `GET` | `/api/v1/admin/services/{service_name}` | 查询服务详情（含凭证摘要与授权列表） |
| `PATCH` | `/api/v1/admin/services/{service_name}` | 更新所属业务或管理员角色（含防自锁与最后管理员保护） |
| `DELETE` | `/api/v1/admin/services/{service_name}` | 删除服务身份（校验无订阅/Cron 引用并级联清理凭证与授权） |
| `GET` | `/api/v1/admin/services/{service_name}/credentials` | 查询服务凭证摘要列表 |
| `POST` | `/api/v1/admin/services/{service_name}/credentials` | 签发或轮换凭证（仅此响应返回一次明文 Token） |
| `POST` | `/api/v1/admin/services/{service_name}/credentials/{credential_id}/revoke` | 吊销指定凭证（禁止吊销当前会话凭证） |
| `POST` | `/api/v1/admin/services/{service_name}/grants` | 添加操作授权（含作用域合法性校验） |
| `POST` | `/api/v1/admin/services/{service_name}/grants/revoke` | 撤销操作授权 |

### 队列元数据与运行控制（管理员）

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/admin/queues` | 列出已注册队列与未纳管活跃队列（含实时水位、默认参数与暂停状态） |
| `POST` | `/api/v1/admin/queues` | 新建或一键纳管队列（支持设置 `default_max_retries`、`default_lease_seconds`、`paused`） |
| `GET` | `/api/v1/admin/queues/{queue}` | 查询已注册队列详情与实时水位 |
| `PATCH` | `/api/v1/admin/queues/{queue}` | 更新队列元数据、默认参数或暂停/恢复消费状态（同步更新 Redis 缓存） |
| `DELETE` | `/api/v1/admin/queues/{queue}` | 安全删除队列（存在任务积压或配置引用时返回 409） |

### 动态任务类型配置（管理员）

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/api/v1/admin/task-types` | 列出任务类型配置（支持 `business_id` / `task_type` 筛选） |
| `GET` | `/api/v1/admin/task-types/{business_id}/{task_type}` | 查询单条任务类型配置 |
| `PUT` | `/api/v1/admin/task-types/{business_id}/{task_type}` | 动态创建或更新任务类型配置 |
| `DELETE` | `/api/v1/admin/task-types/{business_id}/{task_type}` | 删除任务类型配置（存在关联订阅时返回 409） |

### Cron 定时任务

| 方法 | 路径 | 说明 |
|------|------|------|
| `POST` | `/api/v1/cron-jobs` | 创建 Cron 规则 |
| `GET`  | `/api/v1/cron-jobs` | 列出 Cron 规则 |
| `GET`  | `/api/v1/cron-jobs/{job_id}` | 查询 Cron 规则详情 |
| `PATCH` | `/api/v1/cron-jobs/{job_id}` | 更新 Cron 规则 |
| `DELETE` | `/api/v1/cron-jobs/{job_id}` | 删除 Cron 规则 |

## 📖 使用示例

自定义类型、双订阅者和 Python SDK 的完整示例见 [文档检查示例](examples/README.md)。使用 `uv build --wheel sdk/python` 构建独立可安装的 Worker SDK。

续租和回执应携带当前领取返回的 `lease_generation`。下面的普通队列示例使用第一次领取的代次 `1`。固定租约可直接 ACK，预计耗时有波动时可在到期前续租。管理员 Worker 视图的 `last_seen_at` 使用 Unix 毫秒时间，默认窗口为 60 秒。

### 提交任务

```bash
curl -X POST http://localhost:8000/api/v1/tasks \
  -H "Authorization: Bearer $SUBMIT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "payload": {"url": "https://example.com", "depth": 2},
    "priority": 7,
    "max_retries": 5,
    "lease_seconds": 120
  }'
```

**响应**：
```json
{
  "task_id": "0193a6e0-7c0a-7000-8000-000000000001",
  "queue": "crawl",
  "status": "READY",
  "deduplicated": false
}
```

### 拉取任务（Worker 端）

```bash
curl -X POST http://localhost:8000/api/v1/tasks/pull \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "worker-node-01",
    "batch_size": 10
  }'
```

### 任务心跳续租

```bash
curl -X POST http://localhost:8000/api/v1/tasks/{task_id}/heartbeat \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "worker-node-01",
    "lease_generation": 1,
    "extend_seconds": 60
  }'
```

### 任务完成确认（ACK）

```bash
curl -X POST http://localhost:8000/api/v1/tasks/{task_id}/ack \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "worker-node-01",
    "lease_generation": 1,
    "duration_ms": 1420,
    "summary": {"total": 500, "success": 498, "failed": 2},
    "artifacts": [
      {
        "storage": "oss",
        "uri": "oss://bucket/task_result.parquet",
        "meta": {"format": "parquet", "size_bytes": 204800}
      }
    ]
  }'
```

### 任务失败上报（NACK）

```bash
curl -X POST http://localhost:8000/api/v1/tasks/{task_id}/nack \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "worker-node-01",
    "lease_generation": 1,
    "error_code": "TIMEOUT",
    "error_message": "Connection timed out after 30s",
    "retryable": true
  }'
```

**响应**：
```json
{
  "task_id": "...",
  "outcome": "RETRY",
  "retry_count": 2,
  "next_run_at_ms": 1732456789000
}
```

### 创建 Cron 定时任务

```bash
curl -X POST http://localhost:8000/api/v1/cron-jobs \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "daily-report-gen",
    "queue": "reports",
    "cron_expr": "0 2 * * *",
    "payload": {"report_type": "daily_summary"},
    "priority": 8
  }'
```

### 批量重跑死信任务

```bash
# 重跑指定队列的所有死信（默认最多 100 条）
curl -X POST http://localhost:8000/api/v1/dlq/crawl/retry -H "Authorization: Bearer $OPS_TOKEN"

# 重跑指定任务 ID
curl -X POST http://localhost:8000/api/v1/dlq/crawl/retry \
  -H "Authorization: Bearer $OPS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"task_ids": ["task-id-1", "task-id-2"], "limit": 50}'
```

### 查询队列水位

```bash
curl http://localhost:8000/api/v1/queues/crawl/stats -H "Authorization: Bearer $OPS_TOKEN"
```

**响应**：
```json
{
  "queue": "crawl",
  "ready_count": 1250,
  "running_count": 48,
  "dlq_count": 3,
  "worker_count": 12
}
```

## 并发压测

从仓库根目录运行。脚本会核对拉取与提交的任务 ID、终态、回执和队列残留。

```bash
python -m scripts.bench_local --tasks 5000 --producers 16 --workers 16
```

默认使用内存中的 FakeRedis 和 SQLite。加上 `--real` 可通过 `REDIS_URL` 和 `MYSQL_DSN` 使用真实服务。真实模式会创建独立测试队列并写入任务记录，请使用测试实例。

## ⚙️ 配置参数

所有参数通过环境变量或 `.env` 文件配置：

### 服务

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `APP_ENV` | `dev` | 运行环境 |
| `HOST` | `0.0.0.0` | 监听地址（`uvicorn` CLI 需显式传 `--host` 或 `UVICORN_HOST`） |
| `PORT` | `8000` | 监听端口（`uvicorn` CLI 需显式传 `--port` 或 `UVICORN_PORT`） |
| `EMBEDDED_SCHEDULER` | `true` | 是否内嵌调度引擎（开发模式） |
| `REQUIRE_HTTPS` | `true` | 是否强制要求 HTTPS（本地开发可设 `false`） |
| `TRUSTED_PROXY_IPS` | `[]` | 受信任反向代理 IP / CIDR 列表 |
| `LOG_LEVEL` | `INFO` | 日志级别（`DEBUG` / `INFO` / `WARNING` / `ERROR` / `CRITICAL`） |
| `LOG_FORMAT` | `text` | 日志格式（`text` 或 `json`） |
| `WEB_DIST_DIR` | `web/dist` | 前端构建产物目录（存在 `index.html` 时自动挂载于 `/` 并提供 SPA fallback） |

### Redis

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis 连接 URL |
| `REDIS_KEY_PREFIX` | `cs` | Key 前缀 |
| `DELAY_SHARD_COUNT` | `16` | 延迟队列分片数 |

### MySQL

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `MYSQL_DSN` | `mysql+asyncmy://root:...@127.0.0.1:3306/coffee_scheduler` | 数据库连接串 |
| `DB_POOL_SIZE` | `20` | 连接池大小 |
| `DB_MAX_OVERFLOW` | `20` | 溢出连接数 |

### 调度引擎

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `PUMP_INTERVAL_MS` | `50` | Delay Pump 轮询间隔 |
| `PUMP_BATCH_SIZE` | `200` | 单次搬运批量 |
| `LEASE_REAP_INTERVAL_MS` | `500` | 租约回收检查间隔 |
| `CRON_SCAN_INTERVAL_MS` | `1000` | Cron 扫描间隔 |
| `FLUSHER_BATCH_SIZE` | `500` | 刷盘批量大小 |
| `FLUSHER_FLUSH_INTERVAL_MS` | `100` | 刷盘间隔 |

### 任务策略

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `DEFAULT_MAX_RETRIES` | `3` | 默认最大重试次数 |
| `DEFAULT_LEASE_SECONDS` | `60` | 默认租约时长 |
| `RETRY_BASE_DELAY_MS` | `1000` | 重试指数退避基数 |
| `MAX_RECEIPT_BYTES` | `16384` | 回执最大字节数（16KB） |
| `TASK_HASH_TTL_SECONDS` | `300` | Redis 终态存根（Tombstone）过期时间（秒） |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | 幂等键过期时间 |
| `WORKER_HEARTBEAT_TTL_SECONDS` | `60` | Worker 心跳 TTL |
| `PARTITION_PRECREATE_DAYS` | `7` | 预创建分区天数 |
| `MAX_QUERY_SPAN_DAYS` | `7` | 查询最大跨度天数 |

## 🏭 生产部署

### 分离 Scheduler 引擎

生产环境建议将 API 网关和 Scheduler 引擎分开部署：

```bash
# API 节点（无状态，可水平扩展）
EMBEDDED_SCHEDULER=false uvicorn app.main:app --workers 4

# Scheduler 节点（独立运行，通过 Redis 锁选主）
python -m app.worker_scheduler
```

### 任务生命周期

```
提交 → PENDING → [延迟等待] → READY → [Worker 拉取] → RUNNING
                                                        │
                                              ┌─────────┼──────────┐
                                              ▼         ▼          ▼
                                          SUCCEEDED   RETRIED     DEAD
                                                    (回到 PENDING)  (进入 DLQ)
```

### 死信队列处理

任务在以下情况进入死信队列：
1. **重试耗尽**：`retry_count >= max_retries` 时，nack 或租约超时会将任务移入 DLQ
2. **Worker 显式拒绝**：nack 请求中设置 `retryable: false`

处理死信任务：
```bash
# 查看队列死信数量
GET /api/v1/queues/{queue}/stats  → dlq_count

# 批量重跑
POST /api/v1/dlq/{queue}/retry

# 重跑指定任务
POST /api/v1/tasks/{task_id}/retry
```

## 🧪 测试

```bash
# 运行全部测试
pytest -q

# 运行代码检查
ruff check app/ tests/
```

测试使用内存后端（`fakeredis` + `aiosqlite`），无需启动 Redis 或 MySQL。

## 📂 项目结构

```
coffee-scheduler/
├── app/
│   ├── api/
│   │   ├── deps.py                  # FastAPI 依赖注入 & Bearer 鉴权
│   │   └── v1/
│   │       ├── auth.py              # 身份与权限自省路由（/auth/me）
│   │       ├── tasks.py             # 任务与队列监控 API 路由
│   │       ├── deliveries.py        # 结果派发与统计路由
│   │       ├── cron_jobs.py         # Cron 规则 API 路由
│   │       ├── workers.py           # 管理员 Worker 查询路由
│   │       ├── task_types.py        # 管理员动态任务类型配置路由
│   │       ├── subscriptions.py     # 管理员结果订阅路由
│   │       ├── services.py          # 管理员服务身份、凭证与授权路由
│   │       └── queues.py            # 管理员队列元数据与运行控制路由
│   ├── core/
│   │   ├── access.py                # 服务身份、凭证摘要与操作授权
│   │   ├── config.py                # Pydantic Settings 配置
│   │   ├── db.py                    # SQLAlchemy 异步引擎 & 分区管理
│   │   ├── delivery_config.py       # 动态任务类型配置校验与持久化
│   │   ├── logging.py               # 分级结构化日志 & request_id 上下文
│   │   ├── metrics.py               # Prometheus 自定义指标
│   │   ├── redis_client.py          # Redis 客户端 & Lua 脚本加载器
│   │   ├── subscriptions.py         # 持久 HTTP 订阅管理
│   │   └── uuidv7.py                # UUIDv7 生成器
│   ├── lua/
│   │   ├── pull.lua                 # 原子拉取任务
│   │   ├── ack.lua                  # 原子确认完成 & 终态存根清理
│   │   ├── nack.lua                 # 原子失败重试/死信 & 终态存根清理
│   │   ├── heartbeat.lua            # 原子续租
│   │   ├── pump.lua                 # 延迟队列 → 就绪队列
│   │   └── reap_lease.lua           # 过期租约回收
│   ├── models/
│   │   └── tables.py                # SQLAlchemy ORM 表定义（含完整表/字段注释）
│   ├── schemas/
│   │   ├── tasks.py                 # 任务请求/响应 Schema
│   │   ├── delivery.py              # 派发追踪 Schema
│   │   └── cron_jobs.py             # Cron 规则 Schema
│   ├── services/
│   │   ├── dispatcher.py            # 核心调度逻辑
│   │   ├── delivery_dispatcher.py   # 结果派发与状态对账
│   │   ├── kafka_publisher.py       # Kafka 兼容派发器
│   │   ├── flusher.py               # 异步批量刷盘
│   │   └── scheduler_loop.py        # 调度引擎（Pump/Reaper/Cron）
│   ├── admin.py                     # 管理员 CLI（python -m app.admin）
│   ├── main.py                      # FastAPI 应用入口
│   └── worker_scheduler.py          # 独立 Scheduler 进程入口
├── sdk/python/                      # 独立可安装 Python Worker SDK
├── examples/                        # 端到端使用示例
├── tests/
│   ├── conftest.py                  # 测试 Fixtures
│   ├── test_tasks_lifecycle.py      # 任务生命周期测试
│   ├── test_retry_dlq_and_queries.py# 重试、死信、查询测试
│   ├── test_result_delivery.py      # 结果派发与隔离测试
│   ├── test_dynamic_task_types.py   # 动态任务类型配置与 CLI 测试
│   ├── test_redis_task_hash.py      # Redis Hash 精简与终态存根测试
│   ├── test_worker_access.py        # 鉴权、订阅与并发测试
│   ├── test_worker_sdk.py           # Python Worker SDK 测试
│   ├── test_logging.py              # 分级结构化日志与脱敏测试
│   ├── test_schema_comments.py      # 表/字段注释与迁移兼容性测试
│   ├── test_admin_ui_apis.py        # 后台 UI 配套查询/订阅 API 测试
│   ├── test_service_access_admin.py # 管理员服务身份、凭证与授权 API 测试
│   ├── test_queue_management.py     # 队列元数据、默认参数、暂停与安全删除测试
│   └── test_web_static_serving.py   # 前端静态托管与 SPA fallback 测试
├── web/                             # 后台管理 UI（React 19 + TS + shadcn/ui + TanStack）
├── e2e_tests/                       # 后台 UI 与前后端集成验收测试集
├── openspec/                        # OpenSpec 规范与变更文档
├── docker-compose.yml               # 开发环境 Redis + MySQL
├── pyproject.toml                   # 项目元数据 & 依赖
└── .env.example                     # 环境变量模板
```

## 📊 Redis 数据结构

| Key | 类型 | 说明 |
|-----|------|------|
| `cs:task:{task_id}` | Hash | 运行中存最小必要调度字段（省略冗余/空值/默认值）；进入 `SUCCEEDED`/`DEAD` 终态后清理 `payload`/`receipt` 等大字段，仅保留极简存根（默认 TTL 300s），完整详情回源 MySQL |
| `cs:idemp:{key}` | String | 幂等键（`SET NX EX`） |
| `cs:delay:{shard}` | ZSET | 延迟队列（score = 执行时间戳），16 片分片 |
| `cs:ready:{queue}` | ZSET | 就绪优先级队列（score = 优先级复合分值） |
| `cs:lease:{queue}` | ZSET | 执行中租约（score = 过期时间戳） |
| `cs:dlq:{queue}` | List | 死信队列 |
| `cs:queue_cfg:{queue}` | Hash | 队列运行时配置缓存（`paused`、`default_max_retries`、`default_lease_seconds`），由启动同步与写操作更新 |

## 📄 License

MIT
