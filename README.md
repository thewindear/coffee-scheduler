简体中文 | [English](README.en.md)

# ☕ Coffee Scheduler

高吞吐、Pull 模式的 Python 异步任务调度器。基于 **Redis**（Lua 原子热路径调度）+ **MySQL**（按天分区持久化流水），适用于分布式爬虫调度、异步 ETL 工作流与定时任务等场景。

---

## ✨ 核心特性

| 特性 | 说明 |
|---|---|
| **Pull 模式** | Worker 主动拉取任务，天然负载均衡，无需向业务方推送 Webhook |
| **优先级 & 延迟队列** | 支持 `0–9` 级优先级（同级 FIFO），支持 `delay_seconds` 与 `run_at_ms` 精确定时 |
| **租约、心跳 & 防脑裂** | 每次领取签发递增 `lease_generation`，支持 `auto_renew` 续租，过期自动回收且拦截旧代次提交（`409`） |
| **自动重试 & 死信队列** | 指数退避重试，超限或显式拒绝进入 `DEAD` 死信队列（DLQ），支持单条与批量重跑 |
| **队列任务保留与自动清理** | 全局默认保留 3 天（`0` 为永不过期），支持队列级覆盖与 `expire`（标记 `EXPIRED`）/ `delete`（物理删除）策略，原子跳过执行中（`RUNNING`）任务 |
| **多级结果派发（Task + Event）** | 支持自驱上报事件（`POST /api/v1/events`）与 Worker ACK 顺带发射事件（`emit_event`），支持 Pull 队列与 Kafka 共享 Topic 双交付模式、事件类型级分区配置与在线扩容、派发 `partition`/`offset` 追踪及单步定向补跑 |
| **多租户细粒度 RBAC** | 基于服务身份、可轮换凭证与作用域授权（`business_id` / `queue` / `event_type`） |
| **动态配置无需重启** | 队列参数、暂停/恢复消费、事件类型配置与下游订阅均可热更新 |
| **内置 Web 管理后台** | `web/` 提供 React 19 + TS 管理台，单容器 `/` 托管，支持中英双语、时区与主题切换 |
| **Python Worker SDK** | 独立 `coffee_scheduler_worker` 包，支持装饰器多队列 `WorkerApp` + `TaskRouter`、单队列 `Worker` 与零本地配置 `KafkaEventConsumer` |
| **可观测性** | 内置 `/metrics` Prometheus 指标与 `X-Request-ID` 结构化脱敏日志 |

---

## 🏗️ 架构概览

```mermaid
flowchart LR
    P["业务生产端 / Cron"] -->|"POST /api/v1/tasks"| API["FastAPI 无状态网关"]
    W["Worker 集群（Pull / Heartbeat / ACK / NACK）"] <-->|"Bearer Token"| API
    API <-->|"Lua 原子脚本"| R["Redis（Delay / Ready / Lease / DLQ）"]
    API <-->|"同步 / 异步刷盘"| M["MySQL（按天 RANGE 分区）"]
    S["Scheduler Engine（Pump / Reaper / Retention / Cron / Flusher / Delivery）"] <--> R
    S --> M
```

---

## 🚀 3 分钟快速开始

```bash
# 1. 启动 Redis 7.4 与 MySQL 8.0
docker compose up -d

# 2. 安装依赖并执行数据库迁移
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env && alembic upgrade head

# 3. 启动服务（本地开发关闭 HTTPS 校验）
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --reload --host 127.0.0.1 --port 8000
```

启动后可访问：
- **Web 管理后台**：http://127.0.0.1:8000
- **API 文档（Swagger）**：http://127.0.0.1:8000/docs
- **健康检查**：http://127.0.0.1:8000/health

---

## 📚 完整教程文档（中 / 英双语）

完整的使用指南与生产最佳实践已整理至 [中文文档中心](docs/zh/README.md)（English: [Documentation Hub](docs/en/README.md)）：

| 章节 | 中文教程 | English Guide |
|---|---|---|
| **01. 快速开始** | [01-quickstart.md](docs/zh/01-quickstart.md) | [01-quickstart.md](docs/en/01-quickstart.md) |
| **02. 核心概念与架构** | [02-architecture-and-concepts.md](docs/zh/02-architecture-and-concepts.md) | [02-architecture-and-concepts.md](docs/en/02-architecture-and-concepts.md) |
| **03. 服务接入、凭证与权限模型** | [03-auth-and-rbac.md](docs/zh/03-auth-and-rbac.md) | [03-auth-and-rbac.md](docs/en/03-auth-and-rbac.md) |
| **04. 实战：亚马逊商品采集（10 Worker）+ ETL 清洗入库** | [04-tutorial-amazon-etl-pipeline.md](docs/zh/04-tutorial-amazon-etl-pipeline.md) | [04-tutorial-amazon-etl-pipeline.md](docs/en/04-tutorial-amazon-etl-pipeline.md) |
| **05. Python Worker SDK 与 REST API 指南** | [05-sdk-and-api-guide.md](docs/zh/05-sdk-and-api-guide.md) | [05-sdk-and-api-guide.md](docs/en/05-sdk-and-api-guide.md) |
| **06. Web 管理后台指南** | [06-web-admin-ui.md](docs/zh/06-web-admin-ui.md) | [06-web-admin-ui.md](docs/en/06-web-admin-ui.md) |
| **07. 生产部署与运维排障** | [07-deployment-and-operations.md](docs/zh/07-deployment-and-operations.md) | [07-deployment-and-operations.md](docs/en/07-deployment-and-operations.md) |

其他资源：
- 多层自驱采集与 ETL 示例：[examples/feed_pipeline.py](examples/feed_pipeline.py)（说明：[examples/README.md](examples/README.md)）
- 装饰器多队列 Worker 示例：[examples/worker_app.py](examples/worker_app.py)
- 零本地配置 Kafka 事件消费示例：[examples/kafka_event_consumer.py](examples/kafka_event_consumer.py)
- Python Worker SDK 完整文档：[sdk/python/README.md](sdk/python/README.md)
- 云托管 Kafka 说明：若云平台禁用 Admin API 自动建 Topic / 扩分区，请设置 `KAFKA_AUTO_CREATE_TOPICS=false`；系统将跳过写操作并保留只读校验，管理台会在事件类型抽屉与新建订阅弹窗中用红字提示需预创建的 Topic 名称与分区数。
- 并发压测脚本：[scripts/bench_local.py](scripts/bench_local.py)
- 全功能端到端实测脚本：[scripts/test_amz_full_flow.py](scripts/test_amz_full_flow.py)

---

## 🧪 测试与代码检查

```bash
# 运行全部单元测试（使用 fakeredis + aiosqlite，无需外部依赖）
pytest -q

# 代码规范检查
ruff check app/ tests/
```

---

## 📂 项目结构

```text
coffee-scheduler/
├── app/                # FastAPI 网关、Lua 脚本、调度引擎、CLI (app.admin)
├── sdk/python/         # 独立可安装 Python Worker SDK (coffee_scheduler_worker)
├── web/                # React 19 + TypeScript 后台管理 UI
├── docs/               # 中/英双语完整教程文档 (docs/zh/, docs/en/)
├── examples/           # 多订阅端到端示例
├── scripts/            # 压测脚本与全功能验证脚本
├── tests/              # 单元测试与 API 集成测试
├── e2e_tests/          # 前后端集成验收测试
└── alembic/            # MySQL 数据库迁移脚本
```

## 📄 License

MIT
