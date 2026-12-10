[简体中文](01-quickstart.md) | [English](../en/01-quickstart.md)

# 01. 快速开始（5 分钟跑通第一个任务）

本章带你从零启动 Coffee Scheduler，并通过**最简普通队列（`normal`）**完成一次「提交 → 拉取 → 完成确认（ACK）」的完整闭环，最后打开内置 Web 管理后台查看结果。

---

## 1. 环境准备

- **Python** `3.12+`（推荐使用 `uv` 或 `python3 -m venv`）
- **Docker & Docker Compose**（用于一键启动 Redis 7.4 与 MySQL 8.0）
- **Node.js** `20+`（仅在需要自行构建或开发 `web/` 前端时使用；仓库通常已包含预构建静态资源或可通过 Dockerfile 构建）

---

## 2. 启动依赖服务与初始化

### 2.1 启动 Redis 与 MySQL

在仓库根目录执行：

```bash
docker compose up -d
```

默认端口映射：
- **Redis**：`127.0.0.1:6379`
- **MySQL**：`127.0.0.1:3306`（默认密码见 `docker-compose.yml`）

### 2.2 安装 Python 依赖

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 2.3 配置环境变量并迁移数据库

```bash
cp .env.example .env
# 按需修改 .env 中的 MYSQL_DSN、REDIS_URL 等
alembic upgrade head
```

---

## 3. 启动调度器服务

本地开发模式可使用 `REQUIRE_HTTPS=false` 并开启内嵌调度引擎（`EMBEDDED_SCHEDULER=true`）：

```bash
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --reload --host 127.0.0.1 --port 8000
```

验证服务是否就绪：

```bash
curl -sS http://127.0.0.1:8000/health
# 预期输出：{"status":"ok"}
```

---

## 4. 初始化服务身份与凭证

Coffee Scheduler 所有业务接口都需要 `Bearer Token`。我们先通过管理员 CLI 创建三个最简角色：

```bash
# 1. 提交方：允许向 crawl 队列提交任务
python -m app.admin create-service submitter
python -m app.admin grant submitter submit --queue crawl
python -m app.admin grant submitter task_read --queue crawl
python -m app.admin issue submitter

# 2. 消费方（Worker）：允许从 crawl 队列拉取并确认任务
python -m app.admin create-service crawler
python -m app.admin grant crawler pull --queue crawl
python -m app.admin issue crawler

# 3. 管理员：用于登录 Web 后台与全局运维
python -m app.admin create-service ops --admin
python -m app.admin issue ops
```

> [!TIP]
> `issue` 命令返回的 `token` 明文**仅在签发时显示一次**，请将其分别导出到环境变量 `SUBMIT_TOKEN`、`WORKER_TOKEN`、`OPS_TOKEN` 中。

---

## 5. 提交并消费第一个任务

下面分别展示 **HTTP/curl** 与 **Python Worker SDK** 两种方式。

### 方式 A：使用 `curl`

**1）提交任务到 `crawl` 队列：**

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/tasks \
  -H "Authorization: Bearer $SUBMIT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "payload": {"url": "https://example.com", "depth": 1},
    "priority": 7,
    "lease_seconds": 60
  }'
```

返回示例：
```json
{
  "task_id": "0193a6e0-7c0a-7000-8000-000000000001",
  "queue": "crawl",
  "status": "READY",
  "deduplicated": false,
  "business_id": null,
  "trace_id": null
}
```

**2）Worker 拉取任务：**

```bash
curl -sS -X POST http://127.0.0.1:8000/api/v1/tasks/pull \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "crawler-node-01",
    "batch_size": 1
  }'
```

响应中的 `tasks[0]` 会包含 `task_id` 和 `lease_generation`（首次拉取为 `1`）。

**3）Worker 提交 ACK 确认完成：**

```bash
curl -sS -X POST "http://127.0.0.1:8000/api/v1/tasks/$TASK_ID/ack" \
  -H "Authorization: Bearer $WORKER_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "crawl",
    "worker_id": "crawler-node-01",
    "lease_generation": 1,
    "duration_ms": 320,
    "summary": {"status_code": 200, "links": 12}
  }'
```

### 方式 B：使用 Python Worker SDK

先从仓库构建并安装独立 SDK wheel（或在开发环境中将 `sdk/python` 加入路径）：

```bash
uv build --wheel sdk/python
pip install sdk/python/dist/coffee_scheduler_worker-0.1.1-py3-none-any.whl
```

```python
import asyncio
import os
from coffee_scheduler_worker import SchedulerClient, Task, WorkerApp

BASE_URL = "http://127.0.0.1:8000"

async def main() -> None:
    async with SchedulerClient(BASE_URL, os.environ["SUBMIT_TOKEN"]) as submitter:
        res = await submitter.submit(
            queue="crawl",
            payload={"url": "https://example.com", "depth": 1},
            priority=7,
        )
        print("Submitted:", res)

    async with WorkerApp(
        base_url=BASE_URL,
        token=os.environ["WORKER_TOKEN"],
        worker_id="crawler-sdk-01",
    ) as app:
        @app.task("crawl", auto_renew=True)
        async def handle_crawl(task: Task) -> dict:
            url = task.payload["url"]
            print(f"Crawling {url} (task_id={task.task_id})")
            return {"summary": {"url": url, "status_code": 200}}

        receipt = await app.run_once("crawl")
        print("ACK receipt:", receipt)
        # 生产环境常驻运行请调用：await app.run()

asyncio.run(main())
```

> 提示：除装饰器多队列 `WorkerApp` 外，SDK 也保留单队列底层 `Worker` 类；更多用法见 [05. Python Worker SDK 与 REST API 指南](./05-sdk-and-api-guide.md)。

---

## 6. 打开 Web 管理后台

如果 `web/dist/index.html` 已构建，直接在浏览器打开：

- **管理后台**：http://127.0.0.1:8000
- **OpenAPI 文档**：http://127.0.0.1:8000/docs

使用第 4 步签发的 `OPS_TOKEN` 登录后台，即可在「任务中心」看到刚刚状态变为 `SUCCEEDED` 的任务记录与执行回执。

---

- 目录：[教程首页](./README.md)
- 下一章：[02. 核心概念与架构](./02-architecture-and-concepts.md)
