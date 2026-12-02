[简体中文](04-tutorial-amazon-etl-pipeline.md) | [English](../en/04-tutorial-amazon-etl-pipeline.md)

# 04. 端到端实战：亚马逊商品采集与 ETL 流水线

本章以一个贴近真实生产环境的分布式数据链路为例，演示如何将 **Coffee Scheduler** 的全部高级特性串联起来：

- **业务输入**：下发队列 `amz.collect.product`（任务类型 `amz.collect.product`），批量采集亚马逊商品数据。
- **采集层（`collect-amz`）**：启动 **10 个并发 Worker**（`collect-amz-w01` ～ `collect-amz-w10`）拉取任务、自动续租、上传原始快照元数据并提交 ACK。
- **ETL 层（`etl-amz`）**：订阅 `amz.collect.product` 的完成结果，调度器自动将下游 `processing` 任务派发到 `amz.etl.product`（步骤 `clean-and-load`），由 `etl-amz` 完成价格/标题清洗并幂等写入 SQLite。

---

## 1. 全链路数据流

```mermaid
sequenceDiagram
    participant D as "amz-dispatcher (业务下发)"
    participant S as "Coffee Scheduler"
    participant C as "collect-amz x10 (采集集群)"
    participant E as "etl-amz x2 (清洗入库)"
    participant DB as "业务目标库 (SQLite / MySQL)"

    D->>S: "POST /tasks/batch (task_type=amz.collect.product)"
    Note over S: "创建 source 任务 → 入队 amz.collect.product"
    C->>S: "POST /tasks/pull (10 个 Worker 并发拉取)"
    S-->>C: "返回任务 + lease_generation=1"
    opt 采集耗时较长
        C->>S: "POST /tasks/{id}/heartbeat (auto_renew 自动续租)"
    end
    C->>S: "POST /tasks/{id}/ack (summary + OSS artifacts)"
    Note over S: "源任务 SUCCEEDED → 自动派发 processing 到 amz.etl.product"
    E->>S: "POST /tasks/pull (queue=amz.etl.product)"
    S-->>E: "返回 processing 任务 (含 source_task_id, completion_id, summary, artifacts)"
    E->>DB: "清洗价格/字段 → 按 task_id 主键幂等入库"
    E->>S: "POST /tasks/{proc_id}/ack (processing_result)"
```

---

## 2. 第一步：初始化服务、权限、队列与订阅

### 2.1 创建服务并授予最小权限

```bash
# 管理员
python -m app.admin create-service amz-ops-admin --admin
python -m app.admin issue amz-ops-admin

# 1. 业务下发与排查服务
python -m app.admin create-service amz-dispatcher --business amz
python -m app.admin grant amz-dispatcher submit --business amz
python -m app.admin grant amz-dispatcher task_read --business amz
python -m app.admin grant amz-dispatcher task_retry --business amz
python -m app.admin grant amz-dispatcher task_rerun --business amz
python -m app.admin grant amz-dispatcher cron_read --business amz
python -m app.admin grant amz-dispatcher cron_manage --business amz
python -m app.admin grant amz-dispatcher monitor --business amz
python -m app.admin issue amz-dispatcher

# 2. 采集服务（仅允许拉取 amz.collect.product）
python -m app.admin create-service collect-amz --business amz
python -m app.admin grant collect-amz pull --business amz --queue amz.collect.product
python -m app.admin issue collect-amz

# 3. ETL 清洗服务（下游订阅会自动授予其对 amz.etl.product 的 pull 权限）
python -m app.admin create-service etl-amz --business amz
python -m app.admin grant etl-amz task_read --business amz
python -m app.admin issue etl-amz
```

将签发的 Token 分别保存为 `AMZ_OPS_TOKEN`、`AMZ_DISPATCHER_TOKEN`、`COLLECT_AMZ_TOKEN`、`ETL_AMZ_TOKEN`。

### 2.2 注册队列、动态任务类型与结果订阅

无需重启任何进程，直接通过 Admin API（或 CLI）动态配置：

```bash
# 注册采集队列与 ETL 队列（设置默认重试 2 次、默认租约 30 秒）
curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.collect.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.etl.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

# 绑定任务类型 amz.collect.product -> 队列 amz.collect.product，开启结果派发
curl -sS -X PUT http://127.0.0.1:8000/api/v1/admin/task-types/amz/amz.collect.product \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.collect.product","delivery_enabled":true}'

# 开通下游 ETL 订阅：采集 ACK 后自动派发到 amz.etl.product
curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/subscriptions \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"business_id":"amz","task_type":"amz.collect.product","recipient_service":"etl-amz","step":"clean-and-load","queue":"amz.etl.product"}'
```

---

## 3. 第二步：批量下发与 10 个采集 Worker 并发消费

使用 `POST /api/v1/tasks/batch` 一次下发 30 条采集任务（注意传 `task_type` 而非 `queue`，系统会自动路由并创建 `source` 任务）：

```python
# collect_amz_cluster.py (核心片段)
import asyncio, os, random
from coffee_scheduler_worker import SchedulerClient, Task, Worker

def make_collect_handler(worker_id: str):
    async def handle_collect(task: Task) -> dict:
        asin = task.payload["asin"]
        # 模拟采集耗时（慢任务可触发 Worker auto_renew 自动心跳续租）
        await asyncio.sleep(3.2 if task.payload.get("simulate_slow") else random.uniform(0.15, 0.35))
        return {
            "summary": {
                "asin": asin,
                "title": f"  Amazon Product {asin}  ",
                "raw_price": "$37.99",
                "rating": 4.6,
                "worker_id": worker_id,
            },
            "artifacts": [
                {"storage": "oss", "uri": f"oss://amz-raw/{asin}.json", "meta": {"format": "json"}}
            ],
        }
    return handle_collect

async def run_10_collectors():
    async with SchedulerClient("http://127.0.0.1:8000", os.environ["COLLECT_AMZ_TOKEN"]) as client:
        workers = [
            Worker(
                client,
                queue="amz.collect.product",
                worker_id=f"collect-amz-w{i:02d}",
                capacity=1,
                poll_interval=0.1,
                auto_renew=True,
                extend_seconds=10,
            )
            for i in range(1, 11)
        ]
        await asyncio.gather(*(w.run(make_collect_handler(w.worker_id)) for w in workers))
```

---

## 4. 第三步：ETL 服务消费 ACK 数据、清洗并幂等入库

当 `collect-amz` 提交 ACK 后，调度器会把 `summary`、`artifacts`、`source_task_id`、`completion_id` 封装进 `processing` 任务的 `payload` 中并投递至 `amz.etl.product`。

ETL 消费者以 **`task.task_id` 作为业务表主键**（`ON CONFLICT(task_id) DO NOTHING`），保证即使发生网络抖动或进程重启也不会重复入库：

```python
import sqlite3
from pathlib import Path
from coffee_scheduler_worker import Task

def clean_and_load_etl(db_path: Path, task: Task) -> dict:
    summary = task.payload.get("summary") or {}
    artifacts = task.payload.get("artifacts") or []
    cleaned_price = float(str(summary["raw_price"]).replace("$", "").replace(",", "").strip())
    title = str(summary["title"]).strip()

    with sqlite3.connect(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO amz_products (
                task_id, source_task_id, completion_id, asin, title, price_usd, artifact_uri
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_id) DO NOTHING
            """,
            (
                task.task_id,
                task.source_task_id,
                task.completion_id,
                summary["asin"],
                title,
                cleaned_price,
                artifacts[0]["uri"] if artifacts else "",
            ),
        )
        conn.commit()
    return {"processing_result": {"inserted": cur.rowcount == 1, "asin": summary["asin"], "price_usd": cleaned_price}}
```

---

## 5. 第四步：链路追踪、异常恢复与补跑

1. **查看派发链路与产物**：
   - `GET /api/v1/tasks/{source_task_id}/deliveries`：可看到 `etl-amz / clean-and-load` 的派发状态（`DISPATCHED`）、下游 `processing_status`（`SUCCEEDED`）以及 `processing_task.processing_result`。
   - `GET /api/v1/tasks/{source_task_id}/artifacts`：查看采集上传的 OSS 文件引用。
2. **队列暂停与恢复**：
   - 发现目标站点风控或维护时，执行 `PATCH /api/v1/admin/queues/amz.collect.product` `{"paused": true}`，所有采集 Worker 的 `pull` 会立即返回空列表而不丢任务；恢复时设 `{"paused": false}`。
3. **租约超时与防脑裂（`409`）**：
   - 若某采集 Worker 崩溃未 ACK，Lease Reaper 会在租约到期后自动回收重投；其他 Worker 拉取后 `lease_generation` 递增，旧 Worker 再用旧代次 ACK 会收到 `409 Conflict`。
4. **失败重试与死信（DLQ）**：
   - 临时限流（`503`）可 NACK `retryable=true` 走指数退避重试；商品下架（`404`）可 NACK `retryable=false` 直接进 `DEAD` 写入 DLQ，后续支持单任务 `/retry` 或 `/dlq/amz.collect.product/retry` 批量重跑。
5. **两级精准补跑**：
   - **只补跑 ETL（不重新采集）**：`POST /api/v1/tasks/{source_task_id}/deliveries/etl-amz/clean-and-load/rerun`，直接复用历史采集摘要与产物生成新的 `processing` 任务。
   - **整条源任务重跑**：`POST /api/v1/tasks/{source_task_id}/rerun`，创建一个关联 `rerun_of_task_id` 的新采集源任务。

---

## 6. 一键运行仓库自带的全功能实测脚本

仓库已内置涵盖上述全部流程的自动化实测脚本 [scripts/test_amz_full_flow.py](../../scripts/test_amz_full_flow.py)：

```bash
# 先启动服务（若未启动）
REQUIRE_HTTPS=false uvicorn app.main:app --no-proxy-headers --host 127.0.0.1 --port 8000

# 在另一个终端一键运行 7 大阶段全功能验证
python scripts/test_amz_full_flow.py --url http://127.0.0.1:8000
```

脚本会自动完成权限隔离、10 Worker 并发采集、SQLite ETL 清洗入库、租约回收、死信重跑、Cron CRUD 与 MySQL 游标分页等全套校验。

---

- 上一章：[03. 服务接入、凭证与权限模型](./03-auth-and-rbac.md)
- 下一章：[05. Python Worker SDK 与 REST API 指南](./05-sdk-and-api-guide.md)
