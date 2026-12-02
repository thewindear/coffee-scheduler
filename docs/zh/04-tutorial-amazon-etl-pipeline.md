[简体中文](04-tutorial-amazon-etl-pipeline.md) | [English](../en/04-tutorial-amazon-etl-pipeline.md)

# 04. 端到端实战：亚马逊商品采集与 ETL 流水线

本章以一个贴近真实生产环境的分布式数据链路为例，演示如何将 **Coffee Scheduler** 的全部高级特性串联起来：

- **业务输入**：向队列 `amz.collect.product` 提交采集任务，批量采集亚马逊商品数据。
- **采集层（`collect-amz`）**：启动 **10 个并发 Worker**（`collect-amz-w01` ～ `collect-amz-w10`）拉取任务、自动续租、上传原始快照元数据，并在 ACK 时返回 `EmitEvent("amz.product.collected", ...)` 发射事件。
- **ETL 层（`etl-amz`）**：订阅 `amz.product.collected` 事件，调度器自动将下游任务派发到 `amz.etl.product`（步骤 `clean-and-load`），由 `etl-amz` 完成价格/标题清洗并幂等写入 SQLite。

---

## 1. 全链路数据流

```mermaid
sequenceDiagram
    participant D as "amz-dispatcher (业务下发)"
    participant S as "Coffee Scheduler"
    participant C as "collect-amz x10 (采集集群)"
    participant E as "etl-amz x2 (清洗入库)"
    participant DB as "业务目标库 (SQLite / MySQL)"

    D->>S: "POST /tasks/batch (queue=amz.collect.product)"
    Note over S: "创建采集任务 → 入队 amz.collect.product"
    C->>S: "POST /tasks/pull (10 个 Worker 并发拉取)"
    S-->>C: "返回任务 + lease_generation=1"
    opt 采集耗时较长
        C->>S: "POST /tasks/{id}/heartbeat (auto_renew 自动续租)"
    end
    C->>S: "POST /tasks/{id}/ack (emit_event=amz.product.collected, summary, artifacts)"
    Note over S: "采集 SUCCEEDED → 生成 Event 并派发到 amz.etl.product"
    E->>S: "POST /tasks/pull (queue=amz.etl.product)"
    S-->>E: "返回下游任务 (含 trace_id, trigger_event_id, summary, artifacts)"
    E->>DB: "清洗价格/字段 → 按 task_id 主键幂等入库"
    E->>S: "POST /tasks/{proc_id}/ack (receipt)"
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

# 2. 采集服务（拉取 amz.collect.product 并具备 amz.product.collected 事件发射权限）
python -m app.admin create-service collect-amz --business amz
python -m app.admin grant collect-amz pull --business amz --queue amz.collect.product
python -m app.admin grant collect-amz event_emit --business amz --event-type amz.product.collected
python -m app.admin issue collect-amz

# 3. ETL 清洗服务（下游订阅会自动授予其对 amz.etl.product 的 pull 权限）
python -m app.admin create-service etl-amz --business amz
python -m app.admin grant etl-amz task_read --business amz
python -m app.admin issue etl-amz
```

将签发的 Token 分别保存为 `AMZ_OPS_TOKEN`、`AMZ_DISPATCHER_TOKEN`、`COLLECT_AMZ_TOKEN`、`ETL_AMZ_TOKEN`。

### 2.2 注册队列、事件类型与结果订阅

无需重启任何进程，直接通过 Admin API（或 CLI）动态配置：

```bash
# 注册采集队列与 ETL 队列（设置默认重试 2 次、默认租约 30 秒）
curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.collect.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/queues \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"queue":"amz.etl.product","business_id":"amz","default_max_retries":2,"default_lease_seconds":30}'

# 注册事件类型 amz.product.collected（事件类型不绑定队列）
curl -sS -X PUT http://127.0.0.1:8000/api/v1/admin/event-types/amz/amz.product.collected \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"enabled":true}'

# 开通下游 ETL 订阅：收到 amz.product.collected 事件后自动派发到 amz.etl.product
curl -sS -X POST http://127.0.0.1:8000/api/v1/admin/subscriptions \
  -H "Authorization: Bearer $AMZ_OPS_TOKEN" -H "Content-Type: application/json" \
  -d '{"business_id":"amz","event_type":"amz.product.collected","recipient_service":"etl-amz","step":"clean-and-load","queue":"amz.etl.product"}'
```

---

## 3. 第二步：批量下发与 10 个采集 Worker 并发消费

使用 `POST /api/v1/tasks/batch` 向 `amz.collect.product` 一次下发 30 条采集任务，采集 Worker 在完成时返回 `EmitEvent`：

```python
# collect_amz_cluster.py (核心片段)
import asyncio, os, random
from coffee_scheduler_worker import EmitEvent, SchedulerClient, Task, Worker

def make_collect_handler(worker_id: str):
    async def handle_collect(task: Task) -> EmitEvent:
        asin = task.payload["asin"]
        # 模拟采集耗时（慢任务可触发 Worker auto_renew 自动心跳续租）
        await asyncio.sleep(3.2 if task.payload.get("simulate_slow") else random.uniform(0.15, 0.35))
        return EmitEvent(
            "amz.product.collected",
            summary={
                "asin": asin,
                "title": f"  Amazon Product {asin}  ",
                "raw_price": "$37.99",
                "rating": 4.6,
                "worker_id": worker_id,
            },
            artifacts=[
                {"storage": "oss", "uri": f"oss://amz-raw/{asin}.json", "meta": {"format": "json"}}
            ],
        )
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

## 4. 第三步：ETL 服务消费事件数据、清洗并幂等入库

当 `collect-amz` 提交 ACK 并发射 `amz.product.collected` 事件后，调度器会把 `summary`、`artifacts`、`trace_id`、`trigger_event_id` 封装进下游任务并投递至 `amz.etl.product`。

ETL 消费者以 **`task.task_id` 作为业务表主键**（`ON CONFLICT(task_id) DO NOTHING`），保证即使发生网络抖动或进程重启也不会重复入库：

```python
import sqlite3
from pathlib import Path
from coffee_scheduler_worker import Task

def clean_and_load_etl(db_path: Path, task: Task) -> dict:
    summary = task.payload.get("summary") or {}
    artifacts = task.artifacts or task.payload.get("artifacts") or []
    cleaned_price = float(str(summary["raw_price"]).replace("$", "").replace(",", "").strip())
    title = str(summary["title"]).strip()

    with sqlite3.connect(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO amz_products (
                task_id, trace_id, trigger_event_id, asin, title, price_usd, artifact_uri
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_id) DO NOTHING
            """,
            (
                task.task_id,
                task.trace_id,
                task.trigger_event_id,
                summary["asin"],
                title,
                cleaned_price,
                artifacts[0]["uri"] if artifacts else "",
            ),
        )
        conn.commit()
    return {"inserted": cur.rowcount == 1, "asin": summary["asin"], "price_usd": cleaned_price}
```

---

## 5. 第四步：链路追踪、异常恢复与补跑

1. **查看派发链路、产物与多跳 Trace**：
   - `GET /api/v1/events/{event_id}/deliveries`：可看到 `etl-amz / clean-and-load` 的派发状态（`DISPATCHED`）与下游任务状态（`SUCCEEDED`）。
   - `GET /api/v1/events/{event_id}/artifacts`：查看采集上传的 OSS 文件引用。
   - `GET /api/v1/traces/{trace_id}`：查看同一条 `trace_id` 下的完整事件与任务血缘。
2. **队列暂停与恢复**：
   - 发现目标站点风控或维护时，执行 `PATCH /api/v1/admin/queues/amz.collect.product` `{"paused": true}`，所有采集 Worker 的 `pull` 会立即返回空列表而不丢任务；恢复时设 `{"paused": false}`。
3. **租约超时与防脑裂（`409`）**：
   - 若某采集 Worker 崩溃未 ACK，Lease Reaper 会在租约到期后自动回收重投；其他 Worker 拉取后 `lease_generation` 递增，旧 Worker 再用旧代次 ACK 会收到 `409 Conflict`。
4. **失败重试与死信（DLQ）**：
   - 临时限流（`503`）可 NACK `retryable=true` 走指数退避重试；商品下架（`404`）可 NACK `retryable=false` 直接进 `DEAD` 写入 DLQ，后续支持单任务 `/retry` 或 `/dlq/amz.collect.product/retry` 批量重跑。
5. **单步精准补跑**：
   - **只补跑 ETL（不重新采集）**：`POST /api/v1/events/{event_id}/deliveries/etl-amz/clean-and-load/rerun`，直接复用已存事件摘要与产物生成新的下游任务。

---

## 6. 更多示例

仓库在 [examples/feed_pipeline.py](../../examples/feed_pipeline.py)（说明见 [examples/README.md](../../examples/README.md)）提供了完整的“自驱批量上报 `feed.raw` → 并行 ETL（ACK 再发射 `feed.cleaned`）与质检 → 入库”多层流水线示例。

---

- 上一章：[03. 服务接入、凭证与权限模型](./03-auth-and-rbac.md)
- 下一章：[05. Python Worker SDK 与 REST API 指南](./05-sdk-and-api-guide.md)
