[简体中文](05-sdk-and-api-guide.md) | [English](../en/05-sdk-and-api-guide.md)

# 05. Python Worker SDK 与 REST API 指南

本章介绍独立 Python Worker SDK（`coffee_scheduler_worker`）的核心组件与生产最佳实践，并提供按资源分组的 REST API 速查表。

---

## 1. 安装 Python Worker SDK

SDK 位于仓库 `sdk/python/` 目录，零外部业务耦合，仅依赖 `httpx`：

```bash
# 构建独立 wheel 包
uv build --wheel sdk/python

# 在你的业务服务环境中安装
pip install sdk/python/dist/coffee_scheduler_worker-0.1.1-py3-none-any.whl
```

---

## 2. `SchedulerClient` 核心方法

`SchedulerClient(base_url, token, *, timeout=10)` 封装了常用异步 HTTP 调用：

| 方法 | 说明 |
|---|---|
| `await client.submit_task(**fields)` | 向指定 `queue` 提交单个任务（兼容别名 `submit(...)`） |
| `await client.submit_tasks_batch(tasks)` | 批量提交任务（最多 500 条） |
| `await client.emit_event(event_type, summary=..., artifacts=..., ...)` | 自驱上报单条业务事件（`POST /api/v1/events`） |
| `await client.emit_events_batch(events)` | 单事务批量上报事件（最多 500 条） |
| `await client.pull(queue, worker_id, batch_size=1)` | 拉取任务，返回 `list[Task]`（含 `trace_id`、`trigger_event_id`、`depth`、`step`、`artifacts`） |
| `await client.heartbeat(task, worker_id, extend_seconds=None)` | 续租并更新 `lease_expire_at_ms` |
| `await client.ack(task, worker_id, receipt=..., emit_event=..., duration_ms=..., attempts=3)` | 提交完成回执（并可选顺带发射下游事件），内置瞬时网络/5xx 自动重试 |
| `await client.nack(task, worker_id, error_code=..., error_message=..., retryable=True)` | 上报任务失败 |
| `await client.get_event(event_id)` / `await client.get_event_deliveries(event_id)` | 查询事件详情与下游派发记录 |
| `await client.get_trace(trace_id)` | 查询同 `trace_id` 下的多跳事件与任务血缘 |
| `await client.rerun_delivery(event_id, recipient_service, step, idempotency_key=...)` | 复用已保存事件结果补跑下游单步 |
| `await client.get_kafka_config(version=...)` | 拉取当前服务的 Kafka 连接配置与订阅清单（304 返回 `None`） |
| `await client.report_kafka_receipts_batch(receipts)` | 批量上报 Kafka 事件消费回执（`CONSUMED` / `FAILED`） |

---

## 3. `WorkerApp` / `TaskRouter` 与 `Worker` 运行器

### 选型建议
- **多队列或模块化业务服务（推荐）**：使用 `WorkerApp` + `TaskRouter`（装饰器 `@app.task` / `@router.task`），单进程托管多个队列并发消费、三层参数继承与优雅停机。
- **底层单队列嵌入**：直接使用 `Worker(client, queue, worker_id, ...)`。

```python
from coffee_scheduler_worker import EmitEvent, Task, TaskRouter, WorkerApp

router = TaskRouter(auto_renew=True, execution_timeout=30)

@router.task("amz.collect.product", capacity=4)
async def collect_product(task: Task) -> EmitEvent:
    return EmitEvent("amz.product.collected", summary={"asin": task.payload["asin"]})

app = WorkerApp(
    base_url="http://127.0.0.1:8000",
    token="<service-token>",
    worker_id="collect-amz-w01",  # 可选，默认 "<hostname>-<pid>"
)
app.include_router(router)

# asyncio.run(app.run())
```

> 说明：`capacity` 表示该队列在单线程 `asyncio` 事件循环内的最大并发协程槽位数（非多线程/多进程）；Handler 必须为 `async def`。完整示例见 [examples/worker_app.py](../../examples/worker_app.py)。

| 能力 / 方法 | 说明 |
|---|---|
| `WorkerApp(client=\|base_url=, token=, ...)` | 支持注入已有 `SchedulerClient`，或传 `base_url` + `token` 自动托管并在退出时 `aclose()`；`worker_id` 默认 `f"{socket.gethostname()}-{os.getpid()}"` |
| 三层参数继承 | `@task(...)` / `@on_event(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` 默认值，显式传入 `None`（如 `execution_timeout=None`）可覆盖上层默认值 |
| `@app.task` / `@router.task` / `include_router` | 原样返回原函数便于直接单测；同步函数抛 `TypeError`，重复队列或事件键（含路由聚合冲突）原子抛 `ValueError` |
| `@app.on_event(event_type, *, business_id=None, step=None, ...)` | 无需硬编码订阅生成的目标队列名；启动前按需调用 `resolve_event_subscriptions()` 向 `/api/v1/sdk/queue-subscriptions` 解析目标队列（纯 `@app.task` 零额外请求）。零匹配时默认 `auto_subscribe=True` 会自动调用 `POST /api/v1/sdk/queue-subscriptions/ensure` 幂等开通默认 Redis 队列订阅（多服务各自独立队列扇出，同服务多副本共享队列负载均衡；已配置 Kafka/Webhook 时返回 `409` 并转清晰 `RuntimeError`）；传 `auto_subscribe=False` 则保持零匹配直接抛 `RuntimeError`。多匹配抛 `RuntimeError`，队列冲突抛 `ValueError`，停用订阅记录告警并继续排空历史任务 |
| `await app.run(install_signal_handlers=True, shutdown_timeout=30.0)` | 默认监听 `SIGINT`/`SIGTERM`，停机时停止新拉取并等待在途任务完成（超时取消）；任一队列遇到非瞬时错误（如 `401`/`403`）时 Fail-fast 停止其余队列并抛异常 |
| `app.stop()` / `await app.run_once(queue)` / `await app.run_once_event(...)` | 触发优雅停机；或单次拉取并执行指定队列/事件处理器 1 条任务（未注册抛 `KeyError`） |

`Worker` 自动管理并发槽位、租约看门狗、自动续租与异常转 NACK：

```python
worker = Worker(
    client,
    queue="amz.collect.product",
    worker_id="collect-amz-w01",
    capacity=4,              # 最大并发槽位数，仅在有空闲槽位时拉取
    poll_interval=0.2,       # 空队列轮询间隔（秒）
    auto_renew=True,         # 在剩余租约 1/3 处自动调用 heartbeat
    extend_seconds=30,       # 每次续租延长的秒数
    execution_timeout=120,   # 单任务硬超时（秒），支持传入 callable(task) -> float
)
```

### 生产环境建议
1. **业务异常区分是否可重试**：在 Handler 中抛出 `JobError("RATE_LIMITED", "429", retryable=True)` 或 `JobError("INVALID_ASIN", "404", retryable=False)`，SDK 会自动将其转为对应参数的 NACK。
2. **回执瘦身（16KB 上限）**：`MAX_RECEIPT_BYTES` 默认为 `16384`（16KB），超出将返回 `413`。请将大文件（HTML、Parquet、JSON 快照）写入 OSS/S3 后，在 `artifacts` 中仅传递 URI 与元数据，在 `summary` 中仅传结构化摘要。
3. **下游业务库幂等写入**：对于订阅派发的下游任务，务必以 `task.task_id`（或 `task.trigger_event_id + task.step`）做数据库唯一键幂等，写入提交后再让 `Worker` 执行 ACK；中间层 Handler 可返回 `EmitEvent(...)` 在同一 ACK 事务内发射下一跳事件。
4. **租约丢失自动取消**：当心跳返回 `403` / `404` / `409` 时，`Worker` 会立即取消当前 Handler 协程并放弃提交回执，避免脑裂。

---

## 3.5 `KafkaEventConsumer`（零本地配置 Kafka 消费）

当事件订阅使用 `delivery_mode="kafka"` 时，可安装可选依赖：

```bash
pip install "coffee-scheduler-worker[kafka]"
```

业务消费端仅需 `SCHEDULER_URL` 与 `SCHEDULER_TOKEN`，`KafkaEventConsumer` 会自动拉取平台加密托管的 Kafka 连接凭证与订阅列表，定时轮询 `config_version` 热更新，过滤定向 `rerun` / `shared` Header，支持 `await ctx.emit_event(...)` 发射下游事件，并将消费回执异步微批上报给调度器。

### 并发消费模式

`KafkaEventConsumer` 支持两个互斥参数来控制多分区并发消费：

- `concurrency_mode: Literal["per_partition", "multi_consumer", "serial"] = "per_partition"`
- `consumer_instances: int = 1`（仅 `concurrency_mode="multi_consumer"` 时允许 `> 1`）

| 模式 | 行为说明 |
|---|---|
| `"per_partition"`（默认） | 每条订阅使用 1 个 `AIOKafkaConsumer`，通过 `getmany()` 跨分区并发执行、同分区内严格按 offset 串行保序，并按 `{TopicPartition: OffsetAndMetadata(offset + 1, "")}` 精确提交 |
| `"multi_consumer"` | 在单进程内为每条订阅启动 `consumer_instances` 个同 `group_id` 的独立 `AIOKafkaConsumer` 实例，由 Kafka 分配分区 |
| `"serial"` | 保持单 Consumer、单协程 `getone()` 逐条顺序消费 |

```python
consumer = KafkaEventConsumer(
    base_url="http://127.0.0.1:8000",
    token="<service-token>",
    concurrency_mode="per_partition",
    consumer_instances=1,
)
```

完整可运行示例见 [examples/kafka_event_consumer.py](../../examples/kafka_event_consumer.py)。

---

## 4. REST API 速查

### 任务管理
| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/api/v1/tasks` | 提交单个任务 |
| `POST` | `/api/v1/tasks/batch` | 批量提交（最多 500 条） |
| `POST` | `/api/v1/tasks/pull` | Worker 拉取任务 |
| `POST` | `/api/v1/tasks/{task_id}/heartbeat` | Worker 心跳续租 |
| `POST` | `/api/v1/tasks/{task_id}/ack` | 任务完成确认 |
| `POST` | `/api/v1/tasks/{task_id}/nack` | 任务失败上报 |
| `GET` | `/api/v1/tasks` | 游标分页查询任务列表 |
| `GET` | `/api/v1/tasks/{task_id}` | 查询任务详情与回执 |
| `POST` | `/api/v1/tasks/{task_id}/retry` | 手动重试单个任务 |

### 事件、派发与链路追踪
| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/api/v1/events` | 自驱上报单条事件（支持 `idempotency_key` 幂等） |
| `POST` | `/api/v1/events/batch` | 单事务批量上报事件（最多 500 条） |
| `GET` | `/api/v1/events` | 游标分页查询事件列表 |
| `GET` | `/api/v1/events/{event_id}` | 查询事件详情 |
| `GET` | `/api/v1/events/{event_id}/deliveries` | 查询事件的下游派发链路（Kafka 模式含 `kafka_partition`、`kafka_offset`） |
| `GET` | `/api/v1/events/{event_id}/artifacts` | 查询事件的产物引用 |
| `POST` | `/api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` | 用已保存事件结果补跑下游单步 |
| `POST` | `/api/v1/events/kafka-receipts/batch` | SDK 批量上报 Kafka 消费回执 |
| `GET` | `/api/v1/sdk/kafka-config` | SDK 拉取服务级 Kafka 连接参数与启用订阅 |
| `GET` | `/api/v1/sdk/queue-subscriptions` | SDK 拉取当前服务的 Queue 模式事件订阅（含 `enabled`，支持 `version` / `304`） |
| `POST` | `/api/v1/sdk/queue-subscriptions/ensure` | SDK 为已启用的 `EventType` 幂等获取或自动开通默认 Redis 队列订阅与 `pull` 授权（已配置 Kafka/Webhook 时返回 `409`） |
| `GET` | `/api/v1/traces/{trace_id}` | 查询同 `trace_id` 的多跳事件与任务血缘（含 `kafka_partition`、`kafka_offset`） |
| `GET` | `/api/v1/deliveries/stats` | 结果投递与处理统计 |
| `GET` | `/api/v1/deliveries/backlog` | 待派发与下游处理任务积压 |

### 死信、监控与 Cron
| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/dlq/{queue}` | 查看队列死信 |
| `POST` | `/api/v1/dlq/{queue}/retry` | 按选中 ID 或前 N 条（上限 500）批量重跑死信 |
| `POST` | `/api/v1/dlq/{queue}/retry-all` | 快照式分批重试单队列全部可见死信（`seen_ids` 去重防死循环，返回 `{queue, retried_count, skipped_count}`） |
| `GET` | `/api/v1/queues` / `/api/v1/queues/{queue}/stats` | 授权范围内的队列实时水位 |
| `GET/POST/PATCH/DELETE` | `/api/v1/cron-jobs` | Cron 定时规则 CRUD |

### 管理员接口（`administrator=true`）
| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/admin/workers` | 查询近期活跃 Worker |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/queues` | 队列注册/纳管、默认参数、任务保留策略（`task_retention_seconds` / `task_retention_action`）、暂停/恢复与安全删除 |
| `GET/PUT/DELETE` | `/api/v1/admin/event-types` | 动态事件类型配置（含 `kafka_topic`、`kafka_partitions` 在线扩容） |
| `GET/POST/PATCH` | `/api/v1/admin/subscriptions` | 下游结果订阅管理（支持 `queue` / `kafka` 双模式） |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/services` | 服务身份、凭证签发/吊销与操作授权 |
| `GET/PUT/DELETE` | `/api/v1/admin/services/{service}/kafka-config` | 服务级 Kafka 消费连接配置绑定与脱敏查询 |

---

- 上一章：[04. 端到端实战：亚马逊商品采集与 ETL 流水线](./04-tutorial-amazon-etl-pipeline.md)
- 下一章：[06. Web 管理后台指南](./06-web-admin-ui.md)
