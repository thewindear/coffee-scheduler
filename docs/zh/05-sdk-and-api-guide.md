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
pip install sdk/python/dist/coffee_scheduler_worker-0.1.0-py3-none-any.whl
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

---

## 3. `Worker` 运行器与最佳实践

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
| `GET` | `/api/v1/events/{event_id}/deliveries` | 查询事件的下游派发链路 |
| `GET` | `/api/v1/events/{event_id}/artifacts` | 查询事件的产物引用 |
| `POST` | `/api/v1/events/{event_id}/deliveries/{recipient_service}/{step}/rerun` | 用已保存事件结果补跑下游单步 |
| `GET` | `/api/v1/traces/{trace_id}` | 查询同 `trace_id` 的多跳事件与任务血缘 |
| `GET` | `/api/v1/deliveries/stats` | 结果投递与处理统计 |
| `GET` | `/api/v1/deliveries/backlog` | 待派发与下游处理任务积压 |

### 死信、监控与 Cron
| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/dlq/{queue}` | 查看队列死信 |
| `POST` | `/api/v1/dlq/{queue}/retry` | 批量重跑死信 |
| `GET` | `/api/v1/queues` / `/api/v1/queues/{queue}/stats` | 授权范围内的队列实时水位 |
| `GET/POST/PATCH/DELETE` | `/api/v1/cron-jobs` | Cron 定时规则 CRUD |

### 管理员接口（`administrator=true`）
| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/api/v1/admin/workers` | 查询近期活跃 Worker |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/queues` | 队列注册/纳管、默认参数、暂停/恢复与安全删除 |
| `GET/PUT/DELETE` | `/api/v1/admin/event-types` | 动态事件类型配置（无队列绑定） |
| `GET/POST/PATCH` | `/api/v1/admin/subscriptions` | 下游结果订阅管理（HTTP / Kafka） |
| `GET/POST/PATCH/DELETE` | `/api/v1/admin/services` | 服务身份、凭证签发/吊销与操作授权 |

---

- 上一章：[04. 端到端实战：亚马逊商品采集与 ETL 流水线](./04-tutorial-amazon-etl-pipeline.md)
- 下一章：[06. Web 管理后台指南](./06-web-admin-ui.md)
