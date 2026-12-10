# 示例

以下示例均只使用公开 HTTP/JSON API 与 Python Worker SDK（`coffee_scheduler_worker`）。统一模型下只有一种 `Task`：要么由业务直接按队列提交，要么由事件（`Event`）按订阅派发；任何 Worker 都可以在 ACK 时顺带发射一个下游事件，从而串成多层流水线。同一条链路上的事件与任务共享 `trace_id`。

- [`feed_pipeline.py`](feed_pipeline.py)：自驱采集服务批量上报 `feed.raw` → 并行 ETL（ACK 时再发射 `feed.cleaned`）与质检 → 入库。
- [`document_worker.py`](document_worker.py)：业务提交检查任务 → 检查服务 ACK 发射 `document.inspected` → 归档与预览两个独立订阅方（底层 `Worker` 单队列用法）。
- [`worker_app.py`](worker_app.py)：使用装饰器多队列运行时 `WorkerApp` + `TaskRouter` 在单进程内同时消费 `documents.inspect`、`documents.archive` 与 `documents.notify`。
- [`kafka_event_consumer.py`](kafka_event_consumer.py)：零本地 Kafka/Redis 配置的事件订阅消费者（`KafkaEventConsumer`）。

从仓库根目录构建独立 wheel，并安装到业务环境：

```bash
uv build --wheel sdk/python
python -m pip install sdk/python/dist/coffee_scheduler_worker-0.1.1-py3-none-any.whl
```

分别运行 `python -m app.admin issue <service>`，将输出中的 `token` 保存到对应服务的部署 Secret。将 `SCHEDULER_URL` 设为调度器的 HTTPS 地址。使用本机明文服务时，在启动服务时设定 `REQUIRE_HTTPS=false`。

## 自驱采集与多层 ETL / 质检流水线

```text
feed.raw  (feed-collector 批量上报，depth=0)
  ├─> etl-svc  / clean   / feed.etl   ── ACK 发射 feed.cleaned (depth=1)
  │     └─> mart-svc / load / feed.mart   终态消费者
  └─> qa-svc   / inspect / feed.qa    终态消费者
```

### 开通

事件类型不绑定任何队列；订阅决定事件派发到哪个服务的哪个队列。

```bash
python -m app.admin upsert-event-type feeds feed.raw
python -m app.admin upsert-event-type feeds feed.cleaned

python -m app.admin create-service feed-collector --business feeds
python -m app.admin grant feed-collector event_emit --business feeds --event-type feed.raw
python -m app.admin grant feed-collector task_read --business feeds
python -m app.admin create-service etl-svc --business feeds
python -m app.admin grant etl-svc event_emit --business feeds --event-type feed.cleaned
python -m app.admin create-service qa-svc --business feeds
python -m app.admin create-service mart-svc --business feeds

python -m app.admin open-subscription feeds feed.raw etl-svc clean feed.etl
python -m app.admin open-subscription feeds feed.raw qa-svc inspect feed.qa
python -m app.admin open-subscription feeds feed.cleaned mart-svc load feed.mart
```

### 运行

```bash
# 自驱采集：单次 POST /api/v1/events/batch，每条事件各自开启一条 trace。
SCHEDULER_TOKEN="$COLLECTOR_TOKEN" python examples/feed_pipeline.py collect

# 三类 Worker 可独立扩缩容、独立重启。
SCHEDULER_TOKEN="$ETL_TOKEN"  python examples/feed_pipeline.py etl  --worker-id etl-1
SCHEDULER_TOKEN="$QA_TOKEN"   python examples/feed_pipeline.py qa   --worker-id qa-1
SCHEDULER_TOKEN="$MART_TOKEN" python examples/feed_pipeline.py mart --worker-id mart-1

# 用 collect 输出的 trace_id 查看完整链路（事件、任务与派发记录）。
SCHEDULER_TOKEN="$COLLECTOR_TOKEN" python examples/feed_pipeline.py trace "$TRACE_ID"
```

要点：

- 采集器用 `idempotency_key=feed.raw:<item_id>`，重复运行 `collect` 会返回 `deduplicated=true` 而不重复派发；同一个键携带不同内容会得到 HTTP 409。
- ETL handler 返回 `EmitEvent("feed.cleaned", ...)`，SDK 在 ACK 请求体中附带 `emit_event`，任务完成与事件发射在同一事务内提交。调度器自动继承 `trace_id`、记录 `parent_event_id`，并按 `MAX_EVENT_DEPTH` 拦截环路；被拒绝时 SDK 以 `EMIT_EVENT_REJECTED` 不可重试地 NACK 该任务。
- 质检与入库 handler 返回普通字典，仅作为回执写入，不发射事件。
- 下游任务通过 `task.trace_id`、`task.trigger_event_id`、`task.depth`、`task.step`、`task.artifacts` 获取上游上下文，`task.payload["summary"]` 为上游事件摘要。
- 业务写入以处理任务的 `task_id` 为主键幂等，提交后再 ACK。

## 文档检查、归档与预览

检查服务返回页数，归档服务保留版本化 PDF 引用，预览服务只使用页数和标题。两个接收方使用各自的队列和业务库。

### 开通

```bash
python -m app.admin upsert-event-type editorial document.inspected

python -m app.admin create-service author --business editorial
python -m app.admin grant author submit --business editorial --queue documents.inspect
python -m app.admin grant author task_read --business editorial
python -m app.admin create-service inspector --business editorial
python -m app.admin grant inspector pull --business editorial --queue documents.inspect
python -m app.admin grant inspector event_emit --business editorial --event-type document.inspected
python -m app.admin create-service archive --business editorial
python -m app.admin create-service preview --business editorial
python -m app.admin open-subscription editorial document.inspected archive archive documents.archive
python -m app.admin open-subscription editorial document.inspected preview preview documents.preview
```

### HTTP/JSON

```bash
curl -fsS "$SCHEDULER_URL/api/v1/tasks" \
  -H "Authorization: Bearer $AUTHOR_TOKEN" -H 'Content-Type: application/json' \
  --data '{"queue":"documents.inspect","lease_seconds":1200,"payload":{"title":"Report","pages":["A","B"]}}'

curl -fsS "$SCHEDULER_URL/api/v1/tasks/pull" \
  -H "Authorization: Bearer $INSPECTOR_TOKEN" -H 'Content-Type: application/json' \
  --data '{"queue":"documents.inspect","worker_id":"inspect-1","batch_size":1}'
```

领取响应给出 `task_id` 和 `lease_generation`。ACK 时附带 `emit_event` 即可发射下游事件；同时交付 PDF 时在 `emit_event` 中增加 `"artifacts":[{"storage":"https","uri":"https://example.com/report.pdf","meta":{"version":"v1"}}]`。

```bash
curl -fsS "$SCHEDULER_URL/api/v1/tasks/$TASK_ID/ack" \
  -H "Authorization: Bearer $INSPECTOR_TOKEN" -H 'Content-Type: application/json' \
  --data '{"queue":"documents.inspect","worker_id":"inspect-1","lease_generation":1,
           "emit_event":{"event_type":"document.inspected","summary":{"title":"Report","page_count":2}}}'

curl -fsS "$SCHEDULER_URL/api/v1/events/$EVENT_ID/deliveries" -H "Authorization: Bearer $AUTHOR_TOKEN"
curl -fsS "$SCHEDULER_URL/api/v1/traces/$TRACE_ID" -H "Authorization: Bearer $AUTHOR_TOKEN"
```

ACK 响应返回 `event_id`、`trace_id` 与 `dispatch_count`。两个下游分别向 `documents.archive` 和 `documents.preview` 发起 pull，每条处理任务有独立的 `task_id`，并携带相同的 `trace_id` 与 `trigger_event_id`。

### Python SDK

```bash
SCHEDULER_TOKEN="$AUTHOR_TOKEN" python examples/document_worker.py submit
SCHEDULER_TOKEN="$AUTHOR_TOKEN" python examples/document_worker.py submit --with-artifact
SCHEDULER_TOKEN="$INSPECTOR_TOKEN" python examples/document_worker.py inspect --worker-id inspect-1
SCHEDULER_TOKEN="$ARCHIVE_TOKEN" python examples/document_worker.py archive --worker-id archive-1
SCHEDULER_TOKEN="$PREVIEW_TOKEN" python examples/document_worker.py preview --worker-id preview-1
```

每个 Worker 命令可加 `--once` 执行一条已就绪任务。归档和预览可用 `--database` 指定持久业务库文件，同一服务的示例实例使用同一文件。可在预览继续运行时关闭归档进程，再启动归档进程处理积压。

## 装饰器多队列 WorkerApp（`WorkerApp` + `TaskRouter`）

如果希望在单进程内用装饰器同时消费多个队列，可参考 [`worker_app.py`](worker_app.py)：

```bash
# 常驻运行多队列 Worker（默认监听 SIGINT/SIGTERM 优雅停机）
SCHEDULER_TOKEN="$WORKER_TOKEN" python examples/worker_app.py

# 单次拉取并执行指定队列的 1 条任务（用于本地调试）
SCHEDULER_TOKEN="$WORKER_TOKEN" python examples/worker_app.py --once-queue documents.inspect
```
