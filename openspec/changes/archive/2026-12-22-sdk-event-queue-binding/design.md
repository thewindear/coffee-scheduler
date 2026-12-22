# Design: Queue 模式事件订阅自动发现与按事件名绑定

## Context

在 Coffee Scheduler 的事件订阅模型中：
- 底层隔离是必需的：事件是 1 对 N 广播，而 Redis 队列是 1 对 1 竞争消费，因此每个 `(business_id, event_type, recipient_service, step)` 订阅必须拥有独立的目标队列（如 `meta.etl-service.media_download.notify`），以保证独立重试、死信队列、投递监控与单步重跑。
- 对比两种交付模式的 SDK 体验：
  - **Kafka 模式**：服务端已在 `app/api/v1/sdk.py` 提供 `GET /api/v1/sdk/kafka-config`，`KafkaEventConsumer` 自动发现订阅，业务代码仅用 `@consumer.on(event_type, step=...)`。
  - **Queue 模式**：`WorkerApp` / `TaskRouter` 目前仅支持 `@app.task(queue)`，迫使开发者在业务代码中硬编码长队列名。

本设计补齐 Queue 模式的订阅发现能力，使底层队列隔离与上层事件名开发体验兼得。

## Goals / Non-Goals

**Goals:**
- 下游服务在 Queue 模式下只需使用 `@app.on_event("media.asset.download.completed")` 即可启动消费，无需在代码或配置中硬编码 `target_queue`。
- 完全复用现有 `event_subscriptions` 表、服务身份鉴权、`Worker` 执行/续租/ACK/NACK 语义及 `WorkerApp` 的并发与停机逻辑。
- 对纯 `@app.task(queue)` 使用场景保持零额外网络开销与 100% 向后兼容。
- 订阅缺失、歧义或队列冲突时在启动阶段 Fail-fast，并给出清晰诊断信息。

**Non-Goals:**
- 不做运行期热重载（见 `proposal.md` 的「不包含 / Non-goals」）。
- 不自动创建服务端订阅或队列元数据。
- 不修改数据库 schema、Kafka/Webhook 模式或 Web 管理端。

## Decisions

### 1. 服务端接口契约：`GET /api/v1/sdk/queue-subscriptions`

挂载在现有 `app/api/v1/sdk.py` 的 `router`（前缀 `/api/v1/sdk`，`route_class=AuthenticatedRoute`），与 `GET /api/v1/sdk/kafka-config` 保持一致风格。

- **查询范围**：仅查询 `EventSubscription.recipient_service == identity.service_name`、`delivery_mode == "queue"`、`queue.is_not(None)` 的记录，按 `(business_id, event_type, step)` 升序排列。
- **包含已停用订阅（`enabled: bool`）**：不过滤 `enabled=False` 的订阅。原因是管理端停用订阅时的既有契约是「停用后，此订阅不再自动接收新事件。已派发的任务仍可拉取」。若服务端过滤掉停用订阅，服务重启后将无法排空历史已派发任务。SDK 在匹配到 `enabled=False` 时正常绑定队列并打印告警日志。
- **版本协商**：复用 SHA-256 截断 16 位的 `config_version` 计算方式，序列化 payload 包含 `service_name`、`business_id` 及 `subscriptions` 列表；请求传入匹配的 `?version=<config_version>` 时返回 `304 Not Modified` 并携带 `ETag: <config_version>`。
- **响应 JSON 示例**：
  ```json
  {
    "service_name": "etl-service",
    "business_id": "meta",
    "config_version": "a1b2c3d4e5f67890",
    "subscriptions": [
      {
        "business_id": "meta",
        "event_type": "media.asset.download.completed",
        "step": "notify",
        "queue": "meta.etl-service.media_download.notify",
        "enabled": true
      }
    ]
  }
  ```

### 2. Python SDK 客户端模型与方法

在 `sdk/python/coffee_scheduler_worker/client.py` 中新增：
- `QueueSubscriptionItem(frozen=True, slots=True)`:
  - `business_id: str`
  - `event_type: str`
  - `step: str`
  - `queue: str`
  - `enabled: bool`
- `QueueSubscriptionsResponse(frozen=True, slots=True)`:
  - `service_name: str`
  - `business_id: str | None`
  - `config_version: str`
  - `subscriptions: list[QueueSubscriptionItem]`
- `SchedulerClient.get_queue_subscriptions(self, *, version: str | None = None) -> QueueSubscriptionsResponse | None`：
  - 请求 `GET sdk/queue-subscriptions`，可选传 `params={"version": version}`。
  - HTTP `304` 返回 `None`；其余非 2xx 调用 `raise_for_status()`。

### 3. `WorkerApp` / `TaskRouter` 注册与启动解析算法

- **注册键**：事件处理器按 `(business_id, event_type, step)` 作为唯一注册键（其中 `business_id` 与 `step` 允许为 `None`）；同一键重复注册时立即抛出 `ValueError`。
- **空注册校验调整**：`WorkerApp.run()` 仅在 `not self._workers and not self._event_specs` 时抛出 `RuntimeError`；若有 `_event_specs`，先执行 `await self.resolve_event_subscriptions()` 再启动所有 worker 循环。
- **参数校验**：`event_type` 必须为非空字符串；显式传入的 `business_id` 或 `step` 若非 `None`，必须为非空字符串，否则立即抛出 `ValueError`。
- **解析规则（`resolve_event_subscriptions()`）**：
  1. 若无未解析的 `_event_specs`，直接返回空映射（或已解析映射），不发网络请求。
  2. 调用 `resp = await self._client.get_queue_subscriptions()`。
  3. 对每条待解析的 `_EventSpec`：
     - **推断有效 `business_id`**：优先使用 `spec.business_id`；若为 `None`，则回退为 `resp.business_id`；若仍为 `None`（例如跨业务通用服务身份），则不过滤 `business_id`，在全部订阅中匹配。
     - **筛选候选订阅**：在 `resp.subscriptions` 中筛选 `sub.event_type == spec.event_type`，且（若 `effective_business_id is not None` 则 `sub.business_id == effective_business_id`），且（若 `spec.step is not None` 则 `sub.step == spec.step`）。
     - **0 条匹配**：抛出 `RuntimeError`，错误信息包含 `resp.service_name`、请求的 `(business_id, event_type, step)` 以及当前服务可用的 `(business_id, event_type, step, queue)` 摘要。
     - **多条匹配（>1）**：抛出 `RuntimeError`，说明匹配存在歧义，并列出所有候选 `(business_id, step, queue)`，提示开发者补充 `business_id` 或 `step`。
     - **唯一匹配（1）**：得到 `match.queue`；若 `not match.enabled`，记录 WARNING 日志提示该订阅已停用、仅用于排空历史任务。
  4. **目标队列冲突检查**：先对全部待解析结果完成队列冲突检测（检查是否与已注册的 `self._workers` 或本批其他解析结果冲突），若冲突则抛出 `ValueError`，确保原子性不留半注册状态。
  5. **幂等记录**：将解析成功的 `_EventSpec` 绑定为对应 `Worker` 并登记到 `self._workers` 与 `self._resolved_events`，避免显式调用 `resolve_event_subscriptions()` 后再调用 `run()` 或 `run_once_event()` 时重复注册。

### 4. 单次调试入口 `run_once_event`

提供 `await app.run_once_event(event_type, *, business_id=None, step=None) -> TaskAckResult | TaskNackResult | None`：
- 若 `(business_id, event_type, step)` 尚未注册为事件处理器，抛出 `KeyError`。
- 若尚未解析，自动调用 `await self.resolve_event_subscriptions()`。
- 复用 `await self.run_once(resolved_queue)` 执行单次拉取与处理。

### 5. 业务代码示例（`etl-service`）

```python
from coffee_scheduler_worker import WorkerApp

app = WorkerApp(base_url="http://scheduler:8000", token="...")

# 自动匹配当前服务在 meta 业务下的 media.asset.download.completed 订阅队列
@app.on_event("media.asset.download.completed")
async def handle_download_completed(task):
    ...

# 若同一事件有多个步骤或跨业务，可显式限定
@app.on_event("media.asset.download.completed", business_id="meta", step="notify")
async def handle_download_notify(task):
    ...
```

## Risks / Trade-offs

- **启动时依赖调度中心可达**：解析发生在 `WorkerApp.run()` 启动时，若调度中心不可达会导致启动失败。由于 Worker 启动后本就需要立即 `pull` 调度中心，该依赖是可接受的。
- **暂不支持运行期热重载**：如果运维在服务运行期间新增或迁移了某个订阅的目标队列，需要重启服务生效。将热重载排除在本次范围外可以显著降低实现复杂度，避免引入动态启停 Worker 协程的竞态问题。
- **默认 `business_id` 推断**：当服务身份配置了默认 `business_id` 时，`@app.on_event("foo")` 仅在该业务下匹配，避免误命中同名跨业务事件；若需消费其他业务的事件，需显式传入 `business_id="..."`。
