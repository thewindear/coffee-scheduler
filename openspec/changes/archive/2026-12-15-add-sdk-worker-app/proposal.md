# Proposal: 为 Python SDK 新增装饰器驱动的多队列 WorkerApp 与 TaskRouter

## Why

目前 `coffee_scheduler_worker.Worker` 仅支持单队列 + 显式传参 `worker.run(handler)`。当业务需要在单进程内同时消费多个队列时，必须自行拼装 `SchedulerClient` 生命周期、`asyncio.TaskGroup`、信号处理与优雅停机，使用体验明显弱于同仓库已有的 `KafkaEventConsumer`（`@consumer.on(...)` 风格）。引入装饰器驱动的 `WorkerApp` 与 `TaskRouter` 可以让多队列 Worker 的编写更加声明式、模块化和可维护。

## What Changes

- **新增 `WorkerApp` 多队列装饰器宿主类**：在 `sdk/python/coffee_scheduler_worker/app.py` 实现并在顶层 `__init__.py` 导出，每个注册队列底层复用现有 `Worker` 执行引擎。
- **新增轻量 `TaskRouter`**：支持在独立模块中使用 `@router.task(...)` 声明 handler，并在入口处通过 `app.include_router(router)` 聚合。
- **统一的客户端与参数配置**：
  - 支持 `client=SchedulerClient(...)` 或 `base_url=` + `token=` 初始化（自建 `SchedulerClient` 在停机时自动 `aclose()`）。
  - `worker_id` 在 `WorkerApp` 上可选（默认 `f"{socket.gethostname()}-{os.getpid()}"`），并支持在 `TaskRouter` 与 `@task(...)` 中按队列覆盖。
  - 运行参数（`capacity`、`poll_interval`、`auto_renew`、`extend_seconds`、`execution_timeout`）支持 `WorkerApp` → `TaskRouter` → `@task(...)` 三层继承与覆盖。
- **严格的注册校验与语义复用**：
  - 仅支持 `async def handler(task: Task)`（装饰同步函数时立即抛出 `TypeError`），装饰器原样返回原函数以便直接单测。
  - 同一 `queue` 重复注册（含 `include_router` 冲突）立即抛出 `ValueError`；未注册任何队列调用 `run()` 抛出 `RuntimeError`。
  - 返回值语义（`None` / `dict` / `EmitEvent` / `{"receipt", "emit_event"}`）、租约续租、超时控制与 ACK/NACK 完全沿用现有 `Worker`。
- **生命周期管理与错误传播**：
  - `WorkerApp.run(*, install_signal_handlers=True, shutdown_timeout=30.0)` 默认监听 `SIGINT`/`SIGTERM`，停机时停止继续 `pull` 新任务、等待执行中任务完成（超时再取消）并关闭托管 client。
  - 提供 `app.stop()`、`app.run_once(queue)` 与 `async with app:` 上下文支持。
  - Fail-fast：任一队列遇到非瞬时错误（如 401/403）时，立即停止其余队列并向外传播异常。
- **100% 保持现有 `Worker` 向后兼容**：保留单队列 `Worker(client, queue, worker_id, ...)` 及其 `execute()` / `run(handler)` 公开接口与行为不变。

## Capabilities

### New Capabilities
- `sdk-worker-app`: 为 Python SDK 提供基于装饰器的多队列 `WorkerApp` 与模块化 `TaskRouter` 运行时，支持三层参数继承、优雅停机与 Fail-fast 错误传播。

### Modified Capabilities
<!-- 现有单队列 Worker 与 python-sdk-events 规格均保持不变。 -->

## 不包含 / Non-goals

- 不合并或改造 `KafkaEventConsumer`（不提供同时注册 `@app.task` 和 `@app.on` 的大一统入口）。
- 不支持同步 `def` handler 自动放入线程池（`asyncio.to_thread`），避免租约丢失或超时无法真正中断阻塞线程。
- 不在 SDK 内部引入多进程（multiprocessing）或多线程工作池；`capacity` 仍是单线程 `asyncio` 事件循环内的最大并发协程槽位。
- 不修改服务端 API 或任务拉取 / 心跳 / ACK / NACK 协议。
- 不破坏或废弃现有单队列 `Worker` 类及其方法签名。

## Impact

- **Python SDK**：`sdk/python/coffee_scheduler_worker/app.py`（新增）、`sdk/python/coffee_scheduler_worker/worker.py`（内部优雅停机支持）、`sdk/python/coffee_scheduler_worker/__init__.py`（导出 `WorkerApp`、`TaskRouter`）。
- **测试**：`tests/test_worker_app.py`（新增）及 `tests/test_worker_sdk.py`（回归）。
- **文档与示例**：`sdk/python/README.md`、`examples/`、`docs/zh/05-sdk-and-api-guide.md`、`docs/en/05-sdk-and-api-guide.md`。
