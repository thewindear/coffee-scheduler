# Design: Python SDK 装饰器驱动的多队列 `WorkerApp` 与 `TaskRouter`

## Context

动机与范围见 `proposal.md` 与 `specs/sdk-worker-app/spec.md`。当前 SDK 已有两套运行时模式：
1. `Worker`（`sdk/python/coffee_scheduler_worker/worker.py`）：单队列 HTTP 轮询执行器，内部维护 `asyncio.TaskGroup` 并发槽位（`capacity`）、租约监控/心跳续租（`auto_renew`）、`execution_timeout`、以及 `resolve_result` 驱动的 ACK / `EmitEvent` / NACK。
2. `KafkaEventConsumer`（`sdk/python/coffee_scheduler_worker/kafka_consumer.py`）：采用 `@consumer.on(...)` 装饰器、`client` 或 `base_url + token` 托管、信号处理与 `async with` 上下文。

本设计在不破坏现有 `Worker` 的前提下，新增 `sdk/python/coffee_scheduler_worker/app.py` 提供 `WorkerApp` 与 `TaskRouter`，对齐 `KafkaEventConsumer` 的生命周期与装饰器体验，同时在每个队列底层直接复用 `Worker` 引擎。

## Goals / Non-Goals

**Goals:**
- 新增 `WorkerApp` 与 `TaskRouter`（并从 `coffee_scheduler_worker` 顶层导出），支持单进程多队列并发消费与跨文件模块化组织。
- 每个注册队列底层直接复用 `Worker` 的拉取、并发槽位、租约续租、超时与 ACK/NACK 逻辑，避免重复实现执行引擎。
- 支持清晰的三层参数继承（`@task(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` 默认值），且能正确区分「未设置」与「显式传入 `None`」。
- 支持 `SIGINT`/`SIGTERM` 优雅停机（停止新 `pull`、等待 in-flight 完成或超时取消、关闭自建 `SchedulerClient`）与 Fail-fast 错误传播。

**Non-Goals:**
- 不改造或合并 `KafkaEventConsumer`。
- 不支持同步 `def` handler 自动放入线程池执行。
- 不在 SDK 内引入多进程或多线程调度（`capacity` 仍是单线程 `asyncio` 事件循环内的最大并发协程槽位）。

## Decisions

### 1. 模块拆分与 `Worker` 优雅停机复用
- **选择**：新增 `sdk/python/coffee_scheduler_worker/app.py` 承载 `TaskRouter`、`WorkerApp` 及内部注册数据结构 `_TaskRegistration`；在 `Worker` 中增加内部/可选停机协作能力（如 `Worker.run(handler, *, stop_event: asyncio.Event | None = None, shutdown_timeout: float | None = None)` 或内部 `_run_loop` 方法），使 `WorkerApp` 直接调用 `Worker` 的轮询循环。
- **原因**：`Worker.run(handler)` 原先使用 `while True` 仅依赖外部 `Task.cancel()` 退出；为其增加可选的 `stop_event` 与 `shutdown_timeout` 后，既有 `Worker(client, queue, worker_id).run(handler)` 调用方完全无感知，而 `WorkerApp` 在停机时可以先设置 `stop_event` 阻止继续 `pull`（并立即唤醒 `poll_interval` 睡眠），再通过 `asyncio.wait_for(..., timeout=shutdown_timeout)` 等待 `running` 集合中的 in-flight 任务完成，超时后再取消剩余任务。
- **备选方案**：在 `app.py` 里重新复制一份 `pull` + `capacity` 循环。被否决，因为会与 `worker.py` 产生逻辑重复与行为漂移风险。

### 2. 三层参数继承与 `_UNSET` 哨兵
- **选择**：使用模块级私有哨兵 `_UNSET = object()` 作为 `WorkerApp`、`TaskRouter` 与 `@task(...)` 中可选覆盖参数（`worker_id`、`capacity`、`poll_interval`、`auto_renew`、`extend_seconds`、`execution_timeout`）的默认值。
- **原因**：`extend_seconds` 和 `execution_timeout` 的合法值包含 `None`（例如在 `WorkerApp` 上设了 `execution_timeout=30`，而在某个长任务 `@task("q", execution_timeout=None)` 上显式关闭超时）。若用 `None` 作为未传参默认值，将无法区分「继承上层」与「显式关闭」。
- **备选方案**：仅用 `None` 表示继承。被否决，无法支持局部关闭超时或续租扩展。

### 3. 注册期严格校验（异步函数 & 重复队列）
- **选择**：在 `@app.task` / `@router.task` / `add_task` 注册时立即使用 `inspect.iscoroutinefunction(handler)` 校验（对于实现了 `async def __call__` 的可调用对象也通过 `inspect.iscoroutinefunction(getattr(handler, "__call__", None))` 兼容），不满足则立即抛出 `TypeError`；同时检查 `queue` 是否已在当前 `TaskRouter` 或 `WorkerApp` 注册，冲突即抛 `ValueError`；装饰器原样返回 `handler`。
- **原因**：在导入/组装阶段快速暴露错误，比运行时拉到任务后才失败更安全；原样返回函数保证业务方可以直接 `await inspect_document(fake_task)` 做单元测试。

### 4. 多队列并发与 Fail-fast 错误传播
- **选择**：`WorkerApp.run()` 内使用 `asyncio.TaskGroup` 并发启动每个队列对应的 `Worker` 协程任务。任一队列的 `pull` 遇到非瞬时 HTTP 错误（如 401/403）或未捕获异常时，`TaskGroup` 会自动取消同组其他任务；在此之前触发共享 `stop_event` 确保其他队列不再发起新 `pull`，并向外抛出异常（若为单异常可解包或随 `ExceptionGroup` 传播，并在 `finally` 中移除信号处理器、关闭自建 `SchedulerClient`）。
- **原因**：相比各自独立 `create_task` 后静默吞异常，Fail-fast 能避免某个队列 Token 失效或配置错误时进程处于「半死不活」状态。

### 5. `run_once(queue)` 与 `async with app:`
- **选择**：提供 `await app.run_once(queue)` 从指定已注册队列拉取最多 1 个任务并调用对应 `Worker.execute(task, handler)`，同时支持 `async with app:` 在进入/退出时托管自建 `SchedulerClient`（无需启动完整 `run()` 即可复用 `run_once` 或 `app.client`）。
- **原因**：方便本地调试、集成测试与一次性脚本触发，与 `examples/document_worker.py` 中的 `--once` 模式自然衔接。

## Risks / Trade-offs

- **Windows / 非主线程事件循环的信号注册限制** → 与 `KafkaEventConsumer.run()` 一致，使用 `with suppress(NotImplementedError): loop.add_signal_handler(...)` 兜底，避免在非主线程或 Windows 下直接崩溃。
- **长耗时阻塞同步 I/O 误用** → 尽管注册期拦截了同步 `def` 函数，用户仍可能在 `async def` 内部调用阻塞式库；在文档与 `README` 中明确说明并发模型为单线程 `asyncio` 协程槽位（`capacity`），阻塞操作需自行隔离到子进程或异步驱动。
- **`ExceptionGroup` vs 单异常传播** → Python 3.11+ 的 `asyncio.TaskGroup` 默认抛出 `ExceptionGroup`；实现时需在单元测试中明确约定（或当只有单个非取消根因异常时按需处理并保持清晰堆栈）。
