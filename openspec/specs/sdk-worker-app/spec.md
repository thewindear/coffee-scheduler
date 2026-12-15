# sdk-worker-app Specification

## Purpose

定义 Python SDK 基于装饰器的多队列 `WorkerApp` 与模块化 `TaskRouter` 运行时，提供多队列并发消费、三层参数继承、优雅停机及 Fail-fast 错误传播能力。

## Requirements

### Requirement: WorkerApp 支持客户端注入或托管及默认 worker_id 生成

`WorkerApp` SHALL 支持通过 `client` 注入已有 `SchedulerClient`，或通过 `base_url` 与 `token` 自动创建并托管 `SchedulerClient`；`worker_id` 可选，未指定时 MUST 默认生成 `f"{socket.gethostname()}-{os.getpid()}"`。

#### Scenario: 使用 base_url 和 token 初始化并自动关闭自建客户端
- **WHEN** 业务代码仅传入 `base_url` 与 `token` 创建 `WorkerApp`，并在运行结束后退出 `run()` 或 `async with app:` 上下文
- **THEN** `WorkerApp` 自动构造内部 `SchedulerClient`，并在退出时自动调用其 `aclose()` 释放连接资源。

#### Scenario: 注入外部 SchedulerClient 时不接管其关闭生命周期
- **WHEN** 业务代码通过 `client=external_client` 创建 `WorkerApp` 并退出 `run()` 或 `async with app:` 上下文
- **THEN** `WorkerApp` 复用该 `external_client`，且不会在退出时调用 `external_client.aclose()`。

#### Scenario: 初始化缺少客户端凭据时立即报错
- **WHEN** 调用 `WorkerApp()` 时既未提供 `client`，也未同时提供非空的 `base_url` 与 `token`
- **THEN** `WorkerApp.__init__` 立即抛出 `ValueError`。

### Requirement: 支持装饰器注册与 TaskRouter 模块化聚合

`WorkerApp` SHALL 提供 `@app.task(queue, ...)` 装饰器、`app.add_task(queue, handler, ...)` 方法及 `app.include_router(router)` 聚合方法；`TaskRouter` SHALL 提供 `@router.task(queue, ...)` 与 `router.add_task(...)` 用于跨模块声明队列处理器，且装饰器 MUST 原样返回原函数。

#### Scenario: 通过 TaskRouter 在独立模块声明并聚合到 WorkerApp
- **WHEN** 子模块使用 `@router.task("documents.inspect")` 装饰异步函数 `inspect_document`，入口模块调用 `app.include_router(router)`
- **THEN** `inspect_document` 函数本身保持原样可被直接调用单测，且 `app` 将其注册为 `documents.inspect` 队列的处理器。

#### Scenario: 同一队列重复注册时立即抛出 ValueError
- **WHEN** 对同一个 `queue` 名称通过 `@app.task`、`app.add_task` 或 `app.include_router(router)` 重复注册处理器
- **THEN** 注册调用立即抛出 `ValueError`，拒绝覆盖已有注册。

### Requirement: 严格校验异步处理器与三层运行参数继承

`@app.task`、`@router.task` 与 `add_task` MUST 仅接受异步协程函数（`async def`），并在注册时校验；运行参数（`worker_id`、`capacity`、`poll_interval`、`auto_renew`、`extend_seconds`、`execution_timeout`）SHALL 按 `@task(...)` > `TaskRouter(...)` > `WorkerApp(...)` > `Worker` 默认值的优先级合并解析。

#### Scenario: 装饰同步函数时立即抛出 TypeError
- **WHEN** 开发者使用 `@app.task("q1")` 或 `@router.task("q1")` 装饰同步 `def` 函数
- **THEN** 装饰器在注册阶段立即抛出 `TypeError`。

#### Scenario: 三层配置继承与显式 None 覆盖
- **WHEN** `WorkerApp` 设置 `auto_renew=True, execution_timeout=30`，`TaskRouter` 设置 `capacity=4, execution_timeout=60`，而 `@router.task("q1", execution_timeout=None, worker_id="q1-custom")`
- **THEN** 队列 `"q1"` 最终生效配置为 `auto_renew=True`、`capacity=4`、`execution_timeout=None`、`worker_id="q1-custom"`。

### Requirement: 多队列并发调度与现有 Worker 语义复用

`WorkerApp` SHALL 为每个已注册队列启动独立的 `Worker` 轮询与执行循环，在同一事件循环中按各队列配置的 `capacity` 并发执行任务，并完全沿用现有 `Worker` 的租约续租、`execution_timeout`、`resolve_result`（含 `EmitEvent`）及 ACK/NACK 语义；未注册任何队列时调用 `run()` MUST 抛出 `RuntimeError`。

#### Scenario: 单进程同时消费多个队列
- **WHEN** `WorkerApp` 注册了 `"documents.inspect"`（`capacity=2`）与 `"documents.archive"`（`capacity=1`）并运行 `await app.run()`
- **THEN** 两个队列各自独立按自身 `capacity` 和 `poll_interval` 拉取并并发执行任务，互不阻塞。

#### Scenario: 空注册时调用 run() 报错
- **WHEN** `WorkerApp` 未注册任何队列处理器即调用 `await app.run()`
- **THEN** `run()` 立即抛出 `RuntimeError`。

#### Scenario: 使用 run_once 调试执行单个队列任务
- **WHEN** 调用 `await app.run_once("documents.inspect")` 且该队列存在待处理任务
- **THEN** SDK 拉取 1 个任务并通过对应队列配置的 `Worker.execute` 执行，返回 `TaskAckResult | TaskNackResult | None`；若队列未注册则抛出 `KeyError`。

### Requirement: 优雅停机与信号处理

`WorkerApp.run(*, install_signal_handlers=True, shutdown_timeout=30.0)` SHALL 默认监听 `SIGINT`/`SIGTERM`；收到停机信号或调用 `app.stop()` 后，各队列 MUST 立即停止拉取新任务，等待执行中的任务完成，并在超过 `shutdown_timeout` 后取消剩余任务。

#### Scenario: 停机时等待执行中任务完成后退出
- **WHEN** 某队列正在执行耗时任务期间调用 `app.stop()`（或收到 `SIGTERM`），且该任务在 `shutdown_timeout` 内结束
- **THEN** 所有队列立即停止继续 `pull`，等待该执行中任务完成 ACK 后安全退出 `run()`。

#### Scenario: 超过 shutdown_timeout 后取消剩余任务
- **WHEN** 触发停机后仍有任务阻塞超过 `shutdown_timeout`
- **THEN** `WorkerApp` 取消超时的执行中任务协程并完成退出，若内部自建了 `SchedulerClient` 则将其关闭。

### Requirement: 多队列 Fail-fast 错误传播

当任意队列在轮询过程中遇到不可恢复的异常（例如 HTTP `401`/`403` 鉴权失败或非瞬时错误）时，`WorkerApp` MUST 立即停止其余所有队列的拉取并向外传播该异常。

#### Scenario: 单个队列鉴权失败触发全局快速失败
- **WHEN** 两个队列并发运行期间其中一个队列在 `pull` 时收到 HTTP `401` 错误
- **THEN** `WorkerApp` 立即触发停机使另一个队列停止拉取，并将异常向上抛出给 `run()` 的调用方。

### Requirement: 保持现有单队列 Worker 向后兼容

现有 `Worker(client, queue, worker_id, ...)` 类的初始化签名、`execute(task, handler)` 与 `run(handler)` 公开行为 SHALL 保持 100% 向后兼容。

#### Scenario: 现有单队列 Worker 用法不受影响
- **WHEN** 既有业务代码或测试继续使用 `Worker(client, "feed.etl", "etl-1").run(handler)` 或 `Worker(...).execute(task, handler)`
- **THEN** 其参数签名、返回值与执行/续租/超时/ACK/NACK 行为与变更前完全一致。
