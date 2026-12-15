# Tasks

## 1. 核心运行时与向后兼容扩展

- [x] 1.1 在 `sdk/python/coffee_scheduler_worker/worker.py` 为 `Worker.run` 增加可选 `stop_event` 与 `shutdown_timeout` 优雅停机支持（保持 `Worker.run(handler)` 默认行为 100% 不变），运行 `uv run pytest tests/test_worker_sdk.py` 验证既有单队列行为无回归
- [x] 1.2 新建 `sdk/python/coffee_scheduler_worker/app.py` 实现 `TaskRouter` 与 `_UNSET` 三层参数解析（`@router.task` / `router.add_task`、异步校验、同路由重复队列校验），并在 `tests/test_worker_app.py` 覆盖注册校验、原样返回函数与三层配置覆盖（含显式 `None`）后运行 `uv run pytest tests/test_worker_app.py`
- [x] 1.3 在 `sdk/python/coffee_scheduler_worker/app.py` 实现 `WorkerApp`（`client=` 或 `base_url=`+`token=` 托管、默认 `worker_id`、`@app.task` / `add_task` / `include_router`、`run()`、`stop()`、`run_once()`、`async with`），并在 `sdk/python/coffee_scheduler_worker/__init__.py` 顶层导出 `WorkerApp` 与 `TaskRouter`，补充客户端托管与 `run_once` 单元测试并运行通过

## 2. 并发调度、优雅停机与错误传播验证

- [x] 2.1 在 `tests/test_worker_app.py` 补充多队列并发调度测试（验证各队列独立 `capacity`、`EmitEvent`、ACK/NACK 与空注册 `RuntimeError`），运行 `uv run pytest tests/test_worker_app.py` 通过
- [x] 2.2 在 `tests/test_worker_app.py` 补充优雅停机测试（覆盖 `stop()` 等待 in-flight 完成、`shutdown_timeout` 超时取消剩余任务、自建 client 自动 `aclose()` 与外部 client 不关闭），运行 `uv run pytest tests/test_worker_app.py` 通过
- [x] 2.3 在 `tests/test_worker_app.py` 补充 Fail-fast 测试（单队列 `pull` 遇到 HTTP 401/403 时立即停止其他队列并向外传播异常），运行 `uv run pytest tests/test_worker_app.py tests/test_worker_sdk.py` 全部通过

## 3. 文档、示例与整体校验

- [x] 3.1 更新 `sdk/python/README.md` 与 `examples/`（新增或补充 `WorkerApp` 与 `TaskRouter` 多队列装饰器示例，并说明 `capacity` 为单线程 `asyncio` 并发协程槽位），检查示例语法与导入正确
- [x] 3.2 同步更新 `docs/zh/05-sdk-and-api-guide.md` 与 `docs/en/05-sdk-and-api-guide.md`，补充 `WorkerApp` 与 `TaskRouter` 用法及与单队列 `Worker` 的选型说明
- [x] 3.3 运行 `uv run ruff check sdk/python/ tests/test_worker_app.py tests/test_worker_sdk.py` 与 `uv run pytest tests/test_worker_app.py tests/test_worker_sdk.py` 确认全部检查通过
