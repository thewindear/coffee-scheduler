# Change: 为服务端任务调度全链路增加分级结构化日志

## Why

当前 Coffee Scheduler 服务端缺少统一的日志初始化配置和业务过程日志：除 3 处后台循环/刷盘/Kafka 异常日志外，任务提交、拉取、续租、ACK/NACK、死信、重跑、结果派发、Cron 触发及鉴权拒绝均无日志输出。线上排查任务延迟、租约失配、回执冲突、鉴权 401/403 或派发异常时缺乏上下文追踪依据；同时系统面向高吞吐场景，需要按日志级别合理分层，避免正常热路径打爆日志量。

## What Changes

- 基于 Python 标准库 `logging` 新增统一日志初始化与格式化模块（`app/core/logging.py`），零新增第三方依赖；在 `app/core/config.py` 新增 `LOG_LEVEL`（默认 `INFO`）与 `LOG_FORMAT`（`text` / `json` 可切换），并在 `app/main.py` 与 `app/worker_scheduler.py` 入口统一初始化。
- 在 FastAPI 应用中增加轻量 `X-Request-ID` 请求追踪中间件，透传请求头或自动生成请求 ID，通过 `contextvars` 自动注入当次请求的所有日志上下文并在响应头回传。
- 按 `DEBUG` / `INFO` / `WARNING` / `ERROR` 四级策略补齐服务端全链路过程日志，覆盖任务提交与执行（`dispatcher`）、结果派发与补跑（`delivery_dispatcher`、`kafka_publisher`）、后台调度与刷盘（`scheduler_loop`、`flusher`）、鉴权与权限校验（`deps`、`access`）以及服务启停生命周期。
- 严格执行脱敏与载荷边界：仅输出调度元信息（`request_id`、`task_id`、`queue`、`task_kind`、`task_type`、`business_id`、`worker_id`、`worker_service`、`service_name`、`lease_generation`、`retry_count`、`status`、`completion_id`、`dispatch_id`、`error` 等），所有级别均不输出 Bearer token、凭证摘要、`payload` 正文及 `receipt` 正文。
- 补充自动化测试，校验 `text`/`json` 格式化输出、`X-Request-ID` 透传与注入、关键链路日志级别及敏感信息零泄露。

## 不包含 / Non-goals

- 不改造 `sdk/python/` Python Worker SDK 的日志输出。
- 不引入第三方日志库（如 `structlog`、`loguru`）。
- 不实现本地日志文件轮转或外部日志采集 Agent 集成（遵循云原生 stdout/stderr 输出）。
- 不修改任何对外 REST API 业务契约、任务状态机、Redis Lua 脚本或数据库表结构。

## Impact

- 涉及 `app/core/config.py`、新增 `app/core/logging.py`、`app/main.py`、`app/worker_scheduler.py`、`app/api/deps.py`、`app/core/access.py`、`app/services/dispatcher.py`、`app/services/delivery_dispatcher.py`、`app/services/scheduler_loop.py`、`app/services/flusher.py`、`app/services/kafka_publisher.py` 及新增测试文件。
- 默认 `LOG_LEVEL=INFO` 下高频热路径（`submit`/`pull`/`heartbeat`/`ack`）仅在 `DEBUG` 级别输出，对高吞吐生产路径性能影响极低；调试期可通过 `LOG_LEVEL=DEBUG` 查看完整任务流转过程。
