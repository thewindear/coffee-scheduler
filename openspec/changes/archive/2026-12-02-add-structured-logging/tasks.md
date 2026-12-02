## 1. 日志基础设施与请求追踪

- [x] 1.1 在 `app/core/config.py` 新增 `log_level`（默认 `INFO`）与 `log_format`（默认 `text`，支持 `text`/`json`）配置项及校验。
- [x] 1.2 新增 `app/core/logging.py`，实现基于标准库 `logging` 的 `text`/`json` 结构化格式器、`request_id` `ContextVar`、`configure_logging()` 及结构化日志辅助方法。
- [x] 1.3 在 `app/main.py` 与 `app/worker_scheduler.py` 接入统一日志初始化、服务启停 `INFO` 日志及轻量 `X-Request-ID` 请求追踪中间件。

## 2. 服务端全链路分级埋点

- [x] 2.1 在 `app/api/deps.py` 与 `app/core/access.py` 补充鉴权失败（401）与越权/HTTPS 拒绝（403）的 `WARNING` 日志（不记录 token 明文）。
- [x] 2.2 在 `app/services/dispatcher.py` 补充提交、拉取、心跳、ACK（`DEBUG`）、NACK/租约失效/回执冲突/超限回执（`WARNING`）及进入死信/重跑/源任务完成（`INFO`）日志（不记录 `payload`/`receipt` 正文）。
- [x] 2.3 在 `app/services/delivery_dispatcher.py`、`app/services/scheduler_loop.py`、`app/services/flusher.py`、`app/services/kafka_publisher.py` 补齐派发/恢复/补跑、Cron 触发与权限撤销、租约回收、延迟搬运、异步刷盘及 Kafka 发布日志。

## 3. 测试与验收

- [x] 3.1 新增 `tests/test_logging.py`，覆盖 `text`/`json` 格式、`LOG_LEVEL` 过滤、`X-Request-ID` 透传与生成、任务全链路分级日志及 token/`payload`/`receipt` 零泄露校验。
- [x] 3.2 运行全量 `pytest` 与 `ruff check`，确认全部测试与代码风格检查通过。
