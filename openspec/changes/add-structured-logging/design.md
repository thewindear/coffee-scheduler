# Design: 服务端分级结构化日志与请求追踪设计

## 1. 配置与初始化（`app/core/logging.py` + `app/core/config.py`）

在 `Settings` 中新增两项配置：

| 环境变量 | 字段名 | 默认值 | 可选值 / 说明 |
| :--- | :--- | :--- | :--- |
| `LOG_LEVEL` | `log_level` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` / `CRITICAL`（大小写不敏感） |
| `LOG_FORMAT` | `log_format` | `text` | `text`（人类可读 `key=value` 文本行）或 `json`（单行 JSON，便于日志平台采集） |

在 `app/core/logging.py` 中提供：
- `request_id_var: ContextVar[str | None]`：保存当前 HTTP 请求的 `request_id`，后台任务协程中为 `None`。
- `configure_logging(level: str, fmt: str)`：幂等配置根日志器（输出到标准输出/标准错误流），统一使用自定义 `StructuredFormatter`（支持 `text` 与 `json` 两种格式），自动合入 `request_id` 与通过 `extra={"fields": {...}}`（或专用辅助函数 `log_event(logger, level, event, **fields)`）传入的结构化上下文字段。
- 在 `app/main.py`（`create_app` / `lifespan` 启动）和 `app/worker_scheduler.py`（`run_worker_scheduler` 启动）调用 `configure_logging(cfg.log_level, cfg.log_format)`。

## 2. 轻量 `X-Request-ID` 请求追踪中间件

在 `app/main.py` 中注册轻量 HTTP 中间件：
1. 读取请求头 `X-Request-ID`；若缺失或为空（或超长/含非法换行符），则生成新的短 UUID / 十六进制请求 ID。
2. 通过 `request_id_var.set(rid)` 绑定到当前协程上下文，并在 `finally` 中 `reset`。
3. 将同一个 `X-Request-ID` 写回响应头，方便调用方将接口报错与服务端日志串联排查。

## 3. 事件与日志级别分级规范

为兼顾高吞吐性能与可观测性，按四级严格划分：

| 级别 | 适用场景 | 典型事件与模块 |
| :--- | :--- | :--- |
| `DEBUG` | 高频正常热路径 | `task_submitted`、`task_batch_submitted`、`task_pulled`、`task_heartbeat`、`task_acked`、`delay_pumped`、`flusher_flushed`（单批统计） |
| `INFO` | 关键状态变化与生命周期 | `service_started`、`service_stopped`、`task_dead`（进入死信）、`task_retried`、`task_rerun`、`source_task_completed`（含 `dispatch_count`）、`delivery_dispatched`、`delivery_reconciled`、`delivery_rerun`、`cron_triggered`、`lease_reaped` |
| `WARNING` | 业务异常与安全拒绝 | `auth_failed`（401）、`auth_forbidden`（403，含 HTTPS 要求与越权）、`lease_rejected`（heartbeat/ack/nack 租约失效或归属不匹配）、`receipt_conflict`、`receipt_too_large`、`task_nacked`（触发重试或死信）、`cron_permission_revoked`、`kafka_publish_failed` |
| `ERROR` | 系统与基础设施故障 | `scheduler_loop_error`、`flusher_flush_error`、`delivery_dispatch_error`、未捕获服务端异常（带堆栈 `exc_info`） |

## 4. 脱敏与载荷安全边界

- **允许记录的元信息白名单**：`event`、`request_id`、`method`、`path`、`status_code`、`task_id`、`source_task_id`、`parent_task_id`、`rerun_of_task_id`、`completion_id`、`dispatch_id`、`processing_task_id`、`cron_job_id`、`cron_name`、`queue`、`target_queue`、`task_kind`、`task_type`、`business_id`、`business_request_id`、`service_name`、`worker_service`、`recipient_service`、`step`、`worker_id`、`lease_generation`、`retry_count`、`max_retries`、`status`、`delivery_mode`、`dispatch_kind`、`dispatch_count`、`batch_size`、`count`、`operation`、`reason`、`error`。
- **严禁记录的内容（含 `DEBUG` 级别）**：
  - `Authorization` 请求头与 Bearer token 明文
  - `service_credentials.digest` 等凭证校验摘要
  - 任务 `payload` 正文与回执 `receipt` / `summary` / `artifacts` / `extra` 正文（仅可记录 `receipt_bytes` 等数值度量）

## 5. 验证方案

新增 `tests/test_logging.py`，验证：
1. `configure_logging` 的 `text` 与 `json` 两种格式输出合法，字段完整，且遵守 `LOG_LEVEL` 过滤规则。
2. `X-Request-ID` 中间件支持透传客户端请求头、自动生成缺失 ID、在响应头回传并在同请求日志中自动附带 `request_id`。
3. 端到端触发核心链路（提交、拉取、心跳、ACK、NACK 进入重试/死信、租约失配、401/403 鉴权拒绝、源任务完成与派发），断言对应 `DEBUG`/`INFO`/`WARNING` 事件按预期记录。
4. 端到端断言所有级别的捕获日志中均不包含请求使用的 Bearer token 明文、测试任务 `payload` 中的敏感值或 `receipt` 正文内容。
5. 全量 `pytest` 与 `ruff check` 通过。
