# structured-logging Specification

## Purpose
TBD - created by archiving change add-structured-logging. Update Purpose after archive.

## Requirements

### Requirement: 统一可配置的结构化日志初始化

服务端 SHALL 基于 Python 标准库 `logging` 提供统一的日志初始化与结构化格式输出，支持通过环境变量 `LOG_LEVEL`（默认 `INFO`）控制输出级别、`LOG_FORMAT`（`text` 或 `json`）切换输出格式，并在 API 网关与独立 Scheduler 进程启动时初始化。

#### Scenario: 切换 JSON 与文本格式并按级别过滤
- **WHEN** 配置 `LOG_FORMAT=json` 且 `LOG_LEVEL=INFO`
- **THEN** 服务端输出的每条业务日志均为合法单行 JSON，包含时间戳、级别、模块名、事件名与上下文字段；`DEBUG` 日志被过滤，`INFO`/`WARNING`/`ERROR` 正常输出。

### Requirement: 轻量 X-Request-ID 请求追踪

API 网关 SHALL 为每个 HTTP 请求绑定请求追踪标识 `request_id`：若请求携带合法 `X-Request-ID` 则透传，否则自动生成；该标识 SHALL 通过响应头 `X-Request-ID` 返回，并自动注入本次请求链路产生的所有业务日志中。

#### Scenario: 透传与自动生成请求 ID
- **WHEN** 客户端携带 `X-Request-ID: req-123` 调用任务接口，或未携带该请求头调用任务接口
- **THEN** 携带时响应头与当次请求日志均包含 `req-123`；未携带时服务端自动生成非空 `request_id` 并在响应头与日志中保持一致。

### Requirement: 任务与调度全链路分级过程日志

服务端 SHALL 按分级策略记录任务提交、执行、派发、定时调度、刷盘及鉴权过程日志：高频正常操作（`submit`、`pull`、`heartbeat`、`ack`、常规 `pump`/刷盘批次）记 `DEBUG`；关键状态变化与生命周期（服务启停、进入 `DEAD`、重试/重跑/补跑、源任务完成与派发、Cron 触发、租约超时回收）记 `INFO`；业务与安全异常（401/403 鉴权拒绝、租约失效、回执冲突、超限回执、`nack`、Kafka 发布失败）记 `WARNING`；系统与存储故障记 `ERROR`。

#### Scenario: 任务正常流转与异常流转的分级日志
- **WHEN** 启用 `LOG_LEVEL=DEBUG` 提交任务、拉取、心跳、NACK 至进入死信，并触发一次无效凭证请求
- **THEN** 提交、拉取、心跳在 `DEBUG` 级别记录；NACK 与 401 鉴权失败在 `WARNING` 级别记录；进入死信在 `INFO` 级别记录，且均包含对应的调度元信息。

### Requirement: 日志脱敏与载荷安全边界

服务端所有级别的业务日志（含 `DEBUG`）SHALL 仅记录调度元信息，严禁输出 Bearer token 明文、凭证摘要、`payload` 正文及 `receipt` 正文。

#### Scenario: 敏感凭证与业务载荷不泄露到日志
- **WHEN** 在 `LOG_LEVEL=DEBUG` 下使用 Bearer token 提交包含敏感字段的 `payload` 并回报包含敏感字段的 `receipt`
- **THEN** 所有产生的日志记录中均不包含该 Bearer token 明文、`payload` 中的敏感值或 `receipt` 正文内容。
