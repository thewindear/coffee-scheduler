# dynamic-task-type-config Specification

## Purpose
TBD - created by archiving change dynamic-task-type-config. Update Purpose after archive.

## Requirements

### Requirement: MySQL 持久化的动态任务类型配置

服务端 SHALL 将所有源任务类型配置持久化存储于 MySQL `task_type_configs` 表（以 `(business_id, task_type)` 为主键），并彻底移除静态环境变量 `DELIVERY_CONFIG_JSON`。所有任务提交路由、源任务完成派发、下游订阅校验与后台派发循环 SHALL 直接从数据库读取最新配置，确保多实例环境下配置变更零延迟强一致生效。

#### Scenario: 运行中动态新增 task_type 无需重启即可提交与派发
- **WHEN** 服务在未配置 `DELIVERY_CONFIG_JSON` 的情况下启动，管理员动态创建一个 `(business_id, task_type)` 配置并开通下游订阅，随后业务方提交该 `task_type` 任务
- **THEN** 任务无需重启服务即可被路由至配置的源队列，采集完成 ACK 后立即按最新配置触发下游派发。

#### Scenario: 动态修改配置立即对后续执行生效
- **WHEN** 管理员动态更新已有 `task_type` 的 `delivery_enabled`、`artifact_retention_seconds` 或 `e2e_timeout_seconds`
- **THEN** 后续完成的源任务立即按更新后的配置执行（例如 `delivery_enabled=false` 时不再创建下游派发记录）。

### Requirement: 管理员 HTTP API 与 CLI 动态管理入口

服务端 SHALL 同时提供管理员 HTTP API（`/api/v1/admin/task-types`，要求调用方具备管理员身份）与 `python -m app.admin` CLI 子命令（`upsert-task-type`、`list-task-types`、`delete-task-type`），共用同一套业务规则校验逻辑，支持增、改、查、删操作。

#### Scenario: 非管理员访问配置管理接口被拒绝
- **WHEN** 普通服务 Token 调用 `PUT`、`GET` 或 `DELETE /api/v1/admin/task-types` 相关接口
- **THEN** 服务端返回 HTTP 403 拒绝访问。

#### Scenario: 配置规则与关联订阅完整性保护
- **WHEN** 管理员尝试在 `default_services` 中配置 HTTP 模式规则、使用与下游处理队列冲突的队列名，或删除仍存在关联 `result_subscriptions` 的 `task_type`
- **THEN** 服务端拒绝该写操作并返回明确的客户端错误（HTTP 400 或 409）。
