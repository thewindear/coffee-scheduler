# admin-ui-apis Specification

## Purpose
TBD - created by archiving change add-admin-ui-apis. Update Purpose after archive.

## Requirements

### Requirement: 当前身份与授权范围自省接口

服务端 SHALL 提供 `GET /api/v1/auth/me` 接口，允许任意持有有效 Bearer Token 的服务查询自身身份信息与授权列表，用于后台 UI 登录校验与基于权限的界面控制，且不得返回任何凭证明文或摘要。

#### Scenario: 管理员与普通业务服务查询自身身份
- **WHEN** 已签发凭证的管理员或普通业务服务携带有效 `Authorization: Bearer <token>` 请求 `GET /api/v1/auth/me`
- **THEN** 服务端返回 HTTP 200，包含 `service_name`、`business_id`、`administrator` 标志及完整的 `grants` 列表（每项含 `operation`、`business_id`、`queue`、`task_type`）。

#### Scenario: 无效或缺失凭证访问被拒绝
- **WHEN** 请求未携带有效 Bearer Token 或凭证已被吊销时调用 `GET /api/v1/auth/me`
- **THEN** 服务端返回 HTTP 401 拒绝访问。

### Requirement: 授权范围内的队列汇总查询接口

服务端 SHALL 提供 `GET /api/v1/queues` 接口，要求调用方具备 `monitor` 授权，聚合发现 Redis 活跃队列与 MySQL 已配置队列，仅返回调用方授权范围内的队列实时水位统计。

#### Scenario: 按授权范围汇总队列统计
- **WHEN** 具备全局或限定范围 `monitor` 权限的服务请求 `GET /api/v1/queues`
- **THEN** 服务端返回 HTTP 200 及排序后的 `QueueStatsResponse` 列表，仅包含其被授权监控的队列，且统计计数遵循其业务作用域隔离规则。

#### Scenario: 无监控权限访问被拒绝
- **WHEN** 不具备 `monitor` 权限且非管理员的服务请求 `GET /api/v1/queues`
- **THEN** 服务端返回 HTTP 403 拒绝访问。

### Requirement: 任务列表多维筛选增强

`GET /api/v1/tasks` 接口 SHALL 支持可选查询参数 `business_id` 与 `task_type`，与现有 `queue`、`status`、`worker_id`、时间范围及游标分页协同生效，同时严格受调用方 `task_read` 授权范围约束。

#### Scenario: 按业务标识与任务类型组合筛选任务
- **WHEN** 具备 `task_read` 权限的服务在 `GET /api/v1/tasks` 中传入 `business_id` 与 `task_type` 参数
- **THEN** 服务端仅返回同时满足调用方 `task_read` 作用域与指定 `business_id`、`task_type` 条件的任务记录，且保持现有游标分页与时间跨度校验行为。

### Requirement: 结果订阅管理员 HTTP API

服务端 SHALL 提供管理员专用的结果订阅管理接口 `/api/v1/admin/subscriptions`（`GET` 列表、`POST` 开通、`PATCH` 启停），复用核心订阅校验逻辑并严格校验管理员身份。

#### Scenario: 管理员查询、开通与启停结果订阅
- **WHEN** 管理员调用 `POST /api/v1/admin/subscriptions` 开通订阅，并调用 `GET` 查询或 `PATCH` 切换 `enabled` 状态
- **THEN** 服务端分别返回 HTTP 201 / 200 及持久化后的订阅记录，且状态变更立即对后续源任务派发可见。

#### Scenario: 非管理员访问或订阅冲突校验
- **WHEN** 非管理员调用 `/api/v1/admin/subscriptions` 接口，或管理员提交存在队列冲突、任务类型未启用派发或不存在的订阅路径时
- **THEN** 服务端分别返回 HTTP 403、409、400 或 404 错误响应。
