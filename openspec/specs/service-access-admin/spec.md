# service-access-admin Specification

## Purpose
为 `coffee-scheduler` 管理员提供通过 HTTP API 与 Web 后台管理服务身份（`ServiceIdentity`）、访问凭证（`ServiceCredential`）及操作授权（`ServiceGrant`）的能力，并与 `app.admin` CLI 保持一致的权限与作用域校验规则。

## Requirements

### Requirement: 身份自省接口返回当前会话凭证 ID
`GET /api/v1/auth/me` SHALL 在保留既有字段的基础上返回当前请求所使用的 `credential_id`（不含任何密文或摘要），供前端识别当前会话凭证。

#### Scenario: 管理员与业务服务查询自身身份
- **WHEN** 已认证调用方请求 `GET /api/v1/auth/me`
- **THEN** 响应状态码为 `200`，JSON 体包含 `service_name`、`business_id`、`administrator`、`grants` 以及当前凭证对应的 32 位 `credential_id`

### Requirement: 服务身份管理与防自锁保护
系统 SHALL 提供 `/api/v1/admin/services` 接口集，仅允许 `administrator=True` 的服务身份创建、查询、更新和删除服务身份，并防止管理员误操作导致自身或系统失去全部管理员权限。

#### Scenario: 非管理员访问被拒绝
- **WHEN** `administrator=False` 的服务身份请求任意 `/api/v1/admin/services*` 接口
- **THEN** 系统返回 `403 Forbidden`

#### Scenario: 创建与编辑服务身份
- **WHEN** 管理员提交合法的 `service_name` 创建服务身份
- **THEN** 系统返回 `201 Created` 及服务详情；若名称已存在则返回 `409 Conflict`
- **WHEN** 管理员通过 `PATCH /api/v1/admin/services/{service_name}` 更新 `business_id`（含显式置 `null` 清空）或 `administrator`
- **THEN** 系统持久化更新并返回更新后的服务详情

#### Scenario: 防自锁与最后管理员保护
- **WHEN** 管理员尝试降级自身或系统内最后一个管理员的 `administrator` 权限，或尝试删除自身或最后一个管理员
- **THEN** 针对自身操作返回 `400 Bad Request`，针对最后一个管理员操作返回 `409 Conflict`，且数据库状态保持不变

#### Scenario: 删除服务身份的引用校验与级联清理
- **WHEN** 目标服务仍被 `result_subscriptions`、`subscription_queues` 或 `cron_jobs.owner_service` 引用时发起 `DELETE`
- **THEN** 系统返回 `409 Conflict` 并说明阻塞原因
- **WHEN** 目标服务无上述引用且满足防自锁条件时发起 `DELETE`
- **THEN** 系统级联清理其凭证与授权并删除该服务身份，返回 `204 No Content`

### Requirement: 服务凭证签发、轮换与吊销
管理员 SHALL 能够查看服务凭证列表、签发新凭证（含平滑轮换）以及吊销历史凭证，且明文 Token 仅在签发响应中返回一次。

#### Scenario: 签发与轮换凭证
- **WHEN** 管理员调用 `POST /api/v1/admin/services/{service_name}/credentials`
- **THEN** 系统返回 `201 Created` 及包含 `credential_id`、`token`、`revoked=false` 的响应，且该 `token` 可立即用于 Bearer 鉴权；既有未吊销凭证保持有效以支持平滑轮换

#### Scenario: 吊销凭证与当前会话保护
- **WHEN** 管理员吊销非当前会话使用的凭证
- **THEN** 凭证 `revoked` 变为 `true`，后续使用该 Token 的请求返回 `401 Unauthorized`
- **WHEN** 管理员尝试吊销当前请求正在使用的 `credential_id`
- **THEN** 系统返回 `400 Bad Request`

### Requirement: 服务操作授权管理与作用域校验
管理员 SHALL 能够为服务添加或撤销 `ServiceGrant`，且 HTTP API 与 `app.admin` CLI 共享一致的作用域合法性校验。

#### Scenario: 添加与撤销合法授权
- **WHEN** 管理员通过 `POST /api/v1/admin/services/{service_name}/grants` 添加合法授权，或通过 `.../grants/revoke` 撤销授权
- **THEN** 授权立即生效或失效（对受控接口如 `monitor`/`submit` 产生实时鉴权变化），重复操作保持幂等

#### Scenario: 非法作用域组合被拒绝
- **WHEN** 管理员为 `metrics` 指定 `business_id`/`queue`/`task_type`，或为 `monitor`/`cron_read`/`cron_manage`/`dlq_read`/`dlq_retry` 指定 `task_type`，或传入未知 `operation`
- **THEN** 系统返回 `400 Bad Request`

### Requirement: Web 后台服务访问管理页面与双语支持
Web 后台 SHALL 提供 `/admin/services` 管理页面（仅管理员导航可见），支持服务账号 CRUD、凭证签发与一次性复制、授权增删及中英文切换。

#### Scenario: 管理员在后台完成服务管理全流程
- **WHEN** 管理员进入 `/admin/services` 页面创建服务、签发凭证并添加授权
- **THEN** 页面通过弹窗一次性展示并允许复制明文 Token，清晰标识当前账号与当前会话凭证，且 `zh-CN` / `en-US` 文案完整无缺失

### Requirement: 支持 task_delete 与 dlq_delete 细粒度删除授权

`app/core/access.py` 的 `OPERATIONS` SHALL 新增 `task_delete` 与 `dlq_delete` 操作类型，并在 `ServiceGrant.operation` 模型注释中同步记录。两者按 `business_id` 与 `queue` 维度控制权限，与 `task_retry`、`dlq_retry` 对称；`validate_grant_scope` MUST 拒绝为 `task_delete` 或 `dlq_delete` 附加 `event_type` 维度。

#### Scenario: 为服务授予 task_delete 或 dlq_delete 权限
- **WHEN** 管理员为某服务身份授予指定 `business_id` 和 `queue` 的 `task_delete` 或 `dlq_delete` 权限
- **THEN** `validate_grant_scope` 校验通过，该服务可在授权范围内执行对应的单条删除或死信批量删除操作。

#### Scenario: 拒绝为 dlq_delete 附加 event_type 作用域
- **WHEN** 请求为 `dlq_delete`（或 `task_delete`）配置非空 `event_type` 作用域
- **THEN** `validate_grant_scope` 抛出 `ValueError`，拒绝该授权组合。

#### Scenario: 管理员自动拥有删除权限
- **WHEN** `administrator=True` 的身份执行单条删除或死信批量删除
- **THEN** 无需显式 `ServiceGrant` 记录即可通过权限校验。
