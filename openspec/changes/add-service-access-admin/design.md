# Design: 服务身份、凭证与授权后台管理 (`add-service-access-admin`)

## 1. 认证上下文与 `credential_id` 传递

- `app/core/access.py` 中的 `Identity` dataclass 末尾新增 `credential_id: str | None = None`。
- `load_identity(session, service, *, lock=False, credential_id=None)` 接收并透传 `credential_id`。
- `authenticate(session, token)` 校验凭证通过后，将 `row.ServiceCredential.credential_id` 传入 `load_identity`。
- `GET /api/v1/auth/me` 的 `AuthMeResponse` 新增 `credential_id: str | None = None`，返回当前请求凭证 ID（不含 secret 或 digest）。

## 2. REST API 契约 (`/api/v1/admin/services`)

所有接口均挂载 `route_class=AuthenticatedRoute`，并在处理函数入口校验 `identity.administrator`（非管理员返回 `403 Forbidden`）。

### 2.1 服务身份管理
- `GET /api/v1/admin/services?business_id=&administrator=&search=`
  - 返回 `list[ServiceSummaryResponse]`：`service_name`、`business_id`、`administrator`、`active_credential_count`、`total_credential_count`、`grant_count`。
  - 按 `ServiceIdentity.name` 升序排列。
- `POST /api/v1/admin/services` (`201 Created`)
  - 请求体 `ServiceCreateRequest(extra="forbid")`：`service_name`（1–64 字符、无首尾空白）、`business_id`（可选，若提供则 1–64 字符无首尾空白）、`administrator`（bool，默认 `False`）。
  - 名称已存在返回 `409 Conflict`。
- `GET /api/v1/admin/services/{service_name}`
  - 返回 `ServiceDetailResponse`（含 `credentials` 与 `grants` 列表），不存在返回 `404`。
- `PATCH /api/v1/admin/services/{service_name}`
  - 请求体 `ServiceUpdateRequest(extra="forbid")`：`business_id: str | None = None`、`administrator: bool | None = None`。
  - 使用 `req.model_fields_set` 区分「未传 `business_id`」与「显式传 `null` 清空 `business_id`」。
  - 降级保护：当 `administrator` 显式设为 `False` 时：
    1. 若 `service_name == identity.service_name` -> `400 Bad Request`。
    2. 若当前该服务为管理员且系统中 `administrator=True` 的服务数 `<= 1` -> `409 Conflict`。
- `DELETE /api/v1/admin/services/{service_name}` (`204 No Content`)
  - 不存在 -> `404`。
  - 防自锁：`service_name == identity.service_name` -> `400 Bad Request`。
  - 最后管理员保护：若为管理员且系统管理员数 `<= 1` -> `409 Conflict`。
  - 引用校验：检查 `ResultSubscription.recipient_service`、`SubscriptionQueue.recipient_service`、`CronJob.owner_service` 是否存在引用；任意存在则返回 `409 Conflict` 并列出阻塞资源类型。
  - 级联清理顺序（兼容 SQLite 与 MySQL 外键约束）：先删除 `ServiceGrant` 与 `ServiceCredential`，再删除 `ServiceIdentity`。

### 2.2 凭证管理
- `GET /api/v1/admin/services/{service_name}/credentials` -> `list[CredentialResponse]`（仅 `credential_id`、`revoked`，严禁返回 `digest` 或明文）。
- `POST /api/v1/admin/services/{service_name}/credentials` (`201 Created`) -> `CredentialIssueResponse`（`credential_id`、`token`、`revoked: False`），复用 `issue_credential()`，同时支持首次签发与无停机轮换。
- `POST /api/v1/admin/services/{service_name}/credentials/{credential_id}/revoke` -> `CredentialResponse`
  - 服务不存在或凭证不属于该服务 -> `404`。
  - 若 `credential_id == identity.credential_id` -> `400 Bad Request`（禁止吊销当前会话正在使用的凭证）。
  - 将 `revoked` 置为 `True`。

### 2.3 授权管理
- 复用 `app/core/access.py` 中抽离的 `validate_grant_scope(operation, business_id, queue, task_type)`：
  - `operation` 必须属于 `OPERATIONS`。
  - `operation == "metrics"` 不允许限定 `business_id`、`queue` 或 `task_type`。
  - `operation in {"monitor", "cron_read", "cron_manage", "dlq_read", "dlq_retry"}` 不允许限定 `task_type`。
- `POST /api/v1/admin/services/{service_name}/grants` (`201 Created`) -> `GrantResponse`，幂等写入。
- `POST /api/v1/admin/services/{service_name}/grants/revoke` (`204 No Content`)，幂等撤销。

## 3. 前端页面与交互设计

- **路由与导航**：新增 `/admin/services`，侧边栏「调度与配置」分组下增加 `adminOnly` 入口（`Users` 图标）。
- **页面组件（`web/src/features/services/`）**：
  - `ServicesPage`：非管理员显示 `ShieldAlert` 无权限提示；支持名称搜索、`business_id` 筛选、角色筛选；表格标注「当前账号」Badge，提供「管理」「编辑」「删除（带确认弹窗，当前账号禁用）」按钮。
  - `ServiceFormDialog`：创建与编辑复用，编辑模式下 `service_name` 只读，当前账号编辑时禁止关闭管理员开关。
  - `ServiceDetailDrawer`：右侧抽屉含两个 Tab：
    - **凭证管理**：签发/轮换按钮 + 一次性明文 Token 展示与复制弹窗（关闭前提示不再展示）；凭证列表标注「当前会话」Badge，非当前会话且未吊销的凭证支持吊销确认。
    - **权限授权**：新增授权表单（根据所选 `operation` 自动禁用并清空不适用的作用域输入框，如 `metrics` 禁用全部作用域、`monitor`/`cron_*`/`dlq_*` 禁用 `task_type`）+ 授权列表与撤销操作。
