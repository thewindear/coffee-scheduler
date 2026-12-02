# Change: 为服务身份、凭证与授权补齐后台管理 API 与 Web UI

## Why

当前 `coffee-scheduler` 已通过 React + TypeScript 后台提供了任务、DLQ、队列、Worker、Cron、任务类型与结果订阅的可视化管理，但服务访问控制体系（`ServiceIdentity`、`ServiceCredential`、`ServiceGrant`）仍完全停留在部署侧 CLI `python -m app.admin` 中。管理员在日常运维中需要频繁：

1. **管理服务账号**：查看服务归属业务与管理员角色、新建或编辑服务身份、清理无引用的废弃服务账号。
2. **签发、轮换与吊销凭证**：为接入服务签发或轮换 Bearer Token，并在凭证泄露或下线时及时吊销。
3. **配置细粒度授权（Grants）**：在后台可视化增删 11 类操作（`submit`、`pull`、`task_read`、`task_retry`、`task_rerun`、`dlq_read`、`dlq_retry`、`monitor`、`metrics`、`cron_read`、`cron_manage`）及其业务/队列/任务类型作用域，与 CLI 保持一致的作用域校验规则。

早期 `add-admin-ui-apis` 曾将服务身份与凭证管理暂列为 Non-goal；本次 `add-service-access-admin` 是经过确认的能力演进，在严格保持部署级管理员权限边界、防自锁保护（禁止删除/降级自身或最后一个管理员、禁止吊销当前会话凭证）及凭证明文仅签发时返回一次的安全前提下，将服务访问管理完整纳入后台。

## What Changes

- **扩展鉴权上下文与自省接口（`app/core/access.py`、`app/api/v1/auth.py`）**：
  - `Identity` 新增可选字段 `credential_id`（默认 `None`），并在 `authenticate()` 中注入当前请求的 `credential_id`。
  - `GET /api/v1/auth/me` 新增只读字段 `credential_id`，供前端识别当前会话凭证并防止误吊销自身凭证。
  - 从 `app/admin.py` 抽离共享函数 `validate_grant_scope()` 至 `app/core/access.py`，确保 CLI 与 HTTP API 校验规则完全一致。
- **新增服务访问管理 Admin HTTP API（`app/api/v1/services.py`、`app/main.py`）**：
  - `GET /api/v1/admin/services`：列表查询（支持 `business_id`、`administrator`、`search` 筛选及凭证/授权计数聚合）。
  - `POST /api/v1/admin/services`：创建服务身份。
  - `GET /api/v1/admin/services/{service_name}`：获取服务详情（含凭证摘要列表与授权列表）。
  - `PATCH /api/v1/admin/services/{service_name}`：更新服务归属 `business_id` 或 `administrator` 角色（含防自锁与最后管理员保护）。
  - `DELETE /api/v1/admin/services/{service_name}`：删除服务身份（含防自锁、最后管理员保护、`result_subscriptions` / `subscription_queues` / `cron_jobs` 引用校验及级联清理凭证与授权）。
  - `GET /api/v1/admin/services/{service_name}/credentials`、`POST .../credentials`、`POST .../credentials/{credential_id}/revoke`：凭证列表、签发/轮换（一次性返回明文 Token）与吊销（禁止吊销当前会话凭证）。
  - `POST /api/v1/admin/services/{service_name}/grants`、`POST .../grants/revoke`：添加与撤销操作授权。
- **新增 Web 后台管理页面与国际化（`web/src/`）**：
  - 在 `web/src/api/services.ts` 封装服务管理 API，更新 `web/src/api/auth.ts`。
  - 新增 `/admin/services` 路由与侧边栏导航入口（仅管理员可见）。
  - 实现 `ServicesPage`、`ServiceFormDialog`、`ServiceDetailDrawer`（凭证管理与权限授权双标签页、一次性 Token 复制弹窗、当前账号/当前会话标识）。
  - 同步补齐 `zh-CN.json` 与 `en-US.json` 文案并重新构建 `web/dist`。
- **补充自动化测试（`tests/test_service_access_admin.py`、`tests/test_admin_ui_apis.py`）**：
  - 覆盖权限边界（401/403）、CRUD 校验、防自锁与最后管理员保护、删除引用拦截、凭证签发/轮换/吊销、Grant 作用域校验及端到端生效验证。

## 不包含 / Non-goals

- 不修改任何数据库表结构或新增 Alembic 迁移（继续复用 `service_identities`、`service_credentials`、`service_grants` 现有字段，不额外新增凭证 `label` 或 `created_at` 列）。
- 不引入用户名/密码登录、JWT 或 Cookie Session 认证体系（后台继续复用现有 `Authorization: Bearer <token>` 机制）。
- 不包含队列管理（`queues` 建表、CRUD、暂停/恢复消费与安全删除将由独立 change `add-queue-management` 承接）。
- 不新增持久化管理操作审计日志表或审计日志页面。

## Impact

- 涉及后端文件：`app/core/access.py`、`app/admin.py`、`app/api/v1/auth.py`、`app/api/v1/services.py`（新增）、`app/main.py`。
- 涉及前端文件：`web/src/api/auth.ts`、`web/src/api/services.ts`（新增）、`web/src/features/services/`（新增）、`web/src/routes/router.tsx`、`web/src/components/layout/AppSidebar.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`、`web/dist`。
- 涉及测试文件：`tests/test_admin_ui_apis.py`、`tests/test_service_access_admin.py`（新增）。
- 向后兼容：`Identity.credential_id` 默认为 `None`，`GET /api/v1/auth/me` 仅增量添加可选字段，不影响既有调度、Worker、SDK 与 CLI 行为。
