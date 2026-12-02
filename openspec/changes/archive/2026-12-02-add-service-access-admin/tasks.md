# Tasks: add-service-access-admin

- [x] 1. 在 `app/core/access.py` 中为 `Identity` 增加 `credential_id`，在 `authenticate()` 注入当前凭证 ID，并抽离 `validate_grant_scope()` 供 `app/admin.py` 与 HTTP API 复用
- [x] 2. 在 `app/api/v1/auth.py` 的 `AuthMeResponse` 中返回 `credential_id`，并同步更新 `tests/test_admin_ui_apis.py`
- [x] 3. 新增 `app/api/v1/services.py` 实现 `/api/v1/admin/services` 服务 CRUD、防自锁/最后管理员保护及引用校验逻辑，并在 `app/main.py` 注册路由
- [x] 4. 在 `app/api/v1/services.py` 实现凭证列表/签发/吊销（含当前会话凭证保护）与授权添加/撤销接口
- [x] 5. 新增 `tests/test_service_access_admin.py` 覆盖权限边界、CRUD、防自锁、引用拦截、凭证生命周期与授权作用域校验
- [x] 6. 更新 `web/src/api/auth.ts` 并新增 `web/src/api/services.ts` 封装服务访问管理 API 与操作枚举
- [x] 7. 实现 `web/src/features/services/ServicesPage.tsx` 与 `ServiceFormDialog.tsx`（列表、筛选、创建、编辑、删除确认与自锁禁用）
- [x] 8. 实现 `web/src/features/services/ServiceDetailDrawer.tsx`（凭证签发/一次性 Token 复制弹窗/吊销、授权添加联动作用域禁用/撤销）
- [x] 9. 更新 `web/src/routes/router.tsx`、`web/src/components/layout/AppSidebar.tsx` 及 `zh-CN.json` / `en-US.json` 国际化文案
- [x] 10. 运行 `uv run ruff check app tests`、`uv run pytest`、`cd web && npm run typecheck && npm run build` 以及构建后 `tests/test_web_static_serving.py` 全量验证
