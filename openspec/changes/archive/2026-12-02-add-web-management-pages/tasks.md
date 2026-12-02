## 1. 管理域 API 模块与 Cron 预览依赖

- [x] 1.1 在 `web/package.json` 引入 `cronstrue` 与 `cron-parser`，在 `web/src/api/` 新增 `cron-jobs.ts`、`task-types.ts` 与 `subscriptions.ts`。

## 2. 配置管理页面实现

- [x] 2.1 实现 `/cron-jobs` 页面（筛选列表、行内启停 Switch、删除确认、含语义解释/未来 5 次触发预览/CodeMirror Payload 编辑的新建与编辑抽屉）。
- [x] 2.2 实现 `/admin/task-types` 页面（管理员专属筛选列表、支持结构化规则/JSON 模式的新建编辑抽屉与 409 删除冲突提示）。
- [x] 2.3 实现 `/admin/subscriptions` 页面（管理员专属筛选列表、开通订阅弹窗与行内启停 Switch）。
- [x] 2.4 补全 `web/src/i18n/zh-CN.json` 与 `en-US.json` 中配置管理模块的双语词条。

## 3. 单容器静态托管与 Dockerfile 集成

- [x] 3.1 在 `app/core/config.py` 新增 `web_dist_dir` 配置，并在 `app/main.py` 实现 `web/dist` 存在时的 `/assets` 挂载与根路径 `/` SPA fallback（保证 `/api/*` 等后端路由隔离）。
- [x] 3.2 更新 `Dockerfile`，新增 `node:22-alpine AS web-builder` 阶段构建 `web/dist` 并复制到运行镜像 `/app/web/dist`。

## 4. 自动化测试与全量验收

- [x] 4.1 新增 `tests/test_web_static_serving.py`，验证 `web/dist` 挂载、SPA fallback、静态资源访问与 `/api/*` 404 隔离。
- [x] 4.2 运行前端 `npm run typecheck && npm run build` 与后端 `pytest -q && ruff check app/ tests/`，确认全部通过。
