# Design: 配置管理页面与单容器一体部署集成设计

## 1. 配置管理页面设计

### 1.1 Cron 定时任务（`/cron-jobs`）
- **依赖库**：`cronstrue`（支持 `zh_CN` / `en` locale）+ `cron-parser`。
- **交互细节**：
  - 表单输入 `cron_expr` 时实时计算并展示：
    1. 人类可读语义（如「每天凌晨 02:00」/ "At 02:00 AM"）；
    2. 未来 5 次触发时间预览（遵循 `uiStore.timezone` 本地/UTC 切换）；
    3. 表达式非法时即时标红提示并禁用提交。
  - 列表行内 Switch 直接调用 `PATCH /api/v1/cron-jobs/{job_id}` 切换 `enabled`；编辑抽屉支持更新 `queue`、`priority`、`cron_expr`、`payload`、`max_retries`、`lease_seconds`。

### 1.2 任务类型配置（`/admin/task-types`）
- **权限**：仅 `administrator === true` 可见与操作。
- **表单结构**：
  - 新建时可编辑 `business_id` 与 `task_type`；编辑已有记录时主键只读，调用 `PUT /api/v1/admin/task-types/{business_id}/{task_type}`。
  - `default_services` 与 `shared_grants` 规则列表提供「结构化表单行增删」与「JSON 编辑」两种模式，前端按后端契约校验必填字段（`recipient_service`、`step`、`queue`、`delivery_mode`，以及 Kafka 模式的 `kafka_topic` 与 `kafka_handoff_confirmed`）。
  - 删除返回 `409` 时在页面/弹窗中提示先停用或清理关联订阅。

### 1.3 结果订阅管理（`/admin/subscriptions`）
- **权限**：仅 `administrator === true` 可见与操作。
- **交互细节**：
  - 新建订阅弹窗提交 `POST /api/v1/admin/subscriptions`（`business_id`、`task_type`、`recipient_service`、`step`、`queue`），将 `400` / `409` 后端 `detail` 准确展示在表单错误提示中。
  - 列表行内 Switch 调用 `PATCH /api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}` 切换 `enabled`，页面顶部附注提示「停用订阅仅停止后续新完成任务的派发，不影响已确认任务的领取」。

---

## 2. FastAPI 根路径 `/` 静态托管与 SPA Fallback

### 2.1 配置项（`app/core/config.py`）
- 新增 `web_dist_dir: str = "web/dist"`（可通过环境变量 `WEB_DIST_DIR` 覆盖）。

### 2.2 路由注册顺序（`app/main.py`）
在所有 API 路由（`auth_router`、`workers_router`、`task_types_router`、`subscriptions_router`、`tasks_router`、`cron_router`、`deliveries_router`）、`/metrics` 与 `/health` 注册**之后**：
1. 检查 `dist_path = Path(cfg.web_dist_dir)` 且 `(dist_path / "index.html").is_file()` 是否成立；若不存在（如纯后端测试或未构建前端的开发环境），跳过挂载，不影响任何现有接口。
2. 若存在：
   - 当 `(dist_path / "assets").is_dir()` 时，挂载 `application.mount("/assets", StaticFiles(directory=dist_path / "assets"), name="web-assets")`。
   - 注册 catch-all GET 路由 `@application.get("/{full_path:path}", include_in_schema=False)`：
     - 若 `full_path == "api" or full_path.startswith("api/")`：显式 `raise HTTPException(status_code=404, detail="Not Found")`，防止未知 API 路径误返回 `index.html`。
     - 路径安全校验：解析 `(dist_path / full_path).resolve()`，确保仍在 `dist_path.resolve()` 目录内；若对应静态文件存在（如 `favicon.svg`、`robots.txt`），返回 `FileResponse`；否则返回 `FileResponse(dist_path / "index.html")` 以支持 TanStack Router 前端历史路由刷新。

---

## 3. `Dockerfile` 多阶段构建

```dockerfile
# ---------- build web ----------
FROM node:22-alpine AS web-builder
WORKDIR /web
COPY web/package.json web/package-lock.json* ./
RUN npm ci || npm install
COPY web/ ./
RUN npm run build

# ---------- build python ----------
FROM python:3.12-slim AS builder
...

# ---------- runtime ----------
FROM python:3.12-slim
...
COPY --from=web-builder /web/dist /app/web/dist
```

---

## 4. 验证方案

- **前端**：在 `web/` 运行 `npm run typecheck && npm run build`。
- **后端**：新增 `tests/test_web_static_serving.py`，使用 `tmp_path` 构造临时 `web/dist`（含 `index.html`、`assets/app.js`）传入 `Settings(web_dist_dir=...)` 验证 `/`、`/tasks`（SPA fallback）、`/assets/app.js`、`/health` 与 `/api/v1/nonexistent`（404 JSON）行为。
- **全量检查**：运行 `pytest -q` 与 `ruff check app/ tests/`，确认全部通过。
