# Tasks

## 1. 后端配置、COS 存储抽象与接口

- [x] 1.1 在 `pyproject.toml` 新增 `cos-python-sdk-v5` 依赖，并在 `app/core/config.py`、`.env.example`、`.env.prod.example` 新增 `COS_SECRET_ID`、`COS_SECRET_KEY`、`COS_BUCKET`、`COS_REGION`、`COS_DOMAIN`、`COS_SCHEME`、`COS_PRESIGN_EXPIRES_SECONDS`、`COS_PREVIEW_MAX_BYTES` 配置项；验证配置可正确加载且默认值符合 spec（300s / 2MB / https）。
- [x] 1.2 新增 `app/schemas/artifacts.py` 定义 `ArtifactAccessRequest`、`ArtifactDownloadUrlResponse` 与 `ArtifactPreviewResponse`；验证 Pydantic 校验与类型导出无误。
- [x] 1.3 新增 `app/services/artifact_storage.py` 实现 `ArtifactStorageProvider` 抽象、`CosArtifactStorage`（含 URI 与 `meta` 优先级解析、客户端按 `(region, scheme, domain)` 复用、`presign_download_url` 不强制 `attachment`、`fetch_preview` 走 `asyncio.to_thread` 流式拉取 + gzip 自动识别解压 + 大小/压缩流双重上限防护）；编写并运行单元测试覆盖各种 URI 格式、优先级、未配置 `503`、不支持存储 `400`、缺失 `bucket`/`region` `400`、`.json.gz` 正常解压、超限截断与非 UTF-8 `unsupported`。
- [x] 1.4 在 `app/api/v1/tasks.py` 与 `app/api/v1/events.py` 新增 `POST /api/v1/tasks/{task_id}/artifacts/download-url`、`POST /api/v1/tasks/{task_id}/artifacts/preview`、`POST /api/v1/events/{event_id}/artifacts/download-url`、`POST /api/v1/events/{event_id}/artifacts/preview` 四个接口，复用现有任务/事件权限校验并严格校验 `(storage, uri)` 归属；验证 OpenAPI `/docs` 正常注册路由。
- [x] 1.5 编写 API 层测试覆盖任务（`payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts`）与事件的归属校验、跨任务/伪造 `uri` 返回 `404`、无权限返回 `403`、未配置 COS 返回 `503`、不支持存储返回 `400` 以及正常返回预签名 URL 和预览响应；运行 `uv run pytest` 全部通过。

## 2. 前端 API、产物组件、详情抽屉接入与国际化

- [x] 2.1 在 `web/src/api/tasks.ts` 与 `web/src/api/events.ts` 新增产物预签名下载与在线预览的类型及请求方法（`createTaskArtifactDownloadUrl`、`previewTaskArtifact`、`createEventArtifactDownloadUrl`、`previewEventArtifact`）；验证 TypeScript 类型检查无报错。
- [x] 2.2 新增可复用组件 `web/src/components/common/ArtifactList.tsx`（含预览弹窗），展示 `storage`、`filename`、`uri`（支持复制）以及「预览」「下载」按钮；支持 `json`（复用 `JsonViewer`）、`text`（含截断警告提示条）、`unsupported`（提示下载原文件）、弹窗拦截降级提示，以及弹窗内「下载原文件」；在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补齐对称的中英文文案。
- [x] 2.3 在 `web/src/features/tasks/TaskDetailDrawer.tsx`（`payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts` 非空时）与 `web/src/features/events/EventDetailDrawer.tsx`（`artifacts` 标签页非空时）接入 `ArtifactList`，保留原有 `JsonViewer` 与事件过期/删除提示，空数组时不渲染多余操作列表。

## 3. 集成验证

- [x] 3.1 在 `web/` 下执行 `npx tsc --noEmit` 与 `npm run build`，确认前端零类型错误且构建通过。
- [x] 3.2 运行相关后端测试与 lint（`uv run pytest tests/ -k artifact` 及 `uv run ruff check app/ tests/`），确认全部通过。
