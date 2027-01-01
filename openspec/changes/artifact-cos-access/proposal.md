# Proposal

## Why

当前任务与事件中携带的 `artifacts`（如腾讯云 COS 私有读写对象 `2027-01-01/advertiser_ad_detail/15087023444_1107321335657194.json.gz`）在 Web 管理后台详情抽屉中仅以原始 JSON 文本展示，排查数据时需要手动登录云控制台定位、下载并解压文件，效率很低。补齐按需预签名直链下载与后端代理在线预览（自动解压 `.gz` 并通过 `JsonViewer` 展示）能力，可让运维和开发人员在后台直接查看和获取产物数据。

## What Changes

- **对象存储配置与抽象**：
  - 在 `app/core/config.py`、`.env.example`、`.env.prod.example` 新增腾讯云 COS 环境变量：`COS_SECRET_ID`、`COS_SECRET_KEY`、`COS_BUCKET`、`COS_REGION`、`COS_DOMAIN`（可选，默认走腾讯云标准公网域名）、`COS_SCHEME`（默认 `https`）、`COS_PRESIGN_EXPIRES_SECONDS`（默认 `300`）、`COS_PREVIEW_MAX_BYTES`（默认 `2097152`，即 2MB）。
  - 在 `pyproject.toml` 引入 `cos-python-sdk-v5`，实现轻量的 `ArtifactStorageProvider` / `ArtifactSigner` 抽象及 `CosArtifactStorage` 实现，便于后续按需扩展其他云存储。
  - 针对 `storage="cos"`（大小写不敏感）兼容解析纯对象路径（如 `2027-01-01/.../*.json.gz`）、`cos://<bucket>/<key>` 以及 `https://<bucket>.cos.<region>.myqcloud.com/<key>`；`bucket` 与 `region` 解析优先级为：`URI > meta > .env 默认值`。
- **后端安全接口**：
  - 新增按需预签名下载接口：
    - `POST /api/v1/tasks/{task_id}/artifacts/download-url`
    - `POST /api/v1/events/{event_id}/artifacts/download-url`
    - 复用现有 `task_read` / 事件访问权限校验，并严格校验请求中的 `(storage, uri)` 确实属于该任务（`payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts`）或该事件的 `artifacts`；生成默认 300 秒有效的 COS 预签名链接（不强制 `Content-Disposition: attachment`）。
  - 新增后端代理在线预览接口：
    - `POST /api/v1/tasks/{task_id}/artifacts/preview`
    - `POST /api/v1/events/{event_id}/artifacts/preview`
    - 复用相同的权限与归属校验，由后端从 COS 流式拉取对象（规避浏览器 CORS 限制），自动检测 `.gz` 后缀或 gzip 魔数并流式解压，受 `COS_PREVIEW_MAX_BYTES` 大小保护，返回结构化 JSON（供前端 `JsonViewer` 渲染）、纯文本（含 `truncated` 截断标记）或不可预览提示。
  - 未配置 COS 凭证时返回 `503`，不支持的 `storage` 返回 `400`，任务/事件或归属产物不存在时返回 `404`。
- **前端产物列表与预览弹窗**：
  - 抽离可复用的产物列表与预览弹窗组件，接入：
    - `TaskDetailDrawer.tsx`：在 `payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts` 非空时展示独立产物列表（保留原有 `JsonViewer`）。
    - `EventDetailDrawer.tsx`：在 `artifacts` 标签页产物非空时展示独立产物列表（保留过期/删除提示与原有 `JsonViewer`）。
  - 每条产物提供「预览」（弹窗内使用 `JsonViewer` 或文本展示，并附带下载原文件按钮）和「下载」（新标签页打开预签名直链，并处理浏览器弹窗拦截降级提示）两个按钮。
  - 当后端未配置 COS 或遇到非 `cos` 存储时，仍展示产物列表，并在操作时给出明确提示。

## Capabilities

### New Capabilities

- `artifact-access`: 私有对象存储产物的环境变量配置、URI/元数据解析、归属校验、按需预签名下载链接生成与后端代理在线预览（含 `.gz` 自动流式解压与大小保护）。

### Modified Capabilities

- `add-web-monitoring-pages`: `TaskDetailDrawer` 在 `payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts` 非空时展示产物列表，支持在线预览弹窗与新标签页预签名下载。
- `web-ui-events`: `EventDetailDrawer` 的 `artifacts` 标签页在产物非空时复用产物列表组件，支持在线预览弹窗与新标签页预签名下载。

## Impact

- 依赖与配置：`pyproject.toml`、`.env.example`、`.env.prod.example`、`app/core/config.py`
- 后端代码：`app/services/artifact_storage.py`（新增）、`app/schemas/artifacts.py`（新增或合入 `tasks.py`/`events.py`）、`app/api/v1/tasks.py`、`app/api/v1/events.py`
- 前端代码：`web/src/api/tasks.ts`、`web/src/api/events.ts`、`web/src/components/common/ArtifactList.tsx`（新增）、`web/src/features/tasks/TaskDetailDrawer.tsx`、`web/src/features/events/EventDetailDrawer.tsx`、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`
- 测试：后端单元测试与前端构建/类型检查
- 数据库与迁移：**无变更**（不修改表结构，不新增 Alembic 迁移）。

## 不包含 / Non-goals

- 本期不接入阿里云 OSS、AWS S3 或 MinIO 等其他对象存储实现（仅预留轻量接口）。
- 不在 Web 后台「系统设置」页面提供动态配置或加密存储 COS 凭证。
- 不提供脱离 `task_id` / `event_id` 归属校验的通用任意路径签名或代理接口。
- 不修改数据库表结构，不新增 Alembic 迁移。
- 不在任务列表表格列中直接展示产物或快捷下载入口。
- 不支持二进制媒体/列式文件（如 Parquet、图片、视频、ZIP）的在线渲染（提示下载原文件）。
- 不扩展 Python SDK。
