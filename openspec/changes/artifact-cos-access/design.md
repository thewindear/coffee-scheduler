# Design

## Context

`coffee-scheduler` 在任务与事件模型中通过 `ArtifactRef(storage, uri, meta)` 记录外部对象存储引用（见 `app/schemas/tasks.py`、`app/schemas/events.py`）。当前真实生产数据中，产物以腾讯云 COS 私有读写对象存储，示例结构为：

```json
{
  "storage": "cos",
  "uri": "2027-01-01/advertiser_ad_detail/15087023444_1107321335657194.json.gz",
  "meta": {
    "region": "ap-singapore"
  }
}
```

动机与范围边界见 [proposal.md](./proposal.md)。

## Goals / Non-Goals

**Goals:**
- 以最小改动接入腾讯云 COS 官方 SDK（`cos-python-sdk-v5`），并预留轻量抽象接口以备后续扩展其他对象存储。
- 所有下载链接生成与预览代理都绑定具体 `task_id` / `event_id` 归属校验，杜绝任意路径越权访问。
- 预览链路由后端流式拉取并自动解压 `.gz`，兼顾 CORS 规避与内存安全（防 gzip bomb / 大文件 OOM）。
- 前端抽离统一可复用组件，同时接入 `TaskDetailDrawer` 与 `EventDetailDrawer`，保持现有 `JsonViewer` 视图不丢失。

**Non-Goals:**
- 不在数据库中新增或修改任何字段/表结构。
- 不实现其他云存储（OSS/S3/MinIO）的具体驱动。
- 不在 Web 后台提供动态 COS 凭证配置页面。
- 不对非 UTF-8 二进制文件提供在线内容解析渲染。

## Decisions

### 1. 存储抽象与腾讯云 COS 接入
- 新增 `app/services/artifact_storage.py`，定义轻量抽象协议/基类 `ArtifactStorageProvider`（包含 `is_configured()`、`presign_download_url(artifact)`、`fetch_preview(artifact, max_bytes)`）。
- 实现 `CosArtifactStorage`，依赖 `cos-python-sdk-v5`（`CosConfig` + `CosS3Client`）。
- 由于 `cos-python-sdk-v5` 为同步 IO，所有网络请求（`get_object` 流式读取）均通过 `asyncio.to_thread` 在线程池中执行，避免阻塞 FastAPI 事件循环；预签名 URL 计算为纯本地 HMAC 运算，也可直接同步执行。
- 客户端按 `(region, scheme, domain)` 在进程内缓存复用，减少重复创建连接配置开销。
- **替代方案**：直接使用 `boto3` S3 兼容协议。未采用原因：用户已明确当前仅用腾讯云 COS，官方 SDK 对 COS 域名、区域及鉴权语义最直接，且保留抽象接口即可满足未来扩展。

### 2. URI 与 `meta` 解析规则
针对 `storage.strip().lower() == "cos"`：
1. 若 `uri` 以 `cos://` 开头：解析 `netloc` 为 `bucket`，`path.lstrip("/")` 为 `key`。
2. 若 `uri` 为 `http://` 或 `https://` 且 host 匹配 `^(?P<bucket>.+)\.cos\.(?P<region>[^.]+)\.myqcloud\.com$`：提取 `bucket`、`region` 及 `path.lstrip("/")` 为 `key`（对 path 做 `unquote` 处理）。
3. 否则视为纯对象路径：`key = uri.lstrip("/")`。
4. `bucket` 优先级：`URI 解析结果 > meta.get("bucket") > settings.cos_bucket`。
5. `region` 优先级：`URI 解析结果 > meta.get("region") > settings.cos_region`。
6. 若最终 `bucket` 或 `region` 任一为空，抛出 `400 Bad Request` 并明确指出缺失字段。
7. 若配置了 `settings.cos_domain`，传给 `CosConfig(Domain=...)`，用于自定义/全球加速域名。

### 3. 安全与归属校验边界
- **任务接口**复用 `dispatcher.get_task(task_id, identity)` 完成任务存在性与权限校验，并从返回的 `payload.artifacts`、`receipt.artifacts`、`receipt.emit_event.artifacts` 中提取候选列表（容错处理字段缺失或非列表情况）。
- **事件接口**复用 `delivery_dispatcher.get_event_artifacts(event_id, identity)` 完成事件存在性与权限校验，使用其返回的 `artifacts` 列表。
- **归属匹配**：按 `(req.storage.strip().lower(), req.uri)` 在候选列表中精确匹配，并使用**服务端保存的 `ArtifactRef` 对象**（含其 `meta.bucket` / `meta.region`）作为后续签名与拉取输入，**不信任客户端传入的 `meta`**。
- 若未匹配到，返回 `404 Not Found`。
- 错误状态码约定：
  - `400`：不支持的 `storage` 或缺少必要 `bucket`/`region` / 非法 `uri`
  - `403`：调用方无对应任务/事件读取权限（沿用现有校验）
  - `404`：任务/事件不存在或 `(storage, uri)` 不属于该任务/事件
  - `503`：COS 凭证（`COS_SECRET_ID` / `COS_SECRET_KEY`）未配置
  - `502`：COS 对象存储调用失败（如 NoSuchKey 以外的网络/鉴权异常；若 COS 明确返回 `404 / NoSuchKey`，可映射为 `404` 并提示对象在存储中不存在）

### 4. 在线预览流式拉取与安全解压
- 通过 `CosS3Client.get_object` 获取响应流（`Body.get_raw_stream()`），设置合理的读取块大小（如 64KB）。
- 同时维护**两个上限**防止 gzip bomb / 异常大文件：
  - 解压后输出字节上限：`max_bytes = settings.cos_preview_max_bytes`（默认 2MB，读取 `max_bytes + 1` 字节即可判断是否发生截断）。
  - 原始压缩流读取上限：如 `max(max_bytes * 4, 8MB)`，防止高压缩比全零数据消耗过长 CPU 时间。
- 自动解压判断：读取前 2 字节判断是否为 gzip 魔数 `\x1f\x8b`，或对象文件名以 `.gz` 结尾（若对象声明 `.gz` 但实际内容非合法 gzip，回退按原始内容处理）。
- 解码与分类：
  - 若发生了截断（`truncated = True`），使用 `utf-8` 增量解码（或 `errors="ignore"` 裁剪末尾不完整多字节字符）后返回 `kind="text"`、`truncated=True` 与提示信息。
  - 若未截断，尝试严格 UTF-8 解码：失败则返回 `kind="unsupported"`（提示下载原文件）；成功则尝试 `json.loads`，成功返回 `kind="json"` 与 `json_value`，否则返回 `kind="text"` 与 `text_value`。

### 5. 接口契约（Schema）
新增 `app/schemas/artifacts.py`（前后端共用语义）：
- `ArtifactAccessRequest`：`storage: str`, `uri: str`
- `ArtifactDownloadUrlResponse`：`url: str`, `expires_in_seconds: int`, `filename: str`
- `ArtifactPreviewResponse`：
  - `kind: Literal["json", "text", "unsupported"]`
  - `filename: str`
  - `content_type: str | None = None`
  - `decompressed: bool = False`
  - `truncated: bool = False`
  - `size_bytes: int`
  - `json_value: Any | None = None`
  - `text_value: str | None = None`
  - `message: str | None = None`

### 6. 前端组件与交互
- 新增可复用组件 `web/src/components/common/ArtifactList.tsx`（含内部或同级预览对话框 `ArtifactPreviewDialog`）：
  - Props：`artifacts: ArtifactRef[]`、`title?: string`、`onDownloadUrl: (artifact) => Promise<ArtifactDownloadUrlResponse>`、`onPreview: (artifact) => Promise<ArtifactPreviewResponse>`。
  - 展示每条产物的 `storage` Badge、提取后的文件名与完整 `uri`（支持复制），以及「预览」「下载」按钮。
  - 点击「下载」调用 `onDownloadUrl`，使用 `window.open(res.url, '_blank', 'noopener,noreferrer')` 打开；若被浏览器拦截（返回 `null`），通过 Toast 或内联链接提示用户点击/复制打开。
  - 点击「预览」弹出 `Dialog`，加载中展示骨架/状态；`json` 使用现有 `JsonViewer` 渲染，`text` 使用等宽滚动 `<pre>` 渲染，`truncated=true` 时显示警告提示条，`unsupported` 显示说明文案；弹窗底部提供「下载原文件」与「关闭」按钮。
- 接入位置：
  - `TaskDetailDrawer.tsx`：在 Overview 的 `payload` 上方（或紧邻处）当 `payload.artifacts` 非空时展示；在 Receipt 标签页当 `receipt.artifacts` 或 `receipt.emit_event.artifacts` 非空时展示（可分别标注来源）。
  - `EventDetailDrawer.tsx`：在 `artifacts` 标签页保留过期时间、已过期/已删除状态与 `JsonViewer`，并在 `artifacts.data.artifacts` 非空时展示 `ArtifactList`。

## Risks / Trade-offs

- **同步 SDK 阻塞风险** → 使用 `asyncio.to_thread` 包装 `get_object` 拉取与解压逻辑，避免阻塞 FastAPI 主事件循环。
- **Gzip 炸弹 / 大文件内存风险** → 严格限制解压输出上限（`COS_PREVIEW_MAX_BYTES`）与压缩流读取上限，达到阈值立即停止并关闭响应流。
- **浏览器弹窗拦截** → 因为 `window.open` 发生在异步请求返回之后，部分浏览器可能拦截；提供 Toast/内联直链与复制 fallback，确保用户仍能打开或复制链接。
- **预签名链接不含 `attachment`** → 按用户确认的策略，不强制 `Content-Disposition: attachment`；对于 `.json.gz` 等文件浏览器通常会自行决定下载或预览。
