# Spec Delta

## Purpose

为任务与事件中引用的私有对象存储产物（当前支持腾讯云 COS）提供受权限与归属校验约束的按需预签名下载链接生成与后端代理在线预览能力。

## ADDED Requirements

### Requirement: 腾讯云 COS 环境变量配置与 URI/元数据解析

系统 SHALL 支持通过环境变量配置腾讯云 COS 访问参数（`COS_SECRET_ID`、`COS_SECRET_KEY`、`COS_BUCKET`、`COS_REGION`、可选 `COS_DOMAIN`、默认 `https` 的 `COS_SCHEME`、默认 `300` 秒的 `COS_PRESIGN_EXPIRES_SECONDS` 与默认 `2097152` 字节的 `COS_PREVIEW_MAX_BYTES`）。对 `storage` 为 `cos`（大小写不敏感）的产物，系统 SHALL 兼容解析以下 URI 格式：
- 纯对象路径（如 `2027-01-01/advertiser_ad_detail/file.json.gz`）
- `cos://<bucket>/<key>`
- `https://<bucket>.cos.<region>.myqcloud.com/<key>`

`bucket` 与 `region` 的解析优先级 SHALL 为：URI 中解析出的值 > `meta.bucket` / `meta.region` > 环境变量默认值 `COS_BUCKET` / `COS_REGION`。若配置了 `COS_DOMAIN`，生成的访问地址 SHALL 使用该自定义域名。

#### Scenario: 解析纯对象路径并优先使用 meta.region
- **WHEN** 产物为 `{"storage": "cos", "uri": "2027-01-01/ad/item.json.gz", "meta": {"region": "ap-singapore"}}`，且环境变量配置了 `COS_BUCKET=default-bucket` 与 `COS_REGION=ap-guangzhou`
- **THEN** 系统解析得到 `bucket=default-bucket`、`region=ap-singapore` 与对象键 `2027-01-01/ad/item.json.gz`。

#### Scenario: 解析 cos:// URI 且优先使用 URI 中的 bucket
- **WHEN** 产物为 `{"storage": "COS", "uri": "cos://override-bucket/path/data.json", "meta": {"bucket": "meta-bucket", "region": "ap-shanghai"}}`
- **THEN** 系统解析得到 `bucket=override-bucket`、`region=ap-shanghai` 与对象键 `path/data.json`。

#### Scenario: 缺失必要 bucket 或 region 时返回明确错误
- **WHEN** URI、`meta` 与环境变量中均未提供有效的 `bucket` 或 `region`
- **THEN** 系统拒绝请求并返回包含缺失字段说明的 HTTP 400 错误。

### Requirement: 绑定任务或事件归属的按需预签名下载接口

系统 SHALL 提供以下按需生成预签名下载链接的接口：
- `POST /api/v1/tasks/{task_id}/artifacts/download-url`
- `POST /api/v1/events/{event_id}/artifacts/download-url`

接口请求体 SHALL 接收 `storage` 与 `uri`。系统 MUST 复用现有的任务/事件访问权限校验，且 MUST 校验请求中的 `(storage, uri)` 确实存在于该任务（`payload.artifacts`、`receipt.artifacts` 或 `receipt.emit_event.artifacts`）或该事件的 `artifacts` 列表中。校验通过后，系统 SHALL 返回短时效预签名 URL（默认 300 秒有效，不强制设置 `Content-Disposition: attachment`）、`expires_in_seconds` 与文件名 `filename`。

#### Scenario: 成功生成任务产物预签名链接
- **WHEN** 具备对应任务读取权限的调用方请求 `POST /api/v1/tasks/{task_id}/artifacts/download-url`，且 `(storage, uri)` 匹配该任务的某个产物
- **THEN** 系统返回 `200 OK`，响应包含预签名 `url`、`expires_in_seconds` 与 `filename`。

#### Scenario: 拒绝为不属于当前任务或事件的产物签名
- **WHEN** 调用方传入的 `(storage, uri)` 不存在于目标任务或事件的 `artifacts` 列表中
- **THEN** 系统返回 `404 Not Found`，不调用对象存储生成签名链接。

#### Scenario: 未配置 COS 凭证或存储类型不支持时返回明确错误
- **WHEN** 目标产物归属校验通过，但系统未配置 `COS_SECRET_ID` / `COS_SECRET_KEY`，或产物的 `storage` 不是 `cos`
- **THEN** 未配置凭证时返回 `503 Service Unavailable` 并提示 COS 未配置；不支持的 `storage` 返回 `400 Bad Request` 并提示暂不支持该存储类型。

### Requirement: 绑定任务或事件归属的后端代理在线预览接口

系统 SHALL 提供以下后端代理在线预览接口：
- `POST /api/v1/tasks/{task_id}/artifacts/preview`
- `POST /api/v1/events/{event_id}/artifacts/preview`

接口请求体与权限、归属校验规则 SHALL 与预签名下载接口一致。校验通过后，系统 SHALL 由后端从对象存储流式拉取对象（规避浏览器跨域限制），在检测到 `.gz` 后缀或 gzip 魔数时自动执行流式解压，并严格限制读取与解压体积不超过 `COS_PREVIEW_MAX_BYTES`（默认 2MB）。响应 SHALL 区分以下结果类型：
- `kind: "json"`：内容完整且成功解析为 JSON，返回 `json_value` 与元数据（`filename`、`content_type`、`decompressed`、`truncated`、`size_bytes`）。
- `kind: "text"`：UTF-8 文本（或因超限被截断的 JSON/文本），返回 `text_value` 与 `truncated` 标记（超限时 `truncated: true` 并附带提示信息）。
- `kind: "unsupported"`：非 UTF-8 二进制或无法在线预览的内容，返回明确说明 `message`，提示用户下载原文件查看。

#### Scenario: 在线预览 gzip 压缩的 JSON 产物
- **WHEN** 调用方对属于某任务的 `.json.gz` 产物请求 `POST /api/v1/tasks/{task_id}/artifacts/preview`
- **THEN** 后端从 COS 拉取并自动解压，返回 `200 OK`、`kind="json"`、`decompressed=true`、`truncated=false` 及解析后的 `json_value`。

#### Scenario: 超大产物触发预览大小保护并截断返回
- **WHEN** 目标产物原始或解压后的 UTF-8 文本内容超过 `COS_PREVIEW_MAX_BYTES`
- **THEN** 后端在达到上限时停止继续读取/解压，返回 `kind="text"`、`truncated=true`、前段安全截断的 `text_value` 以及提示用户下载完整文件的 `message`。

#### Scenario: 二进制不可预览产物返回不支持提示
- **WHEN** 目标产物解码后不是有效 UTF-8 文本（如 Parquet、图片或 ZIP 文件）
- **THEN** 后端返回 `200 OK`、`kind="unsupported"` 及提示下载原文件的 `message`。
