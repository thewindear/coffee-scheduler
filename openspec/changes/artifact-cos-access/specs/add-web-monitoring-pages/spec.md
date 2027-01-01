# Spec Delta

## ADDED Requirements

### Requirement: 任务详情抽屉展示产物列表并支持在线预览与预签名下载

`TaskDetailDrawer` SHALL 在任务的 `payload.artifacts`、`receipt.artifacts` 或 `receipt.emit_event.artifacts` 为非空数组时，展示独立的产物列表区块（同时保留原有的原始 JSON 视图）。每条产物 SHALL 展示存储类型、对象路径/文件名及操作按钮：
- **预览**：调用 `POST /api/v1/tasks/{task_id}/artifacts/preview`，在弹窗中展示结构化 JSON（使用 `JsonViewer`）、文本内容（超限截断时显示提示）或不可预览提示，并在弹窗内提供复制内容与「下载原文件」按钮。
- **下载**：按需调用 `POST /api/v1/tasks/{task_id}/artifacts/download-url`，在新标签页打开返回的预签名链接；若浏览器拦截弹窗，则给出明确降级提示并提供复制/直链入口。

当后端未配置 COS（返回 `503`）或产物的 `storage` 不为 `cos`（返回 `400`）时，产物列表 SHALL 仍正常展示，并在用户操作或条目提示中给出明确原因说明。

#### Scenario: 任务包含非空 artifacts 时展示列表并弹窗预览 JSON
- **WHEN** 用户打开包含 `payload.artifacts` 或 `receipt.artifacts` 的任务详情抽屉并点击某条产物的「预览」按钮
- **THEN** 抽屉在保留原有 JSON 视图的同时展示产物列表；点击后弹出预览对话框，调用预览接口并渲染高亮 JSON 内容（`.json.gz` 由后端自动解压），且弹窗内提供「下载原文件」按钮。

#### Scenario: 点击下载在新标签页打开预签名直链
- **WHEN** 用户点击某条产物的「下载」按钮且后端成功返回预签名 URL
- **THEN** 浏览器尝试在新标签页打开该链接；若新窗口被拦截，界面显示可点击链接或复制提示。

#### Scenario: 产物数组为空时不展示产物列表
- **WHEN** 任务的 `payload.artifacts`、`receipt.artifacts` 与 `receipt.emit_event.artifacts` 均缺失或为空数组
- **THEN** 任务详情抽屉不渲染空的产物列表区块。
