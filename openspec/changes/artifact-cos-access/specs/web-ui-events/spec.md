# Spec Delta

## ADDED Requirements

### Requirement: 事件详情抽屉产物标签页支持在线预览与预签名下载

`EventDetailDrawer` 的 `artifacts` 标签页 SHALL 在事件返回的 `artifacts` 数组非空时，复用统一的产物列表与预览弹窗组件，为每条产物提供「预览」（调用 `POST /api/v1/events/{event_id}/artifacts/preview`）与「下载」（调用 `POST /api/v1/events/{event_id}/artifacts/download-url`）操作，同时保留现有的过期时间、已过期/已删除状态提示及原始 `JsonViewer` 视图。

#### Scenario: 在事件详情抽屉预览并下载非空产物
- **WHEN** 用户打开事件详情抽屉并切换到 `artifacts` 标签页，且事件存在非空产物
- **THEN** 页面在保留过期状态信息与原始 `JsonViewer` 的同时展示产物列表，点击「预览」可弹窗查看 JSON/文本内容，点击「下载」可在新标签页打开预签名直链。

#### Scenario: 事件产物为空或未配置 COS 时保持清晰提示
- **WHEN** 事件产物为空数组，或后端返回 COS 未配置 / 不支持存储类型错误
- **THEN** 空数组时不渲染多余操作列表；未配置或不支持时仍保留产物展示并在提示中说明具体原因。
