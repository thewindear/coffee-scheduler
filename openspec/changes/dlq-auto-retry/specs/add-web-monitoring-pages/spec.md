## ADDED Requirements

### Requirement: 死信队列页高亮标记已达自动重试上限的任务

当当前登录身份为管理员且已成功获取 `dlq-auto-retry` 配置中的全局 `max_dlq_retries` 时，`DlqPage` SHALL 在「死信重试次数」列中以 `dlq_retry_count / max_dlq_retries` 形式展示，并对 `dlq_retry_count >= max_dlq_retries` 的任务给出视觉徽章标识（如「已达上限」），同时保持人工手动重试操作（单条/选中/前 N 条/全部重试）继续可用。

#### Scenario: 死信重试次数达到上限时展示高亮徽章且不禁用手动重试
- **WHEN** 全局 `max_dlq_retries=3`，管理员在 `/dlq` 查看一条 `dlq_retry_count=3` 的死信任务
- **THEN** 该行展示 `3/3` 与上限警示徽章，但用户仍可勾选该任务并执行手动重跑。

#### Scenario: 非管理员无权限读取系统配置时正常回退显示纯计数
- **WHEN** 非管理员用户在 `/dlq` 查看死信任务列表（无法读取 `/api/v1/admin/settings/dlq-auto-retry`）
- **THEN** 页面不发起未授权请求报错，而是正常仅展示 `dlq_retry_count` 数值。
