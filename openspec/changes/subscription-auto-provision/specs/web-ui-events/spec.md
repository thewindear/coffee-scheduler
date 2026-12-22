## ADDED Requirements

### Requirement: 订阅创建弹窗提供服务联想、队列名自动推荐与可选队列配置

Web 管理台的 `CreateSubscriptionDialog` SHALL 在开通订阅时提供 `recipient_service` 服务下拉/搜索联想（优先按当前 `business_id` 展示可用服务），在 `delivery_mode="queue"` 下根据 `business_id`、`recipient_service`、`event_type` 与 `step` 自动推荐符合 1~64 字符且不含 `/` 规范的投递队列名，并提供默认折叠的「队列配置（可选）」区块以支持随订阅一次提交描述、默认重试次数与默认租约时长。

#### Scenario: 选择服务后自动生成符合规范的队列名
- **WHEN** 管理员在 `CreateSubscriptionDialog` 中填写或选择 `business_id`、`event_type`、`recipient_service`、`step` 且尚未手动修改 `queue`
- **THEN** 弹窗自动填充符合点分命名规范且长度不超过 64 字符的推荐 `queue` 名称，并支持直接提交创建。

#### Scenario: 手动修改队列名后不被自动覆盖
- **WHEN** 管理员在推荐队列名生成后手动编辑了 `queue` 输入框，随后又调整 `step` 或 `event_type`
- **THEN** 弹窗保留管理员手动输入的 `queue` 值，不再自动覆盖。

#### Scenario: 展开可选队列配置并随订阅一次提交
- **WHEN** 管理员在 `queue` 模式下展开「队列配置（可选）」，填写描述、默认重试与默认租约并点击确认
- **THEN** 请求体携带 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 调用 `POST /api/v1/admin/subscriptions`，创建成功后刷新订阅与队列管理列表缓存。
