# Proposal: 订阅创建一体化（自动纳管队列与表单智能化）

## Why

当前管理员在开通 `queue` 模式事件订阅时存在 3 个明显的操作断点：

1. **接收服务只能纯手输**：`CreateSubscriptionDialog` 中的 `recipient_service` 是普通文本输入框，缺少服务列表下拉与搜索联想，容易拼写错误并只能在提交后才看到报错。
2. **投递队列需要人工构思命名**：填完 `business_id`、`event_type`、`recipient_service`、`step` 后仍需手动输入 `queue`，容易出现与事件类型同名、超过 64 字符或不符合点分规范的命名。
3. **订阅创建后仍需二次手动纳管队列**：`open_subscription` 仅写入 `subscription_queues` 与 `event_subscriptions`，未自动登记 `queue_records` 并同步 Redis 队列配置，导致队列管理页将其显示为「未纳管 / 全局」，用户必须切换页面再次点击「+ 纳管」并重复填写业务归属与默认参数。

## What Changes

- **后端自动纳管队列**（`app/core/subscriptions.py`、`app/api/v1/subscriptions.py`）：
  - 在 `SubscriptionCreateRequest` 中新增可选的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 字段（仅 `delivery_mode="queue"` 允许传入）。
  - 在 `open_subscription`（`delivery_mode="queue"`）中：
    - 若目标 `queue` 已在 `queue_records` 中登记，校验其业务归属（若 `business_id` 非空且不等于当前订阅 `business_id` 则返回 `409 Conflict`），并保留既有队列配置不予覆盖；
    - 若目标 `queue` 尚未登记，则在同一个事务内自动创建 `QueueRecord`（归属 `business_id`，未指定描述时生成默认描述），并在事务提交后调用 `dispatcher.sync_queue_config` 与发布 `queue_binding` 缓存失效通知。
- **前端订阅创建表单智能化**（`web/src/api/subscriptions.ts`、`web/src/features/subscriptions/CreateSubscriptionDialog.tsx`）：
  - 拉取 `listServices` 为 `recipient_service` 提供下拉/搜索联想（优先展示当前 `business_id` 下或全局的非管理员服务，同时保留自由输入兜底）。
  - 当 `delivery_mode="queue"` 且用户尚未手动修改 `queue` 时，根据 `business_id`、`recipient_service`、`event_type`、`step` 自动推荐符合 1~64 字符、不含 `/` 规范的队列名；用户手动编辑后不再被自动覆盖。
  - 在 `queue` 模式下提供折叠的「队列配置（可选）」区块，允许一步填写描述、默认重试次数与默认租约时长。
- **国际化文案补充**（`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`）：
  - 补充服务联想占位、自动推荐提示以及折叠式队列配置区块的中英文文案。

## Capabilities

### Modified Capabilities
- `queue-management`: 开通 `queue` 模式事件订阅时自动纳管目标队列并同步 Redis 队列配置，支持可选初始化队列默认参数并校验跨业务归属冲突。
- `web-ui-events`: `CreateSubscriptionDialog` 支持接收服务下拉/联想、规范队列名自动推荐以及可选队列参数的一体化提交。

## 不包含 / Non-goals

- 不实现订阅的删除、解除或在线编辑能力（删除与清理由独立变更 `subscription-delete-cleanup` 负责）。
- 不自动创建不存在的 `recipient_service` 或未启用/未配置的 `event_type`。
- 不覆盖已登记 `QueueRecord` 的既有 `description`、`default_max_retries`、`default_lease_seconds` 或 `paused` 配置。
- 不变更 `kafka` 与 `webhook` 模式的订阅创建逻辑及参数校验语义。

## Impact

- **后端代码与测试**：
  - `app/core/subscriptions.py`
  - `app/api/v1/subscriptions.py`
  - `tests/`（新增或补充订阅自动纳管队列相关单元测试与接口测试）
- **Web 前端组件与文案**：
  - `web/src/api/subscriptions.ts`
  - `web/src/features/subscriptions/CreateSubscriptionDialog.tsx`
  - `web/src/i18n/zh-CN.json`
  - `web/src/i18n/en-US.json`
