# Proposal: 移除事件类型内联派发规则与共享授权

## Why

当前 `EventTypeConfig`（`event_type_configs` 表）中保留了两个历史内联路由字段：`default_services`（默认派发服务）和 `shared_grants`（共享授权）。在实际使用中存在以下问题：

1. **`default_services` 与「事件订阅管理（`EventSubscription`）」职责重叠**：两者都能在事件发射时自动派发给固定下游，但 `default_services` 嵌在事件类型 JSON 中，不会像 `EventSubscription` 那样自动授予下游 `pull` 权限、校验队列归属独占与防自环，也无法按条独立启停，容易造成维护混淆。
2. **`shared_grants` 与按次 `recipient_services` 抄送从未投入使用**：该机制涉及 `event_type_configs.shared_grants`、`EventEmitRequest.recipient_services`、`EmitEventPayload.recipient_services`、Kafka `dispatch_kind="shared"` Outbox 分支及 SDK 消费过滤，增加了跨全栈的复杂度与理解成本。

在确认无历史存量数据依赖的前提下，一次性移除 `default_services`、`shared_grants` 及连带的按次抄送链路，让「事件类型配置」只负责事件本身元信息，「事件订阅管理」成为唯一、标准的下游路由入口。

## What Changes

- **数据库与 ORM 模型**（`app/models/tables.py`、新增 Alembic 迁移 `0013_remove_event_type_inline_routing.py`）：
  - 删除 `event_type_configs` 表的 `default_services` 与 `shared_grants` 两列。
  - 更新 `EventKafkaOutbox.dispatch_kind` 注释，移除 `shared` 投递类型（仅保留 `normal` 与 `rerun`）。
- **后端核心逻辑与 API**（`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/schemas/events.py`、`app/schemas/tasks.py`、`app/services/dispatcher.py`、`app/api/v1/event_types.py`、`app/api/v1/queues.py`、`app/admin.py`）：
  - 精简 `EventTypeConfig`，移除 `default_services`、`shared_grants`、`RecipientRule`、`configured_recipients`、`validate_recipients` 以及 `is_subscription_target_queue` 中对 `shared_grants` 的扫描。
  - 简化 `snapshot_recipients` 与 `snapshot_recipient_deliveries`，仅读取已启用的 `EventSubscription`。
  - 移除 `EventEmitRequest` 与 `EmitEventPayload` 的 `recipient_services` 字段（`extra="forbid"` 下传参直接按校验错误拒绝），同步清理 `TaskDispatcher.emit_event`、`ack_task`、`_emit_event_in_tx` 中的 `recipient_services` 与 `is_shared_only` / `dispatch_kind="shared"` 分支。
  - 清理 `event_types.py`（请求/响应模型及 `_involves_kafka` 判定）、`queues.py`（`default_event_delivery_modes` 仅汇总 `EventSubscription`）与 `admin.py` CLI 参数中的相关字段。
- **Python SDK**（`sdk/python/coffee_scheduler_worker/client.py`、`sdk/python/coffee_scheduler_worker/kafka_consumer.py`、`sdk/python/README.md`）：
  - 移除 `emit_event` / `emit_events_batch` / `EmitEvent` 中的 `recipient_services` 参数与字段，移除 `KafkaEventConsumer` 对 `dispatch_kind == "shared"` 的处理分支。
- **Web 管理后台**（`web/src/api/event-types.ts`、`web/src/features/event-types/EventTypeDrawer.tsx`、`web/src/features/event-types/EventTypesPage.tsx`、删除 `web/src/features/event-types/RecipientRulesEditor.tsx`、清理 `web/src/i18n/zh-CN.json` 与 `en-US.json`）：
  - 移除事件类型抽屉与表格中的 `default_services`、`shared_grants` 表单编辑区及对应类型定义与文案。
- **测试与文档**：更新受影响的后端单元测试、SDK 测试及中英文教程文档（`docs/zh/`、`docs/en/`）。

## Capabilities

### Modified Capabilities
- `task-event-model`: `EventTypeConfig` 移除 `default_services` 与 `shared_grants`，事件路由完全收敛至 `EventSubscription`，事件发射不再接受 `recipient_services`。
- `kafka-event-delivery`: Kafka Topic 配置检测与 Outbox 投递不再引用 `default_services` / `shared_grants` 与 `dispatch_kind="shared"` 分支。
- `python-sdk-events`: Python SDK 移除 `recipient_services` 上报参数与相关说明。
- `web-ui-events`: Web 管理台 `EventTypeDrawer` 与 `EventTypesPage` 移除 `default_services` / `shared_grants` 编辑与展示。

## 不包含 / Non-goals

- 不改动「事件订阅管理（`EventSubscription`）」的 `queue`、`kafka`、`webhook` 三种交付模式、队列独占防自环校验及自动授 `pull` 权限逻辑。
- 不在本 change 中新增事件类型页的快捷添加订阅交互（已拆分为独立 change `event-type-quick-subscription`）。
- 不删除 `events.recipient_snapshot` 历史快照列（仍用于记录事件发射瞬间的订阅快照与链路审计）。
- 不改动 `EventKafkaOutbox` 的 `normal`（共享广播）与 `rerun`（单步定向补跑）投递逻辑。

## Impact

- **后端与迁移**：`alembic/versions/0013_remove_event_type_inline_routing.py`、`app/models/tables.py`、`app/core/delivery_config.py`、`app/core/subscriptions.py`、`app/schemas/events.py`、`app/schemas/tasks.py`、`app/services/dispatcher.py`、`app/api/v1/event_types.py`、`app/api/v1/queues.py`、`app/admin.py`
- **Python SDK**：`sdk/python/coffee_scheduler_worker/client.py`、`sdk/python/coffee_scheduler_worker/kafka_consumer.py`、`sdk/python/README.md`
- **Web 管理台**：`web/src/api/event-types.ts`、`web/src/features/event-types/EventTypeDrawer.tsx`、`web/src/features/event-types/EventTypesPage.tsx`、`web/src/features/event-types/RecipientRulesEditor.tsx`（删除）、`web/src/i18n/zh-CN.json`、`web/src/i18n/en-US.json`
- **测试与文档**：`tests/`、`sdk/python/` 测试、`docs/zh/`、`docs/en/`
