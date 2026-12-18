# Design: remove-event-type-inline-routing

## Context

`EventTypeConfigRecord` 当前同时承载事件元信息（`enabled`、`kafka_topic`、`kafka_partitions`、`artifact_retention_seconds`、`e2e_timeout_seconds`）和内联路由规则（`default_services`、`shared_grants`）。由于 `EventSubscription` 已经统一接管了 `queue` / `kafka` / `webhook` 三种交付模式并具备完整的权限与防环校验，且生产中从未启用过 `default_services` 与 `shared_grants`，本次变更为无历史包袱的彻底清理。

## Goals / Non-Goals

- **Goals**：
  - 将事件下游路由收敛为单一事实来源（Single Source of Truth）：仅由 `EventSubscription` 定义。
  - 删除 `event_type_configs.default_services` 与 `event_type_configs.shared_grants` 数据库列及前后端、SDK 对应代码。
  - 移除按次点名抄送机制（`recipient_services`、`validate_recipients`、`dispatch_kind="shared"`）。
- **Non-Goals**：
  - 不变更 `EventSubscription` 的主键结构、交付模式或权限自动授权逻辑。
  - 不删除 `EventKafkaOutbox` 的 `target_service` / `target_step` / `target_dispatch_id` 列（这些列仍服务于 `dispatch_kind="rerun"` 单步定向补跑）。

## Key Decisions

1. **数据库直接删列（Clean Break + 可逆迁移）**
   - 新增 Alembic 迁移 `0013_remove_event_type_inline_routing.py`，在 `upgrade()` 中从 `event_type_configs` 删除 `default_services` 与 `shared_grants`。
   - `downgrade()` 中补回两个 `JSON` 列（`nullable=False` 或带空数组默认值），保证迁移脚本可逆。
2. **`is_subscription_target_queue` 仅查 `SubscriptionQueue`**
   - 移除 `app/core/delivery_config.py` 中遍历 `EventTypeConfigRecord.shared_grants` 收集队列的逻辑；`is_subscription_target_queue` 直接查询 `SubscriptionQueue` 表即可。
   - 检查 `MetadataCache.get_processing_queues` 是否仍被其他路径使用，若仅服务于 `shared_grants` 扫描则可一并简化或保留空返回兼容。
3. **事件发射接口严格移除 `recipient_services`**
   - `EventEmitRequest` 与 `EmitEventPayload` 均配置 `extra="forbid"`，移除 `recipient_services` 字段后，调用方若仍传入该字段将直接收到 `422` 校验错误，避免静默忽略导致误解。
   - `TaskDispatcher._emit_event_in_tx` 不再接收 `recipient_services`，也不再生成 `dispatch_kind="shared"` 的 `EventKafkaOutbox` 记录。
4. **Web 抽屉精简为纯事件元信息表单**
   - 直接删除 `web/src/features/event-types/RecipientRulesEditor.tsx`。
   - `EventTypeDrawer.tsx` 仅保留 `business_id`、`event_type`、`enabled`、`kafka_topic`、`kafka_partitions`、`artifact_retention_seconds`、`e2e_timeout_seconds` 字段，表单提交与状态管理大幅简化。

## Risks / Trade-offs

- **旧调用方兼容性**：若存在外部脚本在 `POST /api/v1/events` 或 `ack` 的 `emit_event` 中传入 `recipient_services: null` 或空列表，移除字段后会触发 Pydantic `extra="forbid"` 报错。因已确认历史未使用该功能，此行为符合预期且能及时暴露无效调用。
- **Kafka 消费端测试覆盖**：移除 `dispatch_kind="shared"` 后，需确认 `delivery_dispatcher.py` 与 `kafka_consumer.py` 的单步 `rerun`（`dispatch_kind="rerun"`）测试保持完整通过。
