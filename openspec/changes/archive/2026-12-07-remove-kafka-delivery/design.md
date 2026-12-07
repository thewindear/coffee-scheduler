# Design: 移除 Kafka 兼容派发机制

## Context

- 当前项目中仅存在 `InMemoryKafkaProducer` 内存模拟实现，未引入任何真实 Kafka Broker 客户端依赖，核心调度全量运行在 Redis + MySQL + HTTP Pull 模型之上。
- `delivery_dispatches` 与 `event_subscriptions` 表保留的 `delivery_mode` 与 `kafka_*` 字段导致模型、后台循环与 Web 管理台存在冗余状态与无效轮询。

## Decisions

1. **彻底移除调度器内置 Kafka 分发路径**
   - 删除 `app/services/kafka_publisher.py` 及 `SchedulerLoop` 中的 `kafka_publisher` 调度任务，使 `DeliveryDispatcher` 专注于唯一的高并发 Pull 任务派发路径。
   - 订阅创建（`POST /api/v1/admin/subscriptions`）与 CLI（`python -m app.admin open-subscription`）不再接受 `delivery_mode` 与 `kafka_topic` 参数；事件类型规则（`RecipientRule`）固定为向 `queue` 派发。

2. **数据库迁移与 Schema 精简**
   - 新增 `alembic/versions/0008_remove_kafka_delivery.py`：
     - 从 `event_subscriptions` 删除 `delivery_mode`、`kafka_topic`；
     - 从 `delivery_dispatches` 删除旧索引 `idx_dispatch_pending`（重建为 `(status, created_at)`）及 `delivery_mode`、`kafka_delivery_id`、`kafka_topic`、`kafka_published_at_ms` 列。
   - `DeliveryStatsResponse` 移除 `kafka_published_count`、`kafka_failed_count`、`kafka_unknown_target_count` 字段。

3. **Web 管理台与测试同步**
   - `RecipientRulesEditor` 与 `EventTypeDrawer` 移除 `delivery_mode` 下拉、`kafka_topic` 输入与 `kafka_handoff_confirmed` 开关，统一配置目标队列 `queue`。
   - `DashboardPage` 移除 Kafka 投递统计展示；`StatusBadge` 移除 `KAFKA_PUBLISHED` 状态样式。
   - `tests/` 中原有测试内存 Kafka 投递行为的用例改为验证纯队列派发或直接移除过时断言。
