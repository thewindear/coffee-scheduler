# remove-kafka-delivery Specification

## Purpose
将 Coffee Scheduler 统一收敛为纯 Pull 队列派发模型，移除未实际接入 Broker 的 Kafka 兼容发布器、相关数据库列、API 参数、CLI 选项及 Web 管理台配置项。

## ADDED Requirements

### Requirement: 纯 Pull 订阅与派发模型
系统 SHALL 仅支持将事件订阅派发到目标调度队列（`target_queue`），并在后台仅运行 Pull 任务派发循环（`DeliveryDispatcher`），不再包含 `KafkaCompatPublisher` 轮询或 `delivery_mode="kafka"` 分支。

#### Scenario: 创建订阅无需且不接受 Kafka 参数
- **WHEN** 管理员调用 `POST /api/v1/admin/subscriptions` 或执行 `python -m app.admin open-subscription`
- **THEN** 订阅直接绑定 `target_queue`，不再包含 `delivery_mode` 或 `kafka_topic` 字段；若传入 `delivery_mode` 或 `kafka_topic` 等已移除字段，API 返回 `422 Unprocessable Entity`

#### Scenario: 事件类型默认规则仅配置目标队列
- **WHEN** 管理员通过 `PUT /api/v1/admin/event-types/{business_id}/{event_type}` 配置 `default_services` 或 `shared_grants`
- **THEN** 每条规则仅包含 `recipient_service`、`step`、`queue` 与 `enabled`（不再校验 `kafka_handoff_confirmed` 或 `kafka_topic`）

### Requirement: 派发追踪与统计移除 Kafka 指标
`GET /api/v1/events/{event_id}/deliveries` 与 `GET /api/v1/deliveries/stats` SHALL 仅返回队列派发相关字段与统计计数，不再暴露 `kafka_delivery_id`、`kafka_topic`、`kafka_published_at_ms` 或 `kafka_*_count` 字段。

#### Scenario: 查询派发统计不包含 Kafka 字段
- **WHEN** 具备 `monitor` 权限的服务请求 `GET /api/v1/deliveries/stats`
- **THEN** 响应返回 `200`，JSON 体仅包含队列派发与下游任务统计，不包含 `kafka_published_count`、`kafka_failed_count` 或 `kafka_unknown_target_count`

### Requirement: Web 管理台移除 Kafka 配置与状态展示
Web 管理台 SHALL 在事件类型规则编辑器、总览页投递统计与状态徽章中移除 Kafka 相关表单控件、交接确认开关与指标展示。

#### Scenario: 编辑事件类型规则仅展示队列配置
- **WHEN** 管理员在 `/admin/event-types` 打开事件类型抽屉编辑接收方规则
- **THEN** 界面仅提供 `recipient_service`、`step`、`queue` 与启用状态，不显示 `delivery_mode`、`kafka_topic` 或 `kafka_handoff_confirmed`
