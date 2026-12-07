# Spec Delta: 事件类型 Kafka Topic 分区配置与扩容

## Purpose

定义按事件类型配置 Kafka Topic 分区数、首次开通 Kafka 订阅时按配置创建 Topic，以及对已有 Topic 在线扩容与拒绝缩容的行为契约。

## ADDED Requirements

### Requirement: 事件类型支持可选 kafka_partitions 配置
系统 SHALL 允许管理员在事件类型配置中指定可选整数 `kafka_partitions`（范围 `1..128`），未配置时为 `null` 并回退到全局 `KAFKA_DEFAULT_PARTITIONS` 配置。

#### Scenario: 创建或更新事件类型时指定 kafka_partitions
- **WHEN** 管理员提交 `kafka_partitions=6` 创建或更新事件类型
- **THEN** 系统持久化 `kafka_partitions=6` 并在事件类型查询与更新响应中返回 `6`

#### Scenario: 拒绝超出范围的 kafka_partitions
- **WHEN** 管理员提交 `kafka_partitions=0` 或 `kafka_partitions=129`
- **THEN** 接口返回 HTTP 422 参数校验错误

### Requirement: 首次 Kafka 订阅按配置分区数创建 Topic
当为事件类型创建首条 `delivery_mode="kafka"` 订阅且自动创建 Topic 时，系统 SHALL 优先使用该事件类型的 `kafka_partitions`；若未配置则使用全局默认分区数。

#### Scenario: 使用事件类型配置的分区数创建 Topic
- **WHEN** 事件类型配置了 `kafka_partitions=8`，且为其创建首条 `delivery_mode="kafka"` 订阅
- **THEN** 系统在 Kafka Broker 上创建分区数为 `8` 的 Topic

#### Scenario: 未配置分区数时回退全局默认值
- **WHEN** 事件类型 `kafka_partitions=null` 且全局 `KAFKA_DEFAULT_PARTITIONS=3`，为其创建首条 Kafka 订阅
- **THEN** 系统在 Kafka Broker 上创建分区数为 `3` 的 Topic

### Requirement: 更新 kafka_partitions 时支持已有 Topic 在线扩容并拒绝缩容
当更新事件类型且其解析后的 Kafka Topic 已存在于 Broker 时，系统 SHALL 在目标分区数更大时调用 Kafka Admin 在线扩容，在目标分区数更小时返回 HTTP 400 拒绝。

#### Scenario: 已有 Kafka Topic 在线扩容分区
- **WHEN** 解析后的 Kafka Topic 当前在 Broker 上有 `3` 个分区，管理员将事件类型更新为 `kafka_partitions=6`
- **THEN** 系统调用 Kafka Admin `create_partitions` 将该 Topic 扩容至 `6` 个分区，并将 `kafka_partitions=6` 落库

#### Scenario: 拒绝缩减已有 Kafka Topic 分区数
- **WHEN** 解析后的 Kafka Topic 当前在 Broker 上有 `6` 个分区，管理员将事件类型更新为 `kafka_partitions=3`
- **THEN** 系统返回 HTTP 400 提示 Kafka 不支持缩减 Topic 分区数，且 Broker 与数据库均保持不变

#### Scenario: 清空已有 Topic 的 kafka_partitions 时保留现有分区
- **WHEN** 解析后的 Kafka Topic 已存在且有 `6` 个分区，管理员将 `kafka_partitions` 更新为 `null`
- **THEN** 系统落库 `kafka_partitions=null`，不缩容也不重建已有 Broker Topic

#### Scenario: Topic 尚未创建时预先保存分区配置
- **WHEN** 目标 Topic 尚未在 Broker 创建（或未启用 Kafka），管理员设置 `kafka_partitions=4`
- **THEN** 系统将 `kafka_partitions=4` 持久化到数据库，不调用 `create_partitions`
