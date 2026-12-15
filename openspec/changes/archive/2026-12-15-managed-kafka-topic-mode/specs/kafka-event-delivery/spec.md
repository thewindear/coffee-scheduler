# Spec Delta

## MODIFIED Requirements

### Requirement: 事件类型 Kafka Topic 映射与兜底创建
系统 SHALL 允许在事件类型配置中指定可选 `kafka_topic`（未指定时默认按 `cs.events.{business_id}.{event_type}` 生成），并在开通该事件类型首条 `kafka` 模式订阅或保存包含 Kafka 配置/规则（显式填写 `kafka_topic`、`kafka_partitions`，或 `default_services`/`shared_grants` 包含 `delivery_mode="kafka"` 规则）的事件类型时检测目标 Topic 是否存在。当 `KAFKA_AUTO_CREATE_TOPICS=true` 且开通首条 `kafka` 订阅时，若目标 Topic 不存在，平台 SHALL 尝试通过 Kafka Admin 创建该 Topic；当 `KAFKA_AUTO_CREATE_TOPICS=false` 时，平台 MUST NOT 调用 `create_topics`，若目标 Topic 不存在，MUST 拒绝请求并在错误信息中明确提示管理员前往云 Kafka 平台创建该 Topic 名及目标分区数（`kafka_partitions` 或 `KAFKA_DEFAULT_PARTITIONS`）。纯 `queue` 模式且无 Kafka 配置的事件类型 SHALL 不受影响。

#### Scenario: 开通首条 Kafka 订阅时自动创建默认 Topic
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=true`，管理员为未显式配置 `kafka_topic` 的已启用事件类型开通首条 `kafka` 模式订阅，且目标 Topic 尚不存在
- **THEN** 平台按 `cs.events.{business_id}.{event_type}` 规则自动创建 Topic 并完成订阅注册

#### Scenario: Kafka 集群无建 Topic 权限时的失败回退
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=true` 且开通首条 `kafka` 模式订阅时目标 Topic 不存在，Kafka Admin 创建被权限拒绝或超时
- **THEN** 订阅创建请求失败并返回明确的运维提示错误，不写入脏订阅记录

#### Scenario: 非自动创建模式下目标 Topic 不存在时拒绝开通首条 Kafka 订阅
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，管理员为某事件类型开通首条 `kafka` 模式订阅且目标 Topic（`kafka_topic` 或 `cs.events.{business_id}.{event_type}`）在 Kafka 中不存在
- **THEN** 系统不调用 `create_topics`，拒绝订阅创建并返回明确错误，指出需在云 Kafka 平台预创建的 Topic 名称与目标分区数

#### Scenario: 非自动创建模式下保存含 Kafka 配置的事件类型时目标 Topic 不存在
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，管理员保存包含 `kafka_topic`、`kafka_partitions` 或任意 `delivery_mode="kafka"` 规则的事件类型，且解析后的 Topic 在 Kafka 中不存在
- **THEN** 系统不调用 `create_topics`，返回 HTTP 400 并在错误信息中明确提示需在云 Kafka 平台创建该 Topic 名称与目标分区数，且不落库变更

#### Scenario: 非自动创建模式下纯 queue 事件类型正常保存
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，管理员保存未填写 `kafka_topic`、`kafka_partitions` 且无任何 `delivery_mode="kafka"` 规则的事件类型
- **THEN** 系统不检查 Kafka Topic，直接保存事件类型配置

### Requirement: 更新 kafka_partitions 时支持已有 Topic 在线扩容并拒绝缩容
当 `KAFKA_AUTO_CREATE_TOPICS=true` 且更新事件类型时其解析后的 Kafka Topic 已存在于 Broker，系统 SHALL 在目标分区数更大时调用 Kafka Admin 在线扩容，在目标分区数更小时返回 HTTP 400 拒绝；当 `KAFKA_AUTO_CREATE_TOPICS=false` 时，系统 MUST NOT 调用 `create_partitions`，若目标 Topic 已存在且管理员填写的 `kafka_partitions` 与 Broker 实际分区数不一致，SHALL 返回 HTTP 400 提醒管理员核对云端分区数或调整配置。

#### Scenario: 已有 Kafka Topic 在线扩容分区
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=true`，解析后的 Kafka Topic 当前在 Broker 上有 `3` 个分区，管理员将事件类型更新为 `kafka_partitions=6`
- **THEN** 系统调用 Kafka Admin `create_partitions` 将该 Topic 扩容至 `6` 个分区，并将 `kafka_partitions=6` 落库

#### Scenario: 拒绝缩减已有 Kafka Topic 分区数
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=true`，解析后的 Kafka Topic 当前在 Broker 上有 `6` 个分区，管理员将事件类型更新为 `kafka_partitions=3`
- **THEN** 系统返回 HTTP 400 提示 Kafka 不支持缩减 Topic 分区数，且 Broker 与数据库均保持不变

#### Scenario: 清空已有 Topic 的 kafka_partitions 时保留现有分区
- **WHEN** 解析后的 Kafka Topic 已存在且有 `6` 个分区，管理员将 `kafka_partitions` 更新为 `null`
- **THEN** 系统落库 `kafka_partitions=null`，不缩容也不重建已有 Broker Topic

#### Scenario: Topic 尚未创建时预先保存分区配置
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=true` 且目标 Topic 尚未在 Broker 创建（或未启用 Kafka），管理员设置 `kafka_partitions=4`
- **THEN** 系统将 `kafka_partitions=4` 持久化到数据库，不调用 `create_partitions`

#### Scenario: 非自动创建模式下分区数与云端一致时保存成功
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，目标 Topic 已在 Broker 存在且实际分区数为 `6`，管理员保存事件类型并设置 `kafka_partitions=6`
- **THEN** 系统通过只读校验，不调用 `create_partitions`，并将 `kafka_partitions=6` 落库

#### Scenario: 非自动创建模式下分区数与云端不一致时返回 400
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，目标 Topic 已在 Broker 存在且实际分区数为 `3`，管理员保存事件类型并设置 `kafka_partitions=6`（或 `2`）
- **THEN** 系统不调用 `create_partitions`，返回 HTTP 400 提示当前云端分区数与配置不一致（含实际分区数与配置分区数），且不落库变更

## ADDED Requirements

### Requirement: 向前端暴露 Kafka Topic 管理配置
系统 SHALL 在 `GET /api/v1/auth/me` 响应中返回当前服务端的 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions` 配置，供管理台前端识别是否处于非自动创建 Topic 模式及展示默认分区数。

#### Scenario: 已认证用户查询自身身份与 Kafka 配置
- **WHEN** 客户端携带有效凭证调用 `GET /api/v1/auth/me`
- **THEN** 响应除原有身份与授权字段外，包含 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions`
