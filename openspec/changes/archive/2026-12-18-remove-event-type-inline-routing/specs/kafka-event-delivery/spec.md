## RENAMED Requirements
- FROM: `### Requirement: Kafka 定向补跑与按需共享 Header 路由`
- TO: `### Requirement: Kafka 定向补跑 Header 路由`

## MODIFIED Requirements

### Requirement: 事件类型 Kafka Topic 映射与兜底创建
系统 SHALL 允许在事件类型配置中指定可选 `kafka_topic`（未指定时默认按 `cs.events.{business_id}.{event_type}` 生成），并在开通该事件类型首条 `kafka` 模式订阅或保存包含 Kafka 配置（显式填写 `kafka_topic` 或 `kafka_partitions`）的事件类型时检测目标 Topic 是否存在。当 `KAFKA_AUTO_CREATE_TOPICS=true` 且开通首条 `kafka` 订阅时，若目标 Topic 不存在，平台 SHALL 尝试通过 Kafka Admin 创建该 Topic；当 `KAFKA_AUTO_CREATE_TOPICS=false` 时，平台 MUST NOT 调用 `create_topics`，若目标 Topic 不存在，MUST 拒绝请求并在错误信息中明确提示管理员前往云 Kafka 平台创建该 Topic 名及目标分区数（`kafka_partitions` 或 `KAFKA_DEFAULT_PARTITIONS`）。未配置 `kafka_topic` 与 `kafka_partitions` 的事件类型 SHALL 不受影响。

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
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，管理员保存包含 `kafka_topic` 或 `kafka_partitions` 的事件类型，且解析后的 Topic 在 Kafka 中不存在
- **THEN** 系统不调用 `create_topics`，返回 HTTP 400 并在错误信息中明确提示需在云 Kafka 平台创建该 Topic 名称与目标分区数，且不落库变更

#### Scenario: 非自动创建模式下纯 queue 事件类型正常保存
- **WHEN** `KAFKA_AUTO_CREATE_TOPICS=false`，管理员保存未填写 `kafka_topic` 与 `kafka_partitions` 的事件类型
- **THEN** 系统不检查 Kafka Topic，直接保存事件类型配置

### Requirement: Kafka 定向补跑 Header 路由
系统 SHALL 支持对 `kafka` 模式的失败或已发布交付执行单步定向补跑（Rerun）。向共享 Topic 投递定向补跑消息时，消息 Header SHALL 携带 `x-cs-dispatch-kind`（值为 `rerun`）、`x-cs-target-service`、`x-cs-target-step` 与 `x-cs-dispatch-id`，使消费端可精准识别目标方。

#### Scenario: 定向补跑单步 Kafka 订阅
- **WHEN** 运维对事件中服务 B 的某个 `kafka` 订阅步骤发起单步 Rerun 且产物未过期未删除
- **THEN** 平台生成新的 `rerun` 类型 `DeliveryDispatch` 并向共享 Topic 发送携带服务 B 目标 Header 的消息，服务 A 依据 Header 过滤不重复消费

#### Scenario: 产物过期或已删除禁止补跑
- **WHEN** 事件产物已超过保留期或已被标记删除，调用单步 Rerun 接口
- **THEN** 平台拒绝补跑并返回 `410 Gone`
