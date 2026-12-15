# kafka-event-delivery Specification

## Purpose

为事件结果派发提供基于 Kafka 共享 Topic 的发布与消费配置下发能力，支持跨局域网服务手动绑定消费凭证、SDK 自动拉取配置、Header 定向补跑及异步微批消费回执追踪。

## Requirements

### Requirement: 双交付模式事件订阅管理
系统 SHALL 支持事件订阅在 `queue`（HTTP Pull 队列）与 `kafka`（Kafka 共享 Topic）两种交付模式间并存，并按 `(business_id, event_type, recipient_service, step)` 唯一标识订阅。`kafka` 模式订阅 SHALL 绑定独立 `kafka_group_id`（未指定时默认生成为 `cs.{business_id}.{recipient_service}.{step}`），且不占用或写入 `subscription_queues`。

#### Scenario: 同一事件同时存在 Pull 与 Kafka 订阅
- **WHEN** 管理员为同一 `(business_id, event_type)` 分别开通服务 A 的 `queue` 模式订阅与服务 B 的 `kafka` 模式订阅
- **THEN** 两条订阅均成功创建且互不冲突，事件发射后服务 A 通过队列 Pull 消费，服务 B 通过 Kafka 共享 Topic 独立消费

#### Scenario: 重复开通或尝试修改已存在订阅的交付模式
- **WHEN** 管理员对已存在的 `(business_id, event_type, recipient_service, step)` 再次提交不同 `delivery_mode` 或不同 `queue` / `kafka_group_id` 的创建请求
- **THEN** 系统拒绝请求并返回 `409 Conflict`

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

### Requirement: 服务级 Kafka 消费配置绑定与脱敏存储
系统 SHALL 允许管理员为每个 `ServiceIdentity` 手动绑定独立的 Kafka 消费端接入配置（含 `bootstrap_servers`、`security_protocol`、`sasl_mechanism`、`sasl_username`、`sasl_password` 及可选 `ssl_ca_pem`），以适配内网或跨局域网接入。敏感字段 `sasl_password` SHALL 加密持久化，管理查询接口不得回显明文密码。

#### Scenario: 为跨局域网服务绑定 SASL_SSL 消费配置
- **WHEN** 管理员为服务 B 配置公网 `bootstrap_servers`、`SASL_SSL` 协议、SCRAM 账密及 CA 证书
- **THEN** 配置加密落库并递增该服务的配置版本号，管理端查询响应仅返回脱敏密码标识

#### Scenario: 未加密配置保护
- **WHEN** 管理端查询服务列表或单个服务详情
- **THEN** 返回体包含是否已配置 Kafka 接入及非敏感连接摘要，绝不包含明文 `sasl_password` 或完整私钥

### Requirement: SDK 运行时 Kafka 配置下发与热更新版本
系统 SHALL 提供 `GET /api/v1/sdk/kafka-config` 接口，依据请求方 Bearer Token 识别 `ServiceIdentity`，仅返回该服务自身的解密后 Kafka 连接配置、当前配置版本号及该服务已启用的 Kafka 订阅清单（`business_id`、`event_type`、`topic`、`group_id`、`step`）。

#### Scenario: 服务凭自身 Token 拉取下发配置
- **WHEN** 服务 B 使用有效 Bearer Token 请求 `GET /api/v1/sdk/kafka-config`
- **THEN** 平台返回服务 B 绑定的连接参数（含解密后的消费凭证）、版本号及仅属于服务 B 的已启用 Kafka 订阅列表

#### Scenario: 订阅启停或连接配置变更后刷新版本
- **WHEN** 管理员停用服务 B 的某条订阅或更新其 Kafka 密码
- **THEN** 服务 B 的下发配置版本号递增且缓存失效，SDK 下次轮询时获取最新生效订阅列表与新凭证

### Requirement: 事件级 Kafka Outbox 可靠发布
对于包含一个或多个 `kafka` 交付目标的已发射事件，系统 SHALL 在同一发射事务内记录事件级发布意图与各接收方的 `DeliveryDispatch` 记录，并由后台发布循环向共享 Topic 仅发布一次事件载荷（以 `trace_id` 为 Partition Key），发布成功后将对应 `delivery_dispatches` 推进至 `KAFKA_PUBLISHED`。

#### Scenario: 多订阅方共享单次 Kafka 发布
- **WHEN** 事件发射时存在服务 A 和服务 B 两个已启用的 `kafka` 模式订阅
- **THEN** 后台发布循环仅向 `(business_id, event_type)` 对应的共享 Topic 写入一条消息，并将 A 和 B 的两条 `delivery_dispatches` 状态均更新为 `KAFKA_PUBLISHED`

#### Scenario: Kafka Broker 不可用时的可靠重试
- **WHEN** 后台发布循环写入 Kafka Broker 失败
- **THEN** 发布意图保持待重试状态并在对应 `delivery_dispatches` 记录 `last_error`，待 Broker 恢复后自动补发成功

### Requirement: Kafka 定向补跑与按需共享 Header 路由
系统 SHALL 支持对 `kafka` 模式的失败或已发布交付执行单步定向补跑（Rerun）及按需共享（`shared_grants`）。向共享 Topic 投递定向消息时，消息 Header SHALL 携带 `x-cs-dispatch-kind`、`x-cs-target-service`、`x-cs-target-step` 与 `x-cs-dispatch-id`，使消费端可精准识别目标方。

#### Scenario: 定向补跑单步 Kafka 订阅
- **WHEN** 运维对事件中服务 B 的某个 `kafka` 订阅步骤发起单步 Rerun 且产物未过期未删除
- **THEN** 平台生成新的 `rerun` 类型 `DeliveryDispatch` 并向共享 Topic 发送携带服务 B 目标 Header 的消息，服务 A 依据 Header 过滤不重复消费

#### Scenario: 产物过期或已删除禁止补跑
- **WHEN** 事件产物已超过保留期或已被标记删除，调用单步 Rerun 接口
- **THEN** 平台拒绝补跑并返回 `410 Gone`

### Requirement: SDK 异步微批消费回执与可观测性
系统 SHALL 提供 `POST /api/v1/events/kafka-receipts/batch` 接口接收 SDK 异步微批上报的消费回执，校验 `dispatch` 归属与当前认证服务身份一致后，幂等更新 `delivery_dispatches` 的最终消费状态（`CONSUMED` 或 `FAILED`）、消费时间戳、耗时及错误摘要，并同步更新 Trace 查询、交付统计与 Prometheus 指标。

#### Scenario: 批量上报成功与失败消费回执
- **WHEN** 服务 B 使用自身 Token 提交包含 `CONSUMED` 与 `FAILED` 记录的微批回执
- **THEN** 平台校验归属通过后批量更新对应 `delivery_dispatches` 状态与耗时/错误信息，在 Trace 与统计接口中立即可见

#### Scenario: 跨服务伪造或重复上报回执
- **WHEN** 服务 A 上报属于服务 B 的 `dispatch_id` 回执，或服务 B 对同一 `dispatch_id` 重复上报相同回执
- **THEN** 跨服务条目被拒绝（`403`），同一服务的重复相同状态回执保持幂等成功不产生异常计数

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

### Requirement: 向前端暴露 Kafka Topic 管理配置
系统 SHALL 在 `GET /api/v1/auth/me` 响应中返回当前服务端的 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions` 配置，供管理台前端识别是否处于非自动创建 Topic 模式及展示默认分区数。

#### Scenario: 已认证用户查询自身身份与 Kafka 配置
- **WHEN** 客户端携带有效凭证调用 `GET /api/v1/auth/me`
- **THEN** 响应除原有身份与授权字段外，包含 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions`
