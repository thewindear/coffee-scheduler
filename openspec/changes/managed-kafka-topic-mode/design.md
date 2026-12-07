# Design

## Context

当前 `coffee-scheduler` 已具备 `Settings.kafka_auto_create_topics`（默认 `true`），但在云托管 Kafka 禁用 Admin API 写操作的场景下存在以下缺口（背景详见 `proposal.md`）：

1. `app/core/subscriptions.py` 中的 `add_subscription` 在首条 Kafka 订阅创建时调用 `kafka_client.ensure_topic(..., create_if_missing=auto_create)`，但 `AioKafkaClient.ensure_topic` 与 `InMemoryKafkaClient.ensure_topic` 在 `create_if_missing=False` 时的报错仅提示 Topic 不存在，未告知管理员应在云端设置的分区数。
2. `app/api/v1/event_types.py` 中的 `put_event_type_config` 未注入 `Settings`，只要 `req.kafka_partitions is not None` 就会在分区数增大时无条件调用 `kafka_client.increase_partitions`，在云托管 Kafka 上会直接触发权限异常。
3. `GET /api/v1/auth/me`（`app/api/v1/auth.py`）仅返回身份与授权信息，前端 `authStore`（`web/src/stores/authStore.ts`）无法获知服务端 `kafka_auto_create_topics` 与 `kafka_default_partitions`，因此 `EventTypeDrawer` 与 `CreateSubscriptionDialog` 无法在非自动创建模式下给出前置提示与预览。

## Goals / Non-Goals

**Goals:**
- 在 `KAFKA_AUTO_CREATE_TOPICS=false` 时彻底屏蔽所有 Kafka Admin API 写操作（`create_topics`、`create_partitions`），同时保留只读元数据校验（`list_topics`、`describe_topics`）。
- 统一以调度系统解析的 Topic 名（`kafka_topic` 或 `cs.events.{business_id}.{event_type}`）与目标分区数（`kafka_partitions` 或 `KAFKA_DEFAULT_PARTITIONS`）为准，校验失败时返回包含精确 Topic 名与分区数的可操作提示。
- 通过现有 `GET /api/v1/auth/me` 向前端下发 Kafka Topic 管理模式配置，并在两个关键配置界面提供实时预览与红色提示。

**Non-Goals:**
- 不引入新的云厂商适配器、Webhook 或独立系统配置接口。
- 不改动消息发布路径（`publish_kafka_once`）及只操作数据库的 `app/admin.py` CLI。

## Decisions

### Decision 1: 沿用 `KAFKA_AUTO_CREATE_TOPICS` 布尔开关，而非扩展为三态枚举或云厂商适配器
- **选择**：继续使用 `Settings.kafka_auto_create_topics: bool = True`，在 `False` 时跳过写操作并保留只读校验。
- **理由**：配置心智最简单，与现有 `.env` / `Settings` 完全向后兼容；只读 `list_topics` / `describe_topics` 在绝大多数云托管 Kafka（仅禁用 CreateTopics / AlterPartitions）中均可用，且能在保存配置或创建订阅时第一时间拦截拼写错误与分区数不一致。
- **备选方案**：增加 `auto / verify_only / manual` 三态枚举或云厂商 OpenAPI 适配器。前者增加配置复杂度，后者引入云厂商凭证与维护成本，均留待确有彻底禁用 `list_topics` 的用户诉求时再扩展。

### Decision 2: `PUT /api/v1/event-types/{business_id}/{event_type}` 的校验边界与错误码
- **选择**：在 `app/api/v1/event_types.py` 中注入 `settings: Settings = Depends(get_settings)`，定义 `_involves_kafka(req)` 判断（`req.kafka_topic is not None` 或 `req.kafka_partitions is not None` 或 `default_services`/`shared_grants` 中存在 `delivery_mode == "kafka"` 的规则）：
  - 当 `settings.kafka_auto_create_topics` 为 `False` 且 `_involves_kafka(req)` 为真且 `kafka_client is not None` 时：
    1. 计算 `topic = cfg.kafka_topic or default_kafka_topic(business_id, event_type)` 与 `desired_partitions = cfg.kafka_partitions if cfg.kafka_partitions is not None else settings.kafka_default_partitions`。
    2. 调用 `current_partitions = await kafka_client.get_topic_partition_count(topic)`（Admin 连接/权限异常仍按 `502` 返回）。
    3. 若 `current_partitions is None`，抛出 `HTTPException(400, ...)`，明确提示：`Topic '{topic}' does not exist in Kafka and auto-creation is disabled; please create it on your Kafka platform with {desired_partitions} partition(s)`。
    4. 若 `req.kafka_partitions is not None` 且 `req.kafka_partitions != current_partitions`，抛出 `HTTPException(400, ...)`，提示云端实际分区数与配置不一致，提醒在云平台调整或修改配置，绝不调用 `increase_partitions`。
  - 当 `settings.kafka_auto_create_topics` 为 `True` 时，保持现有逻辑（仅在 `req.kafka_partitions is not None` 时检查存在性并允许在线扩容、拒绝缩容）。
- **理由**：纯 `queue` 事件类型完全不触发 Kafka 检查；而一旦管理员显式填写了 Kafka Topic、分区数或 Kafka 交付规则，就能在保存时立刻发现云端未建 Topic 或分区不一致的问题。

### Decision 3: `ensure_topic(..., create_if_missing=False)` 报错携带目标分区数
- **选择**：更新 `app/services/kafka_publisher.py` 中 `AioKafkaClient.ensure_topic` 与 `InMemoryKafkaClient.ensure_topic` 在 `create_if_missing=False` 时的 `KafkaAdminError` 文案，包含 `topic` 与 `num_partitions`（例如：`Kafka topic '{topic}' does not exist and auto-creation is disabled; please pre-create it on your Kafka platform with {num_partitions} partition(s)`）。
- **理由**：`app/core/subscriptions.py` 的 `add_subscription` 已经把 `num_partitions` 和 `create_if_missing=auto_create` 传给 `ensure_topic`，只需丰富异常信息即可让 `POST /api/v1/subscriptions` 在开通首条 Kafka 订阅时直接返回清晰可执行的引导。

### Decision 4: 通过 `GET /api/v1/auth/me` 向前端暴露配置
- **选择**：在 `app/api/v1/auth.py` 的 `AuthMeResponse` 中新增 `kafka_enabled: bool = False`、`kafka_auto_create_topics: bool = True`、`kafka_default_partitions: int = 3`（带默认值以兼容已有单测构造），并在 `get_auth_me` 中从 `get_settings()` 填充。
- **理由**：前端在 `AuthGuard.tsx` 与 `LoginPage.tsx` 登录后已立即拉取 `/api/v1/auth/me` 并存入 `useAuthStore.identity`，无需额外新增接口或增加页面初始化请求。

### Decision 5: 前端实时预览与红色提示交互
- **选择**：
  - `EventTypeDrawer.tsx`：从 `useAuthStore` 读取 `identity`，当 `identity?.kafka_auto_create_topics === false` 时，在 `kafka_topic` 与 `kafka_partitions` 输入框下方渲染红色提示块（`text-destructive` / `border-destructive/40 bg-destructive/5`），实时展示解析后的 Topic 名（`kafkaTopic.trim() || (businessId.trim() && eventType.trim() ? \`cs.events.${businessId.trim()}.${eventType.trim()}\` : 'cs.events.<business_id>.<event_type>')`）与目标分区数（`kafkaPartitions.trim() || String(identity.kafka_default_partitions ?? 3)`）。
  - `CreateSubscriptionDialog.tsx`：当 `deliveryMode === 'kafka'` 且 `identity?.kafka_auto_create_topics === false` 时，结合已查询到的 `types.data` 中对应 `eventType` 的配置，实时展示生效 Topic 名与目标分区数，并附红色提示提醒确认已在云平台创建。
  - 文案全部写入 `web/src/i18n/locales/zh-CN.json` 与 `web/src/i18n/locales/en-US.json`。

## Risks / Trade-offs

- **只读 Admin API 在极少数云平台被禁用** → 若云账号连 `list_topics` / `describe_topics` 权限都没有，接口会返回明确 `502` Admin 权限错误，便于管理员为账号补充只读元数据权限（Describe/List）。
- **登录后服务端修改 `KAFKA_AUTO_CREATE_TOPICS` 需刷新页面/重新拉取 `auth/me`** → 该配置属于部署期环境变量，极少热变更，通过 `AuthGuard` 启动时拉取 `auth/me` 即可满足一致性。
