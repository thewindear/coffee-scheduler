# Tasks: 事件结果 Kafka 订阅交付与配置下发

## 1. 数据模型、迁移与基础配置

- [x] 1.1 在 `app/models/tables.py` 扩展 `event_type_configs`（`kafka_topic`）、`event_subscriptions`（`delivery_mode`、`kafka_group_id`、`queue` 可空）、`delivery_dispatches`（`delivery_mode`、`kafka_topic`、`kafka_group_id`、`kafka_published_at_ms`、`consumed_at_ms`、`duration_ms`、`receipt`），新增 `service_kafka_configs` 与 `event_kafka_outbox` 表，并编写 Alembic 迁移 `alembic/versions/0009_add_kafka_event_delivery.py`；验证 `alembic upgrade head` 与 SQLite 测试建表通过。
- [x] 1.2 在 `app/core/config.py` 新增平台生产端 Kafka 连接配置与 `kafka_config_encryption_key`，并实现 `app/core/crypto.py` 对称加解密工具；验证单元测试覆盖加解密往返与缺失密钥报错分支。

## 2. 服务级 Kafka 配置绑定与 SDK 下发接口

- [x] 2.1 在 `app/api/v1/services.py` 与 `app/admin.py` 新增服务级 Kafka 消费配置绑定/查询/清除接口与 CLI 命令（支持 `bootstrap_servers`、安全协议、SASL 账密加密存库与脱敏返回、递增 `config_version` 及 `MetadataCache` 失效广播）；验证接口测试确认明文密码不回显。
- [x] 2.2 新增 `app/api/v1/sdk.py` 并注册至 `app/main.py`，实现 `GET /api/v1/sdk/kafka-config`（按服务 Bearer Token 鉴权，解密返回该服务接入参数、`config_version` 与已启用 Kafka 订阅列表）；验证跨服务隔离与配置变更后版本号刷新测试通过。

## 3. 双模式订阅与 Topic 兜底创建

- [x] 3.1 在 `app/services/kafka_publisher.py` 定义 `KafkaClientProtocol`、`aiokafka` 异步实现及内存测试替身 `InMemoryKafkaClient`（含 `ensure_topic` 与 `publish`）；验证内存替身与真实客户端协议兼容单测通过。
- [x] 3.2 更新 `app/core/delivery_config.py`、`app/api/v1/event_types.py`、`app/core/subscriptions.py`、`app/api/v1/subscriptions.py`、`app/core/metadata_cache.py` 与 `app/admin.py`，支持 `kafka_topic` 映射、`delivery_mode`（`queue` | `kafka`）并存校验、默认 `kafka_group_id` 生成及首条 Kafka 订阅自动检测/建 Topic；验证双模式订阅创建、冲突 `409` 与无权限回退测试通过。

## 4. 事件级 Outbox 发布、定向补跑与微批回执

- [x] 4.1 更新 `app/services/dispatcher.py` 事件发射与快照事务，在命中 `kafka` 订阅时写入单条 `event_kafka_outbox` 与对应 `delivery_dispatches`（含 `shared_grants` 定向标记）；验证多 Kafka 订阅仅生成一条 `normal` Outbox 记录的单元测试通过。
- [x] 4.2 更新 `app/services/delivery_dispatcher.py` 与 `app/services/scheduler_loop.py`，增加 Outbox 后台发布循环（以 `trace_id` 为 Key、写入标准 Header 并推进 `KAFKA_PUBLISHED`）及发布失败重试记录；验证模拟 Broker 故障恢复后自动补发测试通过。
- [x] 4.3 更新 `DeliveryDispatcher.rerun_step`，支持对 `kafka` 模式交付发起单步定向补跑（校验产物未过期/未删除，写入携带 `x-cs-dispatch-kind=rerun`、`x-cs-target-service`、`x-cs-target-step`、`x-cs-dispatch-id` 的 Outbox 记录）；验证定向补跑与 `410 Gone` 测试通过。
- [x] 4.4 在 `app/api/v1/events.py`、`app/services/delivery_dispatcher.py`、`app/schemas/delivery.py` 与 `app/core/metrics.py` 实现 `POST /api/v1/events/kafka-receipts/batch` 微批回执接口，并将 `CONSUMED`/`FAILED`、耗时与错误接入 Trace 查询、`DeliveryStatsResponse` 与 Prometheus 指标；验证批量回执、跨服务 `403` 防护与重复回执幂等测试通过。

## 5. 全量回归验证

- [x] 5.1 运行 `pytest -q` 验证全量单元测试与 API 集成测试通过，确认现有 `queue` 模式与普通任务调度无回归。
- [x] 5.2 运行 `ruff check app/ tests/` 验证代码风格与静态检查无告警。
