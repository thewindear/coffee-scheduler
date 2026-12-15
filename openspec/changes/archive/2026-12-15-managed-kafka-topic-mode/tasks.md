# Tasks

## 1. 后端校验与配置暴露

- [x] 1.1 更新 `app/services/kafka_publisher.py` 中 `AioKafkaClient.ensure_topic` 与 `InMemoryKafkaClient.ensure_topic` 在 `create_if_missing=False` 时的报错文案，包含目标 `topic` 与 `num_partitions`，并验证单测断言报错内容包含 Topic 名与分区数。
- [x] 1.2 更新 `app/api/v1/event_types.py` 中 `put_event_type_config`：注入 `Settings`，在 `kafka_auto_create_topics=False` 且请求涉及 Kafka 配置或规则时执行只读存在性与分区一致性校验（缺失或不一致均返回 HTTP 400 且不调用 `increase_partitions`），纯 `queue` 事件类型不受影响；验证对应 API 测试全部通过。
- [x] 1.3 更新 `app/api/v1/auth.py` 的 `AuthMeResponse` 与 `get_auth_me`，返回 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions`，并验证 `/api/v1/auth/me` 测试通过。
- [x] 1.4 补充并运行后端单测与 API 测试（覆盖 `KAFKA_AUTO_CREATE_TOPICS=false` 下订阅创建、EventType 保存成功/缺失/分区不一致/纯 queue 放行等场景），执行 `uv run pytest` 验证相关测试全绿。

## 2. 前端预览、红色提示与双语文案

- [x] 2.1 更新 `web/src/api/auth.ts` 的 `AuthMeResponse` 类型定义，加入 `kafka_enabled`、`kafka_auto_create_topics` 与 `kafka_default_partitions`。
- [x] 2.2 更新 `web/src/features/event-types/EventTypeDrawer.tsx`：当 `identity?.kafka_auto_create_topics === false` 时，在 Kafka 配置区下方展示实时解析的 Topic 名与目标分区数预览及红色提示，并补充前端组件测试验证提示显隐与预览内容。
- [x] 2.3 更新 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx`：切换到 `kafka` 交付模式且 `identity?.kafka_auto_create_topics === false` 时，展示所选 EventType 生效的 Topic 名与目标分区数预览及红色提示，并补充前端组件测试验证交互。
- [x] 2.4 更新 `web/src/i18n/locales/zh-CN.json` 与 `web/src/i18n/locales/en-US.json` 补齐中英文翻译，并运行 `cd web && npm run build` 与前端测试验证无类型或缺失键错误。

## 3. 文档与联调检查

- [x] 3.1 更新 `.env.example`、`README.md` 与 `README.en.md`，说明云托管 Kafka 场景下 `KAFKA_AUTO_CREATE_TOPICS=false` 的行为与预创建 Topic/分区配置指引。
- [x] 3.2 回归检查：分别运行后端 `uv run pytest` 与前端 `cd web && npm test` / `npm run build`，确认全部变更通过且无回归。
