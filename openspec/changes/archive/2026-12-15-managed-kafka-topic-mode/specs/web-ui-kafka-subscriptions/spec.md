# Spec Delta

## ADDED Requirements

### Requirement: 非自动创建 Topic 模式的管理台红色提示与预览
当后端返回 `kafka_auto_create_topics=false` 时，Web 管理台 SHALL 在事件类型编辑抽屉与新建订阅弹窗中实时预览最终生效的 Topic 名称（显式 `kafka_topic` 或默认 `cs.events.{business_id}.{event_type}`）与目标分区数（显式 `kafka_partitions` 或 `kafka_default_partitions`），并以醒目红色提示告知管理员需在云 Kafka 平台提前创建对应 Topic 及分区数。

#### Scenario: 事件类型抽屉展示非自动创建模式红色提示与预览
- **WHEN** `kafka_auto_create_topics=false`，管理员打开事件类型新建或编辑抽屉
- **THEN** Kafka Topic 与分区数配置区域下方展示醒目红色提示，并实时显示当前生效的 Topic 名称与目标分区数，提醒管理员先在 Kafka 平台按该配置预创建 Topic

#### Scenario: 新建订阅弹窗切换到 Kafka 模式时展示红色提示与预览
- **WHEN** `kafka_auto_create_topics=false`，管理员在新建订阅弹窗选择 `kafka` 交付模式并填写或选择事件类型
- **THEN** 弹窗展示该事件类型最终生效的 Topic 名称与目标分区数预览，并以醒目红色提示提醒管理员确认已在云 Kafka 平台创建对应 Topic

#### Scenario: 非自动创建模式提示文案中英文完整覆盖
- **WHEN** 用户在管理台顶栏切换语言为 `zh-CN` 或 `en-US`
- **THEN** 事件类型抽屉与新建订阅弹窗中的非自动创建模式红色提示及预览文案均显示对应语言，无缺失键或未翻译文本
