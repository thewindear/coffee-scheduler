# web-ui-kafka-subscriptions Specification

## Purpose

为 Web 管理后台提供服务级 Kafka 消费配置绑定、事件类型 Topic 管理、双交付模式订阅编排，以及事件 Trace 与监控页的 Kafka 发布与消费回执状态可视化能力。

## Requirements

### Requirement: 服务级 Kafka 消费配置绑定与脱敏编辑
Web 管理台 SHALL 在服务详情抽屉提供 Kafka 消费配置管理面板，支持管理员配置、更新与清除服务的 `bootstrap_servers`、`security_protocol`、`sasl_mechanism`、`sasl_username`、`sasl_password` 及 `ssl_ca_pem`，并展示 `config_version`。页面不得回显明文密码，编辑时留空密码输入框 SHALL 保持原密码不变。

#### Scenario: 绑定或更新跨局域网服务 Kafka 配置
- **WHEN** 管理员在服务详情抽屉填写 `bootstrap_servers`、`SASL_SSL` 凭证并保存
- **THEN** 页面调用后端绑定接口成功保存，展示最新 `config_version` 与已配置脱敏标记

#### Scenario: 编辑非密码字段时留空密码
- **WHEN** 服务已配置 SASL 密码，管理员仅修改 `bootstrap_servers` 并留空密码字段保存
- **THEN** 平台保留原加密密码不变，不覆盖为空值

### Requirement: 事件类型 Kafka Topic 配置与展示
Web 管理台 SHALL 在事件类型抽屉支持可选填 `kafka_topic` 字段，并在事件类型列表与详情中展示已配置或按默认规则推导的 Topic 名称。

#### Scenario: 配置与查看事件类型 Topic
- **WHEN** 管理员在事件类型抽屉填写自定义 `kafka_topic` 并保存
- **THEN** 事件类型详情与列表准确展示该 Topic 名称；未填写时展示平台默认生成规则提示

### Requirement: 双模式事件订阅创建与列表展示
Web 管理台创建订阅弹窗 SHALL 支持选择 `delivery_mode`（`queue` 或 `kafka`），按模式动态切换与校验表单字段（`queue` 模式必填目标队列，`kafka` 模式可选填 `kafka_group_id`）；订阅列表 SHALL 清晰展示每条订阅的交付模式及目标队列或 Topic/Group 信息。

#### Scenario: 创建 Kafka 模式事件订阅
- **WHEN** 管理员在创建订阅弹窗选择 `kafka` 模式、填写接收服务与步骤并提交
- **THEN** 表单不要求填写 `queue`，提交成功后订阅列表展示 `kafka` 徽标、目标 Topic 与 `kafka_group_id`

### Requirement: Kafka 交付状态、Trace 耗时与定向补跑展示
Web 管理台 SHALL 为状态徽标增加 `KAFKA_PUBLISHED`、`CONSUMED` 与 `FAILED` 样式映射，在事件详情与链路 Trace 页展示 Kafka 交付的消费耗时、错误详情与定向 Rerun 入口，并在 Dashboard 展示 Kafka 交付统计。

#### Scenario: 在事件 Trace 中查看消费失败并触发定向 Rerun
- **WHEN** 某条 `kafka` 订阅交付状态为 `FAILED` 且包含错误摘要与耗时
- **THEN** 运维可在事件 Trace 中查看完整错误信息与耗时，并点击单步补跑按钮触发定向 Rerun

### Requirement: 新增界面中英双语文案完整覆盖
Web 管理台所有新增的 Kafka 配置表单、提示说明、交付模式标签、状态徽标与统计指标 SHALL 同时提供 `zh-CN` 与 `en-US` 翻译，切换语言后无缺失键或未翻译文本。

#### Scenario: 切换中英文界面
- **WHEN** 用户在管理台顶栏切换语言为中文或英文
- **THEN** 服务 Kafka 配置、双模式订阅、Trace 详情与 Dashboard 均完整显示对应语言文案

### Requirement: 事件类型抽屉支持配置 kafka_partitions
事件类型新建/编辑抽屉 SHALL 在 Kafka Topic 配置旁提供可选数字输入框 `kafka_partitions`（范围 `1..128`，占位提示默认 `3`），留空时提交 `null`。

#### Scenario: 留空提交时发送 null
- **WHEN** 管理员将 `kafka_partitions` 输入框留空并保存事件类型
- **THEN** 前端向更新接口发送 `kafka_partitions: null`

#### Scenario: 填写具体分区数提交
- **WHEN** 管理员在 `kafka_partitions` 输入框填写 `6` 并保存事件类型
- **THEN** 前端向更新接口发送 `kafka_partitions: 6`

### Requirement: 事件类型列表展示配置的分区数
事件类型列表表格 SHALL 在 Kafka Topic 列旁展示已配置的 `kafka_partitions`（未配置时显示默认标识）。

#### Scenario: 列表中区分展示显式配置与默认值
- **WHEN** 列表同时存在 `kafka_partitions=6` 与 `kafka_partitions=null` 的事件类型
- **THEN** 第一条展示 `6` 分区，第二条展示默认标识（如 `3` / `-`）
