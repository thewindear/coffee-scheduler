# Spec Delta: Web 管理台 Kafka 分区数配置与展示

## Purpose

定义管理后台事件类型列表与编辑抽屉对 Kafka Topic 分区数（`kafka_partitions`）的表单输入与展示行为。

## ADDED Requirements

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
