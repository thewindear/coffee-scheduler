# Design: Web 管理台适配 Kafka 订阅与配置管理

## Context

`web/` 基于 React 19 + TypeScript + Vite 构建，已具备服务管理、事件类型管理、订阅管理、事件 Trace 详情与 Dashboard 监控页面。随着后端 `add-kafka-event-delivery` 提供服务级 Kafka 配置、双模式订阅与微批消费回执状态，前端需要同步完成类型对接与交互适配。

## Goals / Non-Goals

**Goals:**
- 在不破坏现有 `queue`（Pull）模式操作流的前提下，提供直观的 `kafka` 配置与双模式订阅管理体验。
- 严格遵循敏感凭证脱敏原则，前端表单不回显、不缓存明文 `sasl_password`。
- 在事件 Trace 与 Dashboard 中清晰呈现 `KAFKA_PUBLISHED`、`CONSUMED`、`FAILED` 状态与消费耗时，支持单步定向 Rerun。

**Non-Goals:**
- 不实现前端直连 Kafka 集群的连通性测试或实时 Consumer Lag 图表。
- 不改动后端 API 契约。

## Decisions

### 1. 服务级 Kafka 配置脱敏编辑交互
- 在 `ServiceDetailDrawer.tsx` 增加独立的「Kafka 消费配置」表单卡片，仅管理员可见可编辑。
- 读取服务详情时后端仅返回 `has_sasl_password: boolean` 与脱敏摘要；前端密码输入框默认置空并展示占位提示（如「已配置，留空保持不变」）。提交 PATCH/PUT 时仅当用户输入了非空新密码才随请求体发送 `sasl_password` 字段，同时提供明确的「清除 Kafka 配置」确认操作。

### 2. 订阅弹窗双模式条件表单
- `CreateSubscriptionDialog.tsx` 增加 `delivery_mode` 单选切换（`queue` | `kafka`，默认 `queue`）：
  - 切换为 `queue` 时显示并校验必填 `queue`；
  - 切换为 `kafka` 时隐藏 `queue`，显示可选 `kafka_group_id`（提示留空将自动按 `cs.{business_id}.{recipient_service}.{step}` 生成），同时提醒用户确保接收服务已绑定 Kafka 消费配置。

### 3. 状态徽标与 Trace 交付详情扩展
- 在 `StatusBadge.tsx` 新增：`KAFKA_PUBLISHED`（信息/进行态蓝）、`CONSUMED`（成功绿）、`FAILED`（错误红）。
- 事件交付列表与 Trace 视图中，根据 `delivery_mode` 分支渲染目标信息（`queue` 显示队列与 `target_task_id`；`kafka` 显示 `kafka_topic`、`kafka_group_id`、`duration_ms` 及 `last_error`），并对已发射且产物未过期/未删除的记录保留单步 Rerun 按钮。

## Risks / Trade-offs

- **[Risk] 管理员误将 `sasl_password` 留空提交导致意外清空密码** → Mitigation：前端仅在显式点击「清除配置」或显式输入新密码时才变更密码，普通保存请求省略空密码字段。
- **[Risk] 表单类型与后端 OpenAPI 字段不一致导致运行时错误** → Mitigation：同步更新 `web/src/api/` 下所有请求/响应 TS 接口并执行 `npm run build` 严格类型检查及 E2E 测试。
