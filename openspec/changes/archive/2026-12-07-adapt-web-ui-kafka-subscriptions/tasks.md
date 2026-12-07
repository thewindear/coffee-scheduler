# Tasks: Web 管理台适配 Kafka 订阅与配置管理

## 1. API 客户端与状态徽标基础适配

- [x] 1.1 更新 `web/src/api/services.ts`、`event-types.ts`、`subscriptions.ts`、`deliveries.ts` 与 `events.ts` 的 TypeScript 类型和请求函数，对接服务 Kafka 配置、事件类型 `kafka_topic`、双模式订阅及 Kafka 交付状态字段；验证 `cd web && npx tsc --noEmit` 通过。
- [x] 1.2 更新 `web/src/components/common/StatusBadge.tsx`，增加 `KAFKA_PUBLISHED`、`CONSUMED` 与 `FAILED` 状态样式映射；验证组件类型检查与渲染正常。

## 2. 管理台表单与列表页面适配

- [x] 2.1 在 `web/src/features/services/ServiceDetailDrawer.tsx` 新增服务级 Kafka 消费配置绑定/清除表单（含跨局域网协议/SASL 配置、脱敏密码留空不覆盖交互与 `config_version` 展示）；验证保存、更新与清除交互正常。
- [x] 2.2 更新 `web/src/features/event-types/EventTypeDrawer.tsx` 与 `EventTypesPage.tsx`，支持可选 `kafka_topic` 配置与展示；验证创建与编辑事件类型流程正常。
- [x] 2.3 更新 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 与 `SubscriptionsPage.tsx`，支持 `delivery_mode`（`queue` | `kafka`）条件表单校验及双模式列表展示；验证两种模式创建与启停均正常。

## 3. 监控、Trace 与国际化

- [x] 3.1 更新 `web/src/features/events/` 与 `web/src/features/dashboard/DashboardPage.tsx`，展示 Kafka 交付详情（Topic、Group ID、消费耗时、错误摘要）、Dashboard 统计卡片及单步定向 Rerun 入口；验证页面渲染与补跑触发正常。
- [x] 3.2 同步补全 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中所有新增 Kafka 配置、订阅与状态文案；验证中英文切换无缺失键。

## 4. 构建与端到端验收

- [x] 4.1 补充并运行 `e2e_tests/` 相关前端集成验收测试，并执行 `cd web && npm run build` 验证生产构建无错误。
