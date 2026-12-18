# Tasks: event-type-quick-subscription

- [x] 1.1 在 `web/src/features/subscriptions/CreateSubscriptionDialog.tsx` 新增 `lockEventContext?: boolean` 属性；为 `true` 时锁定预填的 `business_id` 与 `event_type` 输入框，并在创建成功后同步 invalidate `['event-types']` 与 `['admin-queues']`。
- [x] 1.2 在 `web/src/features/event-types/EventTypeDrawer.tsx` 的编辑态下查询 `listSubscriptions({ business_id, event_type })`，新增「已绑定订阅」展示区块（服务名、步骤、交付模式徽章、目标摘要与行内启停开关）。
- [x] 1.3 在 `EventTypeDrawer.tsx` 的「已绑定订阅」区块提供「+ 添加订阅」按钮，支持打开预填并锁定当前 `(business_id, event_type)` 的 `CreateSubscriptionDialog`（新建态不展示该区块）。
- [x] 1.4 在 `web/src/features/event-types/EventTypesPage.tsx` 的列表操作区增加「添加订阅」快捷按钮，点击后以当前行的 `business_id` 与 `event_type` 打开 `CreateSubscriptionDialog`（并确保与 `EventTypeDrawer` 共存时弹窗叠层与焦点正常）。
- [x] 1.5 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 补充已绑定订阅区块、空态提示、快捷添加按钮及启停操作文案。
- [x] 1.6 在 `web/` 目录运行 `npm run typecheck` 与 `npm run build` 验证类型检查与生产构建全部通过。
