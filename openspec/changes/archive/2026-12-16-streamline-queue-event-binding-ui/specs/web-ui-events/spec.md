## ADDED Requirements

### Requirement: 事件类型页与订阅管理页支持 URL 上下文联动与双向跳转
管理端 `EventTypesPage` 与 `SubscriptionsPage` SHALL 支持通过 URL search 参数同步筛选条件，并在跨页跳转时保留 `business_id`、`event_type` 与 `queue` 上下文。

#### Scenario: 从事件类型页点击绑定队列跳转队列列表并自动筛选
- **WHEN** 管理员在 `EventTypesPage` 点击某事件 `bound_queues` 中的队列徽章
- **THEN** 页面跳转至 `/queues?search=<queue>` 且队列列表自动按该队列名过滤

#### Scenario: 从事件类型页跳转到订阅管理
- **WHEN** 管理员在 `EventTypesPage` 的行操作或删除冲突提示中点击「管理订阅」
- **THEN** 页面跳转至 `/admin/subscriptions?business_id=<business_id>&event_type=<event_type>` 并自动筛选该事件的订阅

#### Scenario: 订阅管理页新建订阅自动预填当前筛选上下文
- **WHEN** 管理员在 `/admin/subscriptions` 已带入或筛选了 `business_id`（及可选 `event_type`）后点击「新建订阅」
- **THEN** `CreateSubscriptionDialog` 打开时自动预填对应的 `business_id` 与 `event_type`
