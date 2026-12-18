## ADDED Requirements

### Requirement: 事件类型列表与抽屉支持查看及快捷开通订阅

Web 管理台 SHALL 允许管理员在 `EventTypeDrawer`（仅编辑已存在事件类型时）直观查看当前事件的已绑定订阅并执行启停切换，同时支持在 `EventTypesPage` 列表操作区与 `EventTypeDrawer` 内直接弹出 `CreateSubscriptionDialog` 快捷开通订阅，打开时自动预填并锁定当前的 `business_id` 与 `event_type`。

#### Scenario: 在事件类型编辑抽屉查看已绑定订阅并快捷添加
- **WHEN** 管理员打开已存在事件类型的 `EventTypeDrawer` 并点击「+ 添加订阅」
- **THEN** 抽屉展示该事件当前的订阅列表与启停状态，并弹出预填且锁定当前 `business_id` 与 `event_type` 的 `CreateSubscriptionDialog`；提交成功后抽屉与事件列表的订阅状态立即刷新。

#### Scenario: 在事件类型列表行直接快捷添加订阅
- **WHEN** 管理员在 `EventTypesPage` 某一行点击「添加订阅」快捷操作
- **THEN** 直接弹出预填且锁定该行 `business_id` 与 `event_type` 的 `CreateSubscriptionDialog`，无需跳转至 `/admin/subscriptions` 页面。

#### Scenario: 新建未保存事件类型时不展示订阅操作
- **WHEN** 管理员打开 `EventTypeDrawer` 新建尚未保存的事件类型
- **THEN** 抽屉不渲染已绑定订阅区块与「+ 添加订阅」按钮，避免在事件类型未创建前发起订阅请求。
