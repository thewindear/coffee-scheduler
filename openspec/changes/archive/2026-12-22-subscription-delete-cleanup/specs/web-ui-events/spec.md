## ADDED Requirements

### Requirement: 订阅列表与事件类型抽屉支持删除订阅与队列跳转

Web 管理台 SHALL 在 `SubscriptionsPage` 与 `EventTypeDrawer`（「已绑定订阅」区块）中提供删除订阅入口及共享二次确认弹窗（`DeleteSubscriptionDialog`）。对于 `queue` 模式订阅，确认弹窗 SHALL 提供「同时清理无引用的空队列」勾选项并在后端返回 `409 Conflict` 时清晰展示阻塞原因；同时 `SubscriptionsPage` 中的目标队列标识 SHALL 支持点击跳转至对应队列管理或任务视图。

#### Scenario: 在订阅列表确认删除订阅并可选清理空队列
- **WHEN** 管理员在 `SubscriptionsPage` 点击某条 `queue` 模式订阅的「删除」按钮，在确认弹窗中勾选「同时清理无引用的空队列」并确认
- **THEN** 前端携带 `cleanup_queue=true` 调用 `DELETE /api/v1/admin/subscriptions/...`，成功后弹出结果提示并刷新订阅、事件类型与队列管理列表。

#### Scenario: 清理空队列遇阻塞时在弹窗内提示
- **WHEN** 管理员勾选「同时清理无引用的空队列」提交删除，后端因队列非空或存在 Cron 引用返回 `409 Conflict`
- **THEN** 弹窗保持打开并展示阻塞原因，管理员可取消勾选后再次点击确认，仅删除订阅而不删除队列。

#### Scenario: 在事件类型编辑抽屉内删除订阅
- **WHEN** 管理员在 `EventTypeDrawer` 的「已绑定订阅」列表中点击某条订阅的「删除」按钮并确认
- **THEN** 复用 `DeleteSubscriptionDialog` 完成删除，抽屉内的订阅列表与事件列表的交付模式徽章立即刷新，且抽屉不会因弹窗交互被误关闭。

#### Scenario: 从订阅列表点击目标队列快速跳转
- **WHEN** 管理员在 `SubscriptionsPage` 点击某条 `queue` 模式订阅的目标队列 Badge
- **THEN** 页面导航至对应队列的监控或任务视图，无需手动复制队列名切换菜单搜索。
