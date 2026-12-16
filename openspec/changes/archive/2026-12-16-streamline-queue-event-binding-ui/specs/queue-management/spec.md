## ADDED Requirements

### Requirement: 队列弹窗支持行内快捷新建默认事件与业务切换重置
管理端 `QueueFormDialog` SHALL 在 `business_id` 非空时提供快捷新建 `EventType` 入口与空态引导，并在 `business_id` 变更时自动清理不再属于新业务的 `default_event_type` 状态。

#### Scenario: 创建或编辑队列时行内快捷新建事件并自动选中
- **WHEN** 管理员在 `QueueFormDialog` 中填写了 `business_id`，展开快捷新建事件面板并输入合法且当前业务下尚不存在的 `event_type` 后确认创建
- **THEN** 前端调用 `PUT /api/v1/admin/event-types/{business_id}/{event_type}`（`enabled: true`）创建该事件，刷新事件缓存并自动将该事件选中为队列的 `default_event_type`

#### Scenario: 快捷新建重名事件时阻断覆盖
- **WHEN** 管理员在快捷新建面板中输入的 `event_type` 已存在于当前 `business_id` 的事件列表中
- **THEN** 前端 SHALL 阻断提交并展示提示信息，不覆盖既有事件配置

#### Scenario: 切换 business_id 时清空旧的默认事件
- **WHEN** 管理员在 `QueueFormDialog` 中将 `business_id` 从 `biz-a` 修改为 `biz-b`
- **THEN** 已选中的 `default_event_type` 与快捷新建状态 SHALL 被同步清空，避免提交旧业务下的事件名

### Requirement: 队列列表支持 URL 搜索参数并带上下文跳转订阅管理
管理端 `QueuesPage` SHALL 支持从 URL query 参数 `?search=` 初始化筛选关键词，并在点击已绑定默认事件的「管理订阅」入口时携带当前队列的 `business_id` 与 `default_event_type`。

#### Scenario: 从队列列表跳转到订阅管理自动带入上下文
- **WHEN** 管理员在 `QueuesPage` 点击某队列默认事件旁的「管理订阅」链接
- **THEN** 页面跳转至 `/admin/subscriptions?business_id=<business_id>&event_type=<default_event_type>`
