# web-ui-events Specification

## Purpose

定义 Web 管理后台围绕统一 Task + Event 模型的事件列表、事件详情、派发追踪与手动补跑交互规范。

## Requirements

### Requirement: 管理台支持无队列绑定的事件类型与事件订阅配置

Web 管理台 SHALL 提供事件类型管理页面（`/admin/event-types`），允许管理员无需指定执行队列即可创建与编辑 `EventTypeConfig`，并在订阅管理页面（`/admin/subscriptions`）中按 `event_type` 绑定下游服务、步骤与目标队列。

#### Scenario: 创建不绑定队列的事件类型
- **WHEN** 管理员在事件类型抽屉中填写 `business_id` 与 `event_type` 并提交保存
- **THEN** 表单无需填写队列字段即可成功调用 `/api/v1/admin/event-types` 完成创建并刷新列表。

### Requirement: 统一任务视图、事件管理与多跳链路追踪

Web 管理台 SHALL 移除 `normal` / `source` / `processing` 三分法展示，提供独立的事件列表与详情视图（`/events`），并在任务与事件详情抽屉中基于 `GET /api/v1/traces/{trace_id}` 渲染多跳事件-任务血缘链路，同时支持对任意事件执行下游单步补跑。

#### Scenario: 在详情抽屉查看多跳血缘并执行单步补跑
- **WHEN** 运维人员打开某条自驱事件或衍生任务的详情抽屉
- **THEN** 抽屉展示同一 `trace_id` 下的完整多跳事件与任务节点，并允许点击任意订阅步骤触发单步补跑。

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

### Requirement: 订阅目标队列与 business_id 输入提供防错联想建议
管理端表单 SHALL 为 `CreateSubscriptionDialog` 的 `queue` 模式目标队列以及高频 `business_id` 输入框提供已有数据联想建议，同时保留自由输入新值的能力。

#### Scenario: 创建 queue 模式订阅时可从已注册队列中选择目标队列
- **WHEN** 管理员在 `CreateSubscriptionDialog` 选择 `queue` 交付模式
- **THEN** 目标队列输入框提供已注册队列的候选列表供选择，同时允许手工输入尚未注册的队列名

#### Scenario: 高频 business_id 输入框提供已有业务建议
- **WHEN** 管理员在队列、事件类型或订阅弹窗中聚焦 `business_id` 输入框
- **THEN** 输入框提供当前系统中已存在的 `business_id` 候选建议，同时允许输入新的业务标识
