# web-ui-events Specification

## Purpose

定义 Web 管理后台围绕统一 Task + Event 模型的事件列表、事件详情、派发追踪与手动补跑交互规范。

## Requirements

### Requirement: 管理台支持无队列绑定的事件类型与事件订阅配置

Web 管理台 SHALL 提供事件类型管理页面（`/admin/event-types`），允许管理员无需指定执行队列或内联派发规则（已移除 `default_services` 与 `shared_grants` 编辑区）即可创建与编辑 `EventTypeConfig`，并在订阅管理页面（`/admin/subscriptions`）中按 `event_type` 绑定下游服务、步骤与交付通道。

#### Scenario: 创建不绑定队列的事件类型
- **WHEN** 管理员在事件类型抽屉中填写 `business_id` 与 `event_type` 并提交保存
- **THEN** 表单无需填写队列或内联派发规则即可成功调用 `/api/v1/admin/event-types` 完成创建并刷新列表。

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

### Requirement: 订阅创建弹窗提供服务联想、队列名自动推荐与可选队列配置

Web 管理台的 `CreateSubscriptionDialog` SHALL 在开通订阅时提供 `recipient_service` 服务下拉/搜索联想（优先按当前 `business_id` 展示可用服务），在 `delivery_mode="queue"` 下根据 `business_id`、`recipient_service`、`event_type` 与 `step` 自动推荐符合 1~64 字符且不含 `/` 规范的投递队列名，并提供默认折叠的「队列配置（可选）」区块以支持随订阅一次提交描述、默认重试次数与默认租约时长。

#### Scenario: 选择服务后自动生成符合规范的队列名
- **WHEN** 管理员在 `CreateSubscriptionDialog` 中填写或选择 `business_id`、`event_type`、`recipient_service`、`step` 且尚未手动修改 `queue`
- **THEN** 弹窗自动填充符合点分命名规范且长度不超过 64 字符的推荐 `queue` 名称，并支持直接提交创建。

#### Scenario: 手动修改队列名后不被自动覆盖
- **WHEN** 管理员在推荐队列名生成后手动编辑了 `queue` 输入框，随后又调整 `step` 或 `event_type`
- **THEN** 弹窗保留管理员手动输入的 `queue` 值，不再自动覆盖。

#### Scenario: 展开可选队列配置并随订阅一次提交
- **WHEN** 管理员在 `queue` 模式下展开「队列配置（可选）」，填写描述、默认重试与默认租约并点击确认
- **THEN** 请求体携带 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 调用 `POST /api/v1/admin/subscriptions`，创建成功后刷新订阅与队列管理列表缓存。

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
