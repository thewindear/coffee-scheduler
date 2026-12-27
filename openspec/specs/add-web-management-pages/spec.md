# add-web-management-pages Specification

## Purpose
TBD - created by archiving change add-web-management-pages. Update Purpose after archive.

## Requirements

### Requirement: Cron 定时任务可视化管理与触发预览

后台 UI SHALL 提供 `/cron-jobs` 页面（`cron_read` 可查看，`cron_manage` 可增删改启停），支持按 `queue` 与 `enabled` 筛选、行内启停切换，并在新建/编辑表单中实时展示 Cron 表达式语义描述与未来 5 次触发时间预览。

#### Scenario: 编辑 Cron 表达式时实时预览语义与触发时间
- **WHEN** 用户在 Cron 新建或编辑抽屉中输入合法 Cron 表达式 `0 2 * * *`
- **THEN** 界面实时显示对应语言的可读描述与未来 5 次触发时间（按当前选定本地或 UTC 时区格式化）。

### Requirement: 动态任务类型配置管理

后台 UI SHALL 为管理员提供 `/admin/task-types` 页面，支持列表筛选、动态创建或更新 `(business_id, task_type)` 路由与派发规则配置，并在删除存在关联订阅的配置时清晰展示 409 冲突提示。

#### Scenario: 管理员创建任务类型并处理删除冲突
- **WHEN** 管理员提交任务类型配置后尝试删除仍有关联 `result_subscriptions` 的记录
- **THEN** 创建/更新调用 `PUT /api/v1/admin/task-types/{business_id}/{task_type}` 立即生效，删除返回 409 时页面明确提示先清理关联订阅。

### Requirement: 结果订阅可视化管理

后台 UI SHALL 为管理员提供 `/admin/subscriptions` 页面，支持按 `business_id` 与 `task_type` 筛选、开通新订阅及行内一键启用/停用订阅。

#### Scenario: 管理员开通与启停结果订阅
- **WHEN** 管理员在 `/admin/subscriptions` 开通订阅并切换某条订阅的启用开关
- **THEN** 前端分别调用 `POST /api/v1/admin/subscriptions` 与 `PATCH` 接口持久化状态并刷新列表。

### Requirement: FastAPI 根路径静态托管与单容器多阶段构建

FastAPI 应用 SHALL 支持在 `web/dist` 存在时于根路径 `/` 托管前端构建产物并提供 SPA fallback，同时保留所有 `/api/*`、`/docs`、`/health`、`/metrics` 路由优先权；`Dockerfile` SHALL 通过 `node:22-alpine` 多阶段构建将前端产物打包进单容器镜像。

#### Scenario: 访问前端路由与未知 API 路径的隔离行为
- **WHEN** `web/dist` 存在时，客户端访问 `/` 或前端子路径 `/tasks`，以及访问未知后端路径 `/api/v1/not-exist`
- **THEN** `/` 与 `/tasks` 返回 `index.html`（HTTP 200），而 `/api/v1/not-exist` 返回 HTTP 404 JSON，不被 SPA fallback 吞没。

### Requirement: 队列管理界面支持配置与展示任务保留天数及超期策略

管理端 `QueueFormDialog` SHALL 提供任务保留时长（支持按天/小时配置，留空继承全局默认 3 天，`0` 表示永不过期）与超期策略（继承默认 / `expire` 标记过期 / `delete` 物理删除）表单项；`QueuesPage` SHALL 展示各队列生效的保留天数与超期策略，且支持双语文案与 `EXPIRED` 状态徽章。

#### Scenario: 在队列编辑弹窗中设置保留 7 天并选择 delete 策略
- **WHEN** 管理员在 `QueueFormDialog` 中将保留时长设为 `7` 天、超期策略选为 `delete` 并保存
- **THEN** 前端调用队列创建/更新接口传入 `task_retention_seconds=604800` 与 `task_retention_action="delete"`，列表刷新后正确展示 `7 天` 与 `delete` 策略标签。

#### Scenario: 留空保留时长时展示继承的默认 3 天
- **WHEN** 某队列未配置自定义保留时长与策略
- **THEN** `QueuesPage` 列表展示其生效值（默认 `3 天` / `expire`）并标明继承自全局默认。

### Requirement: 队列管理页支持管理员清空待执行任务

`QueuesPage` SHALL 仅对部署级管理员（`isAdmin`）展示「清空待执行任务」操作入口；点击后 MUST 弹出高危二次确认弹窗，要求手动输入与目标队列名完全一致的字符串后方可提交 `POST /api/v1/admin/queues/{queue}/purge`，并在成功后展示 `deleted_count` 与 `skipped_running_count` 并刷新队列列表。

#### Scenario: 管理员通过队列名二次确认后清空队列
- **WHEN** 管理员在队列管理页点击某队列的「清空待执行任务」，在弹窗中输入完全匹配的队列名并确认
- **THEN** 前端调用 `POST /api/v1/admin/queues/{queue}/purge`，展示已删除数量与跳过执行中数量，并刷新队列统计。

#### Scenario: 输入队列名不匹配时禁止提交
- **WHEN** 高危确认弹窗中输入的文本与目标队列名不完全一致
- **THEN** 确认清空按钮保持禁用状态，无法触发清空请求。

#### Scenario: 非管理员不展示清空入口
- **WHEN** 当前登录身份非管理员
- **THEN** 队列管理页不显示「清空待执行任务」按钮。

### Requirement: 服务授权管理支持配置 task_delete 与 dlq_delete 权限

`ServiceDetailDrawer` 的服务授权操作选项 SHALL 包含 `task_delete` 与 `dlq_delete`，支持管理员按 `business_id` / `queue` 作用域授予或吊销这两种删除权限。

#### Scenario: 管理员授予服务 task_delete 或 dlq_delete 权限
- **WHEN** 管理员在 `ServiceDetailDrawer` 中选择 `task_delete` 或 `dlq_delete` 并保存授权
- **THEN** 授权创建成功并在服务权限列表中正确展示。

### Requirement: 系统配置页与历史任务清理可视化管理

后台 UI SHALL 仅对部署级管理员（`isAdmin`）展示侧边栏「系统配置」入口及 `/admin/settings` 页面。页面 SHALL 提供「历史任务清理」卡片，支持配置启用开关、保留天数（`>= 1`）、每日执行时间（`HH:MM`）、可清理终态复选框（`SUCCEEDED`、`EXPIRED`、`DEAD`，且明确提示 `DELAYED`、`READY`、`RUNNING` 始终受保护），展示最近一次清理结果（执行时间、删除分区数、删除行数、跳过分区数、耗时、错误信息），并提供带二次确认的「立即执行一次」按钮。

#### Scenario: 管理员保存历史任务清理策略
- **WHEN** 管理员在 `/admin/settings` 修改保留天数为 `14`、执行时间为 `04:00`、启用自动清理并保存
- **THEN** 前端调用 `PATCH /api/v1/admin/settings/task-cleanup`，保存成功后提示并刷新当前配置展示。

#### Scenario: 管理员二次确认后手动立即触发清理
- **WHEN** 管理员在 `/admin/settings` 点击「立即执行一次」并在确认弹窗中确认
- **THEN** 前端调用 `POST /api/v1/admin/settings/task-cleanup/run`，展示本次删除分区数、删除行数与耗时，并更新最近一次执行结果卡片。

#### Scenario: 非管理员访问限制
- **WHEN** 当前登录身份非管理员
- **THEN** 侧边栏不展示「系统配置」入口。

### Requirement: 系统配置页历史事件清理可视化管理

后台 UI SHALL 在仅限管理员访问的 `/admin/settings` 页面提供「历史事件清理」卡片，支持配置启用开关、保留天数（`>= 1`）、每日执行时间（`HH:MM`），明确展示 `PENDING` 与引用完整性保护说明，展示最近一次清理结果（触发方式、开始时间、耗时、已删除 Outbox/派发/事件行数、跳过事件数、错误信息），并提供带二次确认的「立即执行一次」按钮。

#### Scenario: 管理员保存历史事件清理策略
- **WHEN** 管理员在 `/admin/settings` 修改「历史事件清理」的保留天数为 `14`、执行时间为 `04:30`、启用自动清理并保存
- **THEN** 前端调用 `PATCH /api/v1/admin/settings/event-cleanup`，保存成功后提示并刷新当前配置展示。

#### Scenario: 管理员二次确认后手动立即触发历史事件清理
- **WHEN** 管理员在 `/admin/settings` 点击「历史事件清理」卡片的「立即执行一次」并在确认弹窗中确认
- **THEN** 前端调用 `POST /api/v1/admin/settings/event-cleanup/run`，展示本次删除行数、跳过事件数与耗时，并更新最近一次执行结果。
