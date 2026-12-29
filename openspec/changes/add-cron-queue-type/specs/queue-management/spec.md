# Spec Delta

## MODIFIED Requirements

### Requirement: Web 后台队列管理界面与双语支持
Web 后台 `QueuesPage` SHALL 为管理员提供新建、纳管、编辑、暂停/恢复、安全删除与状态筛选操作，同时为非管理员保留只读监控视图；两种视图的表格均 SHALL 展示独立的「类型」列（区分「任务队列」、「定时任务」与「事件队列」Badge），工具栏均 SHALL 提供「队列类型」下拉筛选（全部类型 / 任务队列 / 定时任务 / 事件队列），无 URL `search` 参数时默认选中「任务队列」，携带 `?search=` 跳转进入时自动切换为「全部类型」，支持与关键词搜索、管理员状态筛选组合过滤并在清空筛选时恢复默认（「任务队列」），且支持 `zh-CN` / `en-US` 双语。

#### Scenario: 管理员与普通监控用户视角隔离
- **WHEN** 管理员或普通 `monitor` 用户访问 `/queues`
- **THEN** 管理员看到完整管理操作与筛选栏，普通 `monitor` 用户仅看到只读队列水位监控

#### Scenario: 队列监控页按类型筛选与展示类型徽标
- **WHEN** 管理员或普通 `monitor` 用户无 `search` 参数直接访问 `/queues`
- **THEN** 「队列类型」筛选默认选中「任务队列」且表格仅展示 `queue_type === "task"` 的队列；切换为「定时任务」或「事件队列」后表格仅展示匹配类型并在「类型」列显示对应的「定时任务」或「事件队列」Badge；点击清空筛选后所有筛选条件恢复默认（「队列类型」回到「任务队列」）。

#### Scenario: 携带 search 参数跳转时自动切换为全部类型
- **WHEN** 用户通过 `/queues?search=<keyword>` 跳转进入队列监控页
- **THEN** 搜索框预填 `<keyword>` 且「队列类型」筛选自动切换为「全部类型」，以便搜索任意类型的队列。

### Requirement: 队列类型自动推导与按类型筛选
系统 SHALL 基于现有数据库关系自动推导队列只读字段 `queue_type`（`"task"`、`"event"` 或 `"cron"`），三类互斥且优先级为 `event > cron > task`：出现在 `subscription_queues` 中的队列判定为 `"event"`；否则出现在 `cron_jobs.queue` 中的队列判定为 `"cron"`（不论 `cron_jobs.enabled` 为 `true` 或 `false`）；其余判定为 `"task"`。队列列表、详情、创建与更新接口均 MUST 返回 `queue_type`，且 `GET /api/v1/admin/queues` 与 `GET /api/v1/queues` SHALL 支持可选 `queue_type` 查询筛选。

#### Scenario: 订阅队列与 shared_grants 队列判定为事件队列，其余判定为任务队列
- **WHEN** 存在持久订阅目标队列 `evt.sub.q`（位于 `subscription_queues`）、关联了 `cron_jobs` 规则的队列 `cron.report.q` 以及绑定了 `default_event_type` 的普通队列 `task.crawl.q`；若某队列同时存在于 `subscription_queues` 与 `cron_jobs` 中
- **THEN** `GET /api/v1/admin/queues`、`GET /api/v1/admin/queues/{queue}`、`POST/PATCH /api/v1/admin/queues`、`GET /api/v1/queues` 与 `GET /api/v1/queues/{queue}/stats` 均返回 `evt.sub.q` 为 `queue_type="event"`、`cron.report.q` 为 `queue_type="cron"`、`task.crawl.q` 为 `queue_type="task"`，且同时命中 `subscription_queues` 与 `cron_jobs` 的队列判定为 `"event"`。

#### Scenario: 停用的定时任务规则仍归类为 cron
- **WHEN** 队列 `cron.paused.q` 仅关联了 `enabled=false` 的 `cron_jobs` 记录
- **THEN** 上述队列列表与单队列接口仍返回 `cron.paused.q` 的 `queue_type="cron"`，避免临时停用规则导致队列类型跳变。

#### Scenario: 按 queue_type 参数筛选队列及非法值校验
- **WHEN** 管理员或具备 `monitor` 权限的用户调用 `GET /api/v1/admin/queues?queue_type=cron`、`GET /api/v1/admin/queues?queue_type=event` 或 `GET /api/v1/queues?queue_type=task`
- **THEN** 服务端仅返回匹配该类型的队列列表；若传入非 `"task"` / `"event"` / `"cron"` 的非法值，服务端返回 `422 Unprocessable Entity`。

#### Scenario: 停用订阅后队列仍维持事件队列分类
- **WHEN** 某事件订阅在 `event_subscriptions` 中被设为 `enabled=false`，但其目标队列仍存在于 `subscription_queues` 中
- **THEN** 该队列的 `queue_type` 仍保持 `"event"`，与运行时禁止向订阅队列直接提交任务的隔离语义一致。
