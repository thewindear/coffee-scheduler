# queue-management Specification

## Purpose
为 `coffee-scheduler` 提供显式队列元数据管理、队列级默认参数覆盖、消费暂停/恢复控制与安全删除能力，同时保持对未注册活跃队列的向后兼容。

## Requirements

### Requirement: 队列元数据表与数据库注释规范
系统 SHALL 新增 `queues` 数据表及 Alembic 迁移脚本 `0005_queues.py`，满足 MySQL `utf8mb4_0900_bin` 排序规则、SQLite 测试兼容及全量表/列中文注释规范。

#### Scenario: 迁移与注释校验通过
- **WHEN** 执行 `alembic upgrade head --sql`（MySQL 方言）及 SQLite 升降级测试
- **THEN** `queues` 表及全部字段均包含非空且与 ORM 模型一致的中文注释，升降级正常完成

### Requirement: 宽松兼容的队列发现与 CRUD 管理
管理员 SHALL 能够查看已注册队列与未注册活跃队列的合并列表，并创建、纳管、编辑队列元数据与运行配置；普通 `monitor` 接口 `GET /api/v1/queues` 保持既有响应结构不变。

#### Scenario: 混合发现与一键纳管
- **WHEN** 存在未在 `queues` 表注册但已有任务的活跃队列
- **THEN** `GET /api/v1/admin/queues` 返回该队列并标记 `registered=false`，管理员可通过 `POST /api/v1/admin/queues` 将其纳管（`registered=true`）

#### Scenario: 显式置空与筛选
- **WHEN** 管理员通过 `PATCH /api/v1/admin/queues/{queue}` 将 `business_id`、`description`、`default_max_retries` 或 `default_lease_seconds` 显式设为 `null`
- **THEN** 对应字段被清空并在后续查询与运行时生效

### Requirement: 队列级默认参数三级回退
任务提交时 SHALL 按「请求显式值 → 队列默认值 → 全局 Settings」优先级解析 `max_retries` 与 `lease_seconds`，且热路径仅读取 Redis 缓存而不查询 MySQL。

#### Scenario: 未显式传参时采用队列默认值，显式传参时覆盖
- **WHEN** 队列配置了 `default_max_retries` 与 `default_lease_seconds`
- **THEN** 未显式传参的 `POST /api/v1/tasks` 使用队列默认值；显式传参的提交使用请求参数；清空队列默认值后回退全局配置

### Requirement: 队列暂停与恢复消费控制
当队列 `paused=true` 时，系统 SHALL 允许正常提交任务入队，但 Worker 拉取请求返回空列表并继续维持 Worker 在线心跳；恢复后可正常拉取消费。

#### Scenario: 暂停后可入队不可拉取，恢复后正常消费
- **WHEN** 管理员将队列 `paused` 设为 `true` 后提交任务并由 Worker 调用 `POST /api/v1/tasks/pull`
- **THEN** 任务成功入队，拉取返回 `tasks=[]` 且 Worker 仍在线；将 `paused` 改回 `false` 后再次拉取即可领取该任务

### Requirement: 严格安全删除校验
删除队列 SHALL 校验 Redis 实时任务积压与 MySQL 配置引用，存在任意阻塞项时拒绝删除并返回 `409 Conflict`。

#### Scenario: 存在积压或配置引用时拒绝删除，空闲无引用时清理
- **WHEN** 目标队列存在 `ready`/`running`/`dlq` 任务或被 `task_type_configs`/`cron_jobs`/`result_subscriptions`/`subscription_queues` 引用时调用 `DELETE /api/v1/admin/queues/{queue}`
- **THEN** 返回 `409 Conflict` 并列出阻塞项；当队列空闲且无引用时返回 `204 No Content` 并清理 Redis 配置与活跃队列集合

### Requirement: Web 后台队列管理界面与双语支持
Web 后台 `QueuesPage` SHALL 为管理员提供新建、纳管、编辑、暂停/恢复、安全删除与状态筛选操作，同时为非管理员保留只读监控视图；两种视图的表格均 SHALL 展示独立的「类型」列（区分「任务队列」与「事件队列」Badge），工具栏均 SHALL 提供「队列类型」下拉筛选（全部类型 / 任务队列 / 事件队列），支持与关键词搜索、管理员状态筛选组合过滤并在清空筛选时一并重置，且支持 `zh-CN` / `en-US` 双语。

#### Scenario: 管理员与普通监控用户视角隔离
- **WHEN** 管理员或普通 `monitor` 用户访问 `/queues`
- **THEN** 管理员看到完整管理操作与筛选栏，普通 `monitor` 用户仅看到只读队列水位监控

#### Scenario: 队列监控页按类型筛选与展示类型徽标
- **WHEN** 管理员或普通 `monitor` 用户在 `/queues` 工具栏选择「事件队列」或「任务队列」筛选
- **THEN** 表格仅展示匹配类型的队列并在「类型」列显示对应的「任务队列」或「事件队列」Badge，点击清空筛选后所有筛选条件恢复默认。

### Requirement: 队列默认事件绑定与引用完整性校验
系统 SHALL 在 `queues` 表新增可空字段 `default_event_type`（含 Alembic 迁移 `0011_add_queue_default_event_type.py` 与中文列注释），允许管理员通过 `POST /api/v1/admin/queues` 与 `PATCH /api/v1/admin/queues/{queue}` 为队列绑定或清空默认事件类型；绑定时 MUST 校验队列已配置 `business_id` 且 `(business_id, default_event_type)` 在 `event_type_configs` 中存在，同时 MUST 拦截直接自环（该事件的 `queue` 模式订阅不得指回同一队列）。

#### Scenario: 为已配置业务的队列绑定存在的事件类型
- **WHEN** 管理员对 `business_id="amz"` 的队列 `amz.crawl` 调用 `PATCH /api/v1/admin/queues/amz.crawl` 设置 `default_event_type="crawl.done"`，且 `(amz, crawl.done)` 已存在且未自环订阅 `amz.crawl`
- **THEN** 队列元数据保存成功，响应中的 `default_event_type` 为 `"crawl.done"`，并触发元数据缓存主动失效。

#### Scenario: 未配置 business_id 或事件类型不存在时拒绝绑定
- **WHEN** 管理员尝试为 `business_id=null` 的队列设置 `default_event_type`，或目标 `(business_id, default_event_type)` 不存在
- **THEN** 服务端拒绝本次创建或更新并返回 `400 Bad Request` 或 `404 Not Found`。

#### Scenario: 修改或清空队列 business_id 时保护已有事件绑定
- **WHEN** 队列当前绑定了 `default_event_type`，管理员调用 `PATCH /api/v1/admin/queues/{queue}` 清空 `business_id` 或修改为不存在该事件的 `business_id` 且未同步清空 `default_event_type`
- **THEN** 服务端拒绝更新并返回 `400` 或 `409 Conflict`。

#### Scenario: 队列默认事件与订阅目标队列直接自环时拒绝保存
- **WHEN** 管理员尝试将 `amz.crawl` 绑定到 `crawl.done`，而 `crawl.done` 已存在指向 `amz.crawl` 的 `queue` 模式订阅（或在已绑定后尝试新增指向 `amz.crawl` 的订阅）
- **THEN** 服务端拒绝该配置变更并返回 `400` 或 `409 Conflict`。

### Requirement: 队列绑定缓存与事件类型删除保护
系统 SHALL 在 `MetadataCache` 中维护 `"queue_bindings"` 分区（支持 MySQL 回源与 Redis Pub/Sub 主动失效）以供 ACK 热路径可靠读取队列默认事件绑定；当某 `(business_id, event_type)` 仍被任意队列作为 `default_event_type` 引用时，`DELETE /api/v1/admin/event-types/{business_id}/{event_type}` MUST 返回 `409 Conflict` 拒绝删除。

#### Scenario: 删除仍被队列绑定的事件类型被拒绝
- **WHEN** 队列 `amz.crawl` 绑定了 `(amz, crawl.done)`，管理员调用 `DELETE /api/v1/admin/event-types/amz/crawl.done`
- **THEN** 服务端返回 `409 Conflict` 并提示存在队列绑定引用，待解绑后方可删除。

### Requirement: 队列绑定时的 Worker 权限缺失告警
当管理员通过 `POST /api/v1/admin/queues` 或 `PATCH /api/v1/admin/queues/{queue}` 为队列设置非空 `default_event_type` 时，服务端 SHALL 检查当前拥有该队列 `pull` 权限的 `ServiceGrant` 服务列表，并在响应中返回 `missing_event_emit_services`（列出缺少对应 `(business_id, default_event_type)` 的 `event_emit` 或 `submit` 权限的服务名）。

#### Scenario: 绑定默认事件时发现拉取服务缺少 event_emit 权限
- **WHEN** 服务 `crawler-svc` 拥有队列 `amz.crawl` 的 `pull` 权限但缺少 `(amz, crawl.done)` 的 `event_emit` 权限，管理员为 `amz.crawl` 绑定 `default_event_type="crawl.done"`
- **THEN** 绑定保存成功，且响应中的 `missing_event_emit_services` 包含 `"crawler-svc"`。

### Requirement: Web 后台队列绑定默认事件管理与告警展示
`AdminQueueResponse` SHALL 返回 `default_event_delivery_modes`（`"kafka"` / `"queue"`），`QueueFormDialog` 与 `QueuesPage` SHALL 支持按队列所属 `business_id` 选择或清空 `default_event_type`、展示绑定事件及 `Kafka` / `Redis 队列` 投递通道标签与订阅跳转入口，并在返回非空 `missing_event_emit_services` 时展示权限缺失告警提示（支持双语）。

#### Scenario: 管理员在 Web 后台绑定默认事件并查看通道与缺权限提示
- **WHEN** 管理员在 `QueueFormDialog` 中选择 `default_event_type` 并保存，接口返回 `default_event_delivery_modes` 与非空 `missing_event_emit_services`
- **THEN** 界面保存成功并展示包含缺失服务名的权限告警提示，队列列表同步显示绑定的默认事件及 `Kafka` / `Redis 队列` 投递通道标签。

### Requirement: 事件类型列表反向展示来源队列与投递通道
`EventTypeConfigResponse` SHALL 返回只读字段 `bound_queues`（绑定该事件的队列名列表）与 `delivery_modes`（`"kafka"` / `"queue"`），Web 后台 `EventTypesPage` SHALL 在列表展示来源队列与投递通道标签，支持双向追溯「来源队列 → 事件类型 → Kafka / Redis 队列订阅」。

#### Scenario: 在事件类型列表查看来源队列与 Kafka/Redis 触发通道
- **WHEN** 事件 `(amz, crawl.done)` 被队列 `amz.crawl` 绑定且同时配置了 `kafka` 与 `queue` 订阅，管理员访问 `EventTypesPage`
- **THEN** 该事件行展示来源队列 `amz.crawl` 及 `Kafka`、`Redis 队列` 标签。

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

### Requirement: 队列列表接口与管理页持久展示缺失 event_emit 权限告警
`GET /api/v1/admin/queues` SHALL 为绑定了 `default_event_type` 的队列批量返回 `missing_event_emit_services`，且 `QueuesPage` SHALL 在列表行内持久展示权限缺失警示与前往服务授权页的入口。

#### Scenario: 队列列表展示缺失 event_emit 权限的服务警示
- **WHEN** 某队列已绑定 `default_event_type`，且拥有该队列 `pull` 权限的某服务缺少对应 `(business_id, default_event_type)` 的 `event_emit`（或 `submit`）权限
- **THEN** `GET /api/v1/admin/queues` 在该队列的 `missing_event_emit_services` 中返回该服务名，`QueuesPage` 在对应行展示警示标识并提供跳转 `/admin/services` 的入口

### Requirement: 队列类型自动推导与按类型筛选
系统 SHALL 基于现有数据库订阅关系自动推导队列只读字段 `queue_type`（`"task"` 或 `"event"`）：出现在 `subscription_queues` 或 `event_type_configs.shared_grants`（`delivery_mode="queue"`）中的队列判定为 `"event"`，其余判定为 `"task"`。队列列表、详情、创建与更新接口均 MUST 返回 `queue_type`，且 `GET /api/v1/admin/queues` 与 `GET /api/v1/queues` SHALL 支持可选 `queue_type` 查询筛选。

#### Scenario: 订阅队列与 shared_grants 队列判定为事件队列，其余判定为任务队列
- **WHEN** 存在持久订阅目标队列 `evt.sub.q`（位于 `subscription_queues`）、按需共享目标队列 `evt.shared.q`（位于 `event_type_configs.shared_grants` 且 `delivery_mode="queue"`）以及绑定了 `default_event_type` 的普通队列 `task.crawl.q`
- **THEN** `GET /api/v1/admin/queues`、`GET /api/v1/admin/queues/{queue}`、`POST/PATCH /api/v1/admin/queues`、`GET /api/v1/queues` 与 `GET /api/v1/queues/{queue}/stats` 均返回 `evt.sub.q` 与 `evt.shared.q` 的 `queue_type="event"`，`task.crawl.q` 的 `queue_type="task"`。

#### Scenario: 按 queue_type 参数筛选队列及非法值校验
- **WHEN** 管理员或具备 `monitor` 权限的用户调用 `GET /api/v1/admin/queues?queue_type=event` 或 `GET /api/v1/queues?queue_type=task`
- **THEN** 服务端仅返回匹配该类型的队列列表；若传入非 `"task"` / `"event"` 的非法值，服务端返回 `422 Unprocessable Entity`。

#### Scenario: 停用订阅后队列仍维持事件队列分类
- **WHEN** 某事件订阅在 `event_subscriptions` 中被设为 `enabled=false`，但其目标队列仍存在于 `subscription_queues` 中
- **THEN** 该队列的 `queue_type` 仍保持 `"event"`，与运行时禁止向订阅队列直接提交任务的隔离语义一致。

### Requirement: 开通 queue 模式事件订阅时自动纳管队列

系统 SHALL 在开通 `delivery_mode="queue"` 的事件订阅时检查目标队列是否已登记于 `queue_records`；若尚未登记，系统 MUST 在同一事务内自动创建对应的 `QueueRecord`（归属订阅的 `business_id`），并在事务提交后同步 Redis 队列配置与发布缓存失效通知。`SubscriptionCreateRequest` SHALL 支持可选的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 参数用于初始化新纳管的队列；若目标队列已登记，系统 MUST 保留其既有配置不予覆盖，且 MUST 拒绝跨业务归属的冲突绑定。

#### Scenario: 开通订阅时自动创建未登记的队列记录
- **WHEN** 管理员调用 `POST /api/v1/admin/subscriptions` 开通 `delivery_mode="queue"` 的订阅，且目标 `queue` 在 `queue_records` 中不存在
- **THEN** 系统在同一事务内创建 `SubscriptionQueue`、`EventSubscription` 与 `QueueRecord`（`business_id` 等于订阅的 `business_id`，未提供描述时写入默认描述），事务提交后将队列配置同步到 Redis 并失效 `queue_binding` 缓存，队列管理页立即可见该队列为「已注册」状态。

#### Scenario: 开通订阅时透传可选队列默认参数
- **WHEN** 管理员为新队列开通 `queue` 模式订阅并同时提供 `queue_description`、`queue_default_max_retries` 与 `queue_default_lease_seconds`
- **THEN** 自动创建的 `QueueRecord` 与同步到 Redis 的队列配置使用上述传入值。

#### Scenario: 复用已登记的同业务队列时保留既有参数
- **WHEN** 管理员开通 `queue` 模式订阅指向同业务下已存在的 `QueueRecord`，即使请求中携带了新的可选队列参数
- **THEN** 订阅创建成功，但既有 `QueueRecord` 的描述、默认重试、默认租约与暂停状态均保持不变，不会被覆盖。

#### Scenario: 绑定其他业务的已登记队列返回冲突
- **WHEN** 管理员开通 `business_id="meta"` 的 `queue` 模式订阅，但目标 `queue` 已在 `queue_records` 中登记为 `business_id="amz"`
- **THEN** 系统拒绝请求并返回 `409 Conflict`，不写入订阅记录或修改原队列归属。

### Requirement: 服务端支持规范化生成订阅目标队列名

`app/core/subscriptions.py` SHALL 提供 `suggest_subscription_queue_name(business_id, recipient_service, event_type, step)` 函数，生成符合 1~64 字符且不含 `/` 的目标队列名（与管理端 `queueNameUtils.ts` 规则一致），并在与既有 `SubscriptionQueue` 归属冲突或与 `default_event_type` 自环时附加确定性短哈希后缀规避冲突。

#### Scenario: 正常生成规范化目标队列名并限制长度
- **WHEN** 输入 `business_id="meta"`、`recipient_service="etl-service"`、`event_type="media.asset.download.completed"`、`step="default"`
- **THEN** 返回不含 `/` 且长度不超过 64 字符的点分队列名（如 `meta.etl.media.asset.download.default`）。

#### Scenario: 候选队列名冲突时附加确定性短哈希
- **WHEN** 默认生成的候选队列名已被其他业务/服务占用或存在直接自环风险
- **THEN** 生成逻辑在 64 字符上限内附加 6 位确定性 SHA-256 后缀以避免冲突。

### Requirement: 服务端提供幂等默认 Redis 队列订阅自动开通接口

系统 SHALL 提供 `POST /api/v1/sdk/queue-subscriptions/ensure` 接口（使用 `AuthenticatedRoute` 鉴权，限定于 `identity.service_name`），允许已认证服务为已启用的 `EventType` 幂等获取或自动开通 `delivery_mode="queue"` 订阅、自动纳管 `QueueRecord` 并授予 `pull` 权限，同时保护已显式配置为 `kafka` 或 `webhook` 的订阅不被重复创建或覆盖。

#### Scenario: 首次调用自动开通默认 Queue 订阅与授权
- **WHEN** 归属 `meta` 业务的 `etl-service` 调用 `POST /api/v1/sdk/queue-subscriptions/ensure` 传入 `{"event_type": "media.asset.download.completed"}`，且 `(meta, media.asset.download.completed)` 已启用且该服务尚未订阅
- **THEN** 服务端使用 `step="default"` 创建 `QueueRecord`、`SubscriptionQueue`、`EventSubscription(delivery_mode="queue")` 及 `Grant("pull", "meta", queue)`，同步 Redis 队列配置并失效相关元数据缓存，返回 `201 Created` 且 `created=true`。

#### Scenario: 并发或重复调用幂等复用已有 Queue 订阅
- **WHEN** 同服务再次调用（或多副本并发调用）`ensure` 且对应 `queue` 订阅已存在
- **THEN** 服务端返回 `200 OK`、`created=false` 及既有目标队列名，不会产生重复订阅或冲突报错。

#### Scenario: 已显式配置为 Kafka 或 Webhook 时返回 409 拒绝自动建队列
- **WHEN** 该服务对目标事件已配置 `delivery_mode="kafka"` 或 `delivery_mode="webhook"` 订阅
- **THEN** 接口返回 `409 Conflict`，提示该订阅已指定为 Kafka/Webhook 模式，不会创建额外的 Redis 队列订阅。

#### Scenario: 事件类型不存在、未启用或跨业务越权时拒绝创建
- **WHEN** 目标 `event_type` 不存在、已停用，或非管理员服务尝试为非自身 `business_id` 开通订阅
- **THEN** 服务端分别返回 `404 Not Found`（不存在）、`400 Bad Request`（未启用）或 `403 Forbidden`（越权），不创建任何队列或订阅记录。

### Requirement: 队列元数据支持配置任务保留时长与超期策略

系统 SHALL 在 `queues` 表（`QueueRecord`）中新增可空字段 `task_retention_seconds`（>= 0，单位秒）与 `task_retention_action`（`"expire" | "delete"`），附带 Alembic 迁移 `0014_add_queue_task_retention.py` 与中文列注释；`POST /api/v1/admin/queues`、`PATCH /api/v1/admin/queues/{queue}` 与 `AdminQueueResponse` SHALL 支持设置/清空这两项覆盖配置并返回解析后的 `effective_task_retention_seconds` 与 `effective_task_retention_action`。

#### Scenario: 未单独配置时继承全局默认 3 天与 expire 策略
- **WHEN** 管理员创建队列时未传入 `task_retention_seconds` 与 `task_retention_action`
- **THEN** 数据库中两者为 `null`，接口响应中 `effective_task_retention_seconds` 为 `259200`（3 天），`effective_task_retention_action` 为 `"expire"`。

#### Scenario: 队列级覆写保留时长为 7 天及 delete 策略
- **WHEN** 管理员调用 `PATCH /api/v1/admin/queues/{queue}` 设置 `task_retention_seconds=604800` 与 `task_retention_action="delete"`
- **THEN** 更新成功，响应中 `effective_task_retention_seconds` 为 `604800`，`effective_task_retention_action` 为 `"delete"`。

#### Scenario: 非法保留时长或动作被拒绝
- **WHEN** 管理员传入负数 `task_retention_seconds` 或非 `"expire" | "delete"` 的 `task_retention_action`
- **THEN** 接口返回 HTTP `422 Unprocessable Entity`。

### Requirement: 管理员一键清空队列待执行任务

系统 SHALL 提供 `POST /api/v1/admin/queues/{queue}/purge` 接口，仅允许部署级管理员（`administrator=True`）调用，用于分批物理清空指定队列中所有 `DELAYED` 与 `READY` 状态的任务，同步释放对应 Redis 幂等键并物理删除 MySQL `task_records` 记录，返回 `{queue, deleted_count, skipped_running_count}`。

#### Scenario: 管理员清空队列中的所有 DELAYED 和 READY 任务
- **WHEN** 管理员调用 `POST /api/v1/admin/queues/{queue}/purge`
- **THEN** 系统移除该队列下所有 `DELAYED` 与 `READY` 任务（包括尚未刷入 MySQL 的 Redis 就绪任务），释放其幂等键并物理删除 MySQL 对应行，返回准确的 `deleted_count`。

#### Scenario: 跳过正在执行中任务并保留 DEAD 与 SUCCEEDED 任务
- **WHEN** 目标队列同时存在 `READY`、`DELAYED`、`RUNNING`、`DEAD` 和 `SUCCEEDED` 任务
- **THEN** `purge` 仅删除 `DELAYED` 与 `READY` 任务，将并发被拉取为 `RUNNING` 的任务计入 `skipped_running_count`，且不删除 `DEAD` 与 `SUCCEEDED` 任务。

#### Scenario: 非管理员调用返回 403
- **WHEN** 非管理员服务身份调用 `POST /api/v1/admin/queues/{queue}/purge`（即使拥有 `task_delete` 权限）
- **THEN** 接口返回 `403 Forbidden`，不修改任何任务数据。
