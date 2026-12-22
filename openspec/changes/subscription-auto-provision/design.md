# Design: subscription-auto-provision

## 1. 后端事务边界与自动纳管规则

在 `open_subscription`（`delivery_mode="queue"`）中，复用现有 `lock_subscription_scope(session, business_id, event_type)` 之后的事务范围执行队列检查与自动登记：

1. **检查 `QueueRecord`**：
   - 查询 `bound_queue = await session.get(QueueRecord, queue, with_for_update=True)`。
   - 保留现有直接自环校验：若 `bound_queue.business_id == business_id` 且 `bound_queue.default_event_type == event_type`，抛出冲突错误（映射 `409 Conflict`）。
   - 新增跨业务归属校验：若 `bound_queue is not None` 且 `bound_queue.business_id is not None` 且 `bound_queue.business_id != business_id`，抛出冲突错误（映射 `409 Conflict`），防止订阅静默复用其他业务的已纳管队列。
   - 若 `bound_queue is not None` 且校验通过：**保留既有队列参数不覆盖**，不因为本次订阅请求携带了可选参数而修改已有队列行为。
   - 若 `bound_queue is None`：在当前事务内创建 `QueueRecord`：
     - `queue=queue`
     - `business_id=business_id`
     - `default_event_type=None`（订阅目标队列不默认绑定发射事件）
     - `description=queue_description or f"订阅 {event_type} ({recipient_service}/{step})"`
     - `default_max_retries=queue_default_max_retries`
     - `default_lease_seconds=queue_default_lease_seconds`
     - `paused=False`
2. **提交后副作用（避免未提交即被外部读取）**：
   - 由 `POST /api/v1/admin/subscriptions` 路由在数据库事务成功提交后：
     - 若本次新建了 `QueueRecord`，调用 `dispatcher.sync_queue_config(created_queue)` 将默认重试/租约/暂停状态同步至 Redis；
     - 发布 `cache.publish_invalidation(scope="queue_binding", queue=req.queue)`。
   - 既有 `subscription`、`subscription_queue`、`service` 缓存失效通知保持不变。
3. **接口返回值与兼容性**：
   - `SubscriptionCreateRequest` 中的 `queue_description`、`queue_default_max_retries`、`queue_default_lease_seconds` 均为可选且默认为 `None`，完全兼容旧版客户端调用。
   - `kafka` 与 `webhook` 模式下传入上述队列参数时返回 `422` / 校验错误，保持参数互斥清晰。
   - `open_subscription` 可通过返回 `(row, created_queue)` 或新增可选回调/结果对象告知调用方是否新建了 `QueueRecord`（同时兼顾 `app/admin.py` 等既有调用点）。

## 2. 前端表单智能化设计

### 2.1 `recipient_service` 服务下拉/联想
- `CreateSubscriptionDialog` 打开时通过 `listServices` 获取服务列表。
- 过滤与排序优先级：
  1. 归属当前 `business_id` 的服务（按名称升序）；
  2. 未绑定特定业务的非管理员服务（如有）；
  3. 其余服务作为可选回退或通过 `<datalist>` / 搜索输入支持直接输入，确保即使服务列表较大或接口暂未返回也不阻塞提交。
- 在 `lockEventContext=false` 时仍支持与 `business_id` 联动；不自动更改用户已输入的 `recipient_service`。

### 2.2 规范队列名自动推荐与脏状态控制
- 维护本地状态 `queueTouched: boolean`：
  - 每次打开弹窗重置为 `false`；
  - 仅当用户在队列输入框主动编辑（`onChange`）时置为 `true`（若用户清空输入框，可恢复自动推荐或保持手动控制，以明确提示为准）。
- 自动推荐生成规则（纯函数，易于测试）：
  - 当 `deliveryMode === 'queue'`、`!queueTouched` 且 `business_id`、`recipient_service`、`event_type`、`step` 均有值时触发计算。
  - 将 `event_type` 末尾状态词（如 `.completed` / `.complete` / `.created`）去除后保留核心主题片段，将各片段做规范化（去首尾空白、将 `/` 与空白替换为 `_`、合并连续分隔符）。
  - 按 `{business_id}.{service_short}.{event_topic}.{step}` 拼接（`service_short` 可去掉冗余的 `-service` 后缀，或保留原名并优先截断 `event_topic` 片段），确保最终结果：
    - 长度在 1~64 字符之间；
    - 不含 `/`、首尾空白，且不为 `.` 或 `..`。
- 在队列输入框下方展示轻量的「推荐命名（可修改）」提示，并保留现有已有已登记队列的 `<datalist>` 联想与自环警告。

### 2.3 折叠式「队列配置（可选）」区块
- 仅在 `deliveryMode === 'queue'` 时显示默认折叠的切换按钮/区块。
- 展开后包含 3 个可选字段：
  - `queue_description`（队列描述）
  - `queue_default_max_retries`（默认重试次数，非负整数）
  - `queue_default_lease_seconds`（默认租约时长，正整数，单位秒）
- 不填写时在提交体中省略或传 `null`，由后端按默认规则自动纳管；若输入目标为已存在队列，可提示「该队列已登记，创建订阅将保留其现有参数」。
