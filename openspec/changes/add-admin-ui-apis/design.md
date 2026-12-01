# Design: 后台管理 UI 核心查询与配置 HTTP API 设计

## 1. 身份与权限自省：`GET /api/v1/auth/me`

### 1.1 路由与鉴权
- 新建路由文件 `app/api/v1/auth.py`，使用 `APIRouter(prefix="/api/v1/auth", tags=["auth"], route_class=AuthenticatedRoute)`，并在 `app/main.py` 注册。
- 任意持有有效 `Authorization: Bearer <token>` 的服务均可调用（不限于 `--admin`），无需额外操作授权；无效/已吊销凭证由 `AuthenticatedRoute` / `get_identity` 返回 401。

### 1.2 响应 Schema（`AuthMeResponse`）
```python
class GrantResponse(BaseModel):
    operation: str
    business_id: str
    queue: str
    task_type: str


class AuthMeResponse(BaseModel):
    service_name: str
    business_id: str | None = None
    administrator: bool
    grants: list[GrantResponse] = Field(default_factory=list)
```
- `grants` 直接映射 `identity.grants` 中的 `Grant(operation, business_id, queue, task_type)`（未限定维度保持空字符串 `""`，与 `app.core.access.Grant` 一致）。
- 严格不返回 `credential_id`、`secret_hash` 或任何凭证相关敏感信息。

---

## 2. 队列汇总接口：`GET /api/v1/queues`

### 2.1 路由与鉴权
- 在 `app/api/v1/tasks.py` 新增 `@router.get("/queues", response_model=list[QueueStatsResponse])`。
- 调用 `TaskDispatcher.list_queues_stats(identity)`，首先通过 `scopes = identity.scopes("monitor")` 校验调用方至少具备 `monitor` 权限（管理员自带全通配，无 `monitor` 授权的普通服务返回 403）。

### 2.2 队列发现与范围过滤
在 `TaskDispatcher.list_queues_stats(self, identity: Identity) -> list[QueueStatsResponse]` 中：
1. **聚合候选队列集合（`set[str]`）**：
   - **Redis 活跃队列**：通过 `self.redis.sscan_iter(self.redis_mgr.active_queues_key(), count=100)` 读取并 UTF-8 解码。
   - **MySQL 已配置队列**：在单次 `async with self.session_factory() as session:` 中查询 `TaskTypeConfigRecord.queue`、`ResultSubscription.queue` 与 `CronJob.queue` 的去重值，确保刚配置好但尚无任务投递的队列也能被发现。
   - **授权显式声明队列**：将 `scopes` 中非空的 `grant.queue` 一并纳入候选集合。
2. **按 `monitor` 作用域过滤**：
   - 仅保留满足 `any(not g.queue or g.queue == q for g in scopes)` 的队列 `q`。
3. **排序与统计汇总**：
   - 对过滤后的队列名按字典序排序，逐个复用 `await self.get_queue_stats(q, identity)` 构建 `QueueStatsResponse`。
   - 保留 `get_queue_stats` 既有的业务隔离语义：当普通业务服务持有限定 `business_id` 的 `monitor` 授权时，统计值仅计入该业务下的就绪/运行/死信与 Worker 数量。

---

## 3. 任务列表多维筛选增强：`GET /api/v1/tasks`

### 3.1 接口参数扩展
- 在 `app/api/v1/tasks.py` 的 `list_tasks` 中新增两个可选查询参数：
  - `business_id: str | None = Query(default=None)`
  - `task_type: str | None = Query(default=None)`
- 透传至 `TaskDispatcher.list_tasks(..., business_id=business_id, task_type=task_type)`。

### 3.2 查询条件与安全隔离
- 在 `TaskDispatcher.list_tasks` 的 `conditions` 中追加：
  - `if business_id: conditions.append(TaskRecord.business_id == business_id)`
  - `if task_type: conditions.append(TaskRecord.task_type == task_type)`
- 现有 `identity.condition("task_read", business=TaskRecord.business_id, queue=TaskRecord.queue, task_type=TaskRecord.task_type)`、`max_query_span_days` 时间跨度校验与基于 `(created_at, task_id)` 的游标分页逻辑保持不变。
- 若调用方传入超出自身 `task_read` 授权范围的 `business_id` 或 `task_type`，由于 `identity.condition` 与显式过滤条件取交集，查询结果自然为空，不会泄露跨业务数据。

---

## 4. 结果订阅管理员 HTTP API：`/api/v1/admin/subscriptions`

### 4.1 路由与鉴权
- 新建路由文件 `app/api/v1/subscriptions.py`，定义 `router = APIRouter(prefix="/api/v1/admin/subscriptions", tags=["admin"], route_class=AuthenticatedRoute)`，并在 `app/main.py` 注册。
- 所有端点均先校验 `if not identity.administrator: raise forbidden()`（非管理员返回 403）。

### 4.2 数据契约与端点设计
基于 `app/models/tables.py` 中 `ResultSubscription` 的字段（`business_id`, `task_type`, `recipient_service`, `step`, `queue`, `enabled`）：

```python
class SubscriptionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    business_id: str = Field(..., min_length=1, max_length=64)
    task_type: str = Field(..., min_length=1, max_length=64)
    recipient_service: str = Field(..., min_length=1, max_length=64)
    step: str = Field(..., min_length=1, max_length=64)
    queue: str = Field(..., min_length=1, max_length=64)


class SubscriptionUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class SubscriptionResponse(BaseModel):
    business_id: str
    task_type: str
    recipient_service: str
    step: str
    queue: str
    enabled: bool
```

1. **`GET /api/v1/admin/subscriptions`**
   - 可选查询参数：`business_id: str | None = Query(default=None)`、`task_type: str | None = Query(default=None)`。
   - 查询 `ResultSubscription` 并按 `(business_id, task_type, recipient_service, step)` 升序返回 `list[SubscriptionResponse]`。
2. **`POST /api/v1/admin/subscriptions`**（状态码 `201 Created`）
   - 在 `async with session_factory.begin() as session:` 中调用 `open_subscription(session, req.business_id, req.task_type, req.recipient_service, req.step, req.queue)`。
   - 错误映射：
     - `ValueError` 中属于队列冲突或已有不同队列订阅的场景（如 `"already uses a different queue"`、`"assigned to another"`）映射为 HTTP `409 Conflict`；
     - 其余 `ValueError`（如路径段非法、任务类型未启用派发、接收服务不存在）映射为 HTTP `400 Bad Request`。
3. **`PATCH /api/v1/admin/subscriptions/{business_id}/{task_type}/{recipient_service}/{step}`**
   - 在 `async with session_factory.begin() as session:` 中调用 `set_subscription_enabled(session, business_id, task_type, recipient_service, step, enabled=req.enabled)`。
   - 若 `ValueError` 为 `"Subscription does not exist"`，返回 HTTP `404 Not Found`；成功返回 `200 OK` 及更新后的 `SubscriptionResponse`。

---

## 5. 验证方案

- 新增 `tests/test_admin_ui_apis.py`（使用现有 `conftest.py` 中的 `FakeRedis` + `aiosqlite` 异步测试夹具）：
  - 验证 `/api/v1/auth/me` 对管理员、受限业务服务（含多条 grants）及未授权/无效 Token（401）的返回。
  - 验证 `/api/v1/queues` 聚合 Redis 与 MySQL 配置队列、按 `monitor` 授权过滤、业务作用域计数隔离以及无 `monitor` 权限返回 403。
  - 验证 `/api/v1/tasks` 按 `business_id` 与 `task_type` 筛选及与 `task_read` 作用域的交集隔离。
  - 验证 `/api/v1/admin/subscriptions` 的查询、开通（201）、启用/停用切换（200）、非管理员 403、不存在 404、参数非法 400 与队列冲突 409。
- 运行全量测试与代码规范检查：
  - `pytest -q`
  - `ruff check app/ tests/`
