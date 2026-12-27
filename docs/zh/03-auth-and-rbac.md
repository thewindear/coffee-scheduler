[简体中文](03-auth-and-rbac.md) | [English](../en/03-auth-and-rbac.md)

# 03. 服务接入、凭证与权限模型

Coffee Scheduler 内置基于服务身份的多租户权限体系，所有业务接口、管理接口与 `/metrics` 端点均通过 `Authorization: Bearer <token>` 鉴权（仅 `/health` 对外返回最小存活状态）。

---

## 1. 核心模型：Service、Credential、Grant

```mermaid
flowchart LR
    S["ServiceIdentity（服务身份）<br/>service_name, business_id, administrator"] --> C["ServiceCredential（凭证）<br/>credential_id, token_hash, revoked"]
    S --> G["ServiceGrant（操作授权）<br/>operation, business_id, queue, event_type"]
```

- **ServiceIdentity（服务身份）**：代表一个独立微服务或运维账号（如 `amz-dispatcher`、`collect-amz`、`etl-amz`、`ops`）。可绑定默认 `business_id`，也可标记为 `administrator=true`。
- **ServiceCredential（凭证）**：每个服务可拥有多把活跃凭证，便于**无感轮换（Zero-downtime Rotation）**。明文 Token 仅在 `issue` / `rotate` 时返回一次，服务端只保存哈希摘要。
- **ServiceGrant（操作授权）**：按操作名与资源作用域授权。省略某个作用域字段（留空 `""`）表示覆盖该维度的所有值。

---

## 2. 操作权限与作用域矩阵

| 操作（`operation`） | 说明 | 支持作用域 |
|---|---|---|
| `submit` | 向队列提交任务 | `business_id`、`queue` |
| `event_emit` | 直接上报事件或在任务 ACK 时发射下游事件 | `business_id`、`event_type` |
| `pull` | 从队列拉取任务、续租（heartbeat）、ACK、NACK | `business_id`、`queue` |
| `task_read` | 查询任务详情、任务列表、事件/链路（Trace）与产物 | `business_id`、`queue`、`event_type` |
| `task_retry` | 手动重试单个死信/失败任务（需同时具备 `task_read`） | `business_id`、`queue` |
| `task_rerun` | 按事件单步补跑下游投递（需同时具备 `task_read`） | `business_id`、`queue`、`event_type` |
| `dlq_read` | 查看队列死信列表 | `business_id`、`queue` |
| `dlq_retry` | 批量重跑或单队列全部重试死信队列任务（`/dlq/{queue}/retry`、`/dlq/{queue}/retry-all`） | `business_id`、`queue` |
| `monitor` | 查看队列水位、投递统计与积压 | `business_id`、`queue` |
| `metrics` | 访问 `/metrics` Prometheus 指标端点 | 全局 |
| `cron_read` | 查看 Cron 定时规则 | `business_id`、`queue` |
| `cron_manage` | 创建、更新、删除 Cron 规则（同时校验目标队列的 `submit` 权限） | `business_id`、`queue` |
| `administrator`（角色标志） | 全局管理权限：服务/凭证/授权管理、队列管理、事件类型配置、订阅管理、Worker 在线查询 | 全局 |

---

## 3. 使用 CLI 管理服务与凭证（`app.admin`）

在可连接 MySQL 的部署环境中运行：

```bash
# 创建普通业务服务并绑定 business_id
python -m app.admin create-service collect-amz --business amz

# 授予仅能消费 amz.collect.product 队列的 pull 权限
python -m app.admin grant collect-amz pull --business amz --queue amz.collect.product

# 签发凭证（仅此一次显示明文 token）
python -m app.admin issue collect-amz

# 查看凭证摘要列表
python -m app.admin list-credentials collect-amz

# 轮换凭证（签发新凭证后，再吊销旧凭证）
python -m app.admin rotate collect-amz
python -m app.admin revoke-credential <old_credential_id>

# 撤销权限
python -m app.admin revoke-grant collect-amz pull --business amz --queue amz.collect.product
```

---

## 4. 使用 Admin API 与防自锁保护

已登录的管理员也可直接调用 `/api/v1/admin/services` 系列接口或通过 Web 后台「服务与权限管理」页面完成全生命周期操作：

- `GET /api/v1/admin/services` / `POST /api/v1/admin/services`
- `GET /api/v1/admin/services/{service_name}` / `PATCH` / `DELETE`
- `POST /api/v1/admin/services/{service_name}/credentials`（签发新凭证）
- `POST /api/v1/admin/services/{service_name}/credentials/{credential_id}/revoke`（吊销指定凭证）
- `POST /api/v1/admin/services/{service_name}/grants` & `grants/revoke`

系统内置**防自锁保护**：
1. 禁止管理员吊销自己当前会话正在使用的 `credential_id`。
2. 禁止降级或删除系统中**最后一个**管理员账号。
3. 删除服务前会校验是否仍被结果订阅或 Cron 规则引用。

使用 `GET /api/v1/auth/me` 可随时自省当前 Token 对应的 `service_name`、`credential_id`、`administrator` 标志与授权列表。

---

## 5. 传输安全（HTTPS 与受信任代理）

- 生产环境默认 `REQUIRE_HTTPS=true`，拒绝明文 HTTP 请求（本地开发时可设 `REQUIRE_HTTPS=false`）。
- 若在 Nginx / Envoy / ALB 等反向代理后终止 TLS：
  1. 在 `.env` 中配置 `TRUSTED_PROXY_IPS=["10.0.0.10","10.0.1.0/24"]`。
  2. 启动 Uvicorn 时加上 `--no-proxy-headers`，让调度器按 `TRUSTED_PROXY_IPS` 严格校验 `X-Forwarded-Proto` 与客户端真实 IP。

---

- 上一章：[02. 核心概念与架构](./02-architecture-and-concepts.md)
- 下一章：[04. 端到端实战：亚马逊商品采集与 ETL 流水线](./04-tutorial-amazon-etl-pipeline.md)
