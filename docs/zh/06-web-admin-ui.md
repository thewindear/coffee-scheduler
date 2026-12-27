[简体中文](06-web-admin-ui.md) | [English](../en/06-web-admin-ui.md)

# 06. Web 管理后台指南

Coffee Scheduler 在 `web/` 目录内置了基于 `React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + shadcn/ui + TanStack Router/Query/Table` 的可视化管理后台，并支持在 FastAPI 单容器中直接通过根路径 `/` 托管。

---

## 1. 登录与权限隔离

- 在浏览器打开 `http://<host>:<port>/`，输入由 `python -m app.admin issue <service>` 或「服务与权限管理」签发的 **Bearer Token** 登录。
- 前端会调用 `GET /api/v1/auth/me` 获取当前服务的 `administrator` 标志与授权列表，并据此动态显隐侧边栏菜单与操作按钮（受限业务 Token 只看到授权范围内的视图，管理员 Token 可见全部运维与配置页面）。
- 顶部栏内置 **中文 / English 语言切换**、**本地 / UTC 时区切换**、**浅色 / 深色主题切换** 及 **可配置自动轮询**。

---

## 2. 核心功能模块

| 页面路由 | 模块名称 | 核心能力 |
|---|---|---|
| `/` | **总览 Dashboard** | 队列总水位、任务成功/失败分布、投递积压与活跃 Worker 概览 |
| `/tasks` | **任务中心** | 按 `queue` / `status`（含 `EXPIRED`）/ `worker_id` / `business_id` / `trace_id` / 时间范围多维筛选与游标分页；支持按队列手动提交任务；点击任务打开详情抽屉查看 Payload、执行回执 Receipt、`trace_id` / `trigger_event_id` / `depth` 与多跳链路时间线 |
| `/events` | **事件中心** | 浏览自驱上报与任务 ACK 发射的事件列表；支持手动发射测试事件；打开事件详情抽屉查看 `summary`、`artifacts`、下游 `deliveries` 状态（Kafka 派发展示 Topic、Group、分区与 Offset：`P{partition} · offset {offset}`）并一键执行单步补跑 |
| `/dlq` | **死信队列** | 浏览各队列中的 `DEAD` 任务详情，支持「重跑选中」、「重跑前 N 条（上限 500）」以及带二次确认弹窗（展示队列名与死信总数）的单队列「全部重试」（受 `dlq_retry` 权限控制，不受自动重试上限拦截）；管理员视角下展示 `dlq_retry_count / max_dlq_retries` 并以徽章标记已达自动重试上限的任务 |
| `/queues` | **队列管理与监控** | 查看所有已注册队列与**未纳管活跃队列**的实时水位（Ready / Running / DLQ / Workers）及生效保留策略；管理员支持新建或一键纳管队列、配置 `default_max_retries`、`default_lease_seconds`、任务保留时长（`task_retention_seconds`，按天/小时或填 `0` 永不过期）与超期策略（`expire` / `delete`）、一键暂停/恢复消费、以及安全删除（存在积压或配置引用时返回 `409` 拦截） |
| `/workers` | **Worker 监控** | 按服务与队列查看近期活跃 Worker 实例、上次心跳 IP 与在线窗口 |
| `/cron-jobs` | **Cron 定时任务** | 创建/编辑/启停 Cron 规则，支持**实时语义解析**与**未来 5 次触发时间预览** |
| `/admin/event-types` | **事件类型配置** | 动态增删改 `business_id + event_type`（无需绑定采集队列），配置 `kafka_topic` 与 `kafka_partitions`（`1..128`，支持已有 Topic 在线扩容、拒绝缩容）、产物保留时间与 `e2e_timeout_seconds`，无需重启服务 |
| `/admin/subscriptions` | **结果订阅管理** | 围绕 `event_type` 开通下游订阅（支持 `queue` 与 `kafka` 双交付模式及 `kafka_group_id`）、查看绑定状态，支持一键停用或恢复 |
| `/admin/services` | **服务与权限管理** | 创建/删除服务、分配 `business_id` 与管理员角色、绑定服务级加密 Kafka 消费配置、签发/轮换凭证（一次性明文复制提示）、吊销旧凭证及增删 `Grant` 授权（含防自锁与最后管理员保护） |
| `/admin/settings` | **系统配置** | 仅管理员可见；管理全局「历史任务清理」（启用开关、保留天数、每日执行时间 `HH:MM`、可清理终态 `SUCCEEDED`/`EXPIRED`/`DEAD`，强制保护 `DELAYED`/`READY`/`RUNNING`）、「历史事件清理」（启用开关、保留天数、每日执行时间 `HH:MM`，按依赖顺序分批清理并保护 `PENDING` 及仍被子记录引用的事件）与「死信自动重试」（启用开关、每日执行时间 `HH:MM`、全局最大死信自动重试次数 `max_dlq_retries`、排除队列 `excluded_queues`），查看最近一次执行结果并支持二次确认后「立即执行一次」 |

---

## 3. 前端开发与生产构建

### 开发模式（支持热更新）

在 `web/` 目录下运行（推荐 Node.js 20 / 22），Vite Dev Server 会自动将 `/api`、`/health`、`/metrics` 代理到 `127.0.0.1:8000`：

```bash
cd web
npm install
npm run dev
# 访问 http://localhost:5173
```

### 生产构建（单容器托管）

```bash
cd web
npm run typecheck && npm run build
```

构建产物输出到 `web/dist/`。当后端配置 `WEB_DIST_DIR=web/dist` 且存在 `web/dist/index.html` 时，FastAPI 会自动在根路径 `/` 托管静态页面并提供 SPA Fallback（多阶段 `Dockerfile` 已自动集成该构建步骤）。

---

- 上一章：[05. Python Worker SDK 与 REST API 指南](./05-sdk-and-api-guide.md)
- 下一章：[07. 生产部署与运维排障](./07-deployment-and-operations.md)
