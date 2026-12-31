# Design

## Context

`app/api/v1/cron_jobs.py` 当前仅提供 `POST / GET / PATCH / DELETE` 规则管理接口，`CronJob` 表无任务来源关联字段。自动调度在 `SchedulerEngine._scan_due_jobs` 中代表 `job.owner_service` 校验权限、传 `cron_occurrence=(job.id, due_at)` 调用 `dispatcher.submit_task(...)` 并记录 `cron_triggered` 日志。

前端 `web/src/features/cron-jobs/CronJobsPage.tsx` 已具备行内启停、编辑、删除弹窗和 `hasPermission` 权限判断；`web/src/routes/router.tsx` 中 `/tasks` 路由已支持 `?task_id=<id>` 查询参数直接打开详情抽屉。需求动机见 [proposal.md](./proposal.md)。

## Goals / Non-Goals

**Goals:**
- 以最小改动、零表结构变更的方式补齐定时任务手动「执行一次」能力。
- 复用现有 `TaskDispatcher.submission_route` 与 `TaskDispatcher.submit_task` 保证权限校验与投递语义与普通任务一致。
- 提供防误触预览确认框与一键跳转 `/tasks?task_id=<task_id>` 的反馈闭环。

**Non-Goals:**
- 不新增数据库字段或 Alembic 迁移，不改变 `task_records` 表结构。
- 不支持在触发弹窗中临时覆盖任务参数。
- 不在 `/cron-jobs` 页面内嵌任务详情抽屉或轮询逻辑。

## Decisions

### 1. 接口路径与状态码：`POST /api/v1/cron-jobs/{job_id}/trigger` -> `201 Created`
- 沿用 REST 风格动作子路径（与 `POST /api/v1/admin/queues/{queue}/purge`、`POST /api/v1/admin/settings/*/run` 一致）。
- 因为该接口每次调用都会创建一条新的任务记录，返回 `201 Created` 与现有 `TaskSubmitResponse` schema，直接透传 `task_id` 等字段。
- 备选方案：`200 OK`。考虑到创建新资源的语义以及与 `POST /api/v1/tasks` 对齐，采用 `201 Created`。

### 2. 权限模型：校验当前操作者而非 `job.owner_service`
- 先读取 `CronJob`（不存在则返回 `404`），校验 `identity.require("cron_manage", job.business_id, job.queue)`。
- 构造 `TaskSubmitRequest` 后调用 `await dispatcher.submission_route(request, identity, session, use_home_business=False)`。
  - 若操作者缺乏目标队列的 `submit` 权限，直接返回 `403`。
  - 若目标队列是订阅目标队列，复用 `submission_route` 内置校验返回 `403`。
  - 传入 `use_home_business=False` 确保规则的 `business_id` 为 `None` 时不会被操作者自身的 `home business` 静默替换。
- 备选方案：只校验 `cron_manage` 并借用 `job.owner_service` 的身份投递。否决原因：存在横向越权风险（操作者可能无权向目标队列提交任务），且当 `owner_service` 已吊销或被删除时手动触发也会失效。

### 3. 投递与规则状态隔离：不传 `cron_occurrence`、不更新规则行
- 调用 `await dispatcher.submit_task(request, identity=identity, route=route)` 时不传 `cron_occurrence`，确保连续手动触发可各自生成独立任务。
- 读取 `CronJob` 时不需要 `with_for_update=True`，不修改 `job.enabled`、`job.next_run_at` 和 `job.version`，允许停用状态的规则同样能测试执行一次，且不影响后续自动调度节奏。

### 4. 可观测性：结构化日志 `cron_manual_triggered`
- 在 `submit_task` 成功后记录：
  ```python
  log_event(
      logger,
      logging.INFO,
      "cron_manual_triggered",
      cron_job_id=job.id,
      cron_name=job.name,
      task_id=resp.task_id,
      queue=job.queue,
      business_id=job.business_id,
      triggered_by=identity.service_name,
  )
  ```
- 与现有自动调度的 `cron_triggered` 日志形成对称，便于通过日志检索区分自动与手动触发。

### 5. 前端交互与权限可见性
- 在 `web/src/api/cron-jobs.ts` 新增 `triggerCronJob(jobId: number): Promise<TaskSubmitResponse>`。
- 在 `CronJobsPage.tsx`：
  - 计算 `canTrigger = canManage && hasPermission(identity, 'submit')`、`canReadTasks = hasPermission(identity, 'task_read')`。
  - 仅在 `canTrigger` 为真时于操作列渲染 `Play` 图标「执行一次」按钮（放在「编辑」之前）。
  - 复用 `Dialog` 组件展示轻量确认框，内容含 `job.name`、`job.queue` 与 `<pre>` 格式化的 `JSON.stringify(job.payload ?? {}, null, 2)`。
  - 使用 `useMutation` 发起触发请求，确认按钮与取消按钮在 `isPending` 期间禁用。
  - 成功回调关闭对话框并调用 `sonner` 的 `toast.success(...)`；若 `canReadTasks` 为真，附带 `action: { label: t('cronJobs.toast.viewTask'), onClick: () => void navigate({ to: '/tasks', search: { task_id: data.task_id } }) }`。
  - 失败回调沿用 `extractApiDetail(err, t('errors.unknown'))` 弹出错误 Toast。
- 同步在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 增加对应文案。

## Risks / Trade-offs

- **无数据库血缘字段** → 无法在任务列表按 `cron_job_id` 筛选或展示触发来源标签；通过 `cron_manual_triggered` 结构化日志覆盖审计与排查需求，保持零迁移风险。
- **目标队列处于暂停状态** → 任务会正常入队为 `READY` 并等待队列恢复后被拉取，行为与普通任务提交完全一致，无需额外拦截。
- **前端仅做了操作级权限检查** → 后端会在具体 `business_id`/`queue` 维度严格校验 `cron_manage` 和 `submit`，前端仅按能力隐藏入口，作用域不匹配时通过 `403` 错误 Toast 明确反馈。
