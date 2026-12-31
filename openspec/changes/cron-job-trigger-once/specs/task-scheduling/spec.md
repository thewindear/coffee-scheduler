# Spec Delta

## ADDED Requirements

### Requirement: Cron 定时任务手动立即执行一次

系统 SHALL 提供 `POST /api/v1/cron-jobs/{job_id}/trigger` 接口，允许同时具备目标定时任务 `cron_manage` 权限与目标队列 `submit` 权限的调用方，按规则已保存的配置（`queue`、`business_id`、`payload`、`priority`、`max_retries`、`lease_seconds`）立即投递一条新任务，并返回 HTTP `201 Created` 与 `TaskSubmitResponse`。

手动触发 MUST 遵循以下语义：
- 允许对启用（`enabled=true`）或停用（`enabled=false`）状态的定时任务执行一次。
- MUST NOT 修改定时任务规则的 `enabled`、`next_run_at` 和 `version`。
- MUST NOT 传递定时调度去重键（`cron_occurrence`），每次手动触发生成独立任务实例。
- MUST 校验目标队列不是订阅目标队列（禁止直接向订阅目标队列投递）。
- 投递成功后 MUST 记录一条 `cron_manual_triggered` 结构化日志（包含 `cron_job_id`、`cron_name`、`task_id`、`queue`、`business_id`、`triggered_by`）。

#### Scenario: 启用状态定时任务手动执行一次
- **WHEN** 具备目标业务与队列 `cron_manage` 及 `submit` 权限的调用方请求 `POST /api/v1/cron-jobs/{job_id}/trigger`，且规则处于启用状态
- **THEN** 系统立即将新任务投递到规则配置的 `queue`，返回 HTTP `201 Created` 与包含 `task_id` 的 `TaskSubmitResponse`
- **AND** 定时任务规则的 `next_run_at` 与 `version` 保持不变
- **AND** 服务端记录 `cron_manual_triggered` 结构化日志

#### Scenario: 停用状态定时任务手动执行一次
- **WHEN** 具备权限的调用方对 `enabled=false` 的定时任务调用 `POST /api/v1/cron-jobs/{job_id}/trigger`
- **THEN** 系统仍立即投递新任务并返回 HTTP `201 Created` 与 `TaskSubmitResponse`
- **AND** 定时任务规则保持 `enabled=false`，原 `next_run_at` 与 `version` 不变

#### Scenario: 连续手动触发两次生成独立任务
- **WHEN** 调用方对同一条定时任务连续两次调用 `POST /api/v1/cron-jobs/{job_id}/trigger`
- **THEN** 两次请求各自返回不同的 `task_id`，均正常入队且不触发 `cron_occurrence` 去重

#### Scenario: 权限不足或目标为订阅目标队列时返回 403
- **WHEN** 调用方缺少目标任务的 `cron_manage` 权限、缺少目标队列的 `submit` 权限，或规则指向订阅目标队列
- **THEN** 接口返回 HTTP `403 Forbidden`，不投递任何任务

#### Scenario: 定时任务不存在时返回 404
- **WHEN** 调用方请求的 `job_id` 在 `cron_jobs` 表中不存在
- **THEN** 接口返回 HTTP `404 Not Found`
