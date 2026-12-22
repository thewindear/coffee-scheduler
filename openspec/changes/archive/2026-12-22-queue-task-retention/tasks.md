## 1. 全局配置与数据模型

- [x] 1.1 在 `app/core/config.py` 中新增 `default_task_retention_seconds`（默认 `259200`）、`default_task_retention_action`（默认 `"expire"`）、`task_retention_interval_ms`（默认 `60000`）与 `task_retention_batch_size`（默认 `200`）
- [x] 1.2 在 `app/models/tables.py` 的 `QueueRecord` 中新增可空列 `task_retention_seconds` 与 `task_retention_action`（含中文注释），更新 `TaskRecord.status` 注释补充 `EXPIRED`
- [x] 1.3 新增 Alembic 迁移 `alembic/versions/0014_add_queue_task_retention.py`

## 2. 管理端接口

- [x] 2.1 在 `app/api/v1/queues.py` 中扩展队列创建/更新请求模型与 `AdminQueueResponse`（含 `task_retention_seconds`、`task_retention_action`、`effective_task_retention_seconds`、`effective_task_retention_action`）
- [x] 2.2 添加参数校验（保留秒数 >= 0、策略限定 `"expire" | "delete" | null`）并按两层规则计算生效值

## 3. Redis 淘汰脚本与后台定时清理

- [x] 3.1 新增 `app/lua/expire_task.lua`（原子检查并跳过 `RUNNING` 状态，移除 `ready`/`delayed`/`dlq` 与 Task Hash）
- [x] 3.2 在 `app/services/scheduler_loop.py` 中实现 `expire_retention_once()` 并注册 `sched-retention` 周期任务（支持 `expire` 标记 `EXPIRED`、`delete` 分批物理删除 `TaskRecord`、`0` 跳过清理及结构化日志）

## 4. Web 管理端 UI 与文案

- [x] 4.1 更新 `web/src/api/queues.ts` 类型定义与请求参数
- [x] 4.2 在 `web/src/features/queues/QueueFormDialog.tsx` 中新增保留时长（天/小时）与超期策略配置控件
- [x] 4.3 在 `web/src/features/queues/QueuesPage.tsx` 中展示生效的保留天数、策略标签及 `EXPIRED` 状态徽章，并补充 `zh-CN.json` / `en-US.json` 文案

## 5. 测试验证

- [x] 5.1 新增服务端测试覆盖队列保留配置 CRUD、默认值继承、`expire` 与 `delete` 定时清理、`RUNNING` 跳过及 `0` 永不过期
- [x] 5.2 运行相关后端测试与前端类型/构建检查验证无回归
