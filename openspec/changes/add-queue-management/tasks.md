# Tasks: add-queue-management

- [x] 1. 在 `app/models/tables.py` 新增 `QueueRecord`（`queues` 表）并完善表/列中文注释
- [x] 2. 新增 `alembic/versions/0005_queues.py` 迁移脚本，并更新 `tests/test_schema_comments.py` 校验 `queues` 表注释与升降级
- [x] 3. 在 `app/core/redis_client.py` 新增 `queue_config_key()`，在 `app/services/dispatcher.py` 实现 Redis 队列配置同步/清理及 `list_queues_stats` 候选合并
- [x] 4. 在 `app/services/dispatcher.py` 的 `submit_task` 实现默认参数三级回退，在 `pull_tasks` 实现暂停消费控制（保留 Worker 心跳），并在 `app/main.py` 启动时全量同步配置
- [x] 5. 新增 `app/api/v1/queues.py` 实现 `/api/v1/admin/queues` 混合列表、创建/纳管、详情、更新及严格安全删除接口，并在 `app/main.py` 注册路由
- [x] 6. 新增 `tests/test_queue_management.py` 覆盖权限、混合发现、CRUD、默认参数优先级、暂停/恢复运行时及安全删除拦截
- [x] 7. 更新 `web/src/api/queues.ts` 封装管理员队列 API 与类型定义
- [x] 8. 新增 `web/src/features/queues/QueueFormDialog.tsx` 实现新建、纳管与编辑队列弹窗
- [x] 9. 升级 `web/src/features/queues/QueuesPage.tsx`（管理员管理视图 + 监控用户只读视图）并补齐 `zh-CN.json` / `en-US.json` 文案
- [x] 10. 运行 `.venv/bin/ruff check app tests`、前端 `tsc` + `vite build` 及全量 `.venv/bin/pytest` 验证
