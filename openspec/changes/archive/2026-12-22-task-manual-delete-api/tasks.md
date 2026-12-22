# Tasks: 手动物理删除未执行任务与死信队列任务 API

- [x] 1. 在 `app/core/access.py` 的 `OPERATIONS` 中新增 `task_delete` 与 `dlq_delete`，在 `validate_grant_scope` 中禁止两者附加 `event_type` 维度，并同步更新 `app/models/tables.py` 中 `ServiceGrant.operation` 列注释。
- [x] 2. 新增 `app/lua/delete_task.lua`，实现状态白名单校验（`DELAYED`/`READY`/`DEAD`）、移除 `ready`/`delay`/`dlq` 索引与 Task Hash、以及安全校验后 `DEL` 幂等键。
- [x] 3. 在 `app/services/dispatcher.py` 的 `build_task_hash_fields` 与 `_prepare_submission` 中支持写入可选字段 `idemp_scope_key`（仅当存在 `scope_key` 时写入）。
- [x] 4. 在 `app/services/flusher.py` 中实现 `suppress_deleted(task_ids)` 机制（含短期 TTL 抑制集与待刷盘内存队列剔除），防止新提交即删除的任务被异步回写为幽灵记录。
- [x] 5. 在 `app/schemas/tasks.py` 中新增 `TaskDeleteResponse`、`DlqBatchDeleteRequest`、`DlqBatchDeleteResponse` 与 `QueuePurgeResponse`。
- [x] 6. 在 `app/services/dispatcher.py` 中实现 `delete_task`、`delete_dlq_batch` 与 `purge_queue` 方法（Redis-first 原子删除、UUIDv7 分区裁剪 MySQL 物理删除、权限校验、并发冲突返回 `409` 或计入 `skipped_count` / `skipped_running_count`）。
- [x] 7. 在 `app/api/v1/tasks.py` 中注册 `DELETE /api/v1/tasks/{task_id}` 与 `POST /api/v1/dlq/{queue}/delete` 路由。
- [x] 8. 在 `app/api/v1/queues.py` 中注册仅限管理员的 `POST /api/v1/admin/queues/{queue}/purge` 路由。
- [x] 9. 编写单元测试覆盖 `delete_task.lua`、幂等键释放与兼容旧任务、单条删除 200/403/404/409、`AsyncFlusher` 竞态防护、死信批量删除、队列 `purge` 及 `task_delete`/`dlq_delete` 授权校验。
- [x] 10. 运行 `pytest` 与 `ruff check` 验证所有新增及受影响测试通过且无 lint 错误。
