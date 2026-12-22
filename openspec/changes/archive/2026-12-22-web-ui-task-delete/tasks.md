# Tasks: Web 管理台支持手动删除未执行任务与死信任务

- [x] 1. 在 `web/src/api/tasks.ts`、`web/src/api/dlq.ts`、`web/src/api/queues.ts` 中新增 `deleteTask`、`deleteDlqTasks` 与 `purgeQueue` API 方法及 TypeScript 类型定义。
- [x] 2. 在 `web/src/i18n/zh-CN.json` 与 `web/src/i18n/en-US.json` 中补全任务单条删除、死信批量删除/清空、队列待执行清空、409 冲突提示及 `task_delete`/`dlq_delete` 授权的双语文案。
- [x] 3. 在 `web/src/features/tasks/TaskDetailDrawer.tsx` 与 `web/src/features/tasks/TasksPage.tsx` 中实现按状态（`DELAYED`/`READY`/`DEAD`）与权限控制的单条物理删除按钮、确认弹窗、409 冲突提示及列表/统计刷新。
- [x] 4. 在 `web/src/features/dlq/DlqPage.tsx` 中实现受 `dlq_delete` 控制的「删除所选」与「清空当前队列死信」操作、二次确认弹窗、结果反馈及缓存刷新。
- [x] 5. 在 `web/src/features/queues/QueuesPage.tsx` 中实现仅管理员可见的「清空待执行任务」操作入口、需手动输入队列名的高危确认弹窗及结果反馈。
- [x] 6. 在 `web/src/features/services/ServiceDetailDrawer.tsx` 的授权操作列表中新增 `task_delete` 与 `dlq_delete`。
- [x] 7. 在 `web/` 目录下执行 TypeScript 类型检查与生产构建（`npm run build`），确认无编译错误。
- [x] 8. 手动/端到端验证单条删除、409 冲突提示、死信批量删除/清空、队列清空输入校验及权限显隐。
