## 1. 监控域 API 模块封装

- [x] 1.1 在 `web/src/api/` 新增 `queues.ts`、`tasks.ts`、`deliveries.ts`、`dlq.ts` 与 `workers.ts`，补全全部请求/响应 TypeScript 类型定义。

## 2. 总览 Dashboard 与队列/Worker 监控

- [x] 2.1 实现 `/` Dashboard 页面（KPI 卡片、队列水位排行表、Recharts 投递统计/积压图表、自动轮询联动）。
- [x] 2.2 实现 `/queues` 队列监控页（搜索过滤、快捷跳转任务/DLQ）与 `/workers` 管理员 Worker 监控页（服务/队列筛选、在线窗口提示）。

## 3. 任务中心与详情抽屉

- [x] 3.1 实现 `/tasks` 任务列表页（URL 同步多维筛选、`business_id` / `task_type` 过滤、≤ 7 天时间选择器、`task_id` 精确直达与游标堆栈分页）。
- [x] 3.2 实现「提交测试任务」弹窗（`POST /api/v1/tasks`，含 JSON Payload 编辑器与延迟/幂等配置）及按权限控制按钮显隐。
- [x] 3.3 实现 4 标签任务详情抽屉（概览与 Payload + 重试/重跑、执行回执 Receipt、产物 Artifacts、投递链路 Deliveries + 步骤补跑与子任务下钻）。

## 4. 死信队列 DLQ

- [x] 4.1 实现 `/dlq` 死信队列页（队列切换与计数徽标、错误详情列、任务详情抽屉联动、行勾选与按数量批量重跑确认流程）。

## 5. 双语词条与构建验收

- [x] 5.1 补全 `web/src/i18n/zh-CN.json` 与 `en-US.json` 中监控与排障模块的全部词条。
- [x] 5.2 在 `web/` 运行 `npm run typecheck` 与 `npm run build`，确认全部通过。
