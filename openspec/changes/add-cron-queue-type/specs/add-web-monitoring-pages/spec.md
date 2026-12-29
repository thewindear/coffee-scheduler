# Spec Delta

## MODIFIED Requirements

### Requirement: 队列与活跃 Worker 监控页面

后台 UI SHALL 提供 `/queues` 队列监控页（`monitor` 权限）与 `/workers` 活跃 Worker 监控页（仅管理员可见），支持快速跳转对应队列的任务或死信列表，以及按 `service_name` / `queue` 筛选在线 Worker；其中 `/queues` 面向管理员与普通 `monitor` 用户均 SHALL 在表格中展示队列类型标识（`任务队列` / `定时任务` / `事件队列`），并提供「队列类型」下拉筛选器（全部类型 / 任务队列 / 定时任务 / 事件队列），无 URL `search` 参数时默认选中「任务队列」，携带 `?search=` 跳转进入时自动切换为「全部类型」。

#### Scenario: 管理员按服务与队列筛选活跃 Worker
- **WHEN** 管理员在 `/workers` 输入 `service_name` 或选择 `queue`
- **THEN** 前端调用 `GET /api/v1/admin/workers` 展示在线窗口内的 Worker 列表、监听队列标签、最后心跳 IP 与相对时间。

#### Scenario: 队列监控页按队列类型组合筛选与重置
- **WHEN** 具备 `monitor` 权限的用户（管理员或普通监控用户）在 `/queues` 选择队列类型为「定时任务」或「事件队列」并输入搜索关键词
- **THEN** 列表仅展示匹配关键词且 `queue_type` 匹配的队列并显示对应的「定时任务」或「事件队列」Badge；点击清空筛选后，搜索关键词与队列类型筛选同步恢复为默认（「任务队列」）。

#### Scenario: 携带 search 参数跳转时自动切换为全部类型
- **WHEN** 用户访问 `/queues?search=<keyword>`
- **THEN** 搜索框预填 `<keyword>` 且队列类型筛选自动切换为「全部类型」，不因默认选中「任务队列」而过滤掉定时任务或事件队列。
