# Change: 初始化后台管理 UI 前端工程底座（web/）

## Why

后端已通过 `add-admin-ui-apis` 补齐了 `/api/v1/auth/me` 等后台核心查询与配置接口。为了支撑后续的监控排查页与动态配置页开发，需要在仓库 `web/` 目录下搭建一套统一、类型安全、可维护的现代前端工程底座，提供标准化布局（`shadcn-admin`）、Bearer Token 登录鉴权、权限驱动导航、中英双语、本地/UTC 时区切换与亮/暗主题能力。

## What Changes

- **初始化 `web/` 前端工程**：基于 `Vite 6 + React 19 + TypeScript + Tailwind CSS v4 + shadcn/ui`，配置开发期 Vite Proxy（`/api`、`/health`、`/metrics` 转发至 `http://127.0.0.1:8000`）。
- **接入核心状态与网络层**：
  - Axios 客户端（`web/src/api/client.ts`）：自动注入 `Authorization: Bearer <token>`，统一处理 `401`（自动清除凭证并跳转 `/login`）与 `403`（Toast 提示越权但不登出）。
  - TanStack Query 客户端与全局默认策略。
  - Zustand 状态管理：`authStore`（Token 持久化策略：`localStorage` 记住登录或仅 `sessionStorage`，以及当前 `/auth/me` 身份缓存与切换 Token）与 `uiStore`（中/英语言、本地/UTC 时区、亮/暗/跟随系统主题、全局自动轮询间隔）。
- **搭建 `shadcn-admin` 布局与路由骨架**：
  - 基于 `@tanstack/react-router` 构建路由与认证守卫，声明后续模块占位路由。
  - 实现可折叠左侧 Sidebar、顶部 Header（全局 `task_id` 快捷直达输入框、自动轮询切换器、时区切换、中/英语言切换、主题切换、当前 Service 身份与退出/切换 Token 菜单）。
  - 根据 `/api/v1/auth/me` 返回的 `administrator` 与 `grants` 动态控制菜单显隐。
- **实现 Bearer Token 登录页（`/login`）与通用基础组件**：
  - 登录页支持输入 Token、勾选「记住登录（localStorage）」并调用 `GET /api/v1/auth/me` 校验。
  - 封装通用组件：`DataTable`（`@tanstack/react-table`）、`TimeDisplay`（`dayjs` 支持本地/UTC 与相对时间 hover）、`StatusBadge`、`JsonViewer` / `JsonEditor`（CodeMirror JSON）。

## 不包含 / Non-goals

- 不在本变更中实现具体业务监控页面（Dashboard、任务中心、DLQ、队列与 Worker 监控，由 `add-web-monitoring-pages` 承接）。
- 不在本变更中实现配置管理页面（Cron、任务类型配置、结果订阅，由 `add-web-management-pages` 承接）。
- 不在本变更中修改 FastAPI 静态资源托管或 `Dockerfile` 多阶段构建（由 `add-web-management-pages` 承接）。
- 不引入用户名/密码登录或后端 Session/JWT 体系。

## Impact

- 新增目录：`web/`（独立前端工程，Node 20/22 构建基线）。
- 对现有后端代码与测试无任何侵入性修改。
