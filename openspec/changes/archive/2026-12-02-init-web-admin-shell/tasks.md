## 1. 工程初始化与基础配置

- [x] 1.1 在 `web/` 初始化 `Vite 6 + React 19 + TypeScript + Tailwind CSS v4 + shadcn/ui` 工程，配置 `tsconfig.json`、`vite.config.ts`（含 `/api`、`/health`、`/metrics` 开发代理）与 `package.json` 脚本。

## 2. 网络层、状态管理与国际化

- [x] 2.1 实现 `web/src/api/client.ts`（Axios Bearer 拦截器、401 自动登出跳转、403 错误提示）与 `web/src/api/auth.ts`（`GET /api/v1/auth/me`），配置 TanStack Query Provider。
- [x] 2.2 实现 `web/src/stores/authStore.ts`（`localStorage` / `sessionStorage` 凭证管理与切换 Token）与 `web/src/stores/uiStore.ts`（语言、时区、主题、自动轮询间隔）。
- [x] 2.3 配置 `web/src/i18n/`（`i18next` 中/英词条）与 `web/src/lib/time.ts`、`web/src/lib/permissions.ts` 工具函数。

## 3. 布局、登录页与通用组件

- [x] 3.1 实现 `shadcn-admin` 风格 `AppShell`（可折叠权限感知 Sidebar、带全局 `task_id` 直达框与偏好切换的 Header）及 `AuthGuard`。
- [x] 3.2 实现 `/login` 登录页面（Bearer Token 输入、记住登录复选框、`/auth/me` 校验反馈）与 `@tanstack/react-router` 路由树（含后续页面占位路由）。
- [x] 3.3 封装通用组件：`DataTable`、`TimeDisplay`、`StatusBadge`、`JsonViewer` 与 `JsonEditor`（CodeMirror JSON）。

## 4. 构建与类型验证

- [x] 4.1 在 `web/` 运行 `npm run typecheck` 与 `npm run build`，确认零错误并产出 `web/dist`。
