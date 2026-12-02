# Design: `web/` 后台管理 UI 工程底座设计

## 1. 技术栈与版本基线

- **运行时与构建**：Node 20/22、`Vite 6`、`React 19`、`TypeScript`
- **样式与组件**：`Tailwind CSS v4`、`shadcn/ui`（Radix UI + `class-variance-authority` + `clsx` + `tailwind-merge`）、`lucide-react`、`sonner`
- **路由与数据**：`@tanstack/react-router`、`@tanstack/react-query`、`@tanstack/react-table`、`axios`
- **状态与表单**：`zustand`、`react-hook-form`、`zod`、`@hookform/resolvers`
- **时间、国际化与 JSON 编辑器**：`dayjs`（`utc` / `relativeTime` 插件）、`i18next` + `react-i18next`、`@uiw/react-codemirror` + `@codemirror/lang-json`

---

## 2. 目录结构规划（`web/src/`）

```text
web/
├── package.json
├── vite.config.ts
├── tsconfig.json
├── index.html
└── src/
    ├── main.tsx
    ├── index.css
    ├── api/
    │   ├── client.ts          # Axios 实例、Bearer 拦截器、401/403 处理
    │   └── auth.ts            # GET /api/v1/auth/me & 类型定义
    ├── stores/
    │   ├── authStore.ts       # Token 存储、当前 Identity、login/logout
    │   └── uiStore.ts         # locale, timezone(local|utc), theme, pollInterval
    ├── i18n/
    │   ├── index.ts
    │   ├── zh-CN.json
    │   └── en-US.json
    ├── lib/
    │   ├── permissions.ts     # hasPermission / canAccessRoute 工具
    │   └── time.ts            # dayjs 统一格式化（ms / ISO -> local / UTC）
    ├── components/
    │   ├── ui/                # shadcn/ui 基础组件
    │   ├── layout/            # AppShell, AppSidebar, AppHeader, AuthGuard
    │   └── common/            # DataTable, TimeDisplay, StatusBadge, JsonViewer, JsonEditor
    ├── features/
    │   └── auth/              # LoginPage
    └── routes/                # TanStack Router 路由树与占位页
```

---

## 3. 认证与权限控制模型

1. **Token 持久化策略**：
   - `authStore` 在登录时根据 `rememberMe` 决定将 Token 写入 `localStorage` 或 `sessionStorage`（切换或登出时同时清理两处）。
   - 页面刷新启动时优先从 `localStorage` / `sessionStorage` 恢复 Token，并自动请求 `GET /api/v1/auth/me` 刷新 `identity`。
2. **拦截器行为**：
   - 请求拦截器自动附加 `Authorization: Bearer <token>`。
   - 响应拦截器遇到 `401` 时清空登录态并重定向至 `/login?redirect=<current_path>`；遇到 `403` 时弹出国际化错误 Toast，不中断当前会话。
3. **权限判断工具（`lib/permissions.ts`）**：
   - `hasPermission(identity, operation)`：当 `identity.administrator === true` 或 `identity.grants` 中存在匹配 `operation` 的条目时返回 `true`。
   - 侧边栏菜单按权限过滤：`Dashboard`/`Queues` 需 `monitor`；`Tasks` 需 `task_read`；`DLQ` 需 `dlq_read`；`Cron Jobs` 需 `cron_read`；`Workers`/`Task Types`/`Subscriptions` 仅 `administrator === true` 可见。

---

## 4. 开发期代理与全局交互

- `vite.config.ts` 配置 `server.proxy`：将 `/api`、`/health`、`/metrics` 转发至 `http://127.0.0.1:8000`（支持通过 `VITE_API_TARGET` 覆盖）。
- **Header 全局直达**：提供 `task_id` 输入框，回车后跳转至 `/tasks?task_id=<id>`。
- **时区与主题**：`uiStore` 持久化 `timezone`（`local` / `utc`）、`locale`（`zh-CN` / `en-US`）、`theme`（`light` / `dark` / `system`）与 `pollInterval`（`0 | 5000 | 10000 | 30000`）。

---

## 5. 验证方案

- 在 `web/` 目录执行 `npm run typecheck`（`tsc --noEmit`）与 `npm run build`（`vite build`），确认零 TypeScript 错误且成功生成 `web/dist`。
