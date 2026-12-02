# init-web-admin-shell Specification

## Purpose
TBD - created by archiving change init-web-admin-shell. Update Purpose after archive.

## Requirements

### Requirement: 基于 Bearer Token 的登录与会话管理

前端底座 SHALL 提供 `/login` 登录页与全局认证状态管理，通过调用 `GET /api/v1/auth/me` 验证服务 Bearer Token 的有效性，并支持按用户选择将凭证持久化至 `localStorage` 或仅保存于 `sessionStorage`。

#### Scenario: 有效 Token 登录并持久化偏好
- **WHEN** 用户在 `/login` 输入有效 Bearer Token、选择是否勾选「记住登录」并提交
- **THEN** 前端调用 `GET /api/v1/auth/me` 校验成功后保存身份信息与 Token，并跳转至目标页面或首页。

#### Scenario: 凭证失效（401）自动登出
- **WHEN** 任意 API 请求返回 HTTP 401
- **THEN** Axios 拦截器清除本地存储的 Token 与身份状态，并跳转回 `/login` 页面。

### Requirement: 权限感知的 `shadcn-admin` 导航壳层

前端底座 SHALL 提供基于 `shadcn-admin` 风格的响应式 Sidebar 与 Header 布局，并根据 `/api/v1/auth/me` 返回的 `administrator` 标志与 `grants` 列表动态控制导航菜单显隐。

#### Scenario: 管理员与受限业务服务的菜单差异
- **WHEN** 受限业务服务 Token 登录后台（仅含 `task_read` 与 `monitor` 授权）
- **THEN** 侧边栏仅展示其有权访问的菜单项，管理员专属菜单（Workers、任务类型配置、结果订阅）自动隐藏。

### Requirement: 中英双语、时区切换与亮暗主题

前端底座 SHALL 支持简体中文 / 英文实时切换（`i18next`）、本地时间 / UTC 时间展示切换（`TimeDisplay`）以及亮色 / 暗色主题切换，并在本地持久化用户偏好。

#### Scenario: 切换语言、时区与主题即时生效
- **WHEN** 用户在顶部 Header 切换语言为英文、时区为 UTC 或切换为暗色主题
- **THEN** 界面文案、时间组件展示及页面主题样式立即更新，且刷新页面后保持所选偏好。

### Requirement: Vite 开发代理与通用基础组件

`web/` 工程 SHALL 配置 Vite 开发代理转发后端接口，并提供 `DataTable`、`StatusBadge`、`TimeDisplay`、`JsonViewer` 与 `JsonEditor` 等可复用基础组件，且通过 `tsc --noEmit` 与 `vite build`。

#### Scenario: 前端类型检查与生产构建通过
- **WHEN** 在 `web/` 目录执行 `npm run typecheck` 与 `npm run build`
- **THEN** 命令均以退出码 0 完成并产出 `web/dist` 构建产物。
