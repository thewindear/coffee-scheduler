import { Outlet, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { AuthGuard } from '@/components/layout/AuthGuard'
import { LoginPage } from '@/features/auth/LoginPage'
import { CronJobsPage } from '@/features/cron-jobs/CronJobsPage'
import { DashboardPage } from '@/features/dashboard/DashboardPage'
import { DlqPage } from '@/features/dlq/DlqPage'
import { QueuesPage } from '@/features/queues/QueuesPage'
import { ServicesPage } from '@/features/services/ServicesPage'
import { SubscriptionsPage } from '@/features/subscriptions/SubscriptionsPage'
import { TaskTypesPage } from '@/features/task-types/TaskTypesPage'
import { TasksPage } from '@/features/tasks/TasksPage'
import { WorkersPage } from '@/features/workers/WorkersPage'

export interface TasksSearch {
  task_id?: string
  queue?: string
  status?: string
  worker_id?: string
  business_id?: string
  task_type?: string
  range?: '1h' | '6h' | '24h' | '3d' | '7d' | 'custom'
  start_time?: string
  end_time?: string
}

export interface DlqSearch {
  queue?: string
}

export interface LoginSearch {
  redirect?: string
}

function normalizeSearchString(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  return trimmed !== '' ? trimmed : undefined
}

const rootRoute = createRootRoute({
  component: () => <Outlet />,
})

const loginRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/login',
  validateSearch: (search: Record<string, unknown>): LoginSearch => ({
    redirect: normalizeSearchString(search.redirect),
  }),
  component: LoginPage,
})

const authenticatedLayoutRoute = createRoute({
  getParentRoute: () => rootRoute,
  id: 'authenticated',
  component: AuthGuard,
})

const dashboardRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/',
  component: DashboardPage,
})

const tasksRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/tasks',
  validateSearch: (search: Record<string, unknown>): TasksSearch => ({
    task_id: normalizeSearchString(search.task_id),
    queue: normalizeSearchString(search.queue),
    status: normalizeSearchString(search.status),
    worker_id: normalizeSearchString(search.worker_id),
    business_id: normalizeSearchString(search.business_id),
    task_type: normalizeSearchString(search.task_type),
    range:
      typeof search.range === 'string' &&
      ['1h', '6h', '24h', '3d', '7d', 'custom'].includes(search.range)
        ? (search.range as TasksSearch['range'])
        : undefined,
    start_time: normalizeSearchString(search.start_time),
    end_time: normalizeSearchString(search.end_time),
  }),
  component: TasksPage,
})

const dlqRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/dlq',
  validateSearch: (search: Record<string, unknown>): DlqSearch => ({
    queue: normalizeSearchString(search.queue),
  }),
  component: DlqPage,
})

const queuesRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/queues',
  component: QueuesPage,
})

const workersRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/workers',
  component: WorkersPage,
})

const cronJobsRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/cron-jobs',
  component: CronJobsPage,
})

const taskTypesRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/task-types',
  component: TaskTypesPage,
})

const subscriptionsRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/subscriptions',
  component: SubscriptionsPage,
})

const servicesRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/services',
  component: ServicesPage,
})

const routeTree = rootRoute.addChildren([
  loginRoute,
  authenticatedLayoutRoute.addChildren([
    dashboardRoute,
    tasksRoute,
    dlqRoute,
    queuesRoute,
    workersRoute,
    cronJobsRoute,
    taskTypesRoute,
    subscriptionsRoute,
    servicesRoute,
  ]),
])

export const router = createRouter({
  routeTree,
  defaultPreload: 'intent',
})

declare module '@tanstack/react-router' {
  interface Register {
    router: typeof router
  }
}
