import { Outlet, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { AuthGuard } from '@/components/layout/AuthGuard'
import { LoginPage } from '@/features/auth/LoginPage'
import { CronJobsPage } from '@/features/cron-jobs/CronJobsPage'
import { DashboardPage } from '@/features/dashboard/DashboardPage'
import { DlqPage } from '@/features/dlq/DlqPage'
import { QueuesPage } from '@/features/queues/QueuesPage'
import { ServicesPage } from '@/features/services/ServicesPage'
import { SettingsPage } from '@/features/settings/SettingsPage'
import { SubscriptionsPage } from '@/features/subscriptions/SubscriptionsPage'
import { EventTypesPage } from '@/features/event-types/EventTypesPage'
import { EventsPage } from '@/features/events/EventsPage'
import { TasksPage } from '@/features/tasks/TasksPage'
import { WorkersPage } from '@/features/workers/WorkersPage'

export interface TasksSearch {
  view?: 'trace'
  task_id?: string
  queue?: string
  status?: string
  worker_id?: string
  business_id?: string
  trace_id?: string
  range?: '1h' | '6h' | '24h' | '3d' | '7d' | 'custom'
  start_time?: string
  end_time?: string
}

export interface DlqSearch {
  queue?: string
}

export interface QueuesSearch {
  search?: string
}

export interface EventTypesSearch {
  business_id?: string
  event_type?: string
}

export interface SubscriptionsSearch {
  business_id?: string
  event_type?: string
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
    ...(search.view === 'trace' ? { view: 'trace' } : {}),
    queue: normalizeSearchString(search.queue),
    status: normalizeSearchString(search.status),
    worker_id: normalizeSearchString(search.worker_id),
    business_id: normalizeSearchString(search.business_id),
    trace_id: normalizeSearchString(search.trace_id),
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

const eventsRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/events',
  validateSearch: (search: Record<string, unknown>): { event_id?: string } => ({
    event_id: normalizeSearchString(search.event_id),
  }),
  component: EventsPage,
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
  validateSearch: (search: Record<string, unknown>): QueuesSearch => ({
    search: normalizeSearchString(search.search),
  }),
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

const eventTypesRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/event-types',
  validateSearch: (search: Record<string, unknown>): EventTypesSearch => ({
    business_id: normalizeSearchString(search.business_id),
    event_type: normalizeSearchString(search.event_type),
  }),
  component: EventTypesPage,
})

const subscriptionsRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/subscriptions',
  validateSearch: (search: Record<string, unknown>): SubscriptionsSearch => ({
    business_id: normalizeSearchString(search.business_id),
    event_type: normalizeSearchString(search.event_type),
  }),
  component: SubscriptionsPage,
})

const servicesRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/services',
  component: ServicesPage,
})

const settingsRoute = createRoute({
  getParentRoute: () => authenticatedLayoutRoute,
  path: '/admin/settings',
  component: SettingsPage,
})

const routeTree = rootRoute.addChildren([
  loginRoute,
  authenticatedLayoutRoute.addChildren([
    dashboardRoute,
    tasksRoute,
    eventsRoute,
    dlqRoute,
    queuesRoute,
    workersRoute,
    cronJobsRoute,
    eventTypesRoute,
    subscriptionsRoute,
    servicesRoute,
    settingsRoute,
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
