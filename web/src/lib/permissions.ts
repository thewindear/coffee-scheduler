import type { AuthMeResponse } from '@/api/auth'

export function isAdmin(identity: AuthMeResponse | null | undefined): boolean {
  return Boolean(identity?.administrator)
}

export function hasPermission(
  identity: AuthMeResponse | null | undefined,
  operation: string,
): boolean {
  if (!identity) return false
  if (identity.administrator) return true
  return identity.grants.some((grant) => grant.operation === operation)
}

const ROUTE_PRIORITY: Array<{ path: string; operation?: string; adminOnly?: boolean }> = [
  { path: '/', operation: 'monitor' },
  { path: '/tasks', operation: 'task_read' },
  { path: '/events', operation: 'event_emit' },
  { path: '/dlq', operation: 'dlq_read' },
  { path: '/queues', operation: 'monitor' },
  { path: '/cron-jobs', operation: 'cron_read' },
  { path: '/workers', adminOnly: true },
  { path: '/admin/event-types', adminOnly: true },
  { path: '/admin/subscriptions', adminOnly: true },
]

export function getFirstAllowedPath(identity: AuthMeResponse | null | undefined): string {
  if (!identity) return '/login'
  for (const route of ROUTE_PRIORITY) {
    if (route.adminOnly && isAdmin(identity)) return route.path
    if (route.operation && hasPermission(identity, route.operation)) return route.path
  }
  return '/'
}
