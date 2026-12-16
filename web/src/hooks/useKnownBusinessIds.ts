import { useQuery } from '@tanstack/react-query'
import { useMemo } from 'react'
import { listEventTypes } from '@/api/event-types'
import { listAdminQueues } from '@/api/queues'
import { isAdmin } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'

export function useKnownBusinessIds(enabled: boolean): string[] {
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)
  const active = enabled && admin

  const queuesQuery = useQuery({
    queryKey: ['admin-queues'],
    queryFn: () => listAdminQueues(),
    enabled: active,
  })

  const eventTypesQuery = useQuery({
    queryKey: ['event-types', {}],
    queryFn: () => listEventTypes(),
    enabled: active,
  })

  return useMemo(() => {
    const ids = new Set<string>()
    for (const q of queuesQuery.data ?? []) {
      const biz = q.business_id?.trim()
      if (biz) ids.add(biz)
    }
    for (const et of eventTypesQuery.data ?? []) {
      const biz = et.business_id?.trim()
      if (biz) ids.add(biz)
    }
    return Array.from(ids).sort()
  }, [queuesQuery.data, eventTypesQuery.data])
}
