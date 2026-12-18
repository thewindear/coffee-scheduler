import { useQuery } from '@tanstack/react-query'
import { useNavigate, useSearch } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import { fetchEvents, type EventDetailResponse } from '@/api/events'
import { DataTable } from '@/components/common/DataTable'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Button } from '@/components/ui/button'
import { extractApiDetail } from '@/features/tasks/taskUtils'
import { hasPermission } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import { EmitEventDialog } from './EmitEventDialog'
import { EventDetailDrawer } from './EventDetailDrawer'

export function EventsPage() {
  const { t } = useTranslation()
  const identity = useAuthStore((s) => s.identity)
  const interval = useUiStore((s) => s.pollInterval)
  const canRead = hasPermission(identity, 'task_read')
  const { event_id } = useSearch({ from: '/authenticated/events' })
  const navigate = useNavigate()
  const [cursors, setCursors] = useState<string[]>([])
  const [emitting, setEmitting] = useState(false)
  const cursor = cursors.at(-1)
  const list = useQuery({
    queryKey: ['events', cursor],
    queryFn: () => fetchEvents({ cursor }),
    enabled: canRead,
    refetchInterval: interval || false,
  })
  function selectEvent(eventId?: string) {
    void navigate({ to: '/events', search: { event_id: eventId } })
  }
  const columns: ColumnDef<EventDetailResponse>[] = [
    {
      accessorKey: 'event_id',
      header: t('events.id'),
      cell: ({ row }) => (
        <button
          className="block max-w-44 truncate font-mono text-xs underline"
          title={row.original.event_id}
          onClick={() => selectEvent(row.original.event_id)}
        >
          {row.original.event_id}
        </button>
      ),
    },
    {
      accessorKey: 'event_type',
      header: t('eventTypes.form.eventType'),
      cell: ({ row }) => (
        <span
          className="block max-w-48 truncate font-mono text-xs font-medium"
          title={row.original.event_type}
        >
          {row.original.event_type}
        </span>
      ),
    },
    {
      accessorKey: 'business_id',
      header: t('tasks.filters.businessId'),
      cell: ({ row }) => (
        <span
          className="block max-w-36 truncate font-mono text-xs"
          title={row.original.business_id}
        >
          {row.original.business_id}
        </span>
      ),
    },
    {
      accessorKey: 'trace_id',
      header: t('events.traceId'),
      cell: ({ row }) => (
        <span
          className="block max-w-44 truncate font-mono text-xs text-muted-foreground"
          title={row.original.trace_id || undefined}
        >
          {row.original.trace_id || '-'}
        </span>
      ),
    },
    { accessorKey: 'depth', header: t('events.depth') },
    {
      accessorKey: 'emitted_at_ms',
      header: t('events.emittedAt'),
      cell: ({ row }) => <TimeDisplay value={row.original.emitted_at_ms} />,
    },
  ]
  return (
    <section className="space-y-4">
      <header className="flex flex-wrap items-center justify-between gap-2">
        <h1 className="text-xl font-semibold">{t('nav.events')}</h1>
        <div className="flex gap-2">
          {canRead && (
            <Button variant="outline" onClick={() => void list.refetch()}>
              {t('common.refresh')}
            </Button>
          )}
          {hasPermission(identity, 'event_emit') && (
            <Button onClick={() => setEmitting(true)}>{t('events.emit')}</Button>
          )}
        </div>
      </header>
      {canRead ? (
        <>
          {list.isError && (
            <p role="alert">{extractApiDetail(list.error, t('errors.unknown')).message}</p>
          )}
          <DataTable
            columns={columns}
            data={list.data?.items ?? []}
            isLoading={list.isLoading}
            getRowId={(e) => e.event_id}
          />
          <div className="flex items-center justify-end gap-2">
            <Button
              variant="outline"
              disabled={!cursors.length}
              onClick={() => setCursors(cursors.slice(0, -1))}
            >
              {t('tasks.pagination.prev')}
            </Button>
            <Button
              variant="outline"
              disabled={!list.data?.next_cursor}
              onClick={() => {
                if (list.data?.next_cursor) setCursors([...cursors, list.data.next_cursor])
              }}
            >
              {t('tasks.pagination.next')}
            </Button>
          </div>
          {event_id && (
            <EventDetailDrawer key={event_id} eventId={event_id} onClose={() => selectEvent()} />
          )}
        </>
      ) : (
        <p>{t('events.readPermission')}</p>
      )}
      {emitting && (
        <EmitEventDialog
          onClose={() => setEmitting(false)}
          onEmitted={(id) => {
            setEmitting(false)
            setCursors([])
            if (canRead) selectEvent(id)
          }}
        />
      )}
    </section>
  )
}
