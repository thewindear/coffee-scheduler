import { useQuery } from '@tanstack/react-query'
import { Link } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import { AlertTriangle, ArrowRight, RefreshCw, Search, ShieldAlert, X } from 'lucide-react'
import { useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { type QueueStatsResponse, fetchQueues } from '@/api/queues'
import { DataTable } from '@/components/common/DataTable'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { hasPermission } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'

export function QueuesPage() {
  const { t } = useTranslation()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const canMonitor = hasPermission(identity, 'monitor')
  const refetchInterval = pollInterval > 0 ? pollInterval : false

  const [searchText, setSearchText] = useState('')

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: fetchQueues,
    enabled: canMonitor,
    refetchInterval,
  })

  const filteredQueues = useMemo(() => {
    const query = searchText.trim().toLowerCase()
    const list = queuesQuery.data ?? []
    if (!query) return list
    return list.filter((item) => item.queue.toLowerCase().includes(query))
  }, [queuesQuery.data, searchText])

  const columns = useMemo<ColumnDef<QueueStatsResponse>[]>(
    () => [
      {
        accessorKey: 'queue',
        header: () => t('queues.columns.queue'),
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium">{row.original.queue}</span>
        ),
      },
      {
        accessorKey: 'ready_count',
        header: () => t('queues.columns.ready'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.ready_count}</span>
        ),
      },
      {
        accessorKey: 'running_count',
        header: () => t('queues.columns.running'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.running_count}</span>
        ),
      },
      {
        accessorKey: 'dlq_count',
        header: () => t('queues.columns.dlq'),
        cell: ({ row }) =>
          row.original.dlq_count > 0 ? (
            <Badge variant="destructive" className="font-mono tabular-nums">
              {row.original.dlq_count}
            </Badge>
          ) : (
            <span className="font-mono text-muted-foreground tabular-nums">0</span>
          ),
      },
      {
        accessorKey: 'worker_count',
        header: () => t('queues.columns.workers'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.worker_count}</span>
        ),
      },
      {
        id: 'actions',
        header: () => t('queues.columns.actions'),
        cell: ({ row }) => (
          <div className="flex items-center gap-2">
            <Button asChild variant="outline" size="sm" className="h-7 px-2.5 text-xs">
              <Link to="/tasks" search={{ queue: row.original.queue }}>
                <span>{t('queues.viewTasks')}</span>
                <ArrowRight className="h-3 w-3" />
              </Link>
            </Button>
            <Button asChild variant="outline" size="sm" className="h-7 px-2.5 text-xs">
              <Link to="/dlq" search={{ queue: row.original.queue }}>
                <span>{t('queues.viewDlq')}</span>
                <ArrowRight className="h-3 w-3" />
              </Link>
            </Button>
          </div>
        ),
      },
    ],
    [t],
  )

  if (!canMonitor) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('queues.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('queues.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('queues.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('queues.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Badge variant="secondary" className="font-mono text-xs">
            {t('queues.totalCount', { count: filteredQueues.length })}
          </Badge>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void queuesQuery.refetch()}
            disabled={queuesQuery.isFetching}
          >
            <RefreshCw className={cn('h-4 w-4', queuesQuery.isFetching && 'animate-spin')} />
            <span>{t('queues.refresh')}</span>
          </Button>
        </div>
      </div>

      {queuesQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{t('queues.errorBanner')}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void queuesQuery.refetch()}
          >
            {t('queues.retry')}
          </Button>
        </div>
      )}

      <div className="flex items-center gap-2">
        <div className="relative w-full max-w-sm">
          <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-muted-foreground" />
          <Input
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
            placeholder={t('queues.searchPlaceholder')}
            className="pl-9 font-mono text-sm"
          />
        </div>
        {searchText && (
          <Button type="button" variant="ghost" size="sm" onClick={() => setSearchText('')}>
            <X className="h-4 w-4" />
            <span>{t('queues.clearSearch')}</span>
          </Button>
        )}
      </div>

      <DataTable
        columns={columns}
        data={filteredQueues}
        isLoading={queuesQuery.isLoading}
        emptyText={t('queues.empty')}
        getRowId={(row) => row.queue}
      />
    </div>
  )
}
