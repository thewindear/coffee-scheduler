import { useQuery } from '@tanstack/react-query'
import type { ColumnDef } from '@tanstack/react-table'
import { AlertTriangle, Cpu, RefreshCw, ShieldAlert, X } from 'lucide-react'
import { useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { fetchQueues } from '@/api/queues'
import { type WorkerActivity, fetchWorkers } from '@/api/workers'
import { DataTable, type DataTableColumnMeta } from '@/components/common/DataTable'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Skeleton } from '@/components/ui/skeleton'
import { isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'

const ALL_QUEUES_VALUE = '__all__'

export function WorkersPage() {
  const { t } = useTranslation()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const admin = isAdmin(identity)
  const refetchInterval = pollInterval > 0 ? pollInterval : false

  const [serviceInput, setServiceInput] = useState('')
  const [debouncedService, setDebouncedService] = useState('')
  const [queueFilter, setQueueFilter] = useState<string>(ALL_QUEUES_VALUE)
  const [seenWorkerQueues, setSeenWorkerQueues] = useState<string[]>([])

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedService(serviceInput.trim())
    }, 200)
    return () => window.clearTimeout(timer)
  }, [serviceInput])

  const serviceParam = debouncedService || undefined
  const queueParam = queueFilter !== ALL_QUEUES_VALUE ? queueFilter : undefined

  const workersQuery = useQuery({
    queryKey: ['admin', 'workers', { service_name: serviceParam, queue: queueParam }],
    queryFn: () => fetchWorkers({ service_name: serviceParam, queue: queueParam }),
    enabled: admin,
    refetchInterval,
  })

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: () => fetchQueues(),
    enabled: admin,
    refetchInterval,
  })

  useEffect(() => {
    const workers = workersQuery.data?.workers
    if (!workers || workers.length === 0) return
    setSeenWorkerQueues((prev) => {
      const next = new Set(prev)
      let changed = false
      for (const worker of workers) {
        for (const q of worker.queues) {
          if (q && !next.has(q)) {
            next.add(q)
            changed = true
          }
        }
      }
      return changed ? Array.from(next).sort() : prev
    })
  }, [workersQuery.data])

  const queueOptions = useMemo(() => {
    const set = new Set<string>(seenWorkerQueues)
    for (const q of queuesQuery.data ?? []) {
      if (q.queue) set.add(q.queue)
    }
    if (queueFilter !== ALL_QUEUES_VALUE) {
      set.add(queueFilter)
    }
    return Array.from(set).sort((a, b) => a.localeCompare(b))
  }, [queuesQuery.data, seenWorkerQueues, queueFilter])

  const columns = useMemo<ColumnDef<WorkerActivity>[]>(
    () => [
      {
        accessorKey: 'worker_id',
        header: () => t('workers.columns.workerId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs font-medium"
            title={row.original.worker_id}
          >
            {row.original.worker_id}
          </span>
        ),
      },
      {
        accessorKey: 'service_name',
        header: () => t('workers.columns.serviceName'),
        cell: ({ row }) => (
          <span className="text-sm" title={row.original.service_name}>
            {row.original.service_name}
          </span>
        ),
      },
      {
        accessorKey: 'queues',
        header: () => t('workers.columns.queues'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1">
            {row.original.queues.map((q) => (
              <Badge
                key={q}
                variant="secondary"
                className="font-mono text-[11px]"
                title={q}
              >
                {q}
              </Badge>
            ))}
          </div>
        ),
      },
      {
        accessorKey: 'last_seen_ip',
        header: () => t('workers.columns.lastSeenIp'),
        meta: {
          headClassName:
            'sticky right-[136px] z-10 w-[144px] min-w-[144px] max-w-[144px] overflow-hidden bg-card shadow-[-1px_0_0_0_var(--border),-6px_0_12px_-6px_rgb(0_0_0/0.08)]',
          cellClassName:
            'sticky right-[136px] z-10 w-[144px] min-w-[144px] max-w-[144px] overflow-hidden bg-card shadow-[-1px_0_0_0_var(--border),-6px_0_12px_-6px_rgb(0_0_0/0.08)] group-hover:bg-muted group-data-[state=selected]:bg-muted',
          skeletonClassName:
            'sticky right-[136px] z-10 w-[144px] min-w-[144px] max-w-[144px] bg-card shadow-[-1px_0_0_0_var(--border)]',
        } satisfies DataTableColumnMeta,
        cell: ({ row }) => (
          <span
            className="block truncate font-mono text-xs text-muted-foreground"
            title={row.original.last_seen_ip || undefined}
          >
            {row.original.last_seen_ip || '-'}
          </span>
        ),
      },
      {
        accessorKey: 'last_seen_at',
        header: () => t('workers.columns.lastSeenAt'),
        meta: {
          headClassName:
            'sticky right-0 z-10 w-[136px] min-w-[136px] max-w-[136px] overflow-hidden bg-card shadow-[-1px_0_0_0_var(--border)]',
          cellClassName:
            'sticky right-0 z-10 w-[136px] min-w-[136px] max-w-[136px] overflow-hidden bg-card shadow-[-1px_0_0_0_var(--border)] group-hover:bg-muted group-data-[state=selected]:bg-muted',
          skeletonClassName:
            'sticky right-0 z-10 w-[136px] min-w-[136px] max-w-[136px] bg-card shadow-[-1px_0_0_0_var(--border)]',
        } satisfies DataTableColumnMeta,
        cell: ({ row }) => <TimeDisplay value={row.original.last_seen_at} relative />,
      },
    ],
    [t],
  )

  if (!admin) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('workers.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('workers.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  const hasFilters = Boolean(serviceInput.trim()) || queueFilter !== ALL_QUEUES_VALUE

  const handleClearFilters = () => {
    setServiceInput('')
    setDebouncedService('')
    setQueueFilter(ALL_QUEUES_VALUE)
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('workers.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('workers.subtitle')}</p>
        </div>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => void workersQuery.refetch()}
          disabled={workersQuery.isFetching}
        >
          <RefreshCw className={cn('h-4 w-4', workersQuery.isFetching && 'animate-spin')} />
          <span>{t('workers.refresh')}</span>
        </Button>
      </div>

      <Card>
        <CardContent className="flex flex-col gap-3 pt-6 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-lg bg-emerald-500/10 text-emerald-600 dark:text-emerald-400">
              <Cpu className="h-5 w-5" />
            </div>
            <div>
              <div className="text-xs font-medium text-muted-foreground">
                {t('workers.onlineCountLabel')}
              </div>
              {workersQuery.isLoading ? (
                <Skeleton className="mt-1 h-7 w-16" />
              ) : (
                <div className="text-2xl font-bold tabular-nums">
                  {workersQuery.data?.online_count ?? 0}
                </div>
              )}
            </div>
          </div>
          <Badge variant="secondary" className="w-fit font-mono text-xs">
            {t('workers.onlineWindowBanner', {
              seconds: workersQuery.data?.online_window_seconds ?? 0,
            })}
          </Badge>
        </CardContent>
      </Card>

      {workersQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{t('workers.errorBanner')}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void workersQuery.refetch()}
          >
            {t('workers.retry')}
          </Button>
        </div>
      )}

      <div className="flex flex-col gap-3 sm:flex-row sm:items-end">
        <div className="w-full space-y-1.5 sm:max-w-xs">
          <label className="text-xs font-medium text-muted-foreground">
            {t('workers.serviceFilterLabel')}
          </label>
          <Input
            value={serviceInput}
            onChange={(e) => setServiceInput(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                setDebouncedService(serviceInput.trim())
              }
            }}
            placeholder={t('workers.serviceFilterPlaceholder')}
            className="font-mono text-sm"
          />
        </div>

        <div className="w-full space-y-1.5 sm:max-w-xs">
          <label className="text-xs font-medium text-muted-foreground">
            {t('workers.queueFilterLabel')}
          </label>
          <Select value={queueFilter} onValueChange={setQueueFilter}>
            <SelectTrigger className="font-mono text-sm">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_QUEUES_VALUE}>{t('workers.allQueues')}</SelectItem>
              {queueOptions.map((q) => (
                <SelectItem key={q} value={q} className="font-mono">
                  {q}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-9"
          disabled={!hasFilters}
          onClick={handleClearFilters}
        >
          <X className="h-4 w-4" />
          <span>{t('workers.clearFilters')}</span>
        </Button>
      </div>

      <DataTable
        columns={columns}
        data={workersQuery.data?.workers ?? []}
        isLoading={workersQuery.isLoading}
        emptyText={t('workers.empty')}
        getRowId={(row) => `${row.service_name}::${row.worker_id}`}
      />
    </div>
  )
}
