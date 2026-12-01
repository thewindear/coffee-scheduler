import { useQuery } from '@tanstack/react-query'
import { Link } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Clock,
  Cpu,
  Inbox,
  RefreshCw,
  ShieldAlert,
  Skull,
} from 'lucide-react'
import { useMemo } from 'react'
import { useTranslation } from 'react-i18next'
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'
import { fetchDeliveryBacklog, fetchDeliveryStats } from '@/api/deliveries'
import { type QueueStatsResponse, fetchQueues } from '@/api/queues'
import { fetchWorkers } from '@/api/workers'
import { DataTable } from '@/components/common/DataTable'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'
import { hasPermission, isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'

interface StatsBarDatum {
  key: string
  label: string
  count: number
  color: string
}

interface BacklogBarDatum {
  key: string
  label: string
  count: number
  oldestWaitMs: number
  color: string
}

function formatWaitDuration(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0 ms'
  if (ms < 1000) return `${Math.round(ms)} ms`
  const seconds = ms / 1000
  if (seconds < 60) return `${seconds.toFixed(1)} s`
  const minutes = seconds / 60
  if (minutes < 60) return `${minutes.toFixed(1)} m`
  const hours = minutes / 60
  return `${hours.toFixed(1)} h`
}

interface BacklogTooltipProps {
  active?: boolean
  payload?: Array<{ payload?: BacklogBarDatum }>
  countLabel: string
  waitLabel: string
}

function BacklogTooltipContent({ active, payload, countLabel, waitLabel }: BacklogTooltipProps) {
  if (!active || !payload || payload.length === 0) return null
  const datum = payload[0]?.payload
  if (!datum) return null

  return (
    <div
      className="rounded-md border px-3 py-2 text-xs shadow-md"
      style={{
        backgroundColor: 'var(--popover)',
        borderColor: 'var(--border)',
        color: 'var(--popover-foreground)',
      }}
    >
      <div className="mb-1 font-semibold" style={{ color: 'var(--foreground)' }}>
        {datum.label}
      </div>
      <div className="flex items-center justify-between gap-4">
        <span className="text-muted-foreground">{countLabel}:</span>
        <span className="font-mono font-medium tabular-nums">{datum.count}</span>
      </div>
      <div className="flex items-center justify-between gap-4">
        <span className="text-muted-foreground">{waitLabel}:</span>
        <span className="font-mono font-medium tabular-nums">
          {formatWaitDuration(datum.oldestWaitMs)}
        </span>
      </div>
    </div>
  )
}

export function DashboardPage() {
  const { t } = useTranslation()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const canMonitor = hasPermission(identity, 'monitor')
  const admin = isAdmin(identity)
  const refetchInterval = pollInterval > 0 ? pollInterval : false

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: fetchQueues,
    enabled: canMonitor,
    refetchInterval,
  })

  const statsQuery = useQuery({
    queryKey: ['deliveries', 'stats'],
    queryFn: () => fetchDeliveryStats(),
    enabled: canMonitor,
    refetchInterval,
  })

  const backlogQuery = useQuery({
    queryKey: ['deliveries', 'backlog'],
    queryFn: () => fetchDeliveryBacklog(),
    enabled: canMonitor,
    refetchInterval,
  })

  const workersQuery = useQuery({
    queryKey: ['admin', 'workers', 'summary'],
    queryFn: () => fetchWorkers(),
    enabled: canMonitor && admin,
    refetchInterval,
  })

  const totals = useMemo(() => {
    const queues = queuesQuery.data ?? []
    return queues.reduce(
      (acc, q) => ({
        ready: acc.ready + q.ready_count,
        running: acc.running + q.running_count,
        dlq: acc.dlq + q.dlq_count,
        workers: acc.workers + q.worker_count,
      }),
      { ready: 0, running: 0, dlq: 0, workers: 0 },
    )
  }, [queuesQuery.data])

  const rankedQueues = useMemo(() => {
    const queues = [...(queuesQuery.data ?? [])]
    queues.sort((a, b) => {
      const scoreA = a.dlq_count * 1000 + a.ready_count + a.running_count
      const scoreB = b.dlq_count * 1000 + b.ready_count + b.running_count
      if (scoreB !== scoreA) return scoreB - scoreA
      if (b.dlq_count !== a.dlq_count) return b.dlq_count - a.dlq_count
      if (b.ready_count !== a.ready_count) return b.ready_count - a.ready_count
      return a.queue.localeCompare(b.queue)
    })
    return queues
  }, [queuesQuery.data])

  const deliveryStatsData = useMemo<StatsBarDatum[]>(() => {
    const s = statsQuery.data
    if (!s) return []
    return [
      {
        key: 'source_succeeded_count',
        label: t('dashboard.charts.metrics.sourceSucceeded'),
        count: s.source_succeeded_count,
        color: '#10b981',
      },
      {
        key: 'processing_succeeded_count',
        label: t('dashboard.charts.metrics.processingSucceeded'),
        count: s.processing_succeeded_count,
        color: '#0ea5e9',
      },
      {
        key: 'processing_failed_count',
        label: t('dashboard.charts.metrics.processingFailed'),
        count: s.processing_failed_count,
        color: '#ef4444',
      },
      {
        key: 'auto_retry_count',
        label: t('dashboard.charts.metrics.autoRetry'),
        count: s.auto_retry_count,
        color: '#f59e0b',
      },
      {
        key: 'manual_rerun_count',
        label: t('dashboard.charts.metrics.manualRerun'),
        count: s.manual_rerun_count,
        color: '#8b5cf6',
      },
      {
        key: 'kafka_published_count',
        label: t('dashboard.charts.metrics.kafkaPublished'),
        count: s.kafka_published_count,
        color: '#14b8a6',
      },
      {
        key: 'kafka_failed_count',
        label: t('dashboard.charts.metrics.kafkaFailed'),
        count: s.kafka_failed_count,
        color: '#f43f5e',
      },
      {
        key: 'kafka_unknown_processing_count',
        label: t('dashboard.charts.metrics.kafkaUnknown'),
        count: s.kafka_unknown_processing_count,
        color: '#64748b',
      },
      {
        key: 'e2e_timeout_count',
        label: t('dashboard.charts.metrics.e2eTimeout'),
        count: s.e2e_timeout_count,
        color: '#ea580c',
      },
    ]
  }, [statsQuery.data, t])

  const backlogChartData = useMemo<BacklogBarDatum[]>(() => {
    const b = backlogQuery.data
    if (!b) return []
    return [
      {
        key: 'source_ready',
        label: t('dashboard.charts.buckets.sourceReady'),
        count: b.source_ready.count,
        oldestWaitMs: b.source_ready.oldest_wait_ms,
        color: '#0ea5e9',
      },
      {
        key: 'dispatch_pending',
        label: t('dashboard.charts.buckets.dispatchPending'),
        count: b.dispatch_pending.count,
        oldestWaitMs: b.dispatch_pending.oldest_wait_ms,
        color: '#f59e0b',
      },
      {
        key: 'processing_ready',
        label: t('dashboard.charts.buckets.processingReady'),
        count: b.processing_ready.count,
        oldestWaitMs: b.processing_ready.oldest_wait_ms,
        color: '#6366f1',
      },
    ]
  }, [backlogQuery.data, t])

  const columns = useMemo<ColumnDef<QueueStatsResponse>[]>(
    () => [
      {
        accessorKey: 'queue',
        header: () => t('dashboard.backlogTable.queue'),
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium">{row.original.queue}</span>
        ),
      },
      {
        accessorKey: 'ready_count',
        header: () => t('dashboard.backlogTable.ready'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.ready_count}</span>
        ),
      },
      {
        accessorKey: 'running_count',
        header: () => t('dashboard.backlogTable.running'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.running_count}</span>
        ),
      },
      {
        accessorKey: 'dlq_count',
        header: () => t('dashboard.backlogTable.dlq'),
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
        header: () => t('dashboard.backlogTable.workers'),
        cell: ({ row }) => (
          <span className="font-mono tabular-nums">{row.original.worker_count}</span>
        ),
      },
      {
        id: 'actions',
        header: () => t('dashboard.backlogTable.actions'),
        cell: ({ row }) => (
          <div className="flex items-center gap-2">
            <Button asChild variant="outline" size="sm" className="h-7 px-2 text-xs">
              <Link to="/tasks" search={{ queue: row.original.queue }}>
                <span>{t('dashboard.backlogTable.viewTasks')}</span>
                <ArrowRight className="h-3 w-3" />
              </Link>
            </Button>
            <Button asChild variant="outline" size="sm" className="h-7 px-2 text-xs">
              <Link to="/dlq" search={{ queue: row.original.queue }}>
                <span>{t('dashboard.backlogTable.viewDlq')}</span>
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
            <CardTitle>{t('dashboard.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('dashboard.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  const isFetchingAny =
    queuesQuery.isFetching ||
    statsQuery.isFetching ||
    backlogQuery.isFetching ||
    (admin && workersQuery.isFetching)

  const hasAnyError =
    queuesQuery.isError ||
    statsQuery.isError ||
    backlogQuery.isError ||
    (admin && workersQuery.isError)

  const handleRefresh = () => {
    void Promise.all([
      queuesQuery.refetch(),
      statsQuery.refetch(),
      backlogQuery.refetch(),
      admin ? workersQuery.refetch() : Promise.resolve(),
    ])
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('dashboard.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('dashboard.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Badge variant="secondary" className="gap-1.5 font-mono text-xs">
            <Clock className="h-3 w-3" />
            <span>
              {t('dashboard.autoRefreshLabel')}:{' '}
              {pollInterval > 0 ? `${pollInterval / 1000}s` : t('dashboard.autoRefreshOff')}
            </span>
          </Badge>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={handleRefresh}
            disabled={isFetchingAny}
          >
            <RefreshCw className={cn('h-4 w-4', isFetchingAny && 'animate-spin')} />
            <span>{t('dashboard.refresh')}</span>
          </Button>
        </div>
      </div>

      {hasAnyError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{t('dashboard.errorBanner')}</span>
          </div>
          <Button type="button" variant="outline" size="sm" onClick={handleRefresh}>
            {t('dashboard.retry')}
          </Button>
        </div>
      )}

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle className="text-sm font-medium text-muted-foreground">
              {t('dashboard.kpi.ready')}
            </CardTitle>
            <Inbox className="h-4 w-4 text-sky-500" />
          </CardHeader>
          <CardContent>
            {queuesQuery.isLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold tabular-nums">{totals.ready}</div>
            )}
            <p className="mt-1 text-xs text-muted-foreground">{t('dashboard.kpi.readyDesc')}</p>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle className="text-sm font-medium text-muted-foreground">
              {t('dashboard.kpi.running')}
            </CardTitle>
            <Activity className="h-4 w-4 text-indigo-500" />
          </CardHeader>
          <CardContent>
            {queuesQuery.isLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold tabular-nums">{totals.running}</div>
            )}
            <p className="mt-1 text-xs text-muted-foreground">{t('dashboard.kpi.runningDesc')}</p>
          </CardContent>
        </Card>

        <Card className={cn(totals.dlq > 0 && 'border-destructive/50')}>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle
              className={cn(
                'text-sm font-medium',
                totals.dlq > 0 ? 'text-destructive' : 'text-muted-foreground',
              )}
            >
              {t('dashboard.kpi.dlq')}
            </CardTitle>
            <Skull
              className={cn('h-4 w-4', totals.dlq > 0 ? 'text-destructive' : 'text-muted-foreground')}
            />
          </CardHeader>
          <CardContent>
            {queuesQuery.isLoading ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div
                className={cn(
                  'text-2xl font-bold tabular-nums',
                  totals.dlq > 0 && 'text-destructive',
                )}
              >
                {totals.dlq}
              </div>
            )}
            <p className="mt-1 text-xs text-muted-foreground">{t('dashboard.kpi.dlqDesc')}</p>
          </CardContent>
        </Card>

        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <div className="flex items-center gap-2">
              <CardTitle className="text-sm font-medium text-muted-foreground">
                {t('dashboard.kpi.onlineWorkers')}
              </CardTitle>
              {!admin && (
                <Badge variant="secondary" className="text-[10px]">
                  {t('dashboard.kpi.scopedWorkersBadge')}
                </Badge>
              )}
            </div>
            <Cpu className="h-4 w-4 text-emerald-500" />
          </CardHeader>
          <CardContent>
            {(admin ? workersQuery.isLoading : queuesQuery.isLoading) ? (
              <Skeleton className="h-8 w-20" />
            ) : (
              <div className="text-2xl font-bold tabular-nums">
                {admin ? (workersQuery.data?.online_count ?? 0) : totals.workers}
              </div>
            )}
            <p className="mt-1 text-xs text-muted-foreground">
              {admin
                ? t('dashboard.kpi.onlineWindowDesc', {
                    seconds: workersQuery.data?.online_window_seconds ?? 0,
                  })
                : t('dashboard.kpi.scopedWorkersDesc')}
            </p>
          </CardContent>
        </Card>
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle className="text-base">{t('dashboard.charts.deliveryStatsTitle')}</CardTitle>
            <CardDescription>{t('dashboard.charts.deliveryStatsSubtitle')}</CardDescription>
          </CardHeader>
          <CardContent>
            {statsQuery.isLoading ? (
              <Skeleton className="h-[280px] w-full" />
            ) : (
              <ResponsiveContainer width="100%" height={280}>
                <BarChart data={deliveryStatsData} margin={{ top: 8, right: 12, left: 0, bottom: 24 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" vertical={false} />
                  <XAxis
                    dataKey="label"
                    tick={{ fill: 'var(--muted-foreground)', fontSize: 11 }}
                    axisLine={{ stroke: 'var(--border)' }}
                    tickLine={false}
                    interval={0}
                    angle={-20}
                    textAnchor="end"
                    height={52}
                  />
                  <YAxis
                    tick={{ fill: 'var(--muted-foreground)', fontSize: 12 }}
                    axisLine={false}
                    tickLine={false}
                    allowDecimals={false}
                  />
                  <Tooltip
                    cursor={{ fill: 'var(--muted)', fillOpacity: 0.4 }}
                    contentStyle={{
                      backgroundColor: 'var(--popover)',
                      borderColor: 'var(--border)',
                      color: 'var(--popover-foreground)',
                      borderRadius: 'var(--radius-md)',
                      fontSize: '12px',
                    }}
                    labelStyle={{ color: 'var(--foreground)', fontWeight: 600 }}
                    itemStyle={{ color: 'var(--popover-foreground)' }}
                    formatter={(value) => [value, t('dashboard.charts.count')]}
                  />
                  <Bar dataKey="count" radius={[4, 4, 0, 0]} maxBarSize={36}>
                    {deliveryStatsData.map((entry) => (
                      <Cell key={entry.key} fill={entry.color} />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle className="text-base">{t('dashboard.charts.deliveryBacklogTitle')}</CardTitle>
            <CardDescription>{t('dashboard.charts.deliveryBacklogSubtitle')}</CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            {backlogQuery.isLoading ? (
              <Skeleton className="h-[230px] w-full" />
            ) : (
              <>
                <ResponsiveContainer width="100%" height={220}>
                  <BarChart
                    data={backlogChartData}
                    margin={{ top: 8, right: 12, left: 0, bottom: 8 }}
                  >
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border)" vertical={false} />
                    <XAxis
                      dataKey="label"
                      tick={{ fill: 'var(--muted-foreground)', fontSize: 12 }}
                      axisLine={{ stroke: 'var(--border)' }}
                      tickLine={false}
                    />
                    <YAxis
                      tick={{ fill: 'var(--muted-foreground)', fontSize: 12 }}
                      axisLine={false}
                      tickLine={false}
                      allowDecimals={false}
                    />
                    <Tooltip
                      cursor={{ fill: 'var(--muted)', fillOpacity: 0.4 }}
                      content={
                        <BacklogTooltipContent
                          countLabel={t('dashboard.charts.count')}
                          waitLabel={t('dashboard.charts.oldestWait')}
                        />
                      }
                    />
                    <Bar dataKey="count" radius={[4, 4, 0, 0]} maxBarSize={56}>
                      {backlogChartData.map((entry) => (
                        <Cell key={entry.key} fill={entry.color} />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>

                <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                  {backlogChartData.map((item) => (
                    <div
                      key={item.key}
                      className="flex flex-col rounded-md border bg-muted/30 px-3 py-2 text-xs"
                    >
                      <span className="text-muted-foreground">{item.label}</span>
                      <div className="mt-1 flex items-baseline justify-between gap-2">
                        <span className="font-mono text-sm font-semibold tabular-nums">
                          {item.count}
                        </span>
                        <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                          {t('dashboard.charts.oldestWait')}: {formatWaitDuration(item.oldestWaitMs)}
                        </span>
                      </div>
                    </div>
                  ))}
                </div>
              </>
            )}
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <CardTitle className="text-base">{t('dashboard.backlogTable.title')}</CardTitle>
          <CardDescription>{t('dashboard.backlogTable.subtitle')}</CardDescription>
        </CardHeader>
        <CardContent>
          <DataTable
            columns={columns}
            data={rankedQueues}
            isLoading={queuesQuery.isLoading}
            emptyText={t('dashboard.backlogTable.empty')}
            getRowId={(row) => row.queue}
          />
        </CardContent>
      </Card>
    </div>
  )
}
