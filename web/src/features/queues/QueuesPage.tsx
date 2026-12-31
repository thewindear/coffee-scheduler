import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useSearch } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import {
  AlertTriangle,
  ArrowRight,
  Eraser,
  Pause,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Search,
  ShieldAlert,
  Trash2,
  X,
} from 'lucide-react'
import { useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type AdminQueueResponse,
  type QueueStatsResponse,
  type QueueType,
  deleteQueue,
  fetchQueues,
  listAdminQueues,
  purgeQueue,
  updateQueue,
} from '@/api/queues'
import { DataTable } from '@/components/common/DataTable'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { hasPermission, isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import type { QueuesSearch } from '@/routes/router'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import { QueueFormDialog, type QueueFormMode } from './QueueFormDialog'

type AdminStatusFilter = 'all' | 'registered' | 'unmanaged' | 'paused'
type QueueTypeFilter = 'all' | QueueType

export function QueuesPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const admin = isAdmin(identity)
  const canMonitor = hasPermission(identity, 'monitor')
  const refetchInterval = pollInterval > 0 ? pollInterval : false
  const search = useSearch({ strict: false }) as QueuesSearch

  const [searchText, setSearchText] = useState(search.search ?? '')
  const [statusFilter, setStatusFilter] = useState<AdminStatusFilter>('all')
  const [queueTypeFilter, setQueueTypeFilter] = useState<QueueTypeFilter>(
    search.search ? 'all' : 'task',
  )

  useEffect(() => {
    setSearchText(search.search ?? '')
    if (search.search) {
      setQueueTypeFilter('all')
    }
  }, [search.search])
  const [formOpen, setFormOpen] = useState(false)
  const [formMode, setFormMode] = useState<QueueFormMode>('create')
  const [editingQueue, setEditingQueue] = useState<AdminQueueResponse | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<AdminQueueResponse | null>(null)
  const [purgeTarget, setPurgeTarget] = useState<AdminQueueResponse | null>(null)
  const [purgeConfirmInput, setPurgeConfirmInput] = useState('')

  const adminQueuesQuery = useQuery({
    queryKey: ['admin-queues'],
    queryFn: () => listAdminQueues(),
    enabled: admin,
    refetchInterval,
  })

  const monitorQueuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: () => fetchQueues(),
    enabled: !admin && canMonitor,
    refetchInterval,
  })

  const togglePauseMutation = useMutation({
    mutationFn: ({ queue, paused }: { queue: string; paused: boolean }) =>
      updateQueue(queue, { paused }),
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      toast.success(
        updated.paused
          ? t('queues.toast.paused', { queue: updated.queue })
          : t('queues.toast.resumed', { queue: updated.queue }),
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const deleteMutation = useMutation({
    mutationFn: (queue: string) => deleteQueue(queue),
    onSuccess: (_, queue) => {
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      setDeleteTarget(null)
      toast.success(t('queues.toast.deleted', { queue }))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const purgeMutation = useMutation({
    mutationFn: (queue: string) => purgeQueue(queue),
    onSuccess: (data) => {
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      setPurgeTarget(null)
      setPurgeConfirmInput('')
      toast.success(
        t('queues.toast.purged', {
          queue: data.queue,
          deleted: data.deleted_count,
          skipped: data.skipped_running_count,
        }),
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const filteredAdminQueues = useMemo(() => {
    const query = searchText.trim().toLowerCase()
    const list = adminQueuesQuery.data ?? []
    return list.filter((item) => {
      if (query && !item.queue.toLowerCase().includes(query)) return false
      if (queueTypeFilter !== 'all' && item.queue_type !== queueTypeFilter) return false
      if (statusFilter === 'registered' && !item.registered) return false
      if (statusFilter === 'unmanaged' && item.registered) return false
      if (statusFilter === 'paused' && !item.paused) return false
      return true
    })
  }, [adminQueuesQuery.data, searchText, queueTypeFilter, statusFilter])

  const filteredMonitorQueues = useMemo(() => {
    const query = searchText.trim().toLowerCase()
    const list = monitorQueuesQuery.data ?? []
    return list.filter((item) => {
      if (query && !item.queue.toLowerCase().includes(query)) return false
      if (queueTypeFilter !== 'all' && item.queue_type !== queueTypeFilter) return false
      return true
    })
  }, [monitorQueuesQuery.data, searchText, queueTypeFilter])

  const renderQueueTypeBadge = (queueType: QueueType) => {
    if (queueType === 'event') {
      return (
        <Badge
          variant="secondary"
          className="border-indigo-200 bg-indigo-50 text-indigo-700 dark:border-indigo-800 dark:bg-indigo-950/60 dark:text-indigo-300"
        >
          {t('queues.badges.eventQueue')}
        </Badge>
      )
    }
    if (queueType === 'cron') {
      return (
        <Badge
          variant="secondary"
          className="border-amber-200 bg-amber-50 text-amber-700 dark:border-amber-800 dark:bg-amber-950/60 dark:text-amber-300"
        >
          {t('queues.badges.cronQueue')}
        </Badge>
      )
    }
    return <Badge variant="outline">{t('queues.badges.taskQueue')}</Badge>
  }

  const adminColumns = useMemo<ColumnDef<AdminQueueResponse>[]>(
    () => [
      {
        accessorKey: 'queue',
        header: () => t('queues.columns.queue'),
        cell: ({ row }) => (
          <div>
            <div className="font-mono text-xs font-medium" title={row.original.queue}>
              {row.original.queue}
            </div>
            {row.original.description && (
              <div
                className="max-w-md truncate text-[11px] text-muted-foreground"
                title={row.original.description}
              >
                {row.original.description}
              </div>
            )}
          </div>
        ),
      },
      {
        accessorKey: 'queue_type',
        header: () => t('queues.columns.type'),
        cell: ({ row }) => renderQueueTypeBadge(row.original.queue_type),
      },
      {
        id: 'status',
        header: () => t('queues.columns.status'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            {row.original.registered ? (
              <Badge variant="secondary">{t('queues.badges.registered')}</Badge>
            ) : (
              <Badge variant="outline">{t('queues.badges.unmanaged')}</Badge>
            )}
            {row.original.paused && (
              <Badge variant="destructive">{t('queues.badges.paused')}</Badge>
            )}
          </div>
        ),
      },
      {
        accessorKey: 'business_id',
        header: () => t('queues.columns.businessId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs text-muted-foreground"
            title={row.original.business_id || t('auth.globalScope')}
          >
            {row.original.business_id || t('auth.globalScope')}
          </span>
        ),
      },
      {
        accessorKey: 'default_event_type',
        header: () => t('queues.columns.defaultEvent'),
        cell: ({ row }) => {
          const evt = row.original.default_event_type
          if (!evt) {
            return <span className="text-xs text-muted-foreground">-</span>
          }
          const modes = row.original.default_event_delivery_modes ?? []
          const missingServices = row.original.missing_event_emit_services ?? []
          return (
            <div className="space-y-1">
              <div className="flex items-center gap-1.5">
                <span className="font-mono text-xs font-medium" title={evt}>
                  {evt}
                </span>
                {modes.includes('kafka') && (
                  <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                    {t('queues.form.deliveryModeKafka')}
                  </Badge>
                )}
                {modes.includes('queue') && (
                  <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                    {t('queues.form.deliveryModeQueue')}
                  </Badge>
                )}
                {modes.includes('webhook') && (
                  <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                    {t('queues.form.deliveryModeWebhook')}
                  </Badge>
                )}
                <Link
                  to="/admin/subscriptions"
                  search={{
                    business_id: row.original.business_id || undefined,
                    event_type: evt,
                  }}
                  className="text-[11px] text-primary hover:underline"
                >
                  {t('queues.form.manageSubscriptions')}
                </Link>
              </div>
              {missingServices.length > 0 && (
                <div
                  className="flex items-center gap-1.5 text-[11px] text-amber-600 dark:text-amber-400"
                  title={t('queues.form.missingEmitPermWarning', {
                    services: missingServices.join(', '),
                  })}
                >
                  <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
                  <span>
                    {t('queues.badges.missingEmitPerm', { count: missingServices.length })}
                  </span>
                  <Link
                    to="/admin/services"
                    className="font-medium underline underline-offset-2 hover:text-amber-700 dark:hover:text-amber-300"
                  >
                    {t('queues.actions.grantPermissions')}
                  </Link>
                </div>
              )}
            </div>
          )
        },
      },
      {
        id: 'defaults',
        header: () => t('queues.columns.defaults'),
        cell: ({ row }) => {
          const retries = row.original.default_max_retries
          const lease = row.original.default_lease_seconds
          if (retries === null && lease === null) {
            return <span className="text-xs text-muted-foreground">-</span>
          }
          return (
            <span className="font-mono text-xs text-muted-foreground">
              {retries ?? '-'} / {lease !== null ? `${lease}s` : '-'}
            </span>
          )
        },
      },
      {
        id: 'retention',
        header: () => t('queues.columns.retention'),
        cell: ({ row }) => {
          const sec = row.original.effective_task_retention_seconds
          const action = row.original.effective_task_retention_action
          const isInheritedDuration = row.original.task_retention_seconds === null
          const isInheritedAction = row.original.task_retention_action === null
          const isInherited = isInheritedDuration && isInheritedAction

          let durationLabel: string
          if (sec === 0) {
            durationLabel = t('queues.retention.never')
          } else if (sec % 86400 === 0) {
            durationLabel = t('queues.retention.days', { count: sec / 86400 })
          } else if (sec % 3600 === 0) {
            durationLabel = t('queues.retention.hours', { count: sec / 3600 })
          } else {
            durationLabel = t('queues.retention.seconds', { count: sec })
          }

          return (
            <div className="flex flex-col gap-1">
              <div className="flex items-center gap-1.5">
                <span className="font-mono text-xs whitespace-nowrap">{durationLabel}</span>
                {sec > 0 && (
                  <Badge
                    variant="outline"
                    className={cn(
                      'px-1.5 py-0 font-mono text-[10px]',
                      action === 'delete'
                        ? 'border-amber-500/40 text-amber-600 dark:text-amber-400'
                        : 'text-muted-foreground',
                    )}
                  >
                    {action === 'delete'
                      ? t('queues.retention.actionDelete')
                      : t('queues.retention.actionExpire')}
                  </Badge>
                )}
              </div>
              {isInherited && (
                <span className="text-[10px] text-muted-foreground">
                  {t('queues.retention.inherited')}
                </span>
              )}
            </div>
          )
        },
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
        cell: ({ row }) => {
          const item = row.original
          return (
            <div className="flex items-center gap-1.5">
              {item.registered ? (
                <>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs"
                    disabled={togglePauseMutation.isPending}
                    onClick={() =>
                      togglePauseMutation.mutate({ queue: item.queue, paused: !item.paused })
                    }
                    title={item.paused ? t('queues.actions.resume') : t('queues.actions.pause')}
                  >
                    {item.paused ? (
                      <Play className="h-3 w-3" />
                    ) : (
                      <Pause className="h-3 w-3" />
                    )}
                    <span>{item.paused ? t('queues.actions.resume') : t('queues.actions.pause')}</span>
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs"
                    onClick={() => {
                      setFormMode('edit')
                      setEditingQueue(item)
                      setFormOpen(true)
                    }}
                  >
                    <Pencil className="h-3 w-3" />
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs text-destructive hover:text-destructive"
                    onClick={() => setDeleteTarget(item)}
                  >
                    <Trash2 className="h-3 w-3" />
                  </Button>
                </>
              ) : (
                <Button
                  type="button"
                  variant="secondary"
                  size="sm"
                  className="h-7 px-2.5 text-xs"
                  onClick={() => {
                    setFormMode('register')
                    setEditingQueue(item)
                    setFormOpen(true)
                  }}
                >
                  <Plus className="h-3 w-3" />
                  <span>{t('queues.actions.register')}</span>
                </Button>
              )}
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 px-2 text-xs text-destructive hover:text-destructive"
                onClick={() => {
                  setPurgeConfirmInput('')
                  setPurgeTarget(item)
                }}
              >
                <Eraser className="h-3 w-3" />
                <span>{t('queues.actions.purge')}</span>
              </Button>
              <Button asChild variant="outline" size="sm" className="h-7 px-2 text-xs">
                <Link to="/tasks" search={{ queue: item.queue }}>
                  <span>{t('queues.viewTasks')}</span>
                  <ArrowRight className="h-3 w-3" />
                </Link>
              </Button>
              <Button asChild variant="outline" size="sm" className="h-7 px-2 text-xs">
                <Link to="/dlq" search={{ queue: item.queue }}>
                  <span>{t('queues.viewDlq')}</span>
                  <ArrowRight className="h-3 w-3" />
                </Link>
              </Button>
            </div>
          )
        },
      },
    ],
    [t, togglePauseMutation],
  )

  const monitorColumns = useMemo<ColumnDef<QueueStatsResponse>[]>(
    () => [
      {
        accessorKey: 'queue',
        header: () => t('queues.columns.queue'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs font-medium"
            title={row.original.queue}
          >
            {row.original.queue}
          </span>
        ),
      },
      {
        accessorKey: 'queue_type',
        header: () => t('queues.columns.type'),
        cell: ({ row }) => renderQueueTypeBadge(row.original.queue_type),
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

  const activeQuery = admin ? adminQueuesQuery : monitorQueuesQuery
  const totalCount = admin ? filteredAdminQueues.length : filteredMonitorQueues.length

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('queues.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('queues.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Badge variant="secondary" className="font-mono text-xs">
            {t('queues.totalCount', { count: totalCount })}
          </Badge>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void activeQuery.refetch()}
            disabled={activeQuery.isFetching}
          >
            <RefreshCw className={cn('h-4 w-4', activeQuery.isFetching && 'animate-spin')} />
            <span>{t('queues.refresh')}</span>
          </Button>
          {admin && (
            <Button
              type="button"
              size="sm"
              onClick={() => {
                setFormMode('create')
                setEditingQueue(null)
                setFormOpen(true)
              }}
            >
              <Plus className="h-4 w-4" />
              <span>{t('queues.createButton')}</span>
            </Button>
          )}
        </div>
      </div>

      {activeQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{t('queues.errorBanner')}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void activeQuery.refetch()}
          >
            {t('queues.retry')}
          </Button>
        </div>
      )}

      <div className="flex flex-wrap items-center gap-2">
        <div className="relative w-full max-w-sm">
          <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-muted-foreground" />
          <Input
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
            placeholder={t('queues.searchPlaceholder')}
            className="pl-9 font-mono text-sm"
          />
        </div>
        <Select
          value={queueTypeFilter}
          onValueChange={(value) => setQueueTypeFilter(value as QueueTypeFilter)}
        >
          <SelectTrigger className="w-36 text-sm">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('queues.filters.allTypes')}</SelectItem>
            <SelectItem value="task">{t('queues.filters.taskQueue')}</SelectItem>
            <SelectItem value="cron">{t('queues.filters.cronQueue')}</SelectItem>
            <SelectItem value="event">{t('queues.filters.eventQueue')}</SelectItem>
          </SelectContent>
        </Select>
        {admin && (
          <Select
            value={statusFilter}
            onValueChange={(value) => setStatusFilter(value as AdminStatusFilter)}
          >
            <SelectTrigger className="w-40 text-sm">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">{t('queues.filters.all')}</SelectItem>
              <SelectItem value="registered">{t('queues.filters.registered')}</SelectItem>
              <SelectItem value="unmanaged">{t('queues.filters.unmanaged')}</SelectItem>
              <SelectItem value="paused">{t('queues.filters.paused')}</SelectItem>
            </SelectContent>
          </Select>
        )}
        {(searchText || queueTypeFilter !== 'task' || (admin && statusFilter !== 'all')) && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() => {
              setSearchText('')
              setQueueTypeFilter('task')
              setStatusFilter('all')
            }}
          >
            <X className="h-4 w-4" />
            <span>{t('queues.clearSearch')}</span>
          </Button>
        )}
      </div>

      {admin ? (
        <DataTable
          columns={adminColumns}
          data={filteredAdminQueues}
          isLoading={adminQueuesQuery.isLoading}
          emptyText={t('queues.empty')}
          getRowId={(row) => row.queue}
        />
      ) : (
        <DataTable
          columns={monitorColumns}
          data={filteredMonitorQueues}
          isLoading={monitorQueuesQuery.isLoading}
          emptyText={t('queues.empty')}
          getRowId={(row) => row.queue}
        />
      )}

      {admin && (
        <>
          <QueueFormDialog
            open={formOpen}
            onOpenChange={setFormOpen}
            mode={formMode}
            initialQueue={editingQueue}
          />

          <Dialog
            open={Boolean(deleteTarget)}
            onOpenChange={(open) => !open && setDeleteTarget(null)}
          >
            <DialogContent className="sm:max-w-md">
              <DialogHeader>
                <DialogTitle>{t('queues.deleteDialog.title')}</DialogTitle>
                <DialogDescription>
                  {t('queues.deleteDialog.description', { queue: deleteTarget?.queue ?? '' })}
                </DialogDescription>
              </DialogHeader>
              <DialogFooter>
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => setDeleteTarget(null)}
                  disabled={deleteMutation.isPending}
                >
                  {t('common.cancel')}
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  disabled={deleteMutation.isPending || !deleteTarget}
                  onClick={() => deleteTarget && deleteMutation.mutate(deleteTarget.queue)}
                >
                  {t('common.delete')}
                </Button>
              </DialogFooter>
            </DialogContent>
          </Dialog>

          <Dialog
            open={Boolean(purgeTarget)}
            onOpenChange={(open) => {
              if (!open && !purgeMutation.isPending) {
                setPurgeTarget(null)
                setPurgeConfirmInput('')
              }
            }}
          >
            <DialogContent className="sm:max-w-md">
              <DialogHeader>
                <DialogTitle className="flex items-center gap-2 text-destructive">
                  <AlertTriangle className="h-5 w-5 shrink-0" />
                  <span>{t('queues.purgeDialog.title')}</span>
                </DialogTitle>
                <DialogDescription>
                  {t('queues.purgeDialog.description', { queue: purgeTarget?.queue ?? '' })}
                </DialogDescription>
              </DialogHeader>
              <div className="space-y-2">
                <Label htmlFor="purge-confirm-queue" className="text-xs">
                  {t('queues.purgeDialog.inputLabel', { queue: purgeTarget?.queue ?? '' })}
                </Label>
                <Input
                  id="purge-confirm-queue"
                  value={purgeConfirmInput}
                  onChange={(e) => setPurgeConfirmInput(e.target.value)}
                  placeholder={t('queues.purgeDialog.inputPlaceholder', {
                    queue: purgeTarget?.queue ?? '',
                  })}
                  autoComplete="off"
                  className="font-mono text-sm"
                  disabled={purgeMutation.isPending}
                />
              </div>
              <DialogFooter>
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => {
                    setPurgeTarget(null)
                    setPurgeConfirmInput('')
                  }}
                  disabled={purgeMutation.isPending}
                >
                  {t('common.cancel')}
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  disabled={
                    purgeMutation.isPending ||
                    !purgeTarget ||
                    purgeConfirmInput !== purgeTarget.queue
                  }
                  onClick={() => purgeTarget && purgeMutation.mutate(purgeTarget.queue)}
                >
                  {purgeMutation.isPending
                    ? t('queues.purgeDialog.purging')
                    : t('queues.purgeDialog.confirm')}
                </Button>
              </DialogFooter>
            </DialogContent>
          </Dialog>
        </>
      )}
    </div>
  )
}
