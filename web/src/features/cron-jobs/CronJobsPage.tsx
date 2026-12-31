import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import { AlertTriangle, Pencil, Play, Plus, RefreshCw, ShieldAlert, Trash2 } from 'lucide-react'
import { type FormEvent, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type CronJobResponse,
  deleteCronJob,
  listCronJobs,
  triggerCronJob,
  updateCronJob,
} from '@/api/cron-jobs'
import { DataTable } from '@/components/common/DataTable'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Switch } from '@/components/ui/switch'
import { hasPermission } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import { CronJobDrawer } from './CronJobDrawer'
import { describeCronSafe, extractApiDetail } from './cronUtils'

type EnabledFilterValue = '__all__' | 'true' | 'false'

export function CronJobsPage() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const locale = useUiStore((s) => s.locale)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const canRead = hasPermission(identity, 'cron_read')
  const canManage = hasPermission(identity, 'cron_manage')
  const canTrigger = canManage && hasPermission(identity, 'submit')
  const canReadTasks = hasPermission(identity, 'task_read')

  const [queueInput, setQueueInput] = useState('')
  const [appliedQueue, setAppliedQueue] = useState('')
  const [enabledFilter, setEnabledFilter] = useState<EnabledFilterValue>('__all__')

  const [drawerOpen, setDrawerOpen] = useState(false)
  const [editingJob, setEditingJob] = useState<CronJobResponse | null>(null)
  const [triggerTarget, setTriggerTarget] = useState<CronJobResponse | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<CronJobResponse | null>(null)
  const [togglingId, setTogglingId] = useState<number | null>(null)

  const queryParams = useMemo(() => {
    const params: { queue?: string; enabled?: boolean; limit: number } = { limit: 200 }
    if (appliedQueue.trim()) params.queue = appliedQueue.trim()
    if (enabledFilter === 'true') params.enabled = true
    if (enabledFilter === 'false') params.enabled = false
    return params
  }, [appliedQueue, enabledFilter])

  const cronQuery = useQuery({
    queryKey: ['cron-jobs', queryParams],
    queryFn: () => listCronJobs(queryParams),
    enabled: canRead,
    refetchInterval: pollInterval > 0 ? pollInterval : false,
  })

  const toggleMutation = useMutation({
    mutationFn: ({ job, nextEnabled }: { job: CronJobResponse; nextEnabled: boolean }) =>
      updateCronJob(job.id, { enabled: nextEnabled }),
    onMutate: ({ job }) => {
      setTogglingId(job.id)
    },
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: ['cron-jobs'] })
      toast.success(
        updated.enabled
          ? t('cronJobs.toast.toggledOn', { name: updated.name })
          : t('cronJobs.toast.toggledOff', { name: updated.name }),
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
    onSettled: () => {
      setTogglingId(null)
    },
  })

  const deleteMutation = useMutation({
    mutationFn: (job: CronJobResponse) => deleteCronJob(job.id),
    onSuccess: (_data, job) => {
      void queryClient.invalidateQueries({ queryKey: ['cron-jobs'] })
      toast.success(t('cronJobs.toast.deleted', { name: job.name }))
      setDeleteTarget(null)
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const triggerMutation = useMutation({
    mutationFn: (job: CronJobResponse) => triggerCronJob(job.id),
    onSuccess: (data, job) => {
      setTriggerTarget(null)
      toast.success(
        t('cronJobs.toast.triggered', { name: job.name, taskId: data.task_id }),
        canReadTasks
          ? {
              action: {
                label: t('cronJobs.toast.viewTask'),
                onClick: () =>
                  void navigate({ to: '/tasks', search: { task_id: data.task_id } }),
              },
            }
          : undefined,
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleFilterSubmit = (e: FormEvent) => {
    e.preventDefault()
    setAppliedQueue(queueInput)
  }

  const handleResetFilters = () => {
    setQueueInput('')
    setAppliedQueue('')
    setEnabledFilter('__all__')
  }

  const handleOpenCreate = () => {
    setEditingJob(null)
    setDrawerOpen(true)
  }

  const handleOpenEdit = (job: CronJobResponse) => {
    setEditingJob(job)
    setDrawerOpen(true)
  }

  const columns = useMemo<ColumnDef<CronJobResponse>[]>(
    () => [
      {
        accessorKey: 'name',
        header: t('cronJobs.columns.name'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs font-medium"
            title={row.original.name}
          >
            {row.original.name}
          </span>
        ),
      },
      {
        accessorKey: 'owner_service',
        header: t('cronJobs.columns.ownerService'),
        cell: ({ row }) => (
          <span
            className="text-xs text-muted-foreground"
            title={row.original.owner_service ?? undefined}
          >
            {row.original.owner_service ?? '-'}
          </span>
        ),
      },
      {
        accessorKey: 'business_id',
        header: t('cronJobs.columns.businessId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs"
            title={row.original.business_id || undefined}
          >
            {row.original.business_id || '-'}
          </span>
        ),
      },
      {
        accessorKey: 'queue',
        header: t('cronJobs.columns.queue'),
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs" title={row.original.queue}>
            {row.original.queue}
          </Badge>
        ),
      },
      {
        accessorKey: 'priority',
        header: t('cronJobs.columns.priority'),
        cell: ({ row }) => <span className="tabular-nums text-xs">{row.original.priority}</span>,
      },
      {
        accessorKey: 'cron_expr',
        header: t('cronJobs.columns.cronExpr'),
        cell: ({ row }) => {
          const desc = describeCronSafe(row.original.cron_expr, locale)
          return (
            <div className="flex items-center gap-2">
              <span className="font-mono text-xs font-medium">{row.original.cron_expr}</span>
              {desc && (
                <span className="max-w-sm truncate text-[11px] text-muted-foreground" title={desc}>
                  {desc}
                </span>
              )}
            </div>
          )
        },
      },
      {
        accessorKey: 'next_run_at',
        header: t('cronJobs.columns.nextRunAt'),
        cell: ({ row }) => <TimeDisplay value={row.original.next_run_at} className="text-xs" />,
      },
      {
        accessorKey: 'enabled',
        header: t('cronJobs.columns.enabled'),
        cell: ({ row }) => {
          const job = row.original
          const isRowBusy = togglingId === job.id
          return (
            <div className="flex items-center gap-2" onClick={(e) => e.stopPropagation()}>
              <Switch
                checked={job.enabled}
                disabled={!canManage || isRowBusy}
                aria-label={job.name}
                onCheckedChange={(checked) =>
                  toggleMutation.mutate({ job, nextEnabled: checked })
                }
              />
              <Badge variant={job.enabled ? 'default' : 'secondary'} className="text-[11px]">
                {job.enabled ? t('common.enabled') : t('common.disabled')}
              </Badge>
            </div>
          )
        },
      },
      ...(canManage
        ? [
            {
              id: 'actions',
              header: t('common.actions'),
              cell: ({ row }: { row: { original: CronJobResponse } }) => (
                <div className="flex items-center gap-1">
                  {canTrigger && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      onClick={() => setTriggerTarget(row.original)}
                    >
                      <Play className="h-3.5 w-3.5" />
                      <span>{t('cronJobs.triggerAction')}</span>
                    </Button>
                  )}
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    onClick={() => handleOpenEdit(row.original)}
                  >
                    <Pencil className="h-3.5 w-3.5" />
                    <span>{t('cronJobs.editAction')}</span>
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="text-destructive hover:text-destructive"
                    onClick={() => setDeleteTarget(row.original)}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                    <span>{t('common.delete')}</span>
                  </Button>
                </div>
              ),
            } satisfies ColumnDef<CronJobResponse>,
          ]
        : []),
    ],
    [t, locale, canManage, canTrigger, togglingId, toggleMutation],
  )

  if (!canRead) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('cronJobs.permissionDeniedTitle')}</CardTitle>
          </div>
          <CardDescription>{t('cronJobs.permissionDeniedDesc')}</CardDescription>
        </CardHeader>
        <CardContent>
          <div className="text-sm text-muted-foreground">
            {t('placeholder.requiredPermission')}:{' '}
            <code className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
              cron_read
            </code>
          </div>
        </CardContent>
      </Card>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('cronJobs.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('cronJobs.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void cronQuery.refetch()}
            disabled={cronQuery.isFetching}
          >
            <RefreshCw className={`h-4 w-4 ${cronQuery.isFetching ? 'animate-spin' : ''}`} />
            <span>{t('common.refresh')}</span>
          </Button>
          {canManage && (
            <Button type="button" size="sm" onClick={handleOpenCreate}>
              <Plus className="h-4 w-4" />
              <span>{t('cronJobs.create')}</span>
            </Button>
          )}
        </div>
      </div>

      <form
        onSubmit={handleFilterSubmit}
        className="flex flex-wrap items-center gap-2 rounded-lg border bg-card p-3"
      >
        <Input
          value={queueInput}
          onChange={(e) => setQueueInput(e.target.value)}
          placeholder={t('cronJobs.filters.queuePlaceholder')}
          className="h-9 w-56"
        />

        <Select
          value={enabledFilter}
          onValueChange={(value) => setEnabledFilter(value as EnabledFilterValue)}
        >
          <SelectTrigger className="h-9 w-36" aria-label={t('cronJobs.filters.statusLabel')}>
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="__all__">{t('common.all')}</SelectItem>
            <SelectItem value="true">{t('common.enabled')}</SelectItem>
            <SelectItem value="false">{t('common.disabled')}</SelectItem>
          </SelectContent>
        </Select>

        <Button type="submit" variant="secondary" size="sm">
          {t('cronJobs.filters.search')}
        </Button>
        {(appliedQueue || enabledFilter !== '__all__') && (
          <Button type="button" variant="ghost" size="sm" onClick={handleResetFilters}>
            {t('cronJobs.filters.reset')}
          </Button>
        )}
      </form>

      {cronQuery.isError && (
        <div
          role="alert"
          className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive"
        >
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{extractApiDetail(cronQuery.error, t('cronJobs.errorBanner'))}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void cronQuery.refetch()}
          >
            {t('cronJobs.retry')}
          </Button>
        </div>
      )}

      <DataTable
        columns={columns}
        data={cronQuery.data ?? []}
        isLoading={cronQuery.isLoading}
        getRowId={(row) => String(row.id)}
      />

      <CronJobDrawer open={drawerOpen} onOpenChange={setDrawerOpen} editingJob={editingJob} />

      <Dialog
        open={triggerTarget !== null}
        onOpenChange={(open) => {
          if (!open && !triggerMutation.isPending) setTriggerTarget(null)
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('cronJobs.triggerDialog.title')}</DialogTitle>
            <DialogDescription>{t('cronJobs.triggerDialog.description')}</DialogDescription>
          </DialogHeader>
          {triggerTarget && (
            <div className="space-y-3 text-sm">
              <div className="grid grid-cols-[auto_1fr] items-center gap-x-3 gap-y-2">
                <span className="text-muted-foreground">{t('cronJobs.triggerDialog.jobName')}</span>
                <span className="font-mono text-xs font-medium break-all">
                  {triggerTarget.name}
                </span>
                <span className="text-muted-foreground">{t('cronJobs.triggerDialog.queue')}</span>
                <div>
                  <Badge variant="outline" className="font-mono text-xs">
                    {triggerTarget.queue}
                  </Badge>
                </div>
              </div>
              <div className="space-y-1.5">
                <div className="text-muted-foreground">{t('cronJobs.triggerDialog.payload')}</div>
                <pre className="max-h-60 overflow-auto rounded-md border bg-muted/50 p-3 font-mono text-xs">
                  {JSON.stringify(triggerTarget.payload ?? {}, null, 2)}
                </pre>
              </div>
            </div>
          )}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setTriggerTarget(null)}
              disabled={triggerMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              disabled={triggerMutation.isPending || !triggerTarget}
              onClick={() => triggerTarget && triggerMutation.mutate(triggerTarget)}
            >
              {triggerMutation.isPending ? t('common.loading') : t('cronJobs.triggerDialog.confirm')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={deleteTarget !== null} onOpenChange={(open) => !open && setDeleteTarget(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('cronJobs.deleteDialog.title')}</DialogTitle>
            <DialogDescription>
              {t('cronJobs.deleteDialog.description', { name: deleteTarget?.name ?? '' })}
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
              onClick={() => deleteTarget && deleteMutation.mutate(deleteTarget)}
            >
              {deleteMutation.isPending ? t('common.loading') : t('common.delete')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
