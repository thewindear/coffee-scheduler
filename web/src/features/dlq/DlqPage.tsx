import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate, useSearch } from '@tanstack/react-router'
import type { ColumnDef, RowSelectionState } from '@tanstack/react-table'
import {
  AlertTriangle,
  Check,
  Copy,
  RefreshCw,
  RotateCcw,
  Search,
  ShieldAlert,
  Trash2,
} from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type DlqBatchDeleteRequest,
  type DlqBatchRetryRequest,
  deleteDlqTasks,
  fetchDlqTasks,
  retryAllDlqTasks,
  retryDlqTasks,
} from '@/api/dlq'
import { fetchQueues } from '@/api/queues'
import { getDlqAutoRetrySettings } from '@/api/settings'
import type { TaskDetailResponse } from '@/api/tasks'
import { DataTable } from '@/components/common/DataTable'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Checkbox } from '@/components/ui/checkbox'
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
import { TaskDetailDrawer } from '@/features/tasks/TaskDetailDrawer'
import {
  extractApiDetail,
  getGrantQueues,
  hasWildcardQueueGrant,
  readStringField,
} from '@/features/tasks/taskUtils'
import { hasPermission, isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import type { DlqSearch } from '@/routes/router'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'

type ConfirmMode = 'retrySelected' | 'retryTopN' | 'retryAll' | 'deleteSelected' | 'clearQueue' | null
const DLQ_CLEAR_BATCH_LIMIT = 500

interface QueueTabItem {
  queue: string
  dlqCount: number | null
}

export function DlqPage() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const search = useSearch({ strict: false }) as DlqSearch

  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const canRead = hasPermission(identity, 'dlq_read')
  const canRetry = hasPermission(identity, 'dlq_retry')
  const canDelete = hasPermission(identity, 'dlq_delete')
  const canSelectRows = canRetry || canDelete
  const canMonitor = hasPermission(identity, 'monitor')
  const admin = isAdmin(identity)
  const hasWildcardDlqRead = hasWildcardQueueGrant(identity, 'dlq_read')
  const refetchInterval = pollInterval > 0 ? pollInterval : false

  const dlqAutoRetryQuery = useQuery({
    queryKey: ['admin-settings', 'dlq-auto-retry'],
    queryFn: getDlqAutoRetrySettings,
    enabled: canRead && admin,
    retry: false,
  })
  const maxDlqRetries = admin ? (dlqAutoRetryQuery.data?.max_dlq_retries ?? null) : null

  const [manualQueueInput, setManualQueueInput] = useState(search.queue ?? '')
  const [rowSelection, setRowSelection] = useState<RowSelectionState>({})
  const [topNInput, setTopNInput] = useState('100')
  const [topNError, setTopNError] = useState<string | null>(null)
  const [confirmMode, setConfirmMode] = useState<ConfirmMode>(null)
  const [drawerTaskId, setDrawerTaskId] = useState<string | null>(null)
  const [copiedId, setCopiedId] = useState<string | null>(null)

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: () => fetchQueues(),
    enabled: canRead && canMonitor,
    refetchInterval,
  })

  const queueTabs = useMemo<QueueTabItem[]>(() => {
    const map = new Map<string, number | null>()

    if (canMonitor && queuesQuery.data) {
      for (const item of queuesQuery.data) {
        map.set(item.queue, item.dlq_count)
      }
    } else {
      for (const q of getGrantQueues(identity, ['dlq_read'])) {
        map.set(q, null)
      }
    }

    const searchQueue = search.queue?.trim()
    if (searchQueue && !map.has(searchQueue)) {
      map.set(searchQueue, null)
    }

    return Array.from(map.entries())
      .map(([queue, dlqCount]) => ({ queue, dlqCount }))
      .sort((a, b) => a.queue.localeCompare(b.queue))
  }, [canMonitor, queuesQuery.data, identity, search.queue])

  const selectedQueue = search.queue?.trim() || queueTabs[0]?.queue || ''

  useEffect(() => {
    setManualQueueInput(selectedQueue)
  }, [selectedQueue])

  useEffect(() => {
    setRowSelection({})
  }, [selectedQueue])

  const dlqQuery = useQuery({
    queryKey: ['dlq', selectedQueue],
    queryFn: () => fetchDlqTasks(selectedQueue, 100),
    enabled: canRead && Boolean(selectedQueue),
    refetchInterval,
  })

  // Prune selections that no longer exist in current DLQ rows
  useEffect(() => {
    const items = dlqQuery.data
    if (!items) return
    const validIds = new Set(items.map((item) => item.task_id))
    setRowSelection((prev) => {
      let changed = false
      const next: RowSelectionState = {}
      for (const [id, selected] of Object.entries(prev)) {
        if (selected && validIds.has(id)) {
          next[id] = true
        } else if (selected) {
          changed = true
        }
      }
      return changed ? next : prev
    })
  }, [dlqQuery.data])

  const selectedIds = useMemo(
    () =>
      Object.entries(rowSelection)
        .filter(([, checked]) => checked)
        .map(([id]) => id),
    [rowSelection],
  )

  const retryMutation = useMutation({
    mutationFn: ({ queue, req }: { queue: string; req: DlqBatchRetryRequest }) =>
      retryDlqTasks(queue, req),
    onSuccess: (data) => {
      toast.success(t('dlq.toast.retried', { count: data.length }))
      setRowSelection({})
      setConfirmMode(null)
      void queryClient.invalidateQueries({ queryKey: ['dlq', selectedQueue] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('dlq.toast.retryFailed')).message)
    },
  })

  const retryAllMutation = useMutation({
    mutationFn: (queue: string) => retryAllDlqTasks(queue),
    onSuccess: (data) => {
      toast.success(
        data.skipped_count > 0
          ? t('dlq.toast.retriedAllWithSkipped', {
              count: data.retried_count,
              skipped: data.skipped_count,
            })
          : t('dlq.toast.retriedAll', { count: data.retried_count }),
      )
      setRowSelection({})
      setConfirmMode(null)
      void queryClient.invalidateQueries({ queryKey: ['dlq', selectedQueue] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('dlq.toast.retryFailed')).message)
    },
  })

  const deleteMutation = useMutation({
    mutationFn: ({ queue, req }: { queue: string; req: DlqBatchDeleteRequest }) =>
      deleteDlqTasks(queue, req),
    onSuccess: (data) => {
      toast.success(
        t('dlq.toast.deleted', {
          deleted: data.deleted_count,
          skipped: data.skipped_count,
        }),
      )
      setRowSelection({})
      setConfirmMode(null)
      void queryClient.invalidateQueries({ queryKey: ['dlq'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('dlq.toast.deleteFailed')).message)
    },
  })

  const isMutating =
    retryMutation.isPending || retryAllMutation.isPending || deleteMutation.isPending

  const selectQueue = (queueName: string) => {
    setRowSelection({})
    void navigate({
      to: '/dlq',
      search: queueName ? { queue: queueName } : {},
      replace: true,
    })
  }

  const handleManualQueueSubmit = (e: FormEvent) => {
    e.preventDefault()
    const trimmed = manualQueueInput.trim()
    if (!trimmed) return
    selectQueue(trimmed)
  }

  const handleOpenTopNConfirm = () => {
    setTopNError(null)
    const parsed = Number(topNInput)
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > 500) {
      setTopNError(t('dlq.actions.invalidLimit'))
      return
    }
    setConfirmMode('retryTopN')
  }

  const handleConfirmAction = () => {
    if (!selectedQueue || !confirmMode) return
    if (confirmMode === 'retrySelected') {
      if (selectedIds.length === 0) return
      retryMutation.mutate({ queue: selectedQueue, req: { task_ids: selectedIds } })
    } else if (confirmMode === 'retryTopN') {
      const parsed = Number(topNInput)
      if (!Number.isInteger(parsed) || parsed < 1 || parsed > 500) {
        setTopNError(t('dlq.actions.invalidLimit'))
        setConfirmMode(null)
        return
      }
      retryMutation.mutate({ queue: selectedQueue, req: { limit: parsed } })
    } else if (confirmMode === 'retryAll') {
      retryAllMutation.mutate(selectedQueue)
    } else if (confirmMode === 'deleteSelected') {
      if (selectedIds.length === 0) return
      deleteMutation.mutate({ queue: selectedQueue, req: { task_ids: selectedIds } })
    } else {
      deleteMutation.mutate({ queue: selectedQueue, req: { limit: DLQ_CLEAR_BATCH_LIMIT } })
    }
  }

  const handleCopyTaskId = async (taskId: string) => {
    try {
      await navigator.clipboard.writeText(taskId)
      setCopiedId(taskId)
      toast.success(t('common.copied'))
      window.setTimeout(() => {
        setCopiedId((prev) => (prev === taskId ? null : prev))
      }, 1500)
    } catch {
      // Ignore clipboard failure
    }
  }

  const columns = useMemo<ColumnDef<TaskDetailResponse>[]>(
    () => [
      {
        id: 'select',
        header: ({ table }) => (
          <div className="flex items-center" onClick={(e) => e.stopPropagation()}>
            <Checkbox
              checked={
                table.getIsAllPageRowsSelected()
                  ? true
                  : table.getIsSomePageRowsSelected()
                    ? 'indeterminate'
                    : false
              }
              onCheckedChange={(checked) => table.toggleAllPageRowsSelected(checked === true)}
              disabled={!canSelectRows || table.getRowModel().rows.length === 0}
              aria-label={t('dlq.selectAll')}
            />
          </div>
        ),
        cell: ({ row }) => (
          <div className="flex items-center" onClick={(e) => e.stopPropagation()}>
            <Checkbox
              checked={row.getIsSelected()}
              onCheckedChange={(checked) => row.toggleSelected(checked === true)}
              disabled={!canSelectRows}
              aria-label={t('dlq.selectRow', { taskId: row.original.task_id })}
            />
          </div>
        ),
      },
      {
        accessorKey: 'task_id',
        header: () => t('dlq.columns.taskId'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            <span
              className="font-mono text-xs font-medium"
              title={row.original.task_id}
            >
              {row.original.task_id}
            </span>
            <button
              type="button"
              aria-label={t('common.copy')}
              onClick={(e) => {
                e.stopPropagation()
                void handleCopyTaskId(row.original.task_id)
              }}
              className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              {copiedId === row.original.task_id ? (
                <Check className="h-3 w-3 text-emerald-500" />
              ) : (
                <Copy className="h-3 w-3" />
              )}
            </button>
          </div>
        ),
      },
      {
        accessorKey: 'business_id',
        header: () => t('tasks.filters.businessId'),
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
        accessorKey: 'retry_count',
        header: () => t('dlq.columns.retryCount'),
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">{row.original.retry_count}</span>
        ),
      },
      {
        accessorKey: 'dlq_retry_count',
        header: () => t('dlq.columns.dlqRetryCount'),
        cell: ({ row }) => {
          const count = row.original.dlq_retry_count
          const reachedMax = maxDlqRetries !== null && count >= maxDlqRetries
          return (
            <div className="flex items-center gap-1.5">
              <span
                className={cn(
                  'font-mono text-xs tabular-nums',
                  reachedMax && 'font-semibold text-amber-600 dark:text-amber-400',
                )}
              >
                {maxDlqRetries !== null ? `${count} / ${maxDlqRetries}` : count}
              </span>
              {reachedMax && (
                <Badge
                  variant="outline"
                  className="border-amber-500/50 bg-amber-500/10 px-1.5 py-0 text-[10px] text-amber-700 dark:text-amber-300"
                >
                  {t('dlq.maxAutoRetriesReached')}
                </Badge>
              )}
            </div>
          )
        },
      },
      {
        id: 'errorCode',
        header: () => t('dlq.columns.errorCode'),
        cell: ({ row }) => {
          const code = readStringField(row.original.receipt, 'error_code')
          return code ? (
            <Badge variant="destructive" className="font-mono text-[11px]" title={code}>
              {code}
            </Badge>
          ) : (
            <span className="text-xs text-muted-foreground">-</span>
          )
        },
      },
      {
        id: 'errorMessage',
        header: () => t('dlq.columns.errorMessage'),
        cell: ({ row }) => {
          const msg = readStringField(row.original.receipt, 'error_message')
          return msg ? (
            <span className="block max-w-lg truncate font-mono text-xs text-destructive" title={msg}>
              {msg}
            </span>
          ) : (
            <span className="text-xs text-muted-foreground">-</span>
          )
        },
      },
      {
        accessorKey: 'finished_at_ms',
        header: () => t('dlq.columns.finishedAt'),
        cell: ({ row }) => <TimeDisplay value={row.original.finished_at_ms} className="text-xs" />,
      },
    ],
    [t, canSelectRows, copiedId, maxDlqRetries],
  )

  if (!canRead) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('dlq.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('dlq.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  const dlqItems = dlqQuery.data ?? []
  const selectedQueueTab = queueTabs.find((item) => item.queue === selectedQueue)
  const retryAllCount = selectedQueueTab?.dlqCount ?? dlqItems.length

  return (
    <div className="space-y-5">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('dlq.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('dlq.subtitle')}</p>
        </div>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => {
            if (selectedQueue) void dlqQuery.refetch()
            if (canMonitor) void queuesQuery.refetch()
          }}
          disabled={!selectedQueue || dlqQuery.isFetching}
        >
          <RefreshCw className={cn('h-4 w-4', dlqQuery.isFetching && 'animate-spin')} />
          <span>{t('common.refresh')}</span>
        </Button>
      </div>

      {/* Queue Tabs / Switcher */}
      <div className="space-y-3 rounded-lg border bg-card p-4">
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div className="text-xs font-medium text-muted-foreground">{t('dlq.queueTabsLabel')}</div>
          {(!canMonitor || hasWildcardDlqRead) && (
            <form onSubmit={handleManualQueueSubmit} className="flex items-center gap-2">
              <div className="relative">
                <Search className="pointer-events-none absolute top-2.5 left-2.5 h-3.5 w-3.5 text-muted-foreground" />
                <Input
                  value={manualQueueInput}
                  onChange={(e) => setManualQueueInput(e.target.value)}
                  placeholder={t('dlq.manualQueuePlaceholder')}
                  className="h-8 w-56 pl-8 font-mono text-xs"
                />
              </div>
              <Button type="submit" variant="secondary" size="sm" className="h-8">
                {t('dlq.switchQueue')}
              </Button>
            </form>
          )}
        </div>

        {queueTabs.length === 0 ? (
          <div className="text-xs text-muted-foreground">{t('dlq.noQueuesAvailable')}</div>
        ) : (
          <div className="flex flex-wrap gap-2">
            {queueTabs.map((item) => {
              const active = item.queue === selectedQueue
              return (
                <Button
                  key={item.queue}
                  type="button"
                  variant={active ? 'default' : 'outline'}
                  size="sm"
                  className="h-8 gap-2 font-mono text-xs"
                  onClick={() => selectQueue(item.queue)}
                >
                  <span>{item.queue}</span>
                  {item.dlqCount !== null && (
                    <Badge
                      variant={item.dlqCount > 0 ? 'destructive' : 'secondary'}
                      className="px-1.5 py-0 font-mono text-[10px] tabular-nums"
                    >
                      {item.dlqCount}
                    </Badge>
                  )}
                </Button>
              )
            })}
          </div>
        )}
      </div>

      {dlqQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{extractApiDetail(dlqQuery.error, t('dlq.errorBanner')).message}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void dlqQuery.refetch()}
          >
            {t('common.refresh')}
          </Button>
        </div>
      )}

      {/* Batch Action Bar (gated by dlq_retry / dlq_delete) */}
      {(canRetry || canDelete) && selectedQueue && (
        <div className="flex flex-col gap-3 rounded-lg border bg-card p-3 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex flex-wrap items-center gap-2">
            {canRetry && (
              <Button
                type="button"
                size="sm"
                disabled={selectedIds.length === 0 || isMutating}
                onClick={() => setConfirmMode('retrySelected')}
              >
                <RotateCcw className="h-3.5 w-3.5" />
                <span>{t('dlq.actions.retrySelected', { count: selectedIds.length })}</span>
              </Button>
            )}
            {canDelete && (
              <Button
                type="button"
                variant="destructive"
                size="sm"
                disabled={selectedIds.length === 0 || isMutating}
                onClick={() => setConfirmMode('deleteSelected')}
              >
                <Trash2 className="h-3.5 w-3.5" />
                <span>{t('dlq.actions.deleteSelected', { count: selectedIds.length })}</span>
              </Button>
            )}
            {selectedIds.length > 0 && (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                onClick={() => setRowSelection({})}
              >
                {t('dlq.actions.clearSelection')}
              </Button>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {canRetry && (
              <>
                <Label htmlFor="dlq-top-n" className="text-xs text-muted-foreground">
                  {t('dlq.actions.limitLabel')}
                </Label>
                <Input
                  id="dlq-top-n"
                  type="number"
                  min={1}
                  max={500}
                  value={topNInput}
                  onChange={(e) => {
                    setTopNInput(e.target.value)
                    setTopNError(null)
                  }}
                  className="h-8 w-24 font-mono text-xs"
                />
                <Button
                  type="button"
                  variant="secondary"
                  size="sm"
                  disabled={dlqItems.length === 0 || isMutating}
                  onClick={handleOpenTopNConfirm}
                >
                  <RotateCcw className="h-3.5 w-3.5" />
                  <span>{t('dlq.actions.retryTopN')}</span>
                </Button>
                <Button
                  type="button"
                  variant="default"
                  size="sm"
                  disabled={dlqItems.length === 0 || isMutating}
                  onClick={() => setConfirmMode('retryAll')}
                >
                  <RotateCcw className="h-3.5 w-3.5" />
                  <span>{t('dlq.actions.retryAll')}</span>
                </Button>
                {topNError && <span className="text-xs text-destructive">{topNError}</span>}
              </>
            )}
            {canDelete && (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="text-destructive hover:text-destructive"
                disabled={dlqItems.length === 0 || isMutating}
                onClick={() => setConfirmMode('clearQueue')}
              >
                <Trash2 className="h-3.5 w-3.5" />
                <span>{t('dlq.actions.clearQueue')}</span>
              </Button>
            )}
          </div>
        </div>
      )}

      <DataTable
        columns={columns}
        data={dlqItems}
        isLoading={Boolean(selectedQueue) && dlqQuery.isLoading}
        emptyText={selectedQueue ? t('dlq.empty') : t('dlq.selectQueuePrompt')}
        rowSelection={rowSelection}
        onRowSelectionChange={setRowSelection}
        getRowId={(row) => row.task_id}
        onRowClick={(row) => setDrawerTaskId(row.task_id)}
      />

      <TaskDetailDrawer
        open={Boolean(drawerTaskId)}
        taskId={drawerTaskId}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) setDrawerTaskId(null)
        }}
        onSelectTaskId={(nextId) => setDrawerTaskId(nextId)}
      />

      <Dialog
        open={confirmMode !== null}
        onOpenChange={(nextOpen) => {
          if (!nextOpen && !isMutating) setConfirmMode(null)
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>
              {confirmMode === 'retrySelected'
                ? t('dlq.confirmDialog.selectedTitle')
                : confirmMode === 'retryTopN'
                  ? t('dlq.confirmDialog.topNTitle')
                  : confirmMode === 'retryAll'
                    ? t('dlq.confirmDialog.retryAllTitle')
                    : confirmMode === 'deleteSelected'
                      ? t('dlq.confirmDialog.deleteSelectedTitle')
                      : t('dlq.confirmDialog.clearQueueTitle')}
            </DialogTitle>
            <DialogDescription>
              {confirmMode === 'retrySelected'
                ? t('dlq.confirmDialog.selectedDesc', {
                    count: selectedIds.length,
                    queue: selectedQueue,
                  })
                : confirmMode === 'retryTopN'
                  ? t('dlq.confirmDialog.topNDesc', {
                      limit: topNInput,
                      queue: selectedQueue,
                    })
                  : confirmMode === 'retryAll'
                    ? t('dlq.confirmDialog.retryAllDesc', {
                        count: retryAllCount,
                        queue: selectedQueue,
                      })
                    : confirmMode === 'deleteSelected'
                      ? t('dlq.confirmDialog.deleteSelectedDesc', {
                          count: selectedIds.length,
                          queue: selectedQueue,
                        })
                      : t('dlq.confirmDialog.clearQueueDesc', {
                          limit: DLQ_CLEAR_BATCH_LIMIT,
                          queue: selectedQueue,
                        })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setConfirmMode(null)}
              disabled={isMutating}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant={
                confirmMode === 'deleteSelected' || confirmMode === 'clearQueue'
                  ? 'destructive'
                  : 'default'
              }
              onClick={handleConfirmAction}
              disabled={isMutating}
            >
              {t('common.confirm')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
