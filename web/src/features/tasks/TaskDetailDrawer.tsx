import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertTriangle,
  ArrowLeft,
  Check,
  Copy,
  ExternalLink,
  RefreshCw,
  RotateCcw,
  Trash2,
} from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { Link } from '@tanstack/react-router'
import { TraceTimeline } from '@/features/events/TraceTimeline'
import {
  type TaskRetryRequest,
  createTaskArtifactDownloadUrl,
  deleteTask,
  fetchTaskDetail,
  previewTaskArtifact,
  retryTask,
} from '@/api/tasks'
import { ArtifactList, extractArtifactRefs } from '@/components/common/ArtifactList'
import { JsonEditor } from '@/components/common/JsonEditor'
import { JsonViewer } from '@/components/common/JsonViewer'
import { StatusBadge } from '@/components/common/StatusBadge'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Button } from '@/components/ui/button'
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
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { Skeleton } from '@/components/ui/skeleton'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { hasPermission } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import {
  canDeleteTask,
  extractApiDetail,
  isHttpStatus,
  parseJsonObject,
  readBooleanField,
  readNumberField,
  readStringField,
} from './taskUtils'

interface TaskDetailDrawerProps {
  open: boolean
  initialTab?: DrawerTab
  taskId: string | null
  onOpenChange: (open: boolean) => void
  onSelectTaskId?: (taskId: string) => void
}

type DrawerTab = 'overview' | 'receipt' | 'trace'

function MetadataRow({
  label,
  children,
  mono = false,
}: {
  label: string
  children: React.ReactNode
  mono?: boolean
}) {
  return (
    <div className="space-y-0.5 rounded-md border bg-muted/20 px-3 py-2">
      <div className="text-[11px] font-medium text-muted-foreground">{label}</div>
      <div className={cn('text-xs break-all', mono && 'font-mono')}>{children}</div>
    </div>
  )
}

export function TaskDetailDrawer({
  open,
  taskId,
  initialTab = 'overview',
  onOpenChange,
  onSelectTaskId,
}: TaskDetailDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const refetchInterval = pollInterval > 0 ? pollInterval : false
  const canTaskRetry = hasPermission(identity, 'task_retry')

  const [activeTab, setActiveTab] = useState<DrawerTab>(initialTab)
  const [historyStack, setHistoryStack] = useState<string[]>([])
  const [internalTaskId, setInternalTaskId] = useState<string | null>(taskId)
  const [copiedKey, setCopiedKey] = useState<string | null>(null)

  // Retry dialog state
  const [retryOpen, setRetryOpen] = useState(false)
  const [retryDelay, setRetryDelay] = useState('0')
  const [retryPriority, setRetryPriority] = useState('')
  const [retryOverridePayload, setRetryOverridePayload] = useState(false)
  const [retryPayloadText, setRetryPayloadText] = useState('{}')
  const [retryError, setRetryError] = useState<string | null>(null)

  // Delete dialog state
  const [deleteOpen, setDeleteOpen] = useState(false)
  const [deleteError, setDeleteError] = useState<string | null>(null)

  const effectiveTaskId = onSelectTaskId ? taskId : internalTaskId

  useEffect(() => {
    setInternalTaskId(taskId)
    setDeleteOpen(false)
    setDeleteError(null)
  }, [taskId])

  useEffect(() => {
    if (!open) {
      setHistoryStack([])
      setActiveTab('overview')
      setRetryOpen(false)
      setDeleteOpen(false)
      setDeleteError(null)
    }
  }, [open])

  const copyText = async (key: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text)
      setCopiedKey(key)
      toast.success(t('common.copied'))
      window.setTimeout(() => {
        setCopiedKey((prev) => (prev === key ? null : prev))
      }, 1500)
    } catch {
      // Ignore clipboard failure
    }
  }

  const navigateToTask = (nextId: string) => {
    const trimmed = nextId.trim()
    if (!trimmed || trimmed === effectiveTaskId) return
    if (effectiveTaskId) {
      setHistoryStack((prev) => [...prev, effectiveTaskId])
    }
    setActiveTab('overview')
    if (onSelectTaskId) {
      onSelectTaskId(trimmed)
    } else {
      setInternalTaskId(trimmed)
    }
  }

  const handleBack = () => {
    if (historyStack.length === 0) return
    const prevId = historyStack[historyStack.length - 1]
    setHistoryStack((prev) => prev.slice(0, -1))
    setActiveTab('overview')
    if (onSelectTaskId) {
      onSelectTaskId(prevId)
    } else {
      setInternalTaskId(prevId)
    }
  }

  const detailQuery = useQuery({
    queryKey: ['task', effectiveTaskId],
    queryFn: () => fetchTaskDetail(effectiveTaskId!),
    enabled: open && Boolean(effectiveTaskId),
    retry: (failureCount, err) => (isHttpStatus(err, 404) ? false : failureCount < 1),
    refetchInterval,
  })

  const detail = detailQuery.data
  const retryMutation = useMutation({
    mutationFn: ({ id, req }: { id: string; req: TaskRetryRequest }) => retryTask(id, req),
    onSuccess: (data) => {
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['task', effectiveTaskId] })
      void queryClient.invalidateQueries({ queryKey: ['dlq'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      toast.success(t('tasks.drawer.toast.retrySuccess', { taskId: data.task_id }))
      setRetryOpen(false)
      if (data.task_id && data.task_id !== effectiveTaskId) {
        navigateToTask(data.task_id)
      }
    },
    onError: (err) => {
      setRetryError(extractApiDetail(err, t('tasks.drawer.toast.retryFailed')).message)
    },
  })

  const deleteMutation = useMutation({
    mutationFn: (id: string) => deleteTask(id),
    onSuccess: (data) => {
      queryClient.removeQueries({ queryKey: ['task', data.task_id] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['dlq'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      toast.success(t('tasks.deleteDialog.toastSuccess', { taskId: data.task_id }))
      setDeleteOpen(false)
      setDeleteError(null)
      onOpenChange(false)
    },
    onError: (err) => {
      if (isHttpStatus(err, 409)) {
        const message = t('tasks.deleteDialog.conflictError')
        setDeleteError(message)
        toast.error(message)
        void queryClient.invalidateQueries({ queryKey: ['tasks'] })
        if (effectiveTaskId) {
          void queryClient.invalidateQueries({ queryKey: ['task', effectiveTaskId] })
        }
        void queryClient.invalidateQueries({ queryKey: ['dlq'] })
        void queryClient.invalidateQueries({ queryKey: ['queues'] })
        void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      } else {
        const message = extractApiDetail(err, t('tasks.deleteDialog.toastFailed')).message
        setDeleteError(message)
        toast.error(message)
      }
    },
  })

  const openRetryDialog = () => {
    if (!detail) return
    setRetryDelay('0')
    setRetryPriority('')
    setRetryOverridePayload(false)
    setRetryPayloadText(JSON.stringify(detail.payload ?? {}, null, 2))
    setRetryError(null)
    setRetryOpen(true)
  }

  const handleRetrySubmit = (e: FormEvent) => {
    e.preventDefault()
    if (!detail) return
    setRetryError(null)

    const trimmedDelay = retryDelay.trim()
    const delay = trimmedDelay === '' ? Number.NaN : Number(trimmedDelay)
    if (!Number.isInteger(delay) || delay < 0) {
      setRetryError(t('tasks.submitDialog.invalidDelay'))
      return
    }

    let priority: number | null | undefined
    if (retryPriority.trim()) {
      const p = Number(retryPriority.trim())
      if (!Number.isInteger(p) || p < 0 || p > 9) {
        setRetryError(t('tasks.submitDialog.invalidPriority'))
        return
      }
      priority = p
    }

    let payload: Record<string, unknown> | undefined
    if (retryOverridePayload) {
      const parsed = parseJsonObject(retryPayloadText, false)
      if (!parsed) {
        setRetryError(t('tasks.submitDialog.invalidJsonObject'))
        return
      }
      payload = parsed
    }

    const req: TaskRetryRequest = { delay_seconds: delay }
    if (priority !== undefined) req.priority = priority
    if (payload !== undefined) req.payload = payload

    retryMutation.mutate({ id: detail.task_id, req })
  }

  const canShowRetry = canTaskRetry && detail && (
    detail.status === 'DEAD' || (detail.status === 'SUCCEEDED' && !detail.trigger_event_id)
  )
  const canShowDelete = canDeleteTask(identity, detail?.status)
  const receiptSummary = readStringField(detail?.receipt, 'summary')
  const receiptErrorCode = readStringField(detail?.receipt, 'error_code')
  const receiptErrorMessage = readStringField(detail?.receipt, 'error_message')
  const receiptDurationMs = readNumberField(detail?.receipt, 'duration_ms')
  const receiptRetryable = readBooleanField(detail?.receipt, 'retryable')
  const payloadArtifacts = extractArtifactRefs(detail?.payload?.artifacts)
  const receiptArtifacts = extractArtifactRefs(detail?.receipt?.artifacts)
  const emitEventRaw =
    detail?.receipt && typeof detail.receipt.emit_event === 'object' && detail.receipt.emit_event !== null
      ? (detail.receipt.emit_event as Record<string, unknown>)
      : null
  const emitEventArtifacts = extractArtifactRefs(emitEventRaw?.artifacts)

  const renderTaskLinkButton = (targetId: string | null | undefined) => {
    if (!targetId) return <span className="text-muted-foreground">-</span>
    return (
      <button
        type="button"
        onClick={() => navigateToTask(targetId)}
        className="inline-flex items-center gap-1 font-mono text-xs text-primary hover:underline"
      >
        <span>{targetId}</span>
        <ExternalLink className="h-3 w-3 shrink-0" />
      </button>
    )
  }

  return (
    <>
      <Sheet open={open} onOpenChange={onOpenChange}>
        <SheetContent className="flex h-full flex-col sm:max-w-3xl">
          <SheetHeader>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                {historyStack.length > 0 && (
                  <Button type="button" variant="outline" size="sm" onClick={handleBack}>
                    <ArrowLeft className="h-3.5 w-3.5" />
                    <span>{t('tasks.drawer.back')}</span>
                  </Button>
                )}
                <SheetTitle>{t('tasks.drawer.title')}</SheetTitle>
                {detail && <StatusBadge status={detail.status} />}
              </div>
              {effectiveTaskId && (
                <div className="flex items-center gap-1.5">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() => void copyText('header-task-id', effectiveTaskId)}
                  >
                    {copiedKey === 'header-task-id' ? (
                      <Check className="h-3.5 w-3.5" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" />
                    )}
                    <span>{t('common.copy')}</span>
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() => void detailQuery.refetch()}
                    disabled={detailQuery.isFetching}
                  >
                    <RefreshCw
                      className={cn('h-3.5 w-3.5', detailQuery.isFetching && 'animate-spin')}
                    />
                  </Button>
                </div>
              )}
            </div>
            <SheetDescription className="font-mono text-xs break-all">
              {effectiveTaskId || '-'}
            </SheetDescription>
          </SheetHeader>

          {detailQuery.isLoading ? (
            <div className="mt-6 space-y-3">
              <Skeleton className="h-9 w-full" />
              <div className="grid grid-cols-2 gap-3">
                <Skeleton className="h-14 w-full" />
                <Skeleton className="h-14 w-full" />
                <Skeleton className="h-14 w-full" />
                <Skeleton className="h-14 w-full" />
              </div>
              <Skeleton className="h-48 w-full" />
            </div>
          ) : detailQuery.isError ? (
            <div className="mt-6 rounded-lg border border-destructive/40 bg-destructive/10 p-4 text-sm text-destructive">
              <div className="flex items-center gap-2 font-medium">
                <AlertTriangle className="h-4 w-4 shrink-0" />
                <span>
                  {isHttpStatus(detailQuery.error, 404)
                    ? t('tasks.errors.notFound', { taskId: effectiveTaskId ?? '' })
                    : extractApiDetail(detailQuery.error, t('tasks.errors.loadFailed')).message}
                </span>
              </div>
            </div>
          ) : detail ? (
            <Tabs
              value={activeTab}
              onValueChange={(val) => setActiveTab(val as DrawerTab)}
              className="mt-4 flex min-h-0 flex-1 flex-col"
            >
              <TabsList className="grid w-full shrink-0 grid-cols-3">
                <TabsTrigger value="overview">{t('tasks.drawer.tabs.overview')}</TabsTrigger>
                <TabsTrigger value="receipt">{t('tasks.drawer.tabs.receipt')}</TabsTrigger>
                <TabsTrigger value="trace">{t('events.trace')}</TabsTrigger>
              </TabsList>

              <div className="mt-3 min-h-0 flex-1 overflow-y-auto pr-1">
                <TabsContent value="overview" className="mt-0 space-y-4">
                  {(canShowRetry || canShowDelete) && (
                    <div className="flex flex-wrap items-center gap-2">
                      {canShowRetry && (
                        <Button type="button" size="sm" onClick={openRetryDialog}>
                          <RotateCcw className="h-3.5 w-3.5" />
                          <span>{t('tasks.drawer.retry')}</span>
                        </Button>
                      )}
                      {canShowDelete && (
                        <Button
                          type="button"
                          variant="destructive"
                          size="sm"
                          onClick={() => {
                            setDeleteError(null)
                            setDeleteOpen(true)
                          }}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                          <span>{t('tasks.drawer.delete')}</span>
                        </Button>
                      )}
                    </div>
                  )}

                  <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                    <MetadataRow label={t('tasks.drawer.fields.taskId')} mono>
                      {detail.task_id}
                    </MetadataRow>
                    <MetadataRow label={t('events.traceId')} mono>
                      {detail.trace_id || '—'}
                    </MetadataRow>
                    <MetadataRow label={t('events.depth')}>{detail.depth}</MetadataRow>
                    <MetadataRow label={t('events.trigger')} mono>
                      {detail.trigger_event_id ? (
                        <Link to="/events" search={{ event_id: detail.trigger_event_id }} className="underline">
                          {detail.trigger_event_id}
                        </Link>
                      ) : '—'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.queue')} mono>
                      {detail.queue}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.businessId')} mono>
                      {detail.business_id || '-'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.priority')} mono>
                      {detail.priority}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.retryCount')} mono>
                      {detail.retry_count}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.dlqRetryCount')} mono>
                      <span className="tabular-nums">{detail.dlq_retry_count}</span>
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.leaseGeneration')} mono>
                      {detail.lease_generation}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.workerId')} mono>
                      {detail.worker_id || '-'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.source')} mono>
                      {detail.source}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.scheduledAt')}>
                      <TimeDisplay value={detail.scheduled_at_ms} />
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.pulledAt')}>
                      <TimeDisplay value={detail.pulled_at_ms} />
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.finishedAt')}>
                      <TimeDisplay value={detail.finished_at_ms} />
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.createdAt')}>
                      <TimeDisplay value={detail.created_at} />
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.rerunOfTaskId')} mono>
                      {renderTaskLinkButton(detail.rerun_of_task_id)}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.recipientStep')} mono>
                      {detail.recipient_service || detail.step
                        ? `${detail.recipient_service ?? '-'} / ${detail.step ?? '-'}`
                        : '-'}
                    </MetadataRow>
                  </div>

                  {payloadArtifacts.length > 0 && (
                    <ArtifactList
                      title={t('artifacts.payloadTitle')}
                      artifacts={payloadArtifacts}
                      onDownloadUrl={(artifact) =>
                        createTaskArtifactDownloadUrl(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                      onPreview={(artifact) =>
                        previewTaskArtifact(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                    />
                  )}

                  <div className="space-y-1.5">
                    <h3 className="text-xs font-semibold text-muted-foreground">
                      {t('tasks.drawer.payloadTitle')}
                    </h3>
                    <JsonViewer value={detail.payload} maxHeight="260px" />
                  </div>
                </TabsContent>

                <TabsContent value="receipt" className="mt-0 space-y-4">
                  {(receiptSummary ||
                    receiptErrorCode ||
                    receiptErrorMessage ||
                    receiptDurationMs !== null ||
                    receiptRetryable !== null) && (
                    <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                      {receiptErrorCode && (
                        <MetadataRow label={t('tasks.drawer.receipt.errorCode')} mono>
                          <span className="font-semibold text-destructive">
                            {receiptErrorCode}
                          </span>
                        </MetadataRow>
                      )}
                      {receiptDurationMs !== null && (
                        <MetadataRow label={t('tasks.drawer.receipt.durationMs')} mono>
                          {receiptDurationMs} ms
                        </MetadataRow>
                      )}
                      {receiptRetryable !== null && (
                        <MetadataRow label={t('tasks.drawer.receipt.retryable')} mono>
                          {String(receiptRetryable)}
                        </MetadataRow>
                      )}
                      {receiptSummary && (
                        <MetadataRow label={t('tasks.drawer.receipt.summary')}>
                          {receiptSummary}
                        </MetadataRow>
                      )}
                      {receiptErrorMessage && (
                        <div className="space-y-1 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 sm:col-span-2">
                          <div className="text-[11px] font-medium text-destructive">
                            {t('tasks.drawer.receipt.errorMessage')}
                          </div>
                          <div className="font-mono text-xs break-all text-destructive">
                            {receiptErrorMessage}
                          </div>
                        </div>
                      )}
                    </div>
                  )}

                  {receiptArtifacts.length > 0 && (
                    <ArtifactList
                      title={t('artifacts.receiptTitle')}
                      artifacts={receiptArtifacts}
                      onDownloadUrl={(artifact) =>
                        createTaskArtifactDownloadUrl(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                      onPreview={(artifact) =>
                        previewTaskArtifact(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                    />
                  )}

                  {emitEventArtifacts.length > 0 && (
                    <ArtifactList
                      title={t('artifacts.emitEventTitle')}
                      artifacts={emitEventArtifacts}
                      onDownloadUrl={(artifact) =>
                        createTaskArtifactDownloadUrl(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                      onPreview={(artifact) =>
                        previewTaskArtifact(detail.task_id, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                    />
                  )}

                  <div className="space-y-1.5">
                    <h3 className="text-xs font-semibold text-muted-foreground">
                      {t('tasks.drawer.receipt.rawTitle')}
                    </h3>
                    {detail.receipt === null ? (
                      <div className="rounded-md border border-dashed px-4 py-6 text-center text-xs text-muted-foreground">
                        {t('tasks.drawer.receipt.empty')}
                      </div>
                    ) : (
                      <JsonViewer value={detail.receipt} maxHeight="260px" />
                    )}
                  </div>
                </TabsContent>

                <TabsContent value="trace">
                  {detail.trace_id ? <TraceTimeline traceId={detail.trace_id} /> : t('common.empty')}
                </TabsContent>
              </div>
            </Tabs>
          ) : null}
        </SheetContent>
      </Sheet>

      {/* Retry Task Confirmation Dialog */}
      <Dialog open={retryOpen} onOpenChange={setRetryOpen}>
        <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-xl">
          <DialogHeader>
            <DialogTitle>{t('tasks.drawer.retryConfirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('tasks.drawer.retryConfirmDesc', { taskId: detail?.task_id ?? '' })}
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleRetrySubmit} className="space-y-4">
            {retryError && (
              <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>{retryError}</span>
              </div>
            )}

            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1.5">
                <Label htmlFor="retry-delay">{t('tasks.submitDialog.delaySeconds')}</Label>
                <Input
                  id="retry-delay"
                  type="number"
                  min={0}
                  value={retryDelay}
                  onChange={(e) => setRetryDelay(e.target.value)}
                  className="font-mono text-sm"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="retry-priority">{t('tasks.drawer.optionalPriority')}</Label>
                <Input
                  id="retry-priority"
                  type="number"
                  min={0}
                  max={9}
                  value={retryPriority}
                  onChange={(e) => setRetryPriority(e.target.value)}
                  placeholder="0-9"
                  className="font-mono text-sm"
                />
              </div>
            </div>

            <label className="flex cursor-pointer items-center gap-2 text-xs font-medium">
              <Checkbox
                checked={retryOverridePayload}
                onCheckedChange={(checked) => setRetryOverridePayload(checked === true)}
              />
              <span>{t('tasks.drawer.overridePayload')}</span>
            </label>

            {retryOverridePayload && (
              <JsonEditor
                value={retryPayloadText}
                onChange={setRetryPayloadText}
                minHeight="140px"
                maxHeight="240px"
              />
            )}

            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setRetryOpen(false)}
                disabled={retryMutation.isPending}
              >
                {t('common.cancel')}
              </Button>
              <Button type="submit" disabled={retryMutation.isPending}>
                {t('common.confirm')}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Delete Task Confirmation Dialog */}
      <Dialog
        open={deleteOpen}
        onOpenChange={(nextOpen) => {
          if (!nextOpen && !deleteMutation.isPending) {
            setDeleteOpen(false)
            setDeleteError(null)
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{t('tasks.deleteDialog.title')}</DialogTitle>
            <DialogDescription>{t('tasks.deleteDialog.description')}</DialogDescription>
          </DialogHeader>
          {detail && (
            <div className="space-y-2 rounded-md border bg-muted/30 p-3 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.taskId')}</span>
                <span className="font-mono break-all">{detail.task_id}</span>
              </div>
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.status')}</span>
                <StatusBadge status={detail.status} />
              </div>
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.queue')}</span>
                <span className="font-mono">{detail.queue}</span>
              </div>
            </div>
          )}
          {deleteError && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{deleteError}</span>
            </div>
          )}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                setDeleteOpen(false)
                setDeleteError(null)
              }}
              disabled={deleteMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={!detail || deleteMutation.isPending}
              onClick={() => detail && deleteMutation.mutate(detail.task_id)}
            >
              {deleteMutation.isPending
                ? t('tasks.deleteDialog.deleting')
                : t('tasks.deleteDialog.confirm')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
