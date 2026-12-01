import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertTriangle,
  ArrowLeft,
  Check,
  Copy,
  ExternalLink,
  Info,
  RefreshCw,
  RotateCcw,
} from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type DispatchTraceItem,
  fetchTaskArtifacts,
  fetchTaskDeliveries,
  rerunDeliveryStep,
  rerunSourceTask,
} from '@/api/deliveries'
import { type TaskRetryRequest, fetchTaskDetail, retryTask } from '@/api/tasks'
import { JsonEditor } from '@/components/common/JsonEditor'
import { JsonViewer } from '@/components/common/JsonViewer'
import { StatusBadge } from '@/components/common/StatusBadge'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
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
  extractApiDetail,
  generateRerunKey,
  isHttpStatus,
  parseJsonObject,
  readBooleanField,
  readNumberField,
  readStringField,
} from './taskUtils'

interface TaskDetailDrawerProps {
  open: boolean
  taskId: string | null
  onOpenChange: (open: boolean) => void
  onSelectTaskId?: (taskId: string) => void
}

type DrawerTab = 'overview' | 'receipt' | 'artifacts' | 'deliveries'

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
  onOpenChange,
  onSelectTaskId,
}: TaskDetailDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)

  const refetchInterval = pollInterval > 0 ? pollInterval : false
  const canTaskRetry = hasPermission(identity, 'task_retry')
  const canTaskRerun = hasPermission(identity, 'task_rerun')

  const [activeTab, setActiveTab] = useState<DrawerTab>('overview')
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

  // Source rerun dialog state
  const [sourceRerunOpen, setSourceRerunOpen] = useState(false)
  const [sourceIdempotencyKey, setSourceIdempotencyKey] = useState('')
  const [sourcePriority, setSourcePriority] = useState('')
  const [sourceDelay, setSourceDelay] = useState('0')
  const [sourceRerunError, setSourceRerunError] = useState<string | null>(null)

  // Step rerun dialog state
  const [stepTarget, setStepTarget] = useState<DispatchTraceItem | null>(null)
  const [stepIdempotencyKey, setStepIdempotencyKey] = useState('')
  const [stepPriority, setStepPriority] = useState('')
  const [stepRerunError, setStepRerunError] = useState<{
    message: string
    isArtifactGone: boolean
  } | null>(null)

  const effectiveTaskId = onSelectTaskId ? taskId : internalTaskId

  useEffect(() => {
    setInternalTaskId(taskId)
  }, [taskId])

  useEffect(() => {
    if (!open) {
      setHistoryStack([])
      setActiveTab('overview')
      setRetryOpen(false)
      setSourceRerunOpen(false)
      setStepTarget(null)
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
  const isSourceTask = detail?.task_kind === 'source'

  const artifactsQuery = useQuery({
    queryKey: ['task', effectiveTaskId, 'artifacts'],
    queryFn: () => fetchTaskArtifacts(effectiveTaskId!),
    enabled: open && Boolean(effectiveTaskId) && isSourceTask && activeTab === 'artifacts',
    retry: false,
  })

  const deliveriesQuery = useQuery({
    queryKey: ['task', effectiveTaskId, 'deliveries'],
    queryFn: () => fetchTaskDeliveries(effectiveTaskId!),
    enabled: open && Boolean(effectiveTaskId) && isSourceTask && activeTab === 'deliveries',
    retry: (failureCount, err) => (isHttpStatus(err, 404) ? false : failureCount < 1),
    refetchInterval,
  })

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

  const sourceRerunMutation = useMutation({
    mutationFn: ({
      id,
      req,
    }: {
      id: string
      req: { idempotency_key?: string | null; priority?: number | null; delay_seconds?: number }
    }) => rerunSourceTask(id, req),
    onSuccess: (data) => {
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['task', effectiveTaskId] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      const msg = data.deduplicated
        ? t('tasks.drawer.toast.sourceRerunDeduplicated', { taskId: data.task_id })
        : t('tasks.drawer.toast.sourceRerunSuccess', { taskId: data.task_id })
      toast.success(msg)
      setSourceRerunOpen(false)
      if (data.task_id && data.task_id !== effectiveTaskId) {
        navigateToTask(data.task_id)
      }
    },
    onError: (err) => {
      setSourceRerunError(extractApiDetail(err, t('tasks.drawer.toast.sourceRerunFailed')).message)
    },
  })

  const stepRerunMutation = useMutation({
    mutationFn: ({
      id,
      recipientService,
      step,
      idempotency_key,
      priority,
    }: {
      id: string
      recipientService: string
      step: string
      idempotency_key: string
      priority?: number | null
    }) => rerunDeliveryStep(id, recipientService, step, { idempotency_key, priority }),
    onSuccess: (data) => {
      void queryClient.invalidateQueries({ queryKey: ['task', effectiveTaskId, 'deliveries'] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      const msg = data.deduplicated
        ? t('tasks.drawer.toast.stepRerunDeduplicated', { taskId: data.processing_task_id })
        : t('tasks.drawer.toast.stepRerunSuccess', { taskId: data.processing_task_id })
      toast.success(msg)
      setStepTarget(null)
    },
    onError: (err) => {
      const parsed = extractApiDetail(err, t('tasks.drawer.toast.stepRerunFailed'))
      const isArtifactGone =
        parsed.status === 410 ||
        parsed.code === 'ARTIFACT_EXPIRED' ||
        parsed.code === 'ARTIFACT_DELETED'
      setStepRerunError({ message: parsed.message, isArtifactGone })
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

  const openSourceRerunDialog = () => {
    setSourceIdempotencyKey('')
    setSourcePriority('')
    setSourceDelay('0')
    setSourceRerunError(null)
    setSourceRerunOpen(true)
  }

  const handleSourceRerunSubmit = (e: FormEvent) => {
    e.preventDefault()
    if (!detail) return
    setSourceRerunError(null)

    const trimmedDelay = sourceDelay.trim()
    const delay = trimmedDelay === '' ? Number.NaN : Number(trimmedDelay)
    if (!Number.isInteger(delay) || delay < 0) {
      setSourceRerunError(t('tasks.submitDialog.invalidDelay'))
      return
    }

    let priority: number | undefined
    if (sourcePriority.trim()) {
      const p = Number(sourcePriority.trim())
      if (!Number.isInteger(p) || p < 0 || p > 9) {
        setSourceRerunError(t('tasks.submitDialog.invalidPriority'))
        return
      }
      priority = p
    }

    const key = sourceIdempotencyKey.trim()
    if (key.length > 128) {
      setSourceRerunError(t('tasks.submitDialog.invalidIdempotencyKey'))
      return
    }

    sourceRerunMutation.mutate({
      id: detail.task_id,
      req: {
        delay_seconds: delay,
        ...(priority !== undefined ? { priority } : {}),
        ...(key ? { idempotency_key: key } : {}),
      },
    })
  }

  const openStepRerunDialog = (item: DispatchTraceItem) => {
    setStepTarget(item)
    setStepIdempotencyKey(generateRerunKey())
    setStepPriority('')
    setStepRerunError(null)
  }

  const handleStepRerunSubmit = (e: FormEvent) => {
    e.preventDefault()
    if (!detail || !stepTarget) return
    setStepRerunError(null)

    const trimmedKey = stepIdempotencyKey.trim()
    if (!trimmedKey || trimmedKey.length > 128) {
      setStepRerunError({
        message: t('tasks.drawer.idempotencyKeyRequired'),
        isArtifactGone: false,
      })
      return
    }

    let priority: number | undefined
    if (stepPriority.trim()) {
      const p = Number(stepPriority.trim())
      if (!Number.isInteger(p) || p < 0 || p > 9) {
        setStepRerunError({
          message: t('tasks.submitDialog.invalidPriority'),
          isArtifactGone: false,
        })
        return
      }
      priority = p
    }

    stepRerunMutation.mutate({
      id: detail.task_id,
      recipientService: stepTarget.recipient_service,
      step: stepTarget.step,
      idempotency_key: trimmedKey,
      priority,
    })
  }

  const canShowRetry =
    canTaskRetry &&
    Boolean(detail) &&
    (detail!.status === 'DEAD' || (detail!.status === 'SUCCEEDED' && detail!.task_kind === 'normal'))
  const canShowRerunSource = canTaskRerun && Boolean(detail) && detail!.task_kind === 'source'

  const receiptSummary = readStringField(detail?.receipt, 'summary')
  const receiptErrorCode = readStringField(detail?.receipt, 'error_code')
  const receiptErrorMessage = readStringField(detail?.receipt, 'error_message')
  const receiptDurationMs = readNumberField(detail?.receipt, 'duration_ms')
  const receiptRetryable = readBooleanField(detail?.receipt, 'retryable')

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
              <TabsList className="grid w-full shrink-0 grid-cols-4">
                <TabsTrigger value="overview">{t('tasks.drawer.tabs.overview')}</TabsTrigger>
                <TabsTrigger value="receipt">{t('tasks.drawer.tabs.receipt')}</TabsTrigger>
                <TabsTrigger value="artifacts">{t('tasks.drawer.tabs.artifacts')}</TabsTrigger>
                <TabsTrigger value="deliveries">{t('tasks.drawer.tabs.deliveries')}</TabsTrigger>
              </TabsList>

              <div className="mt-3 min-h-0 flex-1 overflow-y-auto pr-1">
                <TabsContent value="overview" className="mt-0 space-y-4">
                  {(canShowRetry || canShowRerunSource) && (
                    <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/30 p-3">
                      {canShowRetry && (
                        <Button type="button" size="sm" onClick={openRetryDialog}>
                          <RotateCcw className="h-3.5 w-3.5" />
                          <span>{t('tasks.drawer.retry')}</span>
                        </Button>
                      )}
                      {canShowRerunSource && (
                        <Button
                          type="button"
                          size="sm"
                          variant="secondary"
                          onClick={openSourceRerunDialog}
                        >
                          <RotateCcw className="h-3.5 w-3.5" />
                          <span>{t('tasks.drawer.rerunSource')}</span>
                        </Button>
                      )}
                    </div>
                  )}

                  <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                    <MetadataRow label={t('tasks.drawer.fields.taskId')} mono>
                      {detail.task_id}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.taskKind')} mono>
                      <Badge variant="outline" className="font-mono text-[11px]">
                        {detail.task_kind}
                      </Badge>
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.queue')} mono>
                      {detail.queue}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.taskType')} mono>
                      {detail.task_type || '-'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.businessId')} mono>
                      {detail.business_id || '-'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.businessRequestId')} mono>
                      {detail.business_request_id || '-'}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.priority')} mono>
                      {detail.priority}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.retryCount')} mono>
                      {detail.retry_count}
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
                    <MetadataRow label={t('tasks.drawer.fields.completionId')} mono>
                      {detail.completion_id || '-'}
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
                    <MetadataRow label={t('tasks.drawer.fields.sourceTaskId')} mono>
                      {renderTaskLinkButton(detail.source_task_id)}
                    </MetadataRow>
                    <MetadataRow label={t('tasks.drawer.fields.parentTaskId')} mono>
                      {renderTaskLinkButton(detail.parent_task_id)}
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

                  {detail.processing_result !== null && (
                    <div className="space-y-1.5">
                      <h3 className="text-xs font-semibold text-muted-foreground">
                        {t('tasks.drawer.receipt.processingResultTitle')}
                      </h3>
                      <JsonViewer value={detail.processing_result} maxHeight="240px" />
                    </div>
                  )}
                </TabsContent>

                <TabsContent value="artifacts" className="mt-0 space-y-4">
                  {!isSourceTask ? (
                    <div className="flex items-center gap-2 rounded-md border border-dashed px-4 py-6 text-xs text-muted-foreground">
                      <Info className="h-4 w-4 shrink-0" />
                      <span>{t('tasks.drawer.artifactsNotSource')}</span>
                    </div>
                  ) : artifactsQuery.isLoading ? (
                    <div className="space-y-3">
                      <Skeleton className="h-16 w-full" />
                      <Skeleton className="h-32 w-full" />
                    </div>
                  ) : artifactsQuery.isError ? (
                    isHttpStatus(artifactsQuery.error, 404) ? (
                      <div className="flex items-center gap-2 rounded-md border border-dashed px-4 py-6 text-xs text-muted-foreground">
                        <Info className="h-4 w-4 shrink-0" />
                        <span>{t('tasks.drawer.artifactsNotCompleted')}</span>
                      </div>
                    ) : (
                      <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-xs text-destructive">
                        <span>
                          {extractApiDetail(artifactsQuery.error, t('tasks.errors.loadFailed')).message}
                        </span>
                        <Button
                          type="button"
                          variant="outline"
                          size="sm"
                          onClick={() => void artifactsQuery.refetch()}
                        >
                          {t('common.refresh')}
                        </Button>
                      </div>
                    )
                  ) : artifactsQuery.data ? (
                    <>
                      <div className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/20 px-3 py-2.5 text-xs">
                        <span className="text-muted-foreground">
                          {t('tasks.drawer.fields.completionId')}:
                        </span>
                        <span className="font-mono">{artifactsQuery.data.completion_id}</span>
                        <span className="text-muted-foreground">•</span>
                        <span className="text-muted-foreground">
                          {t('tasks.drawer.artifactsExpiresAt')}:
                        </span>
                        <TimeDisplay value={artifactsQuery.data.artifact_expires_at_ms} />
                        {artifactsQuery.data.artifact_expired && (
                          <Badge variant="outline" className="border-amber-500/40 text-amber-600">
                            {t('tasks.drawer.artifactExpired')}
                          </Badge>
                        )}
                        {artifactsQuery.data.artifact_deleted && (
                          <Badge variant="destructive">{t('tasks.drawer.artifactDeleted')}</Badge>
                        )}
                      </div>

                      {artifactsQuery.data.artifacts.length === 0 ? (
                        <div className="rounded-md border border-dashed px-4 py-6 text-center text-xs text-muted-foreground">
                          {t('tasks.drawer.artifactsEmpty')}
                        </div>
                      ) : (
                        <div className="space-y-3">
                          {artifactsQuery.data.artifacts.map((artifact, idx) => (
                            <Card key={`${artifact.storage}-${artifact.uri}-${idx}`}>
                              <CardHeader className="pb-2">
                                <div className="flex items-center justify-between gap-2">
                                  <Badge variant="secondary" className="font-mono text-[11px]">
                                    {artifact.storage}
                                  </Badge>
                                  <Button
                                    type="button"
                                    variant="outline"
                                    size="sm"
                                    onClick={() => void copyText(`uri-${idx}`, artifact.uri)}
                                  >
                                    {copiedKey === `uri-${idx}` ? (
                                      <Check className="h-3.5 w-3.5" />
                                    ) : (
                                      <Copy className="h-3.5 w-3.5" />
                                    )}
                                    <span>{t('common.copy')}</span>
                                  </Button>
                                </div>
                                <div className="font-mono text-xs break-all text-foreground">
                                  {artifact.uri}
                                </div>
                              </CardHeader>
                              <CardContent>
                                <JsonViewer value={artifact.meta} maxHeight="160px" />
                              </CardContent>
                            </Card>
                          ))}
                        </div>
                      )}
                    </>
                  ) : null}
                </TabsContent>

                <TabsContent value="deliveries" className="mt-0 space-y-4">
                  {!isSourceTask ? (
                    <div className="flex items-center gap-2 rounded-md border border-dashed px-4 py-6 text-xs text-muted-foreground">
                      <Info className="h-4 w-4 shrink-0" />
                      <span>{t('tasks.drawer.deliveriesNotSource')}</span>
                    </div>
                  ) : deliveriesQuery.isLoading ? (
                    <div className="space-y-3">
                      <Skeleton className="h-24 w-full" />
                      <Skeleton className="h-40 w-full" />
                    </div>
                  ) : deliveriesQuery.isError ? (
                    <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-xs text-destructive">
                      <span>
                        {
                          extractApiDetail(deliveriesQuery.error, t('tasks.errors.loadFailed'))
                            .message
                        }
                      </span>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        onClick={() => void deliveriesQuery.refetch()}
                      >
                        {t('common.refresh')}
                      </Button>
                    </div>
                  ) : deliveriesQuery.data ? (
                    <>
                      {deliveriesQuery.data.completion && (
                        <Card>
                          <CardHeader className="pb-2">
                            <div className="flex flex-wrap items-center justify-between gap-2">
                              <CardTitle className="text-sm">
                                {t('tasks.drawer.completionTitle')}
                              </CardTitle>
                              <div className="flex items-center gap-1.5">
                                {deliveriesQuery.data.completion.artifact_expired && (
                                  <Badge
                                    variant="outline"
                                    className="border-amber-500/40 text-amber-600"
                                  >
                                    {t('tasks.drawer.artifactExpired')}
                                  </Badge>
                                )}
                                {deliveriesQuery.data.completion.artifact_deleted && (
                                  <Badge variant="destructive">
                                    {t('tasks.drawer.artifactDeleted')}
                                  </Badge>
                                )}
                              </div>
                            </div>
                          </CardHeader>
                          <CardContent className="space-y-3">
                            <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                              <MetadataRow label={t('tasks.drawer.fields.completionId')} mono>
                                {deliveriesQuery.data.completion.completion_id}
                              </MetadataRow>
                              <MetadataRow label={t('tasks.drawer.fields.workerId')} mono>
                                {deliveriesQuery.data.completion.worker_id}
                              </MetadataRow>
                              <MetadataRow label={t('tasks.drawer.completedAt')}>
                                <TimeDisplay
                                  value={deliveriesQuery.data.completion.completed_at_ms}
                                />
                              </MetadataRow>
                            </div>
                            <JsonViewer
                              value={deliveriesQuery.data.completion.summary}
                              maxHeight="160px"
                            />
                          </CardContent>
                        </Card>
                      )}

                      {deliveriesQuery.data.child_source_task_ids.length > 0 && (
                        <div className="space-y-1.5 rounded-md border bg-muted/20 p-3">
                          <div className="text-xs font-medium text-muted-foreground">
                            {t('tasks.drawer.childSourceTasks')}
                          </div>
                          <div className="flex flex-wrap gap-2">
                            {deliveriesQuery.data.child_source_task_ids.map((childId) => (
                              <Button
                                key={childId}
                                type="button"
                                variant="outline"
                                size="sm"
                                className="h-7 font-mono text-xs"
                                onClick={() => navigateToTask(childId)}
                              >
                                <span>{childId}</span>
                                <ExternalLink className="h-3 w-3" />
                              </Button>
                            ))}
                          </div>
                        </div>
                      )}

                      {deliveriesQuery.data.deliveries.length === 0 ? (
                        <div className="rounded-md border border-dashed px-4 py-6 text-center text-xs text-muted-foreground">
                          {t('tasks.drawer.deliveriesEmpty')}
                        </div>
                      ) : (
                        <div className="space-y-3">
                          {deliveriesQuery.data.deliveries.map((item) => (
                            <Card key={item.dispatch_id}>
                              <CardContent className="space-y-2.5 pt-4">
                                <div className="flex flex-wrap items-start justify-between gap-2">
                                  <div className="space-y-1">
                                    <div className="flex flex-wrap items-center gap-2">
                                      <span className="font-mono text-sm font-semibold">
                                        {item.recipient_service}
                                      </span>
                                      <Badge variant="outline" className="font-mono text-[11px]">
                                        {item.step}
                                      </Badge>
                                      <Badge variant="secondary" className="font-mono text-[11px]">
                                        {item.delivery_mode}
                                      </Badge>
                                      <Badge variant="outline" className="font-mono text-[11px]">
                                        {item.dispatch_kind}
                                      </Badge>
                                    </div>
                                    <div className="font-mono text-[11px] text-muted-foreground">
                                      {t('tasks.drawer.targetQueue')}: {item.target_queue}
                                    </div>
                                  </div>

                                  <div className="flex flex-wrap items-center gap-1.5">
                                    <StatusBadge status={item.status} />
                                    <StatusBadge status={item.processing_status} />
                                    {canTaskRerun && item.dispatch_kind === 'normal' && (
                                      <Button
                                        type="button"
                                        variant="outline"
                                        size="sm"
                                        className="h-7 text-xs"
                                        onClick={() => openStepRerunDialog(item)}
                                      >
                                        <RotateCcw className="h-3 w-3" />
                                        <span>{t('tasks.drawer.stepRerun')}</span>
                                      </Button>
                                    )}
                                  </div>
                                </div>

                                <div className="grid grid-cols-1 gap-2 text-xs sm:grid-cols-2">
                                  <div className="rounded bg-muted/30 px-2.5 py-1.5">
                                    <span className="text-muted-foreground">
                                      {t('tasks.drawer.processingTaskLink')}:{' '}
                                    </span>
                                    {renderTaskLinkButton(item.processing_task_id)}
                                  </div>
                                  <div className="rounded bg-muted/30 px-2.5 py-1.5 font-mono text-[11px]">
                                    <span className="font-sans text-muted-foreground">
                                      dispatch_id:{' '}
                                    </span>
                                    {item.dispatch_id}
                                  </div>
                                  {item.kafka_topic && (
                                    <div className="rounded bg-muted/30 px-2.5 py-1.5 font-mono text-[11px] sm:col-span-2">
                                      kafka: {item.kafka_topic}
                                      {item.kafka_delivery_id ? ` (${item.kafka_delivery_id})` : ''}
                                      {item.kafka_published_at_ms !== null && (
                                        <span className="ml-2 font-sans">
                                          <TimeDisplay value={item.kafka_published_at_ms} />
                                        </span>
                                      )}
                                    </div>
                                  )}
                                  {item.rerun_idempotency_key && (
                                    <div className="rounded bg-muted/30 px-2.5 py-1.5 font-mono text-[11px] sm:col-span-2">
                                      idempotency_key: {item.rerun_idempotency_key}
                                    </div>
                                  )}
                                </div>

                                {item.last_error && (
                                  <div className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 font-mono text-xs break-all text-destructive">
                                    {item.last_error}
                                  </div>
                                )}
                              </CardContent>
                            </Card>
                          ))}
                        </div>
                      )}
                    </>
                  ) : null}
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

      {/* Source Rerun Confirmation Dialog */}
      <Dialog open={sourceRerunOpen} onOpenChange={setSourceRerunOpen}>
        <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>{t('tasks.drawer.rerunSourceConfirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('tasks.drawer.rerunSourceConfirmDesc', { taskId: detail?.task_id ?? '' })}
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleSourceRerunSubmit} className="space-y-4">
            {sourceRerunError && (
              <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>{sourceRerunError}</span>
              </div>
            )}

            <div className="space-y-1.5">
              <Label htmlFor="source-rerun-key">{t('tasks.submitDialog.idempotencyKey')}</Label>
              <Input
                id="source-rerun-key"
                value={sourceIdempotencyKey}
                onChange={(e) => setSourceIdempotencyKey(e.target.value)}
                placeholder={t('tasks.submitDialog.optionalPlaceholder')}
                className="font-mono text-sm"
              />
            </div>

            <div className="grid grid-cols-2 gap-3">
              <div className="space-y-1.5">
                <Label htmlFor="source-rerun-delay">{t('tasks.submitDialog.delaySeconds')}</Label>
                <Input
                  id="source-rerun-delay"
                  type="number"
                  min={0}
                  value={sourceDelay}
                  onChange={(e) => setSourceDelay(e.target.value)}
                  className="font-mono text-sm"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="source-rerun-priority">{t('tasks.drawer.optionalPriority')}</Label>
                <Input
                  id="source-rerun-priority"
                  type="number"
                  min={0}
                  max={9}
                  value={sourcePriority}
                  onChange={(e) => setSourcePriority(e.target.value)}
                  placeholder="0-9"
                  className="font-mono text-sm"
                />
              </div>
            </div>

            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setSourceRerunOpen(false)}
                disabled={sourceRerunMutation.isPending}
              >
                {t('common.cancel')}
              </Button>
              <Button type="submit" disabled={sourceRerunMutation.isPending}>
                {t('common.confirm')}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>

      {/* Step Rerun Confirmation Dialog */}
      <Dialog
        open={Boolean(stepTarget)}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) setStepTarget(null)
        }}
      >
        <DialogContent className="max-h-[90vh] overflow-y-auto sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>{t('tasks.drawer.stepRerunConfirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('tasks.drawer.stepRerunConfirmDesc', {
                service: stepTarget?.recipient_service ?? '',
                step: stepTarget?.step ?? '',
              })}
            </DialogDescription>
          </DialogHeader>
          <form onSubmit={handleStepRerunSubmit} className="space-y-4">
            {stepRerunError && (
              <div className="space-y-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2.5 text-xs text-destructive">
                <div className="flex items-start gap-2">
                  <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                  <span>{stepRerunError.message}</span>
                </div>
                {stepRerunError.isArtifactGone && (
                  <div className="flex flex-wrap items-center justify-between gap-2 border-t border-destructive/20 pt-2">
                    <span>{t('tasks.drawer.artifactGoneGuidance')}</span>
                    {canShowRerunSource && (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-7 text-xs"
                        onClick={() => {
                          setStepTarget(null)
                          openSourceRerunDialog()
                        }}
                      >
                        {t('tasks.drawer.rerunSource')}
                      </Button>
                    )}
                  </div>
                )}
              </div>
            )}

            <div className="space-y-1.5">
              <Label htmlFor="step-rerun-key">{t('tasks.drawer.stepIdempotencyKey')}</Label>
              <Input
                id="step-rerun-key"
                value={stepIdempotencyKey}
                onChange={(e) => setStepIdempotencyKey(e.target.value)}
                maxLength={128}
                className="font-mono text-sm"
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="step-rerun-priority">{t('tasks.drawer.optionalPriority')}</Label>
              <Input
                id="step-rerun-priority"
                type="number"
                min={0}
                max={9}
                value={stepPriority}
                onChange={(e) => setStepPriority(e.target.value)}
                placeholder="0-9"
                className="font-mono text-sm"
              />
            </div>

            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setStepTarget(null)}
                disabled={stepRerunMutation.isPending}
              >
                {t('common.cancel')}
              </Button>
              <Button type="submit" disabled={stepRerunMutation.isPending}>
                {t('common.confirm')}
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  )
}
