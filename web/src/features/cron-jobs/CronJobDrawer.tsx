import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertCircle, CalendarClock, CheckCircle2 } from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { apiClient } from '@/api/client'
import {
  type CronJobCreateRequest,
  type CronJobResponse,
  type CronJobUpdateRequest,
  createCronJob,
  updateCronJob,
} from '@/api/cron-jobs'
import { JsonEditor } from '@/components/common/JsonEditor'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { Switch } from '@/components/ui/switch'
import { hasPermission } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import { evaluateCronExpression, extractApiDetail } from './cronUtils'

interface CronJobDrawerProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingJob: CronJobResponse | null
}

function parsePlainJsonObject(raw: string): Record<string, unknown> | null {
  const trimmed = raw.trim()
  if (!trimmed) return {}
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>
    }
    return null
  } catch {
    return null
  }
}

export function CronJobDrawer({ open, onOpenChange, editingJob }: CronJobDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const locale = useUiStore((s) => s.locale)
  const timezone = useUiStore((s) => s.timezone)

  const canMonitor = hasPermission(identity, 'monitor')
  const isEditing = editingJob !== null

  const [name, setName] = useState('')
  const [businessId, setBusinessId] = useState('')
  const [queue, setQueue] = useState('')
  const [priority, setPriority] = useState('5')
  const [cronExpr, setCronExpr] = useState('0 2 * * *')
  const [maxRetries, setMaxRetries] = useState('3')
  const [leaseSeconds, setLeaseSeconds] = useState('60')
  const [enabled, setEnabled] = useState(true)
  const [payloadText, setPayloadText] = useState('{}')
  const [formError, setFormError] = useState<string | null>(null)

  useEffect(() => {
    if (!open) return
    setFormError(null)
    if (editingJob) {
      setName(editingJob.name)
      setBusinessId(editingJob.business_id ?? '')
      setQueue(editingJob.queue)
      setPriority(String(editingJob.priority))
      setCronExpr(editingJob.cron_expr)
      setMaxRetries(String(editingJob.max_retries))
      setLeaseSeconds(String(editingJob.lease_seconds))
      setEnabled(editingJob.enabled)
      setPayloadText(JSON.stringify(editingJob.payload ?? {}, null, 2))
    } else {
      setName('')
      setBusinessId('')
      setQueue('')
      setPriority('5')
      setCronExpr('0 2 * * *')
      setMaxRetries('3')
      setLeaseSeconds('60')
      setEnabled(true)
      setPayloadText('{}')
    }
  }, [open, editingJob])

  // Only query /api/v1/queues when the user holds `monitor` permission to avoid 403 error toasts.
  const queuesQuery = useQuery({
    queryKey: ['queues', 'suggestions'],
    queryFn: async () => {
      const res = await apiClient.get<Array<{ queue: string }>>('/api/v1/queues')
      return res.data.map((item) => item.queue)
    },
    enabled: open && canMonitor,
    staleTime: 30_000,
  })

  const cronPreview = useMemo(
    () => evaluateCronExpression(cronExpr, locale, timezone),
    [cronExpr, locale, timezone],
  )

  const parsedPayload = useMemo(() => parsePlainJsonObject(payloadText), [payloadText])
  const payloadValid = parsedPayload !== null

  const createMutation = useMutation({
    mutationFn: (body: CronJobCreateRequest) => createCronJob(body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['cron-jobs'] })
      toast.success(t('cronJobs.toast.created'))
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const updateMutation = useMutation({
    mutationFn: ({ jobId, body }: { jobId: number; body: CronJobUpdateRequest }) =>
      updateCronJob(jobId, body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['cron-jobs'] })
      toast.success(t('cronJobs.toast.updated'))
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const isSubmitting = createMutation.isPending || updateMutation.isPending

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)

    const trimmedName = name.trim()
    const trimmedBusiness = businessId.trim()
    const trimmedQueue = queue.trim()
    const trimmedCron = cronExpr.trim()

    if (!isEditing) {
      if (!trimmedName) {
        setFormError(t('cronJobs.validation.nameRequired'))
        return
      }
      if (trimmedName.length > 128) {
        setFormError(t('cronJobs.validation.nameTooLong'))
        return
      }
      if (trimmedBusiness.length > 64) {
        setFormError(t('cronJobs.validation.businessIdTooLong'))
        return
      }
    }

    if (!trimmedQueue) {
      setFormError(t('cronJobs.validation.queueRequired'))
      return
    }
    if (trimmedQueue.length > 64) {
      setFormError(t('cronJobs.validation.queueTooLong'))
      return
    }

    const trimmedPriority = priority.trim()
    const parsedPriority = Number(trimmedPriority)
    if (
      !trimmedPriority ||
      !Number.isInteger(parsedPriority) ||
      parsedPriority < 0 ||
      parsedPriority > 9
    ) {
      setFormError(t('cronJobs.validation.priorityRange'))
      return
    }

    const trimmedRetries = maxRetries.trim()
    const parsedRetries = Number(trimmedRetries)
    if (
      !trimmedRetries ||
      !Number.isInteger(parsedRetries) ||
      parsedRetries < 0 ||
      parsedRetries > 20
    ) {
      setFormError(t('cronJobs.validation.maxRetriesRange'))
      return
    }

    const trimmedLease = leaseSeconds.trim()
    const parsedLease = Number(trimmedLease)
    if (
      !trimmedLease ||
      !Number.isInteger(parsedLease) ||
      parsedLease < 1 ||
      parsedLease > 86400
    ) {
      setFormError(t('cronJobs.validation.leaseSecondsRange'))
      return
    }

    if (!cronPreview.valid) {
      setFormError(t('cronJobs.validation.cronInvalid'))
      return
    }

    if (parsedPayload === null) {
      setFormError(t('cronJobs.validation.payloadMustBeObject'))
      return
    }

    if (isEditing && editingJob) {
      const patchBody: CronJobUpdateRequest = {
        queue: trimmedQueue,
        priority: parsedPriority,
        cron_expr: trimmedCron,
        payload: parsedPayload,
        max_retries: parsedRetries,
        lease_seconds: parsedLease,
        enabled,
      }
      updateMutation.mutate({ jobId: editingJob.id, body: patchBody })
    } else {
      const createBody: CronJobCreateRequest = {
        name: trimmedName,
        queue: trimmedQueue,
        priority: parsedPriority,
        cron_expr: trimmedCron,
        payload: parsedPayload,
        max_retries: parsedRetries,
        lease_seconds: parsedLease,
        enabled,
      }
      if (trimmedBusiness) {
        createBody.business_id = trimmedBusiness
      }
      createMutation.mutate(createBody)
    }
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="sm:max-w-2xl">
        <SheetHeader>
          <SheetTitle>{isEditing ? t('cronJobs.edit') : t('cronJobs.create')}</SheetTitle>
          <SheetDescription>
            {isEditing ? t('cronJobs.form.readonlyNote') : t('cronJobs.subtitle')}
          </SheetDescription>
        </SheetHeader>

        <form onSubmit={handleSubmit} className="mt-4 flex min-h-0 flex-1 flex-col">
          <div className="flex-1 space-y-4 overflow-y-auto pr-1 pb-4">
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="cron-name">{t('cronJobs.form.name')}</Label>
                <Input
                  id="cron-name"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder={t('cronJobs.form.namePlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="cron-business">{t('cronJobs.form.businessId')}</Label>
                <Input
                  id="cron-business"
                  value={businessId}
                  onChange={(e) => setBusinessId(e.target.value)}
                  placeholder={identity?.business_id || t('cronJobs.form.businessIdPlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="cron-queue">{t('cronJobs.form.queue')}</Label>
                <Input
                  id="cron-queue"
                  list={queuesQuery.data?.length ? 'cron-queue-suggestions' : undefined}
                  value={queue}
                  onChange={(e) => setQueue(e.target.value)}
                  placeholder={t('cronJobs.form.queuePlaceholder')}
                />
                {queuesQuery.data && queuesQuery.data.length > 0 && (
                  <datalist id="cron-queue-suggestions">
                    {queuesQuery.data.map((q) => (
                      <option key={q} value={q} />
                    ))}
                  </datalist>
                )}
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="cron-priority">{t('cronJobs.form.priority')}</Label>
                <Input
                  id="cron-priority"
                  type="number"
                  min={0}
                  max={9}
                  value={priority}
                  onChange={(e) => setPriority(e.target.value)}
                />
              </div>
            </div>

            <div className="space-y-2">
              <Label htmlFor="cron-expr">{t('cronJobs.form.cronExpr')}</Label>
              <Input
                id="cron-expr"
                value={cronExpr}
                onChange={(e) => setCronExpr(e.target.value)}
                placeholder={t('cronJobs.form.cronExprPlaceholder')}
                className={cn(
                  'font-mono',
                  !cronPreview.isEmpty && !cronPreview.valid && 'border-destructive focus-visible:ring-destructive',
                )}
              />
              <p className="text-xs text-muted-foreground">{t('cronJobs.form.cronExprHint')}</p>

              <div
                className={cn(
                  'rounded-lg border p-3 text-xs',
                  cronPreview.isEmpty
                    ? 'border-border bg-muted/30'
                    : cronPreview.valid
                      ? 'border-emerald-500/30 bg-emerald-500/5'
                      : 'border-destructive/50 bg-destructive/5',
                )}
              >
                <div className="mb-2 flex items-center justify-between gap-2">
                  <div className="flex items-center gap-1.5 font-medium">
                    {cronPreview.valid ? (
                      <CheckCircle2 className="h-3.5 w-3.5 text-emerald-600 dark:text-emerald-400" />
                    ) : (
                      <CalendarClock
                        className={cn(
                          'h-3.5 w-3.5',
                          cronPreview.isEmpty ? 'text-muted-foreground' : 'text-destructive',
                        )}
                      />
                    )}
                    <span>{t('cronJobs.preview.title')}</span>
                  </div>
                  <Badge variant="outline" className="text-[10px]">
                    {timezone === 'utc'
                      ? t('cronJobs.preview.timezoneUtc')
                      : t('cronJobs.preview.timezoneLocal')}
                  </Badge>
                </div>

                {cronPreview.isEmpty ? (
                  <p className="text-muted-foreground">{t('cronJobs.preview.emptyCron')}</p>
                ) : !cronPreview.valid ? (
                  <div className="space-y-1 text-destructive">
                    <p className="font-medium">{t('cronJobs.preview.invalidCron')}</p>
                    {cronPreview.errorMessage && (
                      <p className="font-mono text-[11px] opacity-90">{cronPreview.errorMessage}</p>
                    )}
                  </div>
                ) : (
                  <div className="space-y-2">
                    <div>
                      <span className="text-muted-foreground">
                        {t('cronJobs.preview.semanticLabel')}:{' '}
                      </span>
                      <span className="font-medium text-foreground">{cronPreview.description}</span>
                    </div>
                    <div>
                      <div className="mb-1 text-muted-foreground">
                        {t('cronJobs.preview.nextRunsLabel')}:
                      </div>
                      <ul className="grid grid-cols-1 gap-1 font-mono text-[11px] sm:grid-cols-2">
                        {cronPreview.nextRuns.map((runTime, idx) => (
                          <li
                            key={`${runTime}-${idx}`}
                            className="rounded bg-background/80 px-2 py-1 text-foreground tabular-nums"
                          >
                            #{idx + 1} {runTime}
                          </li>
                        ))}
                      </ul>
                    </div>
                  </div>
                )}
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
              <div className="space-y-1.5">
                <Label htmlFor="cron-max-retries">{t('cronJobs.form.maxRetries')}</Label>
                <Input
                  id="cron-max-retries"
                  type="number"
                  min={0}
                  max={20}
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(e.target.value)}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="cron-lease-seconds">{t('cronJobs.form.leaseSeconds')}</Label>
                <Input
                  id="cron-lease-seconds"
                  type="number"
                  min={1}
                  max={86400}
                  value={leaseSeconds}
                  onChange={(e) => setLeaseSeconds(e.target.value)}
                />
              </div>

              <div className="flex flex-col justify-end pb-1.5">
                <div className="flex items-center justify-between rounded-md border px-3 py-1.5">
                  <Label htmlFor="cron-enabled" className="cursor-pointer">
                    {t('cronJobs.form.enabled')}
                  </Label>
                  <Switch id="cron-enabled" checked={enabled} onCheckedChange={setEnabled} />
                </div>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label>{t('cronJobs.form.payload')}</Label>
              <JsonEditor
                value={payloadText}
                onChange={setPayloadText}
                minHeight="140px"
                maxHeight="260px"
              />
              {!payloadValid && (
                <p className="text-xs text-destructive">
                  {t('cronJobs.validation.payloadMustBeObject')}
                </p>
              )}
            </div>

            {formError && (
              <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>{formError}</span>
              </div>
            )}
          </div>

          <div className="flex items-center justify-end gap-2 border-t pt-4">
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={isSubmitting}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="submit"
              disabled={isSubmitting || !cronPreview.valid || !payloadValid}
            >
              {isSubmitting ? t('common.loading') : t('common.save')}
            </Button>
          </div>
        </form>
      </SheetContent>
    </Sheet>
  )
}
