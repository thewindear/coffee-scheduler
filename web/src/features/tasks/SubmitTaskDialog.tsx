import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertTriangle, Send } from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { fetchQueues } from '@/api/queues'
import { type TaskSubmitRequest, submitTask } from '@/api/tasks'
import { JsonEditor } from '@/components/common/JsonEditor'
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
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { hasPermission } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'
import { extractApiDetail, getGrantQueues, parseJsonObject } from './taskUtils'

interface SubmitTaskDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  defaultQueue?: string
  onSubmitted?: (taskId: string) => void
}


export function SubmitTaskDialog({
  open,
  onOpenChange,
  defaultQueue,
  onSubmitted,
}: SubmitTaskDialogProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const canMonitor = hasPermission(identity, 'monitor')

  const [queue, setQueue] = useState(defaultQueue ?? '')
  const [businessId, setBusinessId] = useState(identity?.business_id ?? '')
  const [priority, setPriority] = useState('5')
  const [delaySeconds, setDelaySeconds] = useState('0')
  const [runAtMs, setRunAtMs] = useState('')
  const [maxRetries, setMaxRetries] = useState('3')
  const [leaseSeconds, setLeaseSeconds] = useState('60')
  const [idempotencyKey, setIdempotencyKey] = useState('')
  const [payloadText, setPayloadText] = useState('{\n  \n}')
  const [openAfterSubmit, setOpenAfterSubmit] = useState(false)
  const [formError, setFormError] = useState<string | null>(null)

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: () => fetchQueues(),
    enabled: open && canMonitor,
  })

  const knownQueues = useMemo(() => {
    const set = new Set<string>(getGrantQueues(identity, ['submit', 'task_read']))
    for (const q of queuesQuery.data ?? []) {
      if (q.queue) set.add(q.queue)
    }
    if (defaultQueue) set.add(defaultQueue)
    return Array.from(set).sort((a, b) => a.localeCompare(b))
  }, [identity, queuesQuery.data, defaultQueue])

  const wasOpenRef = useRef(false)

  useEffect(() => {
    if (!wasOpenRef.current && open) {
      setFormError(null)
      if (defaultQueue) {
        setQueue(defaultQueue)
      }
      if (identity?.business_id) {
        setBusinessId((prev) => prev || identity.business_id || '')
      }
    }
    wasOpenRef.current = open
  }, [open, defaultQueue, identity?.business_id])

  const submitMutation = useMutation({
    mutationFn: submitTask,
    onSuccess: (data) => {
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      const message = data.deduplicated
        ? t('tasks.submitDialog.deduplicated', { taskId: data.task_id })
        : t('tasks.submitDialog.success', { taskId: data.task_id })

      toast.success(message, {
        action: onSubmitted
          ? {
              label: t('tasks.submitDialog.viewTask'),
              onClick: () => onSubmitted(data.task_id),
            }
          : undefined,
      })
      onOpenChange(false)
      if (openAfterSubmit) {
        onSubmitted?.(data.task_id)
      }
    },
    onError: (err) => {
      const detail = extractApiDetail(err, t('tasks.submitDialog.submitFailed'))
      setFormError(detail.message)
    },
  })

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)

    const parsedPayload = parseJsonObject(payloadText, true)
    if (!parsedPayload) {
      setFormError(t('tasks.submitDialog.invalidJsonObject'))
      return
    }

    const trimmedPriority = priority.trim()
    const parsedPriority = trimmedPriority === '' ? Number.NaN : Number(trimmedPriority)
    if (!Number.isInteger(parsedPriority) || parsedPriority < 0 || parsedPriority > 9) {
      setFormError(t('tasks.submitDialog.invalidPriority'))
      return
    }

    const trimmedDelay = delaySeconds.trim()
    const parsedDelay = trimmedDelay === '' ? Number.NaN : Number(trimmedDelay)
    if (!Number.isInteger(parsedDelay) || parsedDelay < 0) {
      setFormError(t('tasks.submitDialog.invalidDelay'))
      return
    }

    let parsedRunAtMs: number | undefined
    if (runAtMs.trim()) {
      const n = Number(runAtMs.trim())
      if (!Number.isInteger(n) || n < 0) {
        setFormError(t('tasks.submitDialog.invalidRunAtMs'))
        return
      }
      parsedRunAtMs = n
    }

    const trimmedMaxRetries = maxRetries.trim()
    const parsedMaxRetries = trimmedMaxRetries === '' ? Number.NaN : Number(trimmedMaxRetries)
    if (!Number.isInteger(parsedMaxRetries) || parsedMaxRetries < 0 || parsedMaxRetries > 20) {
      setFormError(t('tasks.submitDialog.invalidMaxRetries'))
      return
    }

    const trimmedLeaseSeconds = leaseSeconds.trim()
    const parsedLeaseSeconds =
      trimmedLeaseSeconds === '' ? Number.NaN : Number(trimmedLeaseSeconds)
    if (
      !Number.isInteger(parsedLeaseSeconds) ||
      parsedLeaseSeconds < 1 ||
      parsedLeaseSeconds > 86400
    ) {
      setFormError(t('tasks.submitDialog.invalidLeaseSeconds'))
      return
    }

    const trimmedQueue = queue.trim()
    if (!trimmedQueue || trimmedQueue.length > 64) {
      setFormError(t('tasks.submitDialog.invalidQueue'))
      return
    }

    const req: TaskSubmitRequest = {
      queue: trimmedQueue,
      payload: parsedPayload,
      priority: parsedPriority,
      delay_seconds: parsedDelay,
      max_retries: parsedMaxRetries,
      lease_seconds: parsedLeaseSeconds,
    }

    if (parsedRunAtMs !== undefined) {
      req.run_at_ms = parsedRunAtMs
    }

    const trimmedBiz = businessId.trim()
    if (trimmedBiz) {
      if (trimmedBiz.length > 64) {
        setFormError(t('tasks.submitDialog.invalidBusinessId'))
        return
      }
      req.business_id = trimmedBiz
    }

    const trimmedIdempotency = idempotencyKey.trim()
    if (trimmedIdempotency) {
      if (trimmedIdempotency.length > 128) {
        setFormError(t('tasks.submitDialog.invalidIdempotencyKey'))
        return
      }
      req.idempotency_key = trimmedIdempotency
    }

    submitMutation.mutate(req)
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[90vh] overflow-x-hidden overflow-y-auto sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{t('tasks.submitDialog.title')}</DialogTitle>
          <DialogDescription>{t('tasks.submitDialog.description')}</DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="min-w-0 space-y-4">
          {formError && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{formError}</span>
            </div>
          )}

          <div className="space-y-1.5">
            <Label htmlFor="submit-task-queue">{t('tasks.submitDialog.queue')}</Label>
            <div className="flex flex-col gap-2 sm:flex-row">
              <Input
                id="submit-task-queue"
                value={queue}
                onChange={(e) => setQueue(e.target.value)}
                placeholder={t('tasks.submitDialog.queuePlaceholder')}
                className="flex-1 font-mono text-sm"
              />
              {knownQueues.length > 0 && (
                <Select
                  value={knownQueues.includes(queue) ? queue : undefined}
                  onValueChange={(val) => setQueue(val)}
                >
                  <SelectTrigger className="w-full font-mono text-xs sm:w-48">
                    <SelectValue placeholder={t('tasks.submitDialog.pickQueue')} />
                  </SelectTrigger>
                  <SelectContent>
                    {knownQueues.map((q) => (
                      <SelectItem key={q} value={q} className="font-mono text-xs">
                        {q}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            </div>
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="submit-business-id">{t('tasks.submitDialog.businessId')}</Label>
              <Input
                id="submit-business-id"
                value={businessId}
                onChange={(e) => setBusinessId(e.target.value)}
                placeholder={t('tasks.submitDialog.optionalPlaceholder')}
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="submit-idempotency-key">
                {t('tasks.submitDialog.idempotencyKey')}
              </Label>
              <Input
                id="submit-idempotency-key"
                value={idempotencyKey}
                onChange={(e) => setIdempotencyKey(e.target.value)}
                placeholder={t('tasks.submitDialog.optionalPlaceholder')}
                className="font-mono text-sm"
              />
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3 sm:grid-cols-5">
            <div className="space-y-1.5">
              <Label htmlFor="submit-priority">{t('tasks.submitDialog.priority')}</Label>
              <Input
                id="submit-priority"
                type="number"
                min={0}
                max={9}
                value={priority}
                onChange={(e) => setPriority(e.target.value)}
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="submit-delay-seconds">{t('tasks.submitDialog.delaySeconds')}</Label>
              <Input
                id="submit-delay-seconds"
                type="number"
                min={0}
                value={delaySeconds}
                onChange={(e) => setDelaySeconds(e.target.value)}
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="submit-run-at-ms">{t('tasks.submitDialog.runAtMs')}</Label>
              <Input
                id="submit-run-at-ms"
                type="number"
                min={0}
                value={runAtMs}
                onChange={(e) => setRunAtMs(e.target.value)}
                placeholder="ms"
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="submit-max-retries">{t('tasks.submitDialog.maxRetries')}</Label>
              <Input
                id="submit-max-retries"
                type="number"
                min={0}
                max={20}
                value={maxRetries}
                onChange={(e) => setMaxRetries(e.target.value)}
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="submit-lease-seconds">{t('tasks.submitDialog.leaseSeconds')}</Label>
              <Input
                id="submit-lease-seconds"
                type="number"
                min={1}
                max={86400}
                value={leaseSeconds}
                onChange={(e) => setLeaseSeconds(e.target.value)}
                className="font-mono text-sm"
              />
            </div>
          </div>

          <div className="min-w-0 space-y-1.5">
            <Label>{t('tasks.submitDialog.payload')}</Label>
            <JsonEditor
              value={payloadText}
              onChange={setPayloadText}
              minHeight="150px"
              maxHeight="260px"
            />
          </div>

          {onSubmitted && (
            <label className="flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
              <Checkbox
                checked={openAfterSubmit}
                onCheckedChange={(checked) => setOpenAfterSubmit(checked === true)}
              />
              <span>{t('tasks.submitDialog.openAfterSubmit')}</span>
            </label>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={submitMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={submitMutation.isPending}>
              <Send className="h-4 w-4" />
              <span>
                {submitMutation.isPending
                  ? t('tasks.submitDialog.submitting')
                  : t('tasks.submitDialog.submit')}
              </span>
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
