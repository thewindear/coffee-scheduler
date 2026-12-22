import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useNavigate } from '@tanstack/react-router'
import { AlertCircle, Plus } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type EventTypeConfigResponse,
  listEventTypes,
  upsertEventType,
} from '@/api/event-types'
import {
  type AdminQueueResponse,
  type TaskRetentionAction,
  createQueue,
  updateQueue,
} from '@/api/queues'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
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
import { Switch } from '@/components/ui/switch'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { useKnownBusinessIds } from '@/hooks/useKnownBusinessIds'

export type QueueFormMode = 'create' | 'register' | 'edit'

interface QueueFormDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  mode: QueueFormMode
  initialQueue: AdminQueueResponse | null
}

export function QueueFormDialog({
  open,
  onOpenChange,
  mode,
  initialQueue,
}: QueueFormDialogProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const navigate = useNavigate()
  const isQueueReadOnly = mode === 'edit' || mode === 'register'
  const knownBusinessIds = useKnownBusinessIds(open)

  const [queueName, setQueueName] = useState('')
  const [businessId, setBusinessId] = useState('')
  const [defaultEventType, setDefaultEventType] = useState('')
  const [description, setDescription] = useState('')
  const [defaultMaxRetries, setDefaultMaxRetries] = useState('')
  const [defaultLeaseSeconds, setDefaultLeaseSeconds] = useState('')
  const [retentionValue, setRetentionValue] = useState('')
  const [retentionUnit, setRetentionUnit] = useState<'days' | 'hours'>('days')
  const [retentionAction, setRetentionAction] = useState<'' | TaskRetentionAction>('')
  const [paused, setPaused] = useState(false)
  const [formError, setFormError] = useState<string | null>(null)
  const [quickCreateOpen, setQuickCreateOpen] = useState(false)
  const [quickEventType, setQuickEventType] = useState('')
  const [quickCreateError, setQuickCreateError] = useState<string | null>(null)

  const trimmedBiz = businessId.trim()
  const eventTypesQuery = useQuery({
    queryKey: ['event-types', { business_id: trimmedBiz }],
    queryFn: () => listEventTypes({ business_id: trimmedBiz }),
    enabled: open && trimmedBiz.length > 0,
  })

  useEffect(() => {
    if (!open) return
    if (initialQueue) {
      setQueueName(initialQueue.queue)
      setBusinessId(initialQueue.business_id ?? '')
      setDefaultEventType(initialQueue.default_event_type ?? '')
      setDescription(initialQueue.description ?? '')
      setDefaultMaxRetries(
        initialQueue.default_max_retries !== null ? String(initialQueue.default_max_retries) : '',
      )
      setDefaultLeaseSeconds(
        initialQueue.default_lease_seconds !== null
          ? String(initialQueue.default_lease_seconds)
          : '',
      )
      const sec = initialQueue.task_retention_seconds
      if (sec === null || sec === undefined) {
        setRetentionValue('')
        setRetentionUnit('days')
      } else if (sec === 0) {
        setRetentionValue('0')
        setRetentionUnit('days')
      } else if (sec % 86400 === 0) {
        setRetentionValue(String(sec / 86400))
        setRetentionUnit('days')
      } else {
        setRetentionValue(String(Math.round((sec / 3600) * 100) / 100))
        setRetentionUnit('hours')
      }
      setRetentionAction(initialQueue.task_retention_action ?? '')
      setPaused(initialQueue.paused)
    } else {
      setQueueName('')
      setBusinessId('')
      setDefaultEventType('')
      setDescription('')
      setDefaultMaxRetries('')
      setDefaultLeaseSeconds('')
      setRetentionValue('')
      setRetentionUnit('days')
      setRetentionAction('')
      setPaused(false)
    }
    setFormError(null)
    setQuickCreateOpen(false)
    setQuickEventType('')
    setQuickCreateError(null)
  }, [open, initialQueue])

  const invalidateQueues = () => {
    void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
    void queryClient.invalidateQueries({ queryKey: ['queues'] })
    void queryClient.invalidateQueries({ queryKey: ['event-types'] })
  }

  const notifyMissingEmitPermissions = (services: string[]) => {
    if (services.length > 0) {
      toast.warning(
        t('queues.form.missingEmitPermWarning', { services: services.join(', ') }),
        {
          duration: 8000,
          action: {
            label: t('queues.actions.grantPermissions'),
            onClick: () => void navigate({ to: '/admin/services' }),
          },
        },
      )
    }
  }

  const createMutation = useMutation({
    mutationFn: (payload: {
      queue: string
      business_id: string | null
      default_event_type: string | null
      description: string | null
      default_max_retries: number | null
      default_lease_seconds: number | null
      task_retention_seconds: number | null
      task_retention_action: TaskRetentionAction | null
      paused: boolean
    }) => createQueue(payload),
    onSuccess: (created) => {
      invalidateQueues()
      toast.success(
        mode === 'register'
          ? t('queues.toast.registered', { queue: created.queue })
          : t('queues.toast.created', { queue: created.queue }),
      )
      notifyMissingEmitPermissions(created.missing_event_emit_services)
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const updateMutation = useMutation({
    mutationFn: (payload: {
      business_id: string | null
      default_event_type: string | null
      description: string | null
      default_max_retries: number | null
      default_lease_seconds: number | null
      task_retention_seconds: number | null
      task_retention_action: TaskRetentionAction | null
      paused: boolean
    }) => updateQueue(initialQueue!.queue, payload),
    onSuccess: (updated) => {
      invalidateQueues()
      toast.success(t('queues.toast.updated', { queue: updated.queue }))
      notifyMissingEmitPermissions(updated.missing_event_emit_services)
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)

    const trimmedQueue = queueName.trim()
    if (!isQueueReadOnly) {
      if (!trimmedQueue) {
        setFormError(t('queues.form.queueRequired'))
        return
      }
      if (trimmedQueue.length > 64 || trimmedQueue.includes('/') || trimmedQueue === '.' || trimmedQueue === '..') {
        setFormError(t('queues.form.queueInvalid'))
        return
      }
    }

    let parsedRetries: number | null = null
    if (defaultMaxRetries.trim() !== '') {
      const val = Number(defaultMaxRetries.trim())
      if (!Number.isInteger(val) || val < 0 || val > 20) {
        setFormError(t('queues.form.retriesRange'))
        return
      }
      parsedRetries = val
    }

    let parsedLease: number | null = null
    if (defaultLeaseSeconds.trim() !== '') {
      const val = Number(defaultLeaseSeconds.trim())
      if (!Number.isInteger(val) || val < 1 || val > 86400) {
        setFormError(t('queues.form.leaseRange'))
        return
      }
      parsedLease = val
    }

    let parsedRetentionSeconds: number | null = null
    if (retentionValue.trim() !== '') {
      const val = Number(retentionValue.trim())
      if (!Number.isInteger(val) || val < 0) {
        setFormError(t('queues.form.taskRetentionRange'))
        return
      }
      parsedRetentionSeconds =
        val === 0 ? 0 : val * (retentionUnit === 'days' ? 86400 : 3600)
    }

    const common = {
      business_id: businessId.trim() ? businessId.trim() : null,
      default_event_type:
        businessId.trim() && defaultEventType.trim() ? defaultEventType.trim() : null,
      description: description.trim() ? description.trim() : null,
      default_max_retries: parsedRetries,
      default_lease_seconds: parsedLease,
      task_retention_seconds: parsedRetentionSeconds,
      task_retention_action: retentionAction === '' ? null : retentionAction,
      paused,
    }

    if (mode === 'edit') {
      updateMutation.mutate(common)
    } else {
      createMutation.mutate({
        queue: isQueueReadOnly ? initialQueue!.queue : trimmedQueue,
        ...common,
      })
    }
  }

  const quickCreateMutation = useMutation({
    mutationFn: ({ biz, eventType }: { biz: string; eventType: string }) =>
      upsertEventType(biz, eventType, { enabled: true }),
    onSuccess: (created) => {
      queryClient.setQueryData<EventTypeConfigResponse[]>(
        ['event-types', { business_id: created.business_id }],
        (prev) => {
          if (!prev) return [created]
          const exists = prev.some((et) => et.event_type === created.event_type)
          return exists
            ? prev.map((et) => (et.event_type === created.event_type ? created : et))
            : [...prev, created]
        },
      )
      void queryClient.invalidateQueries({ queryKey: ['event-types'] })
      setDefaultEventType(created.event_type)
      setQuickCreateOpen(false)
      setQuickEventType('')
      setQuickCreateError(null)
      toast.success(
        t('queues.form.quickCreateEventSuccess', { eventType: created.event_type }),
      )
    },
    onError: (err) => {
      setQuickCreateError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleQuickCreate = () => {
    setQuickCreateError(null)
    if (!trimmedBiz) return
    const nextEvt = quickEventType.trim()
    if (!nextEvt) {
      setQuickCreateError(t('queues.form.quickCreateEventRequired'))
      return
    }
    if (
      nextEvt.length > 64 ||
      nextEvt.includes('/') ||
      nextEvt === '.' ||
      nextEvt === '..'
    ) {
      setQuickCreateError(t('queues.form.quickCreateEventInvalid'))
      return
    }
    const alreadyExists = (eventTypesQuery.data ?? []).some(
      (et) => et.event_type === nextEvt,
    )
    if (alreadyExists) {
      setQuickCreateError(t('queues.form.quickCreateEventExists'))
      return
    }
    quickCreateMutation.mutate({ biz: trimmedBiz, eventType: nextEvt })
  }

  const pending =
    createMutation.isPending || updateMutation.isPending || quickCreateMutation.isPending

  const titleKey =
    mode === 'edit'
      ? 'queues.form.editTitle'
      : mode === 'register'
        ? 'queues.form.registerTitle'
        : 'queues.form.createTitle'
  const descKey =
    mode === 'edit'
      ? 'queues.form.editDesc'
      : mode === 'register'
        ? 'queues.form.registerDesc'
        : 'queues.form.createDesc'

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{t(titleKey)}</DialogTitle>
          <DialogDescription>{t(descKey)}</DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <div className="space-y-2">
              <Label htmlFor="queue-name">{t('queues.form.queueName')}</Label>
              <Input
                id="queue-name"
                value={queueName}
                onChange={(e) => setQueueName(e.target.value)}
                placeholder={t('queues.form.queueNamePlaceholder')}
                disabled={isQueueReadOnly || pending}
                className="font-mono text-sm"
              />
            </div>

            <div className="space-y-2">
              <Label htmlFor="queue-biz">{t('queues.form.businessId')}</Label>
              <Input
                id="queue-biz"
                list="queue-business-id-suggestions"
                value={businessId}
                onChange={(e) => {
                  const nextBiz = e.target.value
                  setBusinessId(nextBiz)
                  if (nextBiz.trim() !== businessId.trim()) {
                    setDefaultEventType('')
                    setQuickCreateOpen(false)
                    setQuickEventType('')
                    setQuickCreateError(null)
                  }
                }}
                placeholder={t('queues.form.businessIdPlaceholder')}
                disabled={pending}
                className="font-mono text-sm"
              />
              <datalist id="queue-business-id-suggestions">
                {knownBusinessIds.map((biz) => (
                  <option key={biz} value={biz} />
                ))}
              </datalist>
            </div>
          </div>

          <div className="space-y-2">
            <div className="flex items-center justify-between gap-2">
              <Label htmlFor="queue-default-event">{t('queues.form.defaultEventType')}</Label>
              {trimmedBiz && (
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  className="h-6 px-2 text-xs text-primary"
                  disabled={pending}
                  onClick={() => {
                    setQuickCreateError(null)
                    setQuickCreateOpen((prev) => !prev)
                  }}
                >
                  <Plus className="h-3.5 w-3.5" />
                  <span>{t('queues.form.quickCreateEventBtn')}</span>
                </Button>
              )}
            </div>
            <Select
              value={defaultEventType || '__none__'}
              onValueChange={(val) => setDefaultEventType(val === '__none__' ? '' : val)}
              disabled={pending || !trimmedBiz}
            >
              <SelectTrigger id="queue-default-event" className="font-mono text-sm">
                <SelectValue
                  placeholder={
                    trimmedBiz
                      ? t('queues.form.defaultEventTypeNone')
                      : t('queues.form.defaultEventTypeNeedBiz')
                  }
                />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="__none__">{t('queues.form.defaultEventTypeNone')}</SelectItem>
                {(eventTypesQuery.data ?? []).map((et) => (
                  <SelectItem key={et.event_type} value={et.event_type}>
                    <div className="flex items-center gap-2">
                      <span className="font-mono">{et.event_type}</span>
                      {et.delivery_modes.includes('kafka') && (
                        <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                          {t('queues.form.deliveryModeKafka')}
                        </Badge>
                      )}
                      {et.delivery_modes.includes('queue') && (
                        <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                          {t('queues.form.deliveryModeQueue')}
                        </Badge>
                      )}
                      {et.delivery_modes.includes('webhook') && (
                        <Badge variant="outline" className="px-1.5 py-0 text-[10px]">
                          {t('queues.form.deliveryModeWebhook')}
                        </Badge>
                      )}
                    </div>
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {trimmedBiz &&
              !eventTypesQuery.isLoading &&
              !eventTypesQuery.isError &&
              (eventTypesQuery.data?.length ?? 0) === 0 &&
              !quickCreateOpen && (
                <div className="flex items-center justify-between gap-2 rounded-md border border-dashed bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                  <span>{t('queues.form.quickCreateEventEmpty', { businessId: trimmedBiz })}</span>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 shrink-0 px-2 text-xs"
                    disabled={pending}
                    onClick={() => {
                      setQuickCreateError(null)
                      setQuickCreateOpen(true)
                    }}
                  >
                    <Plus className="h-3 w-3" />
                    <span>{t('queues.form.quickCreateEventBtn')}</span>
                  </Button>
                </div>
              )}
            {quickCreateOpen && trimmedBiz && (
              <div className="space-y-2 rounded-md border bg-muted/30 p-3">
                <div className="text-xs font-medium">
                  {t('queues.form.quickCreateEventTitle', { businessId: trimmedBiz })}
                </div>
                <div className="flex items-center gap-2">
                  <Input
                    value={quickEventType}
                    onChange={(e) => setQuickEventType(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') {
                        e.preventDefault()
                        handleQuickCreate()
                      }
                    }}
                    placeholder={t('queues.form.quickCreateEventPlaceholder')}
                    disabled={pending}
                    className="h-8 font-mono text-xs"
                  />
                  <Button
                    type="button"
                    size="sm"
                    className="h-8 shrink-0 px-3 text-xs"
                    disabled={pending}
                    onClick={handleQuickCreate}
                  >
                    {quickCreateMutation.isPending
                      ? t('queues.form.saving')
                      : t('queues.form.quickCreateEventSubmit')}
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-8 shrink-0 px-2 text-xs"
                    disabled={pending}
                    onClick={() => {
                      setQuickCreateOpen(false)
                      setQuickEventType('')
                      setQuickCreateError(null)
                    }}
                  >
                    {t('common.cancel')}
                  </Button>
                </div>
                {quickCreateError && (
                  <p className="text-xs text-destructive">{quickCreateError}</p>
                )}
              </div>
            )}
            <p className="text-xs text-muted-foreground">
              {trimmedBiz ? t('queues.form.defaultEventTypeHint') : t('queues.form.defaultEventTypeNeedBiz')}
            </p>
          </div>

          <div className="space-y-2">
            <Label htmlFor="queue-desc">{t('queues.form.description')}</Label>
            <Input
              id="queue-desc"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder={t('queues.form.descriptionPlaceholder')}
              disabled={pending}
              maxLength={256}
            />
          </div>

          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <div className="space-y-2">
              <Label htmlFor="queue-retries">{t('queues.form.defaultMaxRetries')}</Label>
              <Input
                id="queue-retries"
                type="number"
                min={0}
                max={20}
                value={defaultMaxRetries}
                onChange={(e) => setDefaultMaxRetries(e.target.value)}
                placeholder={t('queues.form.fallbackPlaceholder')}
                disabled={pending}
                className="font-mono text-sm"
              />
            </div>

            <div className="space-y-2">
              <Label htmlFor="queue-lease">{t('queues.form.defaultLeaseSeconds')}</Label>
              <Input
                id="queue-lease"
                type="number"
                min={1}
                max={86400}
                value={defaultLeaseSeconds}
                onChange={(e) => setDefaultLeaseSeconds(e.target.value)}
                placeholder={t('queues.form.fallbackPlaceholder')}
                disabled={pending}
                className="font-mono text-sm"
              />
            </div>
          </div>

          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <div className="space-y-2">
              <Label htmlFor="queue-retention">{t('queues.form.taskRetention')}</Label>
              <div className="flex items-center gap-2">
                <Input
                  id="queue-retention"
                  type="number"
                  min={0}
                  step={1}
                  value={retentionValue}
                  onChange={(e) => setRetentionValue(e.target.value)}
                  placeholder={t('queues.form.taskRetentionPlaceholder')}
                  disabled={pending}
                  className="font-mono text-sm"
                />
                <Select
                  value={retentionUnit}
                  onValueChange={(val) => setRetentionUnit(val as 'days' | 'hours')}
                  disabled={pending}
                >
                  <SelectTrigger className="w-24 shrink-0 text-sm">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="days">{t('queues.form.unitDays')}</SelectItem>
                    <SelectItem value="hours">{t('queues.form.unitHours')}</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <p className="text-xs text-muted-foreground">{t('queues.form.taskRetentionHint')}</p>
            </div>

            <div className="space-y-2">
              <Label htmlFor="queue-retention-action">{t('queues.form.taskRetentionAction')}</Label>
              <Select
                value={retentionAction || '__inherit__'}
                onValueChange={(val) =>
                  setRetentionAction(val === '__inherit__' ? '' : (val as TaskRetentionAction))
                }
                disabled={pending}
              >
                <SelectTrigger id="queue-retention-action" className="text-sm">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="__inherit__">
                    {t('queues.form.taskRetentionActionInherit')}
                  </SelectItem>
                  <SelectItem value="expire">
                    {t('queues.form.taskRetentionActionExpire')}
                  </SelectItem>
                  <SelectItem value="delete">
                    {t('queues.form.taskRetentionActionDelete')}
                  </SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="flex items-center justify-between rounded-md border p-3">
            <div className="space-y-0.5 pr-4">
              <Label htmlFor="queue-paused" className="text-sm font-medium">
                {t('queues.form.paused')}
              </Label>
              <p className="text-xs text-muted-foreground">{t('queues.form.pausedHint')}</p>
            </div>
            <Switch
              id="queue-paused"
              checked={paused}
              onCheckedChange={setPaused}
              disabled={pending}
            />
          </div>

          {formError && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{formError}</span>
            </div>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={pending}
            >
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={pending}>
              {pending ? t('queues.form.saving') : t('common.save')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
