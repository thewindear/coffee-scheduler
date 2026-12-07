import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { type SubscriptionCreateRequest, createSubscription } from '@/api/subscriptions'
import { listEventTypes } from '@/api/event-types'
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
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { useAuthStore } from '@/stores/authStore'

interface CreateSubscriptionDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
}

export function CreateSubscriptionDialog({ open, onOpenChange }: CreateSubscriptionDialogProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const isManualKafkaTopicMode = identity?.kafka_auto_create_topics === false
  const defaultKafkaPartitions = identity?.kafka_default_partitions ?? 3

  const [businessId, setBusinessId] = useState('')
  const [eventType, setEventType] = useState('')
  const [recipientService, setRecipientService] = useState('')
  const [step, setStep] = useState('')
  const [deliveryMode, setDeliveryMode] = useState<'queue' | 'kafka'>('queue')
  const [queue, setQueue] = useState('')
  const [kafkaGroupId, setKafkaGroupId] = useState('')
  const [formError, setFormError] = useState<string | null>(null)

  const types = useQuery({
    queryKey: ['event-types', { business_id: businessId.trim() }],
    queryFn: () => listEventTypes({ business_id: businessId.trim() }),
    enabled: open && Boolean(businessId.trim()),
  })

  useEffect(() => {
    if (!open) return
    setBusinessId('')
    setEventType('')
    setRecipientService('')
    setStep('')
    setDeliveryMode('queue')
    setQueue('')
    setKafkaGroupId('')
    setFormError(null)
  }, [open])

  const createMutation = useMutation({
    mutationFn: (body: SubscriptionCreateRequest) => createSubscription(body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['subscriptions'] })
      toast.success(t('subscriptions.toast.created'))
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)

    const biz = businessId.trim()
    const type = eventType.trim()
    const svc = recipientService.trim()
    const stp = step.trim()
    const q = queue.trim()
    const grp = kafkaGroupId.trim()

    if (!biz || !type || !svc || !stp || (deliveryMode === 'queue' && !q)) {
      setFormError(t('subscriptions.validation.allFieldsRequired'))
      return
    }

    if (
      biz.length > 64 ||
      type.length > 64 ||
      svc.length > 64 ||
      stp.length > 64 ||
      (deliveryMode === 'queue' && q.length > 64) ||
      (deliveryMode === 'kafka' && grp.length > 128)
    ) {
      setFormError(t('subscriptions.validation.maxLength64'))
      return
    }

    if ([biz, type, svc, stp].some((seg) => seg.includes('/') || seg === '.' || seg === '..')) {
      setFormError(t('subscriptions.validation.noSlashAllowed'))
      return
    }

    createMutation.mutate(
      deliveryMode === 'kafka'
        ? {
            business_id: biz,
            event_type: type,
            recipient_service: svc,
            step: stp,
            delivery_mode: 'kafka',
            kafka_group_id: grp || null,
          }
        : {
            business_id: biz,
            event_type: type,
            recipient_service: svc,
            step: stp,
            delivery_mode: 'queue',
            queue: q,
          },
    )
  }

  const selectedEventTypeConfig = types.data?.find((cfg) => cfg.event_type === eventType)
  const effectiveKafkaTopic =
    selectedEventTypeConfig?.kafka_topic ||
    (businessId.trim() && eventType.trim()
      ? `cs.events.${businessId.trim()}.${eventType.trim()}`
      : 'cs.events.<business_id>.<event_type>')
  const effectiveKafkaPartitions = String(
    selectedEventTypeConfig?.kafka_partitions ?? defaultKafkaPartitions,
  )

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{t('subscriptions.dialog.title')}</DialogTitle>
          <DialogDescription>{t('subscriptions.dialog.description')}</DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="sub-business-id">{t('subscriptions.dialog.businessId')}</Label>
              <Input
                id="sub-business-id"
                value={businessId}
                onChange={(e) => {
                  setBusinessId(e.target.value)
                  setEventType('')
                }}
                placeholder={t('subscriptions.dialog.businessIdPlaceholder')}
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="sub-event-type">{t('subscriptions.dialog.eventType')}</Label>
              <select
                id="sub-event-type"
                className="h-9 w-full rounded-md border bg-background px-3 text-sm"
                required
                value={eventType}
                disabled={!types.data}
                onChange={(e) => setEventType(e.target.value)}
              >
                <option value="">{t('subscriptions.dialog.eventTypePlaceholder')}</option>
                {types.data
                  ?.filter((cfg) => cfg.enabled)
                  .map((cfg) => (
                    <option key={cfg.event_type} value={cfg.event_type}>
                      {cfg.event_type}
                    </option>
                  ))}
              </select>
              {types.isError && (
                <p role="alert">{extractApiDetail(types.error, t('errors.unknown'))}</p>
              )}
            </div>
          </div>

          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="sub-recipient">{t('subscriptions.dialog.recipientService')}</Label>
              <Input
                id="sub-recipient"
                value={recipientService}
                onChange={(e) => setRecipientService(e.target.value)}
                placeholder={t('subscriptions.dialog.recipientServicePlaceholder')}
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="sub-step">{t('subscriptions.dialog.step')}</Label>
              <Input
                id="sub-step"
                value={step}
                onChange={(e) => setStep(e.target.value)}
                placeholder={t('subscriptions.dialog.stepPlaceholder')}
              />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label>{t('subscriptions.dialog.deliveryMode')}</Label>
            <div className="grid grid-cols-2 gap-2">
              <Button
                type="button"
                variant={deliveryMode === 'queue' ? 'default' : 'outline'}
                size="sm"
                onClick={() => setDeliveryMode('queue')}
              >
                {t('subscriptions.mode.queue')}
              </Button>
              <Button
                type="button"
                variant={deliveryMode === 'kafka' ? 'default' : 'outline'}
                size="sm"
                onClick={() => setDeliveryMode('kafka')}
              >
                {t('subscriptions.mode.kafka')}
              </Button>
            </div>
          </div>

          {deliveryMode === 'queue' ? (
            <div className="space-y-1.5">
              <Label htmlFor="sub-queue">{t('subscriptions.dialog.queue')}</Label>
              <Input
                id="sub-queue"
                value={queue}
                onChange={(e) => setQueue(e.target.value)}
                placeholder={t('subscriptions.dialog.queuePlaceholder')}
                className="font-mono"
              />
            </div>
          ) : (
            <div className="space-y-1.5">
              <Label htmlFor="sub-kafka-group">{t('subscriptions.dialog.kafkaGroupId')}</Label>
              <Input
                id="sub-kafka-group"
                value={kafkaGroupId}
                onChange={(e) => setKafkaGroupId(e.target.value)}
                placeholder={
                  businessId.trim() && recipientService.trim() && step.trim()
                    ? `cs.${businessId.trim()}.${recipientService.trim()}.${step.trim()}`
                    : t('subscriptions.dialog.kafkaGroupIdPlaceholder')
                }
                className="font-mono text-xs"
              />
              <p className="text-[11px] text-muted-foreground">
                {t('subscriptions.dialog.kafkaConfigHint')}
              </p>
              {isManualKafkaTopicMode && (
                <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-xs text-destructive">
                  <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
                  <span>
                    {t('subscriptions.dialog.manualKafkaTopicNotice', {
                      topic: effectiveKafkaTopic,
                      partitions: effectiveKafkaPartitions,
                    })}
                  </span>
                </div>
              )}
            </div>
          )}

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
              disabled={createMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={createMutation.isPending}>
              {createMutation.isPending ? t('common.loading') : t('common.confirm')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
