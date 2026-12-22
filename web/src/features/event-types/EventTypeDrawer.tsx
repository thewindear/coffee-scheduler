import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertCircle, Plus, Trash2 } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type EventTypeConfigResponse,
  type EventTypeUpsertRequest,
  upsertEventType,
} from '@/api/event-types'
import {
  type SubscriptionResponse,
  listSubscriptions,
  updateSubscriptionEnabled,
} from '@/api/subscriptions'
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
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { DeleteSubscriptionDialog } from '@/features/subscriptions/DeleteSubscriptionDialog'
import { useKnownBusinessIds } from '@/hooks/useKnownBusinessIds'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'

interface EventTypeDrawerProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingConfig: EventTypeConfigResponse | null
  onAddSubscription?: (target: { business_id: string; event_type: string }) => void
  suppressOutsideDismiss?: boolean
}

function subscriptionRowKey(sub: SubscriptionResponse): string {
  return `${sub.recipient_service}\u0000${sub.step}`
}

function parseOptionalPositiveInt(raw: string): { valid: boolean; value: number | null } {
  const trimmed = raw.trim()
  if (!trimmed) return { valid: true, value: null }
  const parsed = Number(trimmed)
  if (!Number.isInteger(parsed) || parsed < 1) {
    return { valid: false, value: null }
  }
  return { valid: true, value: parsed }
}

export function EventTypeDrawer({
  open,
  onOpenChange,
  editingConfig,
  onAddSubscription,
  suppressOutsideDismiss = false,
}: EventTypeDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const isEditing = editingConfig !== null
  const knownBusinessIds = useKnownBusinessIds(open && !isEditing)
  const isManualKafkaTopicMode = identity?.kafka_auto_create_topics === false
  const defaultKafkaPartitions = identity?.kafka_default_partitions ?? 3

  const [businessId, setBusinessId] = useState('')
  const [eventType, setEventType] = useState('')
  const [enabled, setEnabled] = useState(true)
  const [kafkaTopic, setKafkaTopic] = useState('')
  const [kafkaPartitions, setKafkaPartitions] = useState('')
  const [retentionSeconds, setRetentionSeconds] = useState('')
  const [e2eTimeoutSeconds, setE2eTimeoutSeconds] = useState('')
  const [formError, setFormError] = useState<string | null>(null)
  const [togglingKey, setTogglingKey] = useState<string | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<SubscriptionResponse | null>(null)

  const subscriptionsQuery = useQuery({
    queryKey: [
      'subscriptions',
      {
        business_id: editingConfig?.business_id ?? '',
        event_type: editingConfig?.event_type ?? '',
      },
    ],
    queryFn: () =>
      listSubscriptions({
        business_id: editingConfig!.business_id,
        event_type: editingConfig!.event_type,
      }),
    enabled: open && isEditing && Boolean(editingConfig),
  })

  const toggleSubscriptionMutation = useMutation({
    mutationFn: ({ sub, nextEnabled }: { sub: SubscriptionResponse; nextEnabled: boolean }) =>
      updateSubscriptionEnabled(sub.business_id, sub.event_type, sub.recipient_service, sub.step, {
        enabled: nextEnabled,
      }),
    onMutate: ({ sub }) => {
      setTogglingKey(subscriptionRowKey(sub))
    },
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: ['subscriptions'] })
      void queryClient.invalidateQueries({ queryKey: ['event-types'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      toast.success(
        updated.enabled
          ? t('eventTypes.subscriptions.toggledOn', {
              service: updated.recipient_service,
              step: updated.step,
            })
          : t('eventTypes.subscriptions.toggledOff', {
              service: updated.recipient_service,
              step: updated.step,
            }),
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
    onSettled: () => {
      setTogglingKey(null)
    },
  })

  useEffect(() => {
    if (!open) return
    setFormError(null)
    if (editingConfig) {
      setBusinessId(editingConfig.business_id)
      setEventType(editingConfig.event_type)
      setEnabled(editingConfig.enabled)
      setKafkaTopic(editingConfig.kafka_topic ?? '')
      setKafkaPartitions(
        editingConfig.kafka_partitions != null ? String(editingConfig.kafka_partitions) : '',
      )
      setRetentionSeconds(
        editingConfig.artifact_retention_seconds !== null
          ? String(editingConfig.artifact_retention_seconds)
          : '',
      )
      setE2eTimeoutSeconds(
        editingConfig.e2e_timeout_seconds !== null
          ? String(editingConfig.e2e_timeout_seconds)
          : '',
      )
    } else {
      setBusinessId('')
      setEventType('')
      setEnabled(true)
      setKafkaTopic('')
      setKafkaPartitions('')
      setRetentionSeconds('')
      setE2eTimeoutSeconds('')
    }
  }, [open, editingConfig])

  const upsertMutation = useMutation({
    mutationFn: ({
      biz,
      type,
      body,
    }: {
      biz: string
      type: string
      body: EventTypeUpsertRequest
    }) => upsertEventType(biz, type, body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['event-types'] })
      toast.success(t('eventTypes.toast.saved'))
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

    if (!biz) {
      setFormError(t('eventTypes.validation.businessIdRequired'))
      return
    }
    if (!type) {
      setFormError(t('eventTypes.validation.eventTypeRequired'))
      return
    }
    if (
      biz.length > 64 ||
      type.length > 64 ||
      biz.includes('/') ||
      type.includes('/') ||
      biz === '.' ||
      biz === '..' ||
      type === '.' ||
      type === '..'
    ) {
      setFormError(t('eventTypes.validation.keySegmentInvalid'))
      return
    }

    const retention = parseOptionalPositiveInt(retentionSeconds)
    if (!retention.valid) {
      setFormError(t('eventTypes.validation.positiveIntRequired'))
      return
    }

    const timeout = parseOptionalPositiveInt(e2eTimeoutSeconds)
    if (!timeout.valid) {
      setFormError(t('eventTypes.validation.positiveIntRequired'))
      return
    }

    const partitions = parseOptionalPositiveInt(kafkaPartitions)
    if (!partitions.valid || (partitions.value !== null && partitions.value > 128)) {
      setFormError(t('eventTypes.validation.kafkaPartitionsRange'))
      return
    }

    upsertMutation.mutate({
      biz,
      type,
      body: {
        enabled,
        kafka_topic: kafkaTopic.trim() ? kafkaTopic.trim() : null,
        kafka_partitions: partitions.value,
        artifact_retention_seconds: retention.value,
        e2e_timeout_seconds: timeout.value,
      },
    })
  }

  const effectiveTopic =
    kafkaTopic.trim() ||
    (businessId.trim() && eventType.trim()
      ? `cs.events.${businessId.trim()}.${eventType.trim()}`
      : 'cs.events.<business_id>.<event_type>')
  const effectivePartitions = kafkaPartitions.trim() || String(defaultKafkaPartitions)

  const effectiveSuppressOutsideDismiss = suppressOutsideDismiss || deleteTarget !== null

  return (
    <>
      <Sheet open={open} onOpenChange={onOpenChange}>
        <SheetContent
          className="sm:max-w-3xl"
          onInteractOutside={(e) => {
            if (effectiveSuppressOutsideDismiss) e.preventDefault()
          }}
          onEscapeKeyDown={(e) => {
            if (effectiveSuppressOutsideDismiss) e.preventDefault()
          }}
        >
        <SheetHeader>
          <SheetTitle>{isEditing ? t('eventTypes.edit') : t('eventTypes.create')}</SheetTitle>
          <SheetDescription>{t('eventTypes.subtitle')}</SheetDescription>
        </SheetHeader>

        <form onSubmit={handleSubmit} className="mt-4 flex min-h-0 flex-1 flex-col">
          <div className="flex-1 space-y-4 overflow-y-auto pr-1 pb-4">
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-business-id">{t('eventTypes.form.businessId')}</Label>
                <Input
                  id="tt-business-id"
                  list="event-type-business-id-suggestions"
                  value={businessId}
                  onChange={(e) => setBusinessId(e.target.value)}
                  placeholder={t('eventTypes.form.businessIdPlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
                <datalist id="event-type-business-id-suggestions">
                  {knownBusinessIds.map((biz) => (
                    <option key={biz} value={biz} />
                  ))}
                </datalist>
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="tt-event-type">{t('eventTypes.form.eventType')}</Label>
                <Input
                  id="tt-event-type"
                  value={eventType}
                  onChange={(e) => setEventType(e.target.value)}
                  placeholder={t('eventTypes.form.eventTypePlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
              </div>
            </div>

            <div className="flex items-center justify-between rounded-md border px-3 py-2">
              <Label htmlFor="event-type-enabled">{t('eventTypes.form.enabled')}</Label>
              <Switch id="event-type-enabled" checked={enabled} onCheckedChange={setEnabled} />
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-kafka-topic">{t('eventTypes.form.kafkaTopic')}</Label>
                <Input
                  id="tt-kafka-topic"
                  value={kafkaTopic}
                  onChange={(e) => setKafkaTopic(e.target.value)}
                  placeholder={
                    businessId.trim() && eventType.trim()
                      ? `cs.events.${businessId.trim()}.${eventType.trim()}`
                      : t('eventTypes.form.kafkaTopicPlaceholder')
                  }
                  className="font-mono text-xs"
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="tt-kafka-partitions">{t('eventTypes.form.kafkaPartitions')}</Label>
                <Input
                  id="tt-kafka-partitions"
                  type="number"
                  min={1}
                  max={128}
                  value={kafkaPartitions}
                  onChange={(e) => setKafkaPartitions(e.target.value)}
                  placeholder={t('eventTypes.form.kafkaPartitionsPlaceholder')}
                />
              </div>
            </div>

            {isManualKafkaTopicMode && (
              <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-xs text-destructive">
                <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>
                  {t('eventTypes.form.manualKafkaTopicNotice', {
                    topic: effectiveTopic,
                    partitions: effectivePartitions,
                  })}
                </span>
              </div>
            )}

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-retention">{t('eventTypes.form.artifactRetentionSeconds')}</Label>
                <Input
                  id="tt-retention"
                  type="number"
                  min={1}
                  value={retentionSeconds}
                  onChange={(e) => setRetentionSeconds(e.target.value)}
                  placeholder={t('eventTypes.form.optionalPlaceholder')}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="tt-timeout">{t('eventTypes.form.e2eTimeoutSeconds')}</Label>
                <Input
                  id="tt-timeout"
                  type="number"
                  min={1}
                  value={e2eTimeoutSeconds}
                  onChange={(e) => setE2eTimeoutSeconds(e.target.value)}
                  placeholder={t('eventTypes.form.optionalPlaceholder')}
                />
              </div>
            </div>

            {isEditing && editingConfig && (
              <div className="space-y-3 rounded-lg border p-4">
                <div className="flex items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <h3 className="text-sm font-medium">{t('eventTypes.subscriptions.title')}</h3>
                    {subscriptionsQuery.data && (
                      <Badge variant="secondary" className="tabular-nums text-[11px]">
                        {subscriptionsQuery.data.length}
                      </Badge>
                    )}
                  </div>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      onAddSubscription?.({
                        business_id: editingConfig.business_id,
                        event_type: editingConfig.event_type,
                      })
                    }
                  >
                    <Plus className="h-3.5 w-3.5" />
                    <span>{t('eventTypes.subscriptions.addAction')}</span>
                  </Button>
                </div>

                {subscriptionsQuery.isLoading ? (
                  <p className="text-xs text-muted-foreground">{t('common.loading')}</p>
                ) : subscriptionsQuery.isError ? (
                  <div className="flex items-center justify-between gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                    <span>{t('eventTypes.subscriptions.errorBanner')}</span>
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      onClick={() => void subscriptionsQuery.refetch()}
                    >
                      {t('eventTypes.retry')}
                    </Button>
                  </div>
                ) : subscriptionsQuery.data && subscriptionsQuery.data.length === 0 ? (
                  <div className="rounded-md border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
                    {t('eventTypes.subscriptions.empty')}
                  </div>
                ) : (
                  <div className="space-y-2">
                    {subscriptionsQuery.data?.map((sub) => {
                      const rowKey = subscriptionRowKey(sub)
                      const busy = togglingKey === rowKey
                      const modeLabel =
                        sub.delivery_mode === 'kafka'
                          ? t('queues.form.deliveryModeKafka')
                          : sub.delivery_mode === 'webhook'
                            ? t('queues.form.deliveryModeWebhook')
                            : t('queues.form.deliveryModeQueue')
                      const targetSummary =
                        sub.delivery_mode === 'kafka'
                          ? sub.kafka_group_id || '-'
                          : sub.delivery_mode === 'webhook'
                            ? sub.webhook_url || '-'
                            : sub.queue || '-'
                      return (
                        <div
                          key={rowKey}
                          className="flex items-center justify-between gap-3 rounded-md border bg-muted/20 px-3 py-2"
                        >
                          <div className="min-w-0 flex-1 space-y-1">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="text-xs font-medium">{sub.recipient_service}</span>
                              <span className="font-mono text-xs text-muted-foreground">
                                / {sub.step}
                              </span>
                              <Badge variant="outline" className="px-1.5 py-0 text-[11px]">
                                {modeLabel}
                              </Badge>
                            </div>
                            <p
                              className="truncate font-mono text-[11px] text-muted-foreground"
                              title={targetSummary}
                            >
                              {targetSummary}
                            </p>
                          </div>
                          <div className="flex shrink-0 items-center gap-1.5">
                            <Switch
                              checked={sub.enabled}
                              disabled={busy}
                              aria-label={`${sub.recipient_service}:${sub.step}`}
                              onCheckedChange={(checked) =>
                                toggleSubscriptionMutation.mutate({ sub, nextEnabled: checked })
                              }
                            />
                            <Button
                              type="button"
                              variant="ghost"
                              size="icon"
                              className="h-7 w-7 text-muted-foreground hover:text-destructive"
                              aria-label={`${t('common.delete')} ${sub.recipient_service}:${sub.step}`}
                              onClick={() => setDeleteTarget(sub)}
                            >
                              <Trash2 className="h-3.5 w-3.5" />
                            </Button>
                          </div>
                        </div>
                      )
                    })}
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
          </div>

          <div className="flex items-center justify-end gap-2 border-t pt-4">
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={upsertMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="submit"
              disabled={upsertMutation.isPending}
            >
              {upsertMutation.isPending ? t('common.loading') : t('common.save')}
            </Button>
          </div>
        </form>
      </SheetContent>
      </Sheet>

      <DeleteSubscriptionDialog
        open={deleteTarget !== null}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) setDeleteTarget(null)
        }}
        subscription={deleteTarget}
      />
    </>
  )
}
