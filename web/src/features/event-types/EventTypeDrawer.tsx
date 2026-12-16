import { useMutation, useQueryClient } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type RecipientRule,
  type EventTypeConfigResponse,
  type EventTypeUpsertRequest,
  upsertEventType,
} from '@/api/event-types'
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
import { useKnownBusinessIds } from '@/hooks/useKnownBusinessIds'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { RecipientRulesEditor } from './RecipientRulesEditor'

interface EventTypeDrawerProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingConfig: EventTypeConfigResponse | null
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

function normalizeRulesForSubmit(rules: RecipientRule[]): RecipientRule[] {
  return rules.map((r) => ({
    recipient_service: r.recipient_service.trim(),
    step: r.step.trim(),
    delivery_mode: r.delivery_mode ?? 'queue',
    queue: r.delivery_mode === 'kafka' ? null : (r.queue ?? '').trim(),
    kafka_group_id: r.delivery_mode === 'kafka' ? (r.kafka_group_id?.trim() || null) : null,
    enabled: Boolean(r.enabled),
  }))
}

export function EventTypeDrawer({ open, onOpenChange, editingConfig }: EventTypeDrawerProps) {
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
  const [defaultServices, setDefaultServices] = useState<RecipientRule[]>([])
  const [sharedGrants, setSharedGrants] = useState<RecipientRule[]>([])
  const [defaultJsonValid, setDefaultJsonValid] = useState(true)
  const [sharedJsonValid, setSharedJsonValid] = useState(true)
  const [resetVersion, setResetVersion] = useState(0)
  const [formError, setFormError] = useState<string | null>(null)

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
      setDefaultServices(editingConfig.default_services ?? [])
      setSharedGrants(editingConfig.shared_grants ?? [])
    } else {
      setBusinessId('')
      setEventType('')
      setEnabled(true)
      setKafkaTopic('')
      setKafkaPartitions('')
      setRetentionSeconds('')
      setE2eTimeoutSeconds('')
      setDefaultServices([])
      setSharedGrants([])
    }
    setDefaultJsonValid(true)
    setSharedJsonValid(true)
    setResetVersion((v) => v + 1)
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

    if (!defaultJsonValid || !sharedJsonValid) {
      setFormError(t('eventTypes.validation.invalidJsonArray'))
      return
    }

    const normalizedDefaults = normalizeRulesForSubmit(defaultServices)
    const normalizedShared = normalizeRulesForSubmit(sharedGrants)

    if (normalizedDefaults.length > 0) {
      setFormError(t('eventTypes.validation.defaultHttpForbidden'))
      return
    }

    const seen = new Set<string>()
    for (const rule of [...normalizedDefaults, ...normalizedShared]) {
      const needsQueue = (rule.delivery_mode ?? 'queue') === 'queue'
      if (
        !rule.recipient_service ||
        !rule.step ||
        (needsQueue && !rule.queue) ||
        rule.recipient_service.length > 64 ||
        rule.step.length > 64 ||
        (rule.queue && rule.queue.length > 64)
      ) {
        setFormError(t('eventTypes.validation.ruleFieldsRequired'))
        return
      }
      const key = `${rule.recipient_service}\u0000${rule.step}`
      if (seen.has(key)) {
        setFormError(
          t('eventTypes.validation.duplicateRecipientStep', {
            service: rule.recipient_service,
            step: rule.step,
          }),
        )
        return
      }
      seen.add(key)
    }

    upsertMutation.mutate({
      biz,
      type,
      body: {
        enabled,
        kafka_topic: kafkaTopic.trim() ? kafkaTopic.trim() : null,
        kafka_partitions: partitions.value,
        default_services: normalizedDefaults,
        shared_grants: normalizedShared,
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

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="sm:max-w-3xl">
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

            <RecipientRulesEditor
              label={t('eventTypes.form.defaultServices')}
              hint={t('eventTypes.form.defaultServicesHint')}
              allowHttp={false}
              rules={defaultServices}
              resetVersion={resetVersion}
              onChange={setDefaultServices}
              onJsonValidityChange={setDefaultJsonValid}
            />

            <RecipientRulesEditor
              label={t('eventTypes.form.sharedGrants')}
              allowHttp={true}
              rules={sharedGrants}
              resetVersion={resetVersion}
              onChange={setSharedGrants}
              onJsonValidityChange={setSharedJsonValid}
            />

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
              disabled={upsertMutation.isPending || !defaultJsonValid || !sharedJsonValid}
            >
              {upsertMutation.isPending ? t('common.loading') : t('common.save')}
            </Button>
          </div>
        </form>
      </SheetContent>
    </Sheet>
  )
}
