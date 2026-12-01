import { useMutation, useQueryClient } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type RecipientRule,
  type TaskTypeConfigResponse,
  type TaskTypeUpsertRequest,
  upsertTaskType,
} from '@/api/task-types'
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
import { cn } from '@/lib/utils'
import { RecipientRulesEditor } from './RecipientRulesEditor'

interface TaskTypeDrawerProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingConfig: TaskTypeConfigResponse | null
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
    queue: r.queue.trim(),
    delivery_mode: r.delivery_mode,
    kafka_topic: r.delivery_mode === 'kafka' ? (r.kafka_topic?.trim() || null) : null,
    kafka_handoff_confirmed: r.delivery_mode === 'kafka' ? Boolean(r.kafka_handoff_confirmed) : false,
    enabled: Boolean(r.enabled),
  }))
}

export function TaskTypeDrawer({ open, onOpenChange, editingConfig }: TaskTypeDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const isEditing = editingConfig !== null

  const [businessId, setBusinessId] = useState('')
  const [taskType, setTaskType] = useState('')
  const [queue, setQueue] = useState('')
  const [deliveryEnabled, setDeliveryEnabled] = useState(true)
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
      setTaskType(editingConfig.task_type)
      setQueue(editingConfig.queue)
      setDeliveryEnabled(editingConfig.delivery_enabled)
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
      setTaskType('')
      setQueue('')
      setDeliveryEnabled(true)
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
      body: TaskTypeUpsertRequest
    }) => upsertTaskType(biz, type, body),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['task-types'] })
      toast.success(t('taskTypes.toast.saved'))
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
    const type = taskType.trim()
    const q = queue.trim()

    if (!biz) {
      setFormError(t('taskTypes.validation.businessIdRequired'))
      return
    }
    if (!type) {
      setFormError(t('taskTypes.validation.taskTypeRequired'))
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
      setFormError(t('taskTypes.validation.keySegmentInvalid'))
      return
    }
    if (!q || q.length > 64) {
      setFormError(t('taskTypes.validation.queueRequired'))
      return
    }

    const retention = parseOptionalPositiveInt(retentionSeconds)
    if (!retention.valid) {
      setFormError(t('taskTypes.validation.positiveIntRequired'))
      return
    }

    const timeout = parseOptionalPositiveInt(e2eTimeoutSeconds)
    if (!timeout.valid) {
      setFormError(t('taskTypes.validation.positiveIntRequired'))
      return
    }

    if (!defaultJsonValid || !sharedJsonValid) {
      setFormError(t('taskTypes.validation.invalidJsonArray'))
      return
    }

    const normalizedDefaults = normalizeRulesForSubmit(defaultServices)
    const normalizedShared = normalizeRulesForSubmit(sharedGrants)

    for (const rule of normalizedDefaults) {
      if (rule.delivery_mode === 'http') {
        setFormError(t('taskTypes.validation.defaultHttpForbidden'))
        return
      }
    }

    const seen = new Set<string>()
    for (const rule of [...normalizedDefaults, ...normalizedShared]) {
      if (
        !rule.recipient_service ||
        !rule.step ||
        !rule.queue ||
        rule.recipient_service.length > 64 ||
        rule.step.length > 64 ||
        rule.queue.length > 64
      ) {
        setFormError(t('taskTypes.validation.ruleFieldsRequired'))
        return
      }
      const key = `${rule.recipient_service}\u0000${rule.step}`
      if (seen.has(key)) {
        setFormError(
          t('taskTypes.validation.duplicateRecipientStep', {
            service: rule.recipient_service,
            step: rule.step,
          }),
        )
        return
      }
      seen.add(key)

      if (
        rule.delivery_mode === 'kafka' &&
        rule.enabled &&
        (!rule.kafka_topic || !rule.kafka_handoff_confirmed)
      ) {
        setFormError(
          t('taskTypes.validation.kafkaRequiresTopicAndConfirm', {
            service: rule.recipient_service,
            step: rule.step,
          }),
        )
        return
      }
    }

    upsertMutation.mutate({
      biz,
      type,
      body: {
        queue: q,
        delivery_enabled: deliveryEnabled,
        default_services: normalizedDefaults,
        shared_grants: normalizedShared,
        artifact_retention_seconds: retention.value,
        e2e_timeout_seconds: timeout.value,
      },
    })
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="sm:max-w-3xl">
        <SheetHeader>
          <SheetTitle>{isEditing ? t('taskTypes.edit') : t('taskTypes.create')}</SheetTitle>
          <SheetDescription>{t('taskTypes.subtitle')}</SheetDescription>
        </SheetHeader>

        <form onSubmit={handleSubmit} className="mt-4 flex min-h-0 flex-1 flex-col">
          <div className="flex-1 space-y-4 overflow-y-auto pr-1 pb-4">
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-business-id">{t('taskTypes.form.businessId')}</Label>
                <Input
                  id="tt-business-id"
                  value={businessId}
                  onChange={(e) => setBusinessId(e.target.value)}
                  placeholder={t('taskTypes.form.businessIdPlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="tt-task-type">{t('taskTypes.form.taskType')}</Label>
                <Input
                  id="tt-task-type"
                  value={taskType}
                  onChange={(e) => setTaskType(e.target.value)}
                  placeholder={t('taskTypes.form.taskTypePlaceholder')}
                  disabled={isEditing}
                  className={cn(isEditing && 'bg-muted')}
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-queue">{t('taskTypes.form.queue')}</Label>
                <Input
                  id="tt-queue"
                  value={queue}
                  onChange={(e) => setQueue(e.target.value)}
                  placeholder={t('taskTypes.form.queuePlaceholder')}
                  className="font-mono"
                />
              </div>

              <div className="flex flex-col justify-end">
                <div className="flex items-center justify-between rounded-md border px-3 py-2">
                  <Label htmlFor="tt-delivery-enabled" className="cursor-pointer">
                    {t('taskTypes.form.deliveryEnabled')}
                  </Label>
                  <Switch
                    id="tt-delivery-enabled"
                    checked={deliveryEnabled}
                    onCheckedChange={setDeliveryEnabled}
                  />
                </div>
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="tt-retention">{t('taskTypes.form.artifactRetentionSeconds')}</Label>
                <Input
                  id="tt-retention"
                  type="number"
                  min={1}
                  value={retentionSeconds}
                  onChange={(e) => setRetentionSeconds(e.target.value)}
                  placeholder={t('taskTypes.form.optionalPlaceholder')}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="tt-timeout">{t('taskTypes.form.e2eTimeoutSeconds')}</Label>
                <Input
                  id="tt-timeout"
                  type="number"
                  min={1}
                  value={e2eTimeoutSeconds}
                  onChange={(e) => setE2eTimeoutSeconds(e.target.value)}
                  placeholder={t('taskTypes.form.optionalPlaceholder')}
                />
              </div>
            </div>

            <RecipientRulesEditor
              label={t('taskTypes.form.defaultServices')}
              hint={t('taskTypes.form.defaultServicesHint')}
              allowHttp={false}
              rules={defaultServices}
              resetVersion={resetVersion}
              onChange={setDefaultServices}
              onJsonValidityChange={setDefaultJsonValid}
            />

            <RecipientRulesEditor
              label={t('taskTypes.form.sharedGrants')}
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
