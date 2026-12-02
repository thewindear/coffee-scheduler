import { useMutation, useQueryClient } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type AdminQueueResponse,
  createQueue,
  updateQueue,
} from '@/api/queues'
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
import { Switch } from '@/components/ui/switch'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'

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
  const isQueueReadOnly = mode === 'edit' || mode === 'register'

  const [queueName, setQueueName] = useState('')
  const [businessId, setBusinessId] = useState('')
  const [description, setDescription] = useState('')
  const [defaultMaxRetries, setDefaultMaxRetries] = useState('')
  const [defaultLeaseSeconds, setDefaultLeaseSeconds] = useState('')
  const [paused, setPaused] = useState(false)
  const [formError, setFormError] = useState<string | null>(null)

  useEffect(() => {
    if (!open) return
    if (initialQueue) {
      setQueueName(initialQueue.queue)
      setBusinessId(initialQueue.business_id ?? '')
      setDescription(initialQueue.description ?? '')
      setDefaultMaxRetries(
        initialQueue.default_max_retries !== null ? String(initialQueue.default_max_retries) : '',
      )
      setDefaultLeaseSeconds(
        initialQueue.default_lease_seconds !== null
          ? String(initialQueue.default_lease_seconds)
          : '',
      )
      setPaused(initialQueue.paused)
    } else {
      setQueueName('')
      setBusinessId('')
      setDescription('')
      setDefaultMaxRetries('')
      setDefaultLeaseSeconds('')
      setPaused(false)
    }
    setFormError(null)
  }, [open, initialQueue])

  const invalidateQueues = () => {
    void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
    void queryClient.invalidateQueries({ queryKey: ['queues'] })
  }

  const createMutation = useMutation({
    mutationFn: (payload: {
      queue: string
      business_id: string | null
      description: string | null
      default_max_retries: number | null
      default_lease_seconds: number | null
      paused: boolean
    }) => createQueue(payload),
    onSuccess: (created) => {
      invalidateQueues()
      toast.success(
        mode === 'register'
          ? t('queues.toast.registered', { queue: created.queue })
          : t('queues.toast.created', { queue: created.queue }),
      )
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const updateMutation = useMutation({
    mutationFn: (payload: {
      business_id: string | null
      description: string | null
      default_max_retries: number | null
      default_lease_seconds: number | null
      paused: boolean
    }) => updateQueue(initialQueue!.queue, payload),
    onSuccess: (updated) => {
      invalidateQueues()
      toast.success(t('queues.toast.updated', { queue: updated.queue }))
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

    const common = {
      business_id: businessId.trim() ? businessId.trim() : null,
      description: description.trim() ? description.trim() : null,
      default_max_retries: parsedRetries,
      default_lease_seconds: parsedLease,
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

  const pending = createMutation.isPending || updateMutation.isPending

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
                value={businessId}
                onChange={(e) => setBusinessId(e.target.value)}
                placeholder={t('queues.form.businessIdPlaceholder')}
                disabled={pending}
                className="font-mono text-sm"
              />
            </div>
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
