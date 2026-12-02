import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { emitEvent, type EventEmitRequest } from '@/api/events'
import { JsonEditor } from '@/components/common/JsonEditor'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogFooter,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { extractApiDetail, parseJsonObject } from '@/features/tasks/taskUtils'
import { useAuthStore } from '@/stores/authStore'

export function EmitEventDialog({
  onClose,
  onEmitted,
}: {
  onClose: () => void
  onEmitted: (id: string) => void
}) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const [businessId, setBusinessId] = useState(useAuthStore((s) => s.identity?.business_id) ?? '')
  const [eventType, setEventType] = useState('')
  const [summaryText, setSummaryText] = useState('{}')
  const [error, setError] = useState('')
  const mutation = useMutation({
    mutationFn: emitEvent,
    onSuccess: (event) => {
      void client.invalidateQueries({ queryKey: ['events'] })
      void client.invalidateQueries({ queryKey: ['deliveries'] })
      toast.success(t('events.emitted'))
      onEmitted(event.event_id)
    },
    onError: (err) => setError(extractApiDetail(err, t('errors.unknown')).message),
  })
  function submit(e: FormEvent) {
    e.preventDefault()
    const summary = parseJsonObject(summaryText, true)
    if (!summary) return setError(t('tasks.submitDialog.invalidJsonObject'))
    const body: EventEmitRequest = {
      business_id: businessId.trim(),
      event_type: eventType.trim(),
      summary,
    }
    setError('')
    mutation.mutate(body)
  }
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) onClose()
      }}
    >
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{t('events.emit')}</DialogTitle>
        </DialogHeader>
        <form className="space-y-3" onSubmit={submit}>
          <Label htmlFor="emit-business">{t('tasks.filters.businessId')}</Label>
          <Input
            id="emit-business"
            value={businessId}
            required
            maxLength={64}
            onChange={(e) => setBusinessId(e.target.value)}
          />
          <Label htmlFor="emit-type">{t('eventTypes.form.eventType')}</Label>
          <Input
            id="emit-type"
            value={eventType}
            required
            maxLength={64}
            onChange={(e) => setEventType(e.target.value)}
          />
          <Label>{t('events.summary')}</Label>
          <JsonEditor value={summaryText} onChange={setSummaryText} />
          {error && (
            <p role="alert" className="text-sm text-destructive">
              {error}
            </p>
          )}
          <DialogFooter>
            <Button type="button" variant="outline" onClick={onClose}>
              {t('common.cancel')}
            </Button>
            <Button disabled={mutation.isPending || !eventType.trim() || !businessId.trim()}>
              {t('events.emit')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
