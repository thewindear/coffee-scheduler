import { useMutation, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { type DispatchTraceItem, rerunDeliveryStep } from '@/api/deliveries'
import { Button } from '@/components/ui/button'
import { extractApiDetail, generateRerunKey } from '@/features/tasks/taskUtils'
import { hasPermission } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'

function RerunButton({ step }: { step: DispatchTraceItem }) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const [key, setKey] = useState(generateRerunKey)
  const rerun = useMutation({
    mutationFn: () =>
      rerunDeliveryStep(step.event_id, step.recipient_service, step.step, { idempotency_key: key }),
    onSuccess: () => {
      setKey(generateRerunKey())
      toast.success(t('events.rerunQueued'))
      for (const queryKey of [
        ['trace', step.trace_id],
        ['event', step.event_id, 'deliveries'],
        ['tasks'],
        ['deliveries'],
        ['queues'],
      ]) {
        void client.invalidateQueries({ queryKey })
      }
    },
    onError: (error) => toast.error(extractApiDetail(error, t('errors.unknown')).message),
  })
  return (
    <Button size="sm" variant="outline" disabled={rerun.isPending} onClick={() => rerun.mutate()}>
      {t('events.rerun')}
    </Button>
  )
}

export function DispatchSteps({ steps }: { steps: DispatchTraceItem[] }) {
  const { t } = useTranslation()
  const canRerun = hasPermission(
    useAuthStore((s) => s.identity),
    'task_rerun',
  )
  return (
    <ul className="space-y-1">
      {steps.map((step) => (
        <li
          key={step.dispatch_id}
          className="flex flex-wrap items-center gap-2 border-l-2 pl-3 text-xs"
        >
          <span className="font-medium">
            {step.recipient_service} / {step.step}
          </span>
          <span className="font-mono">{step.target_queue}</span>
          <span>
            {step.dispatch_kind === 'rerun' && `${t('events.rerun')} · `}
            {step.delivery_mode} · {step.status} · {step.target_status}
          </span>
          {step.last_error && <span className="text-destructive">{step.last_error}</span>}
          {canRerun && step.dispatch_kind === 'normal' && <RerunButton step={step} />}
        </li>
      ))}
    </ul>
  )
}
