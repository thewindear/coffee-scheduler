import { useMutation, useQueryClient } from '@tanstack/react-query'
import axios from 'axios'
import { AlertTriangle, Info } from 'lucide-react'
import { useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type SubscriptionResponse,
  deleteSubscription,
} from '@/api/subscriptions'
import { Badge } from '@/components/ui/badge'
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
import { Label } from '@/components/ui/label'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'

interface DeleteSubscriptionDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  subscription: SubscriptionResponse | null
}

export function DeleteSubscriptionDialog({
  open,
  onOpenChange,
  subscription,
}: DeleteSubscriptionDialogProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const [cleanupQueue, setCleanupQueue] = useState(false)
  const [conflictDetail, setConflictDetail] = useState<string | null>(null)

  useEffect(() => {
    if (open) {
      setCleanupQueue(false)
      setConflictDetail(null)
    }
  }, [open, subscription])

  const isQueueMode =
    subscription?.delivery_mode === 'queue' && Boolean(subscription.queue)

  const deleteMutation = useMutation({
    mutationFn: ({
      sub,
      shouldCleanupQueue,
    }: {
      sub: SubscriptionResponse
      shouldCleanupQueue: boolean
    }) =>
      deleteSubscription(
        sub.business_id,
        sub.event_type,
        sub.recipient_service,
        sub.step,
        { cleanup_queue: shouldCleanupQueue },
      ),
    onSuccess: (result) => {
      void queryClient.invalidateQueries({ queryKey: ['subscriptions'] })
      void queryClient.invalidateQueries({ queryKey: ['event-types'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      if (result.queue_deleted && result.queue) {
        toast.success(t('subscriptions.toast.deletedWithQueue', { queue: result.queue }))
      } else if (result.queue_unbound && result.queue) {
        toast.success(t('subscriptions.toast.deletedQueueUnbound', { queue: result.queue }))
      } else {
        toast.success(t('subscriptions.toast.deleted'))
      }
      setConflictDetail(null)
      onOpenChange(false)
    },
    onError: (err) => {
      if (axios.isAxiosError(err) && err.response?.status === 409) {
        setConflictDetail(
          extractApiDetail(err, t('subscriptions.deleteDialog.conflictTitle')),
        )
        return
      }
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const targetSummary =
    subscription?.delivery_mode === 'kafka'
      ? `${subscription.kafka_topic || '-'} / ${subscription.kafka_group_id || '-'}`
      : subscription?.delivery_mode === 'webhook'
        ? subscription.webhook_url || '-'
        : subscription?.queue || '-'

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{t('subscriptions.deleteDialog.title')}</DialogTitle>
          <DialogDescription>
            {t('subscriptions.deleteDialog.description')}
          </DialogDescription>
        </DialogHeader>

        {subscription && (
          <div className="space-y-3">
            <div className="space-y-1.5 rounded-md border bg-muted/30 p-3 text-xs">
              <div className="flex flex-wrap items-center gap-2">
                <span className="font-mono">{subscription.business_id}</span>
                <span className="text-muted-foreground">/</span>
                <span className="font-mono font-medium">{subscription.event_type}</span>
                <Badge variant="outline" className="font-mono text-[11px]">
                  {subscription.delivery_mode}
                </Badge>
              </div>
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="font-medium">{subscription.recipient_service}</span>
                <span className="text-muted-foreground">/</span>
                <span className="font-mono">{subscription.step}</span>
              </div>
              <p className="truncate font-mono text-[11px] text-muted-foreground" title={targetSummary}>
                {targetSummary}
              </p>
            </div>

            <div className="flex items-start gap-2 rounded-md border border-sky-500/30 bg-sky-500/5 px-3 py-2 text-xs text-foreground">
              <Info className="mt-0.5 h-3.5 w-3.5 shrink-0 text-sky-600 dark:text-sky-400" />
              <span>{t('subscriptions.deleteDialog.historyNotice')}</span>
            </div>

            {isQueueMode && (
              <div className="flex items-start gap-2.5 rounded-md border px-3 py-2.5">
                <Checkbox
                  id="delete-sub-cleanup-queue"
                  checked={cleanupQueue}
                  onCheckedChange={(checked) => {
                    const next = checked === true
                    setCleanupQueue(next)
                    if (!next) setConflictDetail(null)
                  }}
                />
                <div className="space-y-1 leading-none">
                  <Label htmlFor="delete-sub-cleanup-queue" className="cursor-pointer text-xs font-medium">
                    {t('subscriptions.deleteDialog.cleanupQueueLabel')}
                  </Label>
                  <p className="text-[11px] text-muted-foreground">
                    {t('subscriptions.deleteDialog.cleanupQueueHint', {
                      queue: subscription.queue ?? '',
                    })}
                  </p>
                </div>
              </div>
            )}

            {conflictDetail && (
              <div
                role="alert"
                className="space-y-1.5 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-xs text-destructive"
              >
                <div className="flex items-center gap-2 font-semibold">
                  <AlertTriangle className="h-4 w-4 shrink-0" />
                  <span>{t('subscriptions.deleteDialog.conflictTitle')}</span>
                </div>
                <p className="font-mono text-[11px] opacity-90">{conflictDetail}</p>
                <p className="text-foreground/90">
                  {t('subscriptions.deleteDialog.conflictHint')}
                </p>
              </div>
            )}
          </div>
        )}

        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            onClick={() => onOpenChange(false)}
            disabled={deleteMutation.isPending}
          >
            {t('common.cancel')}
          </Button>
          <Button
            type="button"
            variant="destructive"
            disabled={deleteMutation.isPending || !subscription}
            onClick={() =>
              subscription &&
              deleteMutation.mutate({
                sub: subscription,
                shouldCleanupQueue: isQueueMode && cleanupQueue,
              })
            }
          >
            {deleteMutation.isPending
              ? t('common.loading')
              : t('subscriptions.deleteDialog.confirm')}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
