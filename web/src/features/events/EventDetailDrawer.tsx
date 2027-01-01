import { useQuery } from '@tanstack/react-query'
import { useTranslation } from 'react-i18next'
import { useState } from 'react'
import {
  createEventArtifactDownloadUrl,
  fetchEvent,
  fetchEventArtifacts,
  fetchEventDeliveries,
  previewEventArtifact,
} from '@/api/events'
import { ArtifactList } from '@/components/common/ArtifactList'
import { JsonViewer } from '@/components/common/JsonViewer'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import {
  Sheet,
  SheetContent,
  SheetHeader,
  SheetTitle,
  SheetDescription,
} from '@/components/ui/sheet'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { extractApiDetail } from '@/features/tasks/taskUtils'
import { useUiStore } from '@/stores/uiStore'
import { DispatchSteps } from './DispatchSteps'
import { TraceTimeline } from './TraceTimeline'

export function EventDetailDrawer({ eventId, onClose }: { eventId: string; onClose: () => void }) {
  const { t } = useTranslation()
  const [tab, setTab] = useState('overview')
  const interval = useUiStore((s) => s.pollInterval)
  const detail = useQuery({ queryKey: ['event', eventId], queryFn: () => fetchEvent(eventId) })
  const artifacts = useQuery({
    queryKey: ['event', eventId, 'artifacts'],
    queryFn: () => fetchEventArtifacts(eventId),
    enabled: tab === 'artifacts',
  })
  const deliveries = useQuery({
    queryKey: ['event', eventId, 'deliveries'],
    queryFn: () => fetchEventDeliveries(eventId),
    enabled: tab === 'deliveries',
    refetchInterval: interval || false,
  })
  const event = detail.data
  const error =
    detail.error ||
    (tab === 'artifacts' && artifacts.error) ||
    (tab === 'deliveries' && deliveries.error)
  return (
    <Sheet
      open
      onOpenChange={(open) => {
        if (!open) onClose()
      }}
    >
      <SheetContent className="w-full overflow-y-auto sm:max-w-3xl">
        <SheetHeader>
          <SheetTitle>{t('events.detail')}</SheetTitle>
          <SheetDescription className="font-mono">{eventId}</SheetDescription>
        </SheetHeader>
        {error && (
          <p role="alert" className="text-destructive">
            {extractApiDetail(error, t('errors.unknown')).message}
          </p>
        )}
        {detail.isLoading && <p>{t('common.loading')}</p>}
        {event && (
          <Tabs value={tab} onValueChange={setTab} className="px-4 pb-4">
            <TabsList>
              <TabsTrigger value="overview">{t('events.event')}</TabsTrigger>
              <TabsTrigger value="artifacts">{t('events.artifacts')}</TabsTrigger>
              <TabsTrigger value="deliveries">{t('events.deliveries')}</TabsTrigger>
              <TabsTrigger value="trace">{t('events.trace')}</TabsTrigger>
            </TabsList>
            <TabsContent value="overview" className="space-y-3">
              <dl className="grid grid-cols-2 gap-2 text-sm">
                {[
                  [t('eventTypes.form.eventType'), event.event_type],
                  [t('tasks.filters.businessId'), event.business_id],
                  [t('events.traceId'), event.trace_id],
                  [t('events.depth'), event.depth],
                  [t('events.producer'), event.producer_id],
                  [t('events.parent'), event.parent_event_id],
                  [t('events.sourceTask'), event.source_task_id],
                ].map(([label, value]) => (
                  <div key={label} className="rounded-md border p-2">
                    <dt className="text-xs text-muted-foreground">{label}</dt>
                    <dd className="break-all">{value ?? '—'}</dd>
                  </div>
                ))}
              </dl>
              <h3>{t('events.summary')}</h3>
              <JsonViewer value={event.summary} />
            </TabsContent>
            <TabsContent value="artifacts" className="space-y-2">
              {artifacts.isLoading && t('common.loading')}
              {artifacts.data && (
                <>
                  {artifacts.data.artifact_expires_at_ms != null && (
                    <p>
                      {t('tasks.drawer.artifactsExpiresAt')}{' '}
                      <TimeDisplay value={artifacts.data.artifact_expires_at_ms} />
                    </p>
                  )}
                  {artifacts.data.artifact_deleted
                    ? t('tasks.drawer.artifactDeleted')
                    : artifacts.data.artifact_expired && t('tasks.drawer.artifactExpired')}
                  {artifacts.data.artifacts.length > 0 && (
                    <ArtifactList
                      artifacts={artifacts.data.artifacts}
                      onDownloadUrl={(artifact) =>
                        createEventArtifactDownloadUrl(eventId, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                      onPreview={(artifact) =>
                        previewEventArtifact(eventId, {
                          storage: artifact.storage,
                          uri: artifact.uri,
                        })
                      }
                    />
                  )}
                  <JsonViewer value={artifacts.data.artifacts} />
                </>
              )}
            </TabsContent>
            <TabsContent value="deliveries">
              {deliveries.isLoading && t('common.loading')}
              {deliveries.data &&
                (deliveries.data.deliveries.length ? (
                  <DispatchSteps steps={deliveries.data.deliveries} />
                ) : (
                  t('tasks.drawer.deliveriesEmpty')
                ))}
            </TabsContent>
            <TabsContent value="trace">
              <TraceTimeline traceId={event.trace_id} />
            </TabsContent>
          </Tabs>
        )}
      </SheetContent>
    </Sheet>
  )
}
