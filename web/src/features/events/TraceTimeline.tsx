import { useQuery } from '@tanstack/react-query'
import { Link } from '@tanstack/react-router'
import { useTranslation } from 'react-i18next'
import { fetchTrace } from '@/api/events'
import { type DispatchTraceItem } from '@/api/deliveries'
import { extractApiDetail } from '@/features/tasks/taskUtils'
import { useUiStore } from '@/stores/uiStore'
import { DispatchSteps } from './DispatchSteps'

interface TraceNode {
  id: string
  parent?: string | null
  kind: 'task' | 'event'
  label: string
  depth: number
}

export function TraceTimeline({ traceId }: { traceId: string }) {
  const { t } = useTranslation()
  const interval = useUiStore((s) => s.pollInterval)
  const trace = useQuery({
    queryKey: ['trace', traceId],
    queryFn: () => fetchTrace(traceId),
    refetchInterval: interval || false,
  })
  if (trace.isError)
    return <p role="alert">{extractApiDetail(trace.error, t('errors.unknown')).message}</p>
  if (!trace.data) return <p>{t('common.loading')}</p>

  const { events, tasks, dispatches } = trace.data
  const nodes: TraceNode[] = [
    ...tasks.map((task) => ({
      id: task.task_id,
      parent: task.trigger_event_id,
      kind: 'task' as const,
      label: [task.step, task.queue, task.status].filter(Boolean).join(' · '),
      depth: task.depth,
    })),
    ...events.map((event) => ({
      id: event.event_id,
      parent: event.source_task_id || event.parent_event_id,
      kind: 'event' as const,
      label: event.event_type,
      depth: event.depth,
    })),
  ]
  const children = new Map<string, TraceNode[]>()
  const byEvent = new Map<string, DispatchTraceItem[]>()
  const ids = new Set(nodes.map((node) => node.id))
  for (const node of nodes) {
    const parent = node.parent && ids.has(node.parent) ? node.parent : ''
    if (!children.has(parent)) children.set(parent, [])
    children.get(parent)!.push(node)
  }
  for (const step of dispatches) {
    if (!byEvent.has(step.event_id)) byEvent.set(step.event_id, [])
    byEvent.get(step.event_id)!.push(step)
  }
  function renderBranch(parent: string) {
    return children.get(parent)?.map((node) => (
      <li key={node.id} className="my-2 space-y-1 border-l pl-3">
        <div className="text-sm font-medium">
          {t(`events.${node.kind}`)} · {node.label}
        </div>
        <div className="space-x-2 text-xs">
          {node.kind === 'event' ? (
            <Link
              to="/events"
              search={{ event_id: node.id }}
              className="break-all font-mono underline"
            >
              {node.id}
            </Link>
          ) : (
            <Link
              to="/tasks"
              search={{ task_id: node.id }}
              className="break-all font-mono underline"
            >
              {node.id}
            </Link>
          )}
          <span>
            {t('events.depth')} {node.depth}
          </span>
        </div>
        {byEvent.has(node.id) && <DispatchSteps steps={byEvent.get(node.id)!} />}
        {children.has(node.id) && <ul>{renderBranch(node.id)}</ul>}
      </li>
    ))
  }
  return (
    <section aria-label={t('events.trace')}>
      <h3 className="font-semibold">{t('events.trace')}</h3>
      <p className="break-all font-mono text-xs">{traceId}</p>
      <ul>{renderBranch('')}</ul>
    </section>
  )
}
