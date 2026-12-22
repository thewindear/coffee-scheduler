import { useTranslation } from 'react-i18next'
import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'

const STATUS_STYLE_MAP: Record<string, string> = {
  PENDING: 'border-amber-500/30 bg-amber-500/10 text-amber-600 dark:text-amber-400',
  READY: 'border-sky-500/30 bg-sky-500/10 text-sky-600 dark:text-sky-400',
  DELAYED: 'border-violet-500/30 bg-violet-500/10 text-violet-600 dark:text-violet-400',
  RUNNING: 'border-indigo-500/30 bg-indigo-500/10 text-indigo-600 dark:text-indigo-400',
  SUCCEEDED: 'border-emerald-500/30 bg-emerald-500/10 text-emerald-600 dark:text-emerald-400',
  CONSUMED: 'border-emerald-500/30 bg-emerald-500/10 text-emerald-600 dark:text-emerald-400',
  DELIVERED: 'border-emerald-500/30 bg-emerald-500/10 text-emerald-600 dark:text-emerald-400',
  DISPATCHED: 'border-cyan-500/30 bg-cyan-500/10 text-cyan-600 dark:text-cyan-400',
  KAFKA_PUBLISHED: 'border-sky-500/30 bg-sky-500/10 text-sky-600 dark:text-sky-400',
  PENDING_DISPATCH: 'border-amber-500/30 bg-amber-500/10 text-amber-600 dark:text-amber-400',
  DEAD: 'border-red-500/30 bg-red-500/10 text-red-600 dark:text-red-400',
  EXPIRED: 'border-zinc-500/30 bg-zinc-500/10 text-zinc-600 dark:text-zinc-400',
  FAILED: 'border-red-500/30 bg-red-500/10 text-red-600 dark:text-red-400',
  RETRY: 'border-orange-500/30 bg-orange-500/10 text-orange-600 dark:text-orange-400',
  SKIPPED: 'border-zinc-500/30 bg-zinc-500/10 text-zinc-600 dark:text-zinc-400',
  UNKNOWN: 'border-zinc-500/30 bg-zinc-500/10 text-zinc-600 dark:text-zinc-400',
}

interface StatusBadgeProps {
  status: string
  className?: string
}

export function StatusBadge({ status, className }: StatusBadgeProps) {
  const { t } = useTranslation()
  const normalized = status.toUpperCase()
  const colorClass =
    STATUS_STYLE_MAP[normalized] ?? 'border-border bg-secondary text-secondary-foreground'
  const label = t(`status.${normalized}`, { defaultValue: normalized })

  return (
    <Badge variant="outline" className={cn('font-mono text-[11px]', colorClass, className)}>
      {label}
    </Badge>
  )
}
