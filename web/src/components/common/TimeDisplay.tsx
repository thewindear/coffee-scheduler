import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { formatRelativeTime, formatTime } from '@/lib/time'
import { cn } from '@/lib/utils'
import { useUiStore } from '@/stores/uiStore'

interface TimeDisplayProps {
  value: string | number | Date | null | undefined
  relative?: boolean
  className?: string
}

export function TimeDisplay({ value, relative = false, className }: TimeDisplayProps) {
  const timezone = useUiStore((s) => s.timezone)
  const locale = useUiStore((s) => s.locale)

  if (value === null || value === undefined || value === '') {
    return <span className={cn('text-muted-foreground', className)}>-</span>
  }

  const formatted = formatTime(value, timezone)
  const rel = formatRelativeTime(value, locale)
  const localStr = formatTime(value, 'local')
  const utcStr = formatTime(value, 'utc')

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span className={cn('cursor-default tabular-nums', className)}>
          {relative ? rel : formatted}
        </span>
      </TooltipTrigger>
      <TooltipContent className="space-y-0.5 text-xs">
        <div>Local: {localStr}</div>
        <div>UTC: {utcStr}</div>
        <div>Relative: {rel}</div>
        {typeof value === 'number' && <div className="font-mono opacity-80">ms: {value}</div>}
      </TooltipContent>
    </Tooltip>
  )
}
