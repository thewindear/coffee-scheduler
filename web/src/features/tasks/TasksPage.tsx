import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate, useSearch } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import dayjs from 'dayjs'
import {
  AlertTriangle,
  Check,
  ChevronLeft,
  ChevronRight,
  Copy,
  Plus,
  RefreshCw,
  Search,
  ShieldAlert,
  Trash2,
  X,
} from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { fetchQueues } from '@/api/queues'
import { type TaskDetailResponse, deleteTask, fetchTasks } from '@/api/tasks'
import { DataTable } from '@/components/common/DataTable'
import { StatusBadge } from '@/components/common/StatusBadge'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Button } from '@/components/ui/button'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { hasPermission } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import type { TasksSearch } from '@/routes/router'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'
import { SubmitTaskDialog } from './SubmitTaskDialog'
import { TaskDetailDrawer } from './TaskDetailDrawer'
import {
  ALL_FILTER_VALUE,
  MAX_QUERY_SPAN_MS,
  PRESET_SPAN_MS,
  type TimeRangePreset,
  canDeleteTask,
  extractApiDetail,
  formatDatetimeLocalInput,
  getGrantQueues,
  hasWildcardQueueGrant,
  isHttpStatus,
  parseDatetimeInputToIso,
} from './taskUtils'

const STATUS_OPTIONS = ['PENDING', 'READY', 'DELAYED', 'RUNNING', 'SUCCEEDED', 'DEAD', 'EXPIRED'] as const
const RANGE_OPTIONS: TimeRangePreset[] = ['1h', '6h', '24h', '3d', '7d', 'custom']

export function TasksPage() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const search = useSearch({ strict: false }) as TasksSearch

  const identity = useAuthStore((s) => s.identity)
  const pollInterval = useUiStore((s) => s.pollInterval)
  const timezone = useUiStore((s) => s.timezone)

  const canRead = hasPermission(identity, 'task_read')
  const canSubmit = hasPermission(identity, 'submit')
  const canMonitor = hasPermission(identity, 'monitor')
  const canDeleteAny =
    hasPermission(identity, 'task_delete') || hasPermission(identity, 'dlq_delete')
  const refetchInterval = pollInterval > 0 ? pollInterval : false

  const activeRange: TimeRangePreset = search.range ?? '24h'

  // Draft filter inputs
  const [queueInput, setQueueInput] = useState(search.queue ?? '')
  const [statusInput, setStatusInput] = useState(search.status ?? ALL_FILTER_VALUE)
  const [workerIdInput, setWorkerIdInput] = useState(search.worker_id ?? '')
  const [businessIdInput, setBusinessIdInput] = useState(search.business_id ?? '')
  const [traceIdInput, setTraceIdInput] = useState(search.trace_id ?? '')
  const [rangeInput, setRangeInput] = useState<TimeRangePreset>(activeRange)
  const [startTimeInput, setStartTimeInput] = useState(() =>
    formatDatetimeLocalInput(search.start_time, timezone),
  )
  const [endTimeInput, setEndTimeInput] = useState(() =>
    formatDatetimeLocalInput(search.end_time, timezone),
  )
  const [draftRangeError, setDraftRangeError] = useState<string | null>(null)

  const [taskIdJump, setTaskIdJump] = useState('')
  const [submitOpen, setSubmitOpen] = useState(false)
  const [copiedId, setCopiedId] = useState<string | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<TaskDetailResponse | null>(null)
  const [deleteError, setDeleteError] = useState<string | null>(null)

  // Cursor stack pagination (local state, preserved when only task_id changes)
  const [cursorStack, setCursorStack] = useState<string[]>([])
  const [cursorIndex, setCursorIndex] = useState(0)

  useEffect(() => {
    setQueueInput(search.queue ?? '')
    setStatusInput(search.status ?? ALL_FILTER_VALUE)
    setWorkerIdInput(search.worker_id ?? '')
    setBusinessIdInput(search.business_id ?? '')
    setTraceIdInput(search.trace_id ?? '')
    setRangeInput(search.range ?? '24h')
    setStartTimeInput(formatDatetimeLocalInput(search.start_time, timezone))
    setEndTimeInput(formatDatetimeLocalInput(search.end_time, timezone))
    setDraftRangeError(null)
  }, [
    search.queue,
    search.status,
    search.worker_id,
    search.business_id,
    search.trace_id,
    search.range,
    search.start_time,
    search.end_time,
    timezone,
  ])

  const listFilterKey = JSON.stringify({
    queue: search.queue ?? '',
    status: search.status ?? '',
    worker_id: search.worker_id ?? '',
    business_id: search.business_id ?? '',
    trace_id: search.trace_id ?? '',
    range: activeRange,
    start_time: search.start_time ?? '',
    end_time: search.end_time ?? '',
  })

  useEffect(() => {
    setCursorStack([])
    setCursorIndex(0)
  }, [listFilterKey])

  const queuesQuery = useQuery({
    queryKey: ['queues'],
    queryFn: () => fetchQueues(),
    enabled: canRead && canMonitor,
    refetchInterval,
  })

  const knownQueues = useMemo(() => {
    const set = new Set<string>(getGrantQueues(identity, ['task_read']))
    for (const q of queuesQuery.data ?? []) {
      if (q.queue) set.add(q.queue)
    }
    if (search.queue) set.add(search.queue)
    return Array.from(set).sort((a, b) => a.localeCompare(b))
  }, [identity, queuesQuery.data, search.queue])

  const useTextQueueFilter =
    !canMonitor && (knownQueues.length === 0 || hasWildcardQueueGrant(identity, 'task_read'))

  const customRangeValidation = useMemo(() => {
    if (activeRange !== 'custom') {
      return { valid: true as const, error: null as string | null }
    }
    if (!search.start_time || !search.end_time) {
      return { valid: false as const, error: t('tasks.errors.customRangeRequired') }
    }
    const start = dayjs(search.start_time)
    const end = dayjs(search.end_time)
    if (!start.isValid() || !end.isValid()) {
      return { valid: false as const, error: t('tasks.errors.invalidRange') }
    }
    const diff = end.valueOf() - start.valueOf()
    if (diff < 0) {
      return { valid: false as const, error: t('tasks.errors.invalidRange') }
    }
    if (diff > MAX_QUERY_SPAN_MS) {
      return { valid: false as const, error: t('tasks.errors.spanExceeded') }
    }
    return { valid: true as const, error: null as string | null }
  }, [activeRange, search.start_time, search.end_time, t])

  const currentCursor = cursorIndex > 0 ? cursorStack[cursorIndex - 1] : undefined

  const tasksQuery = useQuery({
    queryKey: [
      'tasks',
      {
        queue: search.queue,
        status: search.status,
        worker_id: search.worker_id,
        business_id: search.business_id,
        trace_id: search.trace_id,
        range: activeRange,
        start_time: activeRange === 'custom' ? search.start_time : undefined,
        end_time: activeRange === 'custom' ? search.end_time : undefined,
        cursor: currentCursor,
      },
    ],
    queryFn: () => {
      let startTime: string
      let endTime: string
      if (activeRange === 'custom') {
        startTime = search.start_time!
        endTime = search.end_time!
      } else {
        const now = Date.now()
        endTime = new Date(now).toISOString()
        startTime = new Date(now - PRESET_SPAN_MS[activeRange]).toISOString()
      }

      return fetchTasks({
        queue: search.queue,
        status: search.status,
        worker_id: search.worker_id,
        business_id: search.business_id,
        trace_id: search.trace_id,
        start_time: startTime,
        end_time: endTime,
        cursor: currentCursor,
        limit: 50,
      })
    },
    enabled: canRead && customRangeValidation.valid,
    refetchInterval,
  })

  const handleRangeChange = (nextRange: TimeRangePreset) => {
    setRangeInput(nextRange)
    setDraftRangeError(null)
    if (nextRange === 'custom' && (!startTimeInput || !endTimeInput)) {
      const now = Date.now()
      setStartTimeInput(
        formatDatetimeLocalInput(new Date(now - PRESET_SPAN_MS['24h']).toISOString(), timezone),
      )
      setEndTimeInput(formatDatetimeLocalInput(new Date(now).toISOString(), timezone))
    }
  }

  const handleApplyFilters = (e: FormEvent) => {
    e.preventDefault()
    setDraftRangeError(null)

    let nextStartIso: string | undefined
    let nextEndIso: string | undefined

    if (rangeInput === 'custom') {
      const startIso = parseDatetimeInputToIso(startTimeInput, timezone)
      const endIso = parseDatetimeInputToIso(endTimeInput, timezone)
      if (!startIso || !endIso) {
        setDraftRangeError(t('tasks.errors.customRangeRequired'))
        return
      }
      const diff = dayjs(endIso).valueOf() - dayjs(startIso).valueOf()
      if (diff < 0) {
        setDraftRangeError(t('tasks.errors.invalidRange'))
        return
      }
      if (diff > MAX_QUERY_SPAN_MS) {
        setDraftRangeError(t('tasks.errors.spanExceeded'))
        return
      }
      nextStartIso = startIso
      nextEndIso = endIso
    }

    const nextSearch: TasksSearch = {
      ...(search.task_id ? { task_id: search.task_id } : {}),
      ...(queueInput.trim() ? { queue: queueInput.trim() } : {}),
      ...(statusInput !== ALL_FILTER_VALUE ? { status: statusInput } : {}),
      ...(workerIdInput.trim() ? { worker_id: workerIdInput.trim() } : {}),
      ...(businessIdInput.trim() ? { business_id: businessIdInput.trim() } : {}),
      ...(traceIdInput.trim() ? { trace_id: traceIdInput.trim() } : {}),
      range: rangeInput,
      ...(rangeInput === 'custom' && nextStartIso ? { start_time: nextStartIso } : {}),
      ...(rangeInput === 'custom' && nextEndIso ? { end_time: nextEndIso } : {}),
    }

    setCursorStack([])
    setCursorIndex(0)
    void navigate({ to: '/tasks', search: nextSearch, replace: true })
  }

  const handleResetFilters = () => {
    setDraftRangeError(null)
    setCursorStack([])
    setCursorIndex(0)
    const nextSearch: TasksSearch = search.task_id ? { task_id: search.task_id } : {}
    void navigate({ to: '/tasks', search: nextSearch, replace: true })
  }

  const handleJumpTaskId = (e: FormEvent) => {
    e.preventDefault()
    const trimmed = taskIdJump.trim()
    if (!trimmed) return
    void navigate({
      to: '/tasks',
      search: { ...search, task_id: trimmed },
      replace: false,
    })
  }

  const handleCopyTaskId = async (taskId: string) => {
    try {
      await navigator.clipboard.writeText(taskId)
      setCopiedId(taskId)
      toast.success(t('common.copied'))
      window.setTimeout(() => {
        setCopiedId((prev) => (prev === taskId ? null : prev))
      }, 1500)
    } catch {
      // Ignore clipboard error
    }
  }

  const deleteMutation = useMutation({
    mutationFn: (task: TaskDetailResponse) => deleteTask(task.task_id),
    onSuccess: (data) => {
      queryClient.removeQueries({ queryKey: ['task', data.task_id] })
      void queryClient.invalidateQueries({ queryKey: ['tasks'] })
      void queryClient.invalidateQueries({ queryKey: ['dlq'] })
      void queryClient.invalidateQueries({ queryKey: ['queues'] })
      void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      toast.success(t('tasks.deleteDialog.toastSuccess', { taskId: data.task_id }))
      setDeleteTarget(null)
      setDeleteError(null)
      if (search.task_id === data.task_id) {
        const { task_id: _ignored, view: _view, ...rest } = search
        void navigate({ to: '/tasks', search: rest, replace: true })
      }
    },
    onError: (err, task) => {
      if (isHttpStatus(err, 409)) {
        const message = t('tasks.deleteDialog.conflictError')
        setDeleteError(message)
        toast.error(message)
        void queryClient.invalidateQueries({ queryKey: ['tasks'] })
        void queryClient.invalidateQueries({ queryKey: ['task', task.task_id] })
        void queryClient.invalidateQueries({ queryKey: ['dlq'] })
        void queryClient.invalidateQueries({ queryKey: ['queues'] })
        void queryClient.invalidateQueries({ queryKey: ['admin-queues'] })
      } else {
        const message = extractApiDetail(err, t('tasks.deleteDialog.toastFailed')).message
        setDeleteError(message)
        toast.error(message)
      }
    },
  })

  const columns = useMemo<ColumnDef<TaskDetailResponse>[]>(
    () => [
      {
        accessorKey: 'task_id',
        header: () => t('tasks.columns.taskId'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1.5">
            <span className="font-mono text-xs font-medium" title={row.original.task_id}>
              {row.original.task_id}
            </span>
            <button
              type="button"
              aria-label={t('common.copy')}
              onClick={(e) => {
                e.stopPropagation()
                void handleCopyTaskId(row.original.task_id)
              }}
              className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              {copiedId === row.original.task_id ? (
                <Check className="h-3 w-3 text-emerald-500" />
              ) : (
                <Copy className="h-3 w-3" />
              )}
            </button>
          </div>
        ),
      },
      {
        accessorKey: 'status',
        header: () => t('tasks.columns.status'),
        cell: ({ row }) => <StatusBadge status={row.original.status} />,
      },
      {
        accessorKey: 'depth',
        header: () => t('events.depth'),
      },
      {
        accessorKey: 'trace_id',
        header: () => t('events.traceId'),
        cell: ({ row }) => row.original.trace_id ? (
          <Link
            to="/tasks"
            search={(prev) => ({ ...prev, task_id: row.original.task_id, view: 'trace' })}
            onClick={(e) => e.stopPropagation()}
            className="font-mono text-xs underline"
            title={row.original.trace_id}
          >
            {row.original.trace_id}
          </Link>
        ) : '—',
      },
      {
        accessorKey: 'queue',
        header: () => t('tasks.columns.queue'),
        cell: ({ row }) => (
          <span className="font-mono text-xs" title={row.original.queue}>
            {row.original.queue}
          </span>
        ),
      },
      {
        accessorKey: 'business_id',
        header: () => t('tasks.filters.businessId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs"
            title={row.original.business_id || undefined}
          >
            {row.original.business_id || '-'}
          </span>
        ),
      },
      {
        id: 'priorityRetry',
        header: () => t('tasks.columns.priorityRetry'),
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            P{row.original.priority} / {row.original.retry_count}
          </span>
        ),
      },
      {
        accessorKey: 'worker_id',
        header: () => t('tasks.columns.workerId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs text-muted-foreground"
            title={row.original.worker_id || undefined}
          >
            {row.original.worker_id || '-'}
          </span>
        ),
      },
      {
        accessorKey: 'scheduled_at_ms',
        header: () => t('tasks.columns.scheduledAt'),
        cell: ({ row }) => <TimeDisplay value={row.original.scheduled_at_ms} className="text-xs" />,
      },
      {
        accessorKey: 'created_at',
        header: () => t('tasks.columns.createdAt'),
        cell: ({ row }) => (
          <TimeDisplay value={row.original.created_at} relative className="text-xs" />
        ),
      },
      ...(canDeleteAny
        ? ([
            {
              id: 'actions',
              header: () => t('tasks.columns.actions'),
              cell: ({ row }) => {
                if (!canDeleteTask(identity, row.original.status)) {
                  return null
                }
                return (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    className="h-7 px-2 text-xs text-destructive hover:text-destructive"
                    onClick={(e) => {
                      e.stopPropagation()
                      setDeleteError(null)
                      setDeleteTarget(row.original)
                    }}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                    <span>{t('common.delete')}</span>
                  </Button>
                )
              },
            },
          ] as ColumnDef<TaskDetailResponse>[])
        : []),
    ],
    [t, copiedId, identity, canDeleteAny],
  )

  if (!canRead) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('tasks.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('tasks.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  const displayedRangeError = draftRangeError || customRangeValidation.error
  const items = tasksQuery.data?.items ?? []
  const hasNextPage = Boolean(tasksQuery.data?.next_cursor)
  const hasPrevPage = cursorIndex > 0

  return (
    <div className="space-y-5">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('tasks.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('tasks.subtitle')}</p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void tasksQuery.refetch()}
            disabled={tasksQuery.isFetching || !customRangeValidation.valid}
          >
            <RefreshCw className={cn('h-4 w-4', tasksQuery.isFetching && 'animate-spin')} />
            <span>{t('common.refresh')}</span>
          </Button>
          {canSubmit && (
            <Button type="button" size="sm" onClick={() => setSubmitOpen(true)}>
              <Plus className="h-4 w-4" />
              <span>{t('tasks.submitDialog.button')}</span>
            </Button>
          )}
        </div>
      </div>

      {/* Direct Task ID lookup */}
      <form
        onSubmit={handleJumpTaskId}
        className="flex flex-col gap-2 rounded-lg border bg-card p-3 sm:flex-row sm:items-center"
      >
        <div className="relative flex-1">
          <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-muted-foreground" />
          <Input
            value={taskIdJump}
            onChange={(e) => setTaskIdJump(e.target.value)}
            placeholder={t('tasks.filters.taskIdJumpPlaceholder')}
            className="pl-9 font-mono text-sm"
          />
        </div>
        <Button type="submit" variant="secondary" size="sm" disabled={!taskIdJump.trim()}>
          {t('tasks.filters.jump')}
        </Button>
      </form>

      {/* Multi-dim filter bar */}
      <form onSubmit={handleApplyFilters} className="space-y-3 rounded-lg border bg-card p-4">
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-6">
          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.queue')}</Label>
            {useTextQueueFilter ? (
              <Input
                value={queueInput}
                onChange={(e) => setQueueInput(e.target.value)}
                placeholder={t('tasks.filters.queuePlaceholder')}
                className="font-mono text-sm"
              />
            ) : (
              <Select
                value={queueInput || ALL_FILTER_VALUE}
                onValueChange={(v) => setQueueInput(v === ALL_FILTER_VALUE ? '' : v)}
              >
                <SelectTrigger className="font-mono text-sm">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={ALL_FILTER_VALUE}>{t('common.all')}</SelectItem>
                  {knownQueues.map((q) => (
                    <SelectItem key={q} value={q} className="font-mono">
                      {q}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          </div>

          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.status')}</Label>
            <Select value={statusInput} onValueChange={setStatusInput}>
              <SelectTrigger className="font-mono text-sm">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_FILTER_VALUE}>{t('common.all')}</SelectItem>
                {STATUS_OPTIONS.map((st) => (
                  <SelectItem key={st} value={st} className="font-mono">
                    {t(`status.${st}`, {
                      defaultValue: st === 'DELAYED' ? t('tasks.statuses.DELAYED') : st,
                    })}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.businessId')}</Label>
            <Input
              value={businessIdInput}
              onChange={(e) => setBusinessIdInput(e.target.value)}
              placeholder={t('tasks.filters.businessIdPlaceholder')}
              className="font-mono text-sm"
            />
          </div>

          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.traceId')}</Label>
            <Input
              value={traceIdInput}
              onChange={(e) => setTraceIdInput(e.target.value)}
              placeholder={t('tasks.filters.traceIdPlaceholder')}
              className="font-mono text-sm"
            />
          </div>

          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.workerId')}</Label>
            <Input
              value={workerIdInput}
              onChange={(e) => setWorkerIdInput(e.target.value)}
              placeholder={t('tasks.filters.workerIdPlaceholder')}
              className="font-mono text-sm"
            />
          </div>

          <div className="space-y-1.5">
            <Label className="text-xs text-muted-foreground">{t('tasks.filters.range')}</Label>
            <Select
              value={rangeInput}
              onValueChange={(v) => handleRangeChange(v as TimeRangePreset)}
            >
              <SelectTrigger className="text-sm">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {RANGE_OPTIONS.map((opt) => (
                  <SelectItem key={opt} value={opt}>
                    {t(`tasks.filters.ranges.${opt}`)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>

        {rangeInput === 'custom' && (
          <div className="grid grid-cols-1 gap-3 border-t pt-3 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label className="text-xs text-muted-foreground">
                {t('tasks.filters.startTime')} ({timezone === 'utc' ? 'UTC' : t('header.timezoneLocal')})
              </Label>
              <Input
                type="datetime-local"
                value={startTimeInput}
                onChange={(e) => {
                  setStartTimeInput(e.target.value)
                  setDraftRangeError(null)
                }}
                className="font-mono text-sm"
              />
            </div>
            <div className="space-y-1.5">
              <Label className="text-xs text-muted-foreground">
                {t('tasks.filters.endTime')} ({timezone === 'utc' ? 'UTC' : t('header.timezoneLocal')})
              </Label>
              <Input
                type="datetime-local"
                value={endTimeInput}
                onChange={(e) => {
                  setEndTimeInput(e.target.value)
                  setDraftRangeError(null)
                }}
                className="font-mono text-sm"
              />
            </div>
          </div>
        )}

        {displayedRangeError && (
          <div className="flex items-center gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{displayedRangeError}</span>
          </div>
        )}

        <div className="flex flex-wrap items-center justify-end gap-2">
          <Button type="button" variant="outline" size="sm" onClick={handleResetFilters}>
            <X className="h-3.5 w-3.5" />
            <span>{t('tasks.filters.reset')}</span>
          </Button>
          <Button type="submit" size="sm">
            <Search className="h-3.5 w-3.5" />
            <span>{t('tasks.filters.apply')}</span>
          </Button>
        </div>
      </form>

      {tasksQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{extractApiDetail(tasksQuery.error, t('tasks.errors.loadFailed')).message}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void tasksQuery.refetch()}
          >
            {t('common.refresh')}
          </Button>
        </div>
      )}

      <DataTable
        columns={columns}
        data={items}
        isLoading={tasksQuery.isLoading}
        emptyText={t('tasks.empty')}
        getRowId={(row) => row.task_id}
        onRowClick={(row) => {
          void navigate({
            to: '/tasks',
            search: { ...search, task_id: row.task_id },
            replace: true,
          })
        }}
      />

      {/* Cursor stack pagination */}
      <div className="flex flex-col items-center justify-between gap-2 sm:flex-row">
        <span className="text-xs text-muted-foreground">
          {t('tasks.pagination.pageInfo', {
            page: cursorIndex + 1,
            count: items.length,
          })}
        </span>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={!hasPrevPage || tasksQuery.isFetching}
            onClick={() => setCursorIndex((i) => Math.max(0, i - 1))}
          >
            <ChevronLeft className="h-4 w-4" />
            <span>{t('tasks.pagination.prev')}</span>
          </Button>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={!hasNextPage || tasksQuery.isFetching}
            onClick={() => {
              const nextCursor = tasksQuery.data?.next_cursor
              if (!nextCursor) return
              setCursorStack((prev) => [...prev.slice(0, cursorIndex), nextCursor])
              setCursorIndex((i) => i + 1)
            }}
          >
            <span>{t('tasks.pagination.next')}</span>
            <ChevronRight className="h-4 w-4" />
          </Button>
        </div>
      </div>

      <TaskDetailDrawer
        key={search.view ?? 'overview'}
        initialTab={search.view}
        open={Boolean(search.task_id)}
        taskId={search.task_id ?? null}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) {
            const { task_id: _ignored, view: _view, ...rest } = search
            void navigate({ to: '/tasks', search: rest, replace: true })
          }
        }}
        onSelectTaskId={(nextId) => {
          void navigate({
            to: '/tasks',
            search: { ...search, task_id: nextId },
            replace: true,
          })
        }}
      />

      {canSubmit && (
        <SubmitTaskDialog
          open={submitOpen}
          onOpenChange={setSubmitOpen}
          defaultQueue={search.queue}
          onSubmitted={(createdId) => {
            void navigate({
              to: '/tasks',
              search: { ...search, task_id: createdId },
              replace: true,
            })
          }}
        />
      )}

      <Dialog
        open={Boolean(deleteTarget)}
        onOpenChange={(nextOpen) => {
          if (!nextOpen && !deleteMutation.isPending) {
            setDeleteTarget(null)
            setDeleteError(null)
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{t('tasks.deleteDialog.title')}</DialogTitle>
            <DialogDescription>{t('tasks.deleteDialog.description')}</DialogDescription>
          </DialogHeader>
          {deleteTarget && (
            <div className="space-y-2 rounded-md border bg-muted/30 p-3 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.taskId')}</span>
                <span className="font-mono break-all">{deleteTarget.task_id}</span>
              </div>
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.status')}</span>
                <StatusBadge status={deleteTarget.status} />
              </div>
              <div className="flex items-center justify-between gap-2">
                <span className="text-muted-foreground">{t('tasks.deleteDialog.queue')}</span>
                <span className="font-mono">{deleteTarget.queue}</span>
              </div>
            </div>
          )}
          {deleteError && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{deleteError}</span>
            </div>
          )}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                setDeleteTarget(null)
                setDeleteError(null)
              }}
              disabled={deleteMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={!deleteTarget || deleteMutation.isPending}
              onClick={() => deleteTarget && deleteMutation.mutate(deleteTarget)}
            >
              {deleteMutation.isPending
                ? t('tasks.deleteDialog.deleting')
                : t('tasks.deleteDialog.confirm')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
