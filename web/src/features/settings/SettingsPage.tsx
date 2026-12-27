import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import type { AxiosError } from 'axios'
import { AlertTriangle, Play, Plus, RefreshCw, Save, ShieldAlert, ShieldCheck, X } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { listAdminQueues } from '@/api/queues'
import {
  type TaskCleanupStatus,
  getDlqAutoRetrySettings,
  getEventCleanupSettings,
  getTaskCleanupSettings,
  runDlqAutoRetryNow,
  runEventCleanupNow,
  runTaskCleanupNow,
  updateDlqAutoRetrySettings,
  updateEventCleanupSettings,
  updateTaskCleanupSettings,
} from '@/api/settings'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Checkbox } from '@/components/ui/checkbox'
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
import { Separator } from '@/components/ui/separator'
import { Switch } from '@/components/ui/switch'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { isAdmin } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'

const STATUS_OPTIONS: TaskCleanupStatus[] = ['SUCCEEDED', 'EXPIRED', 'DEAD']
const TIME_RE = /^([01]\d|2[0-3]):([0-5]\d)$/

export function SettingsPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)

  const [enabled, setEnabled] = useState(false)
  const [retentionDays, setRetentionDays] = useState('7')
  const [scheduleTime, setScheduleTime] = useState('03:00')
  const [statuses, setStatuses] = useState<TaskCleanupStatus[]>(['SUCCEEDED', 'EXPIRED'])
  const [confirmOpen, setConfirmOpen] = useState(false)

  const [eventEnabled, setEventEnabled] = useState(false)
  const [eventRetentionDays, setEventRetentionDays] = useState('30')
  const [eventScheduleTime, setEventScheduleTime] = useState('03:30')
  const [eventConfirmOpen, setEventConfirmOpen] = useState(false)

  const [dlqEnabled, setDlqEnabled] = useState(false)
  const [dlqScheduleTime, setDlqScheduleTime] = useState('04:00')
  const [dlqMaxRetries, setDlqMaxRetries] = useState('3')
  const [dlqExcludedQueues, setDlqExcludedQueues] = useState<string[]>([])
  const [dlqCustomQueueInput, setDlqCustomQueueInput] = useState('')
  const [dlqConfirmOpen, setDlqConfirmOpen] = useState(false)

  const settingsQuery = useQuery({
    queryKey: ['admin-settings', 'task-cleanup'],
    queryFn: getTaskCleanupSettings,
    enabled: admin,
  })

  const eventSettingsQuery = useQuery({
    queryKey: ['admin-settings', 'event-cleanup'],
    queryFn: getEventCleanupSettings,
    enabled: admin,
  })

  const dlqSettingsQuery = useQuery({
    queryKey: ['admin-settings', 'dlq-auto-retry'],
    queryFn: getDlqAutoRetrySettings,
    enabled: admin,
  })

  const adminQueuesQuery = useQuery({
    queryKey: ['admin-queues'],
    queryFn: () => listAdminQueues(),
    enabled: admin,
  })

  useEffect(() => {
    if (!settingsQuery.data) return
    setEnabled(settingsQuery.data.enabled)
    setRetentionDays(String(settingsQuery.data.retention_days))
    setScheduleTime(settingsQuery.data.schedule_time)
    setStatuses(settingsQuery.data.statuses)
  }, [settingsQuery.data])

  useEffect(() => {
    if (!eventSettingsQuery.data) return
    setEventEnabled(eventSettingsQuery.data.enabled)
    setEventRetentionDays(String(eventSettingsQuery.data.retention_days))
    setEventScheduleTime(eventSettingsQuery.data.schedule_time)
  }, [eventSettingsQuery.data])

  useEffect(() => {
    if (!dlqSettingsQuery.data) return
    setDlqEnabled(dlqSettingsQuery.data.enabled)
    setDlqScheduleTime(dlqSettingsQuery.data.schedule_time)
    setDlqMaxRetries(String(dlqSettingsQuery.data.max_dlq_retries))
    setDlqExcludedQueues(dlqSettingsQuery.data.excluded_queues)
  }, [dlqSettingsQuery.data])

  const saveMutation = useMutation({
    mutationFn: updateTaskCleanupSettings,
    onSuccess: (updated) => {
      queryClient.setQueryData(['admin-settings', 'task-cleanup'], updated)
      toast.success(t('settings.taskCleanup.saveSuccess'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('common.save')))
    },
  })

  const runMutation = useMutation({
    mutationFn: runTaskCleanupNow,
    onSuccess: (summary) => {
      setConfirmOpen(false)
      void queryClient.invalidateQueries({ queryKey: ['admin-settings', 'task-cleanup'] })
      if (summary.error) {
        toast.error(t('settings.taskCleanup.runFailed', { error: summary.error }))
      } else {
        toast.success(
          t('settings.taskCleanup.runSuccess', {
            partitions: summary.dropped_partitions.length,
            rows: summary.deleted_rows,
            duration: summary.duration_ms,
          }),
        )
      }
    },
    onError: (err) => {
      const status = (err as AxiosError)?.response?.status
      if (status === 409) {
        toast.error(t('settings.taskCleanup.runConflict'))
      } else {
        toast.error(extractApiDetail(err, t('settings.taskCleanup.runNow')))
      }
    },
  })

  const eventSaveMutation = useMutation({
    mutationFn: updateEventCleanupSettings,
    onSuccess: (updated) => {
      queryClient.setQueryData(['admin-settings', 'event-cleanup'], updated)
      toast.success(t('settings.eventCleanup.saveSuccess'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('common.save')))
    },
  })

  const eventRunMutation = useMutation({
    mutationFn: runEventCleanupNow,
    onSuccess: (summary) => {
      setEventConfirmOpen(false)
      void queryClient.invalidateQueries({ queryKey: ['admin-settings', 'event-cleanup'] })
      if (summary.error) {
        toast.error(t('settings.eventCleanup.runFailed', { error: summary.error }))
      } else {
        toast.success(
          t('settings.eventCleanup.runSuccess', {
            outbox: summary.deleted_outbox_rows,
            dispatches: summary.deleted_dispatch_rows,
            events: summary.deleted_event_rows,
            skipped: summary.skipped_event_rows,
            duration: summary.duration_ms,
          }),
        )
      }
    },
    onError: (err) => {
      const status = (err as AxiosError)?.response?.status
      if (status === 409) {
        toast.error(t('settings.eventCleanup.runConflict'))
      } else {
        toast.error(extractApiDetail(err, t('settings.eventCleanup.runNow')))
      }
    },
  })

  const dlqSaveMutation = useMutation({
    mutationFn: updateDlqAutoRetrySettings,
    onSuccess: (updated) => {
      queryClient.setQueryData(['admin-settings', 'dlq-auto-retry'], updated)
      toast.success(t('settings.dlqAutoRetry.saveSuccess'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('common.save')))
    },
  })

  const dlqRunMutation = useMutation({
    mutationFn: runDlqAutoRetryNow,
    onSuccess: (summary) => {
      setDlqConfirmOpen(false)
      void queryClient.invalidateQueries({ queryKey: ['admin-settings', 'dlq-auto-retry'] })
      if (summary.error) {
        toast.error(t('settings.dlqAutoRetry.runFailed', { error: summary.error }))
      } else {
        toast.success(
          t('settings.dlqAutoRetry.runSuccess', {
            retried: summary.retried_count,
            skipped: summary.skipped_max_retries_count,
            duration: summary.duration_ms,
          }),
        )
      }
    },
    onError: (err) => {
      const status = (err as AxiosError)?.response?.status
      if (status === 409) {
        toast.error(t('settings.dlqAutoRetry.runConflict'))
      } else {
        toast.error(extractApiDetail(err, t('settings.dlqAutoRetry.runNow')))
      }
    },
  })

  if (!admin) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-amber-600 dark:text-amber-400">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('settings.adminOnlyTitle')}</CardTitle>
          </div>
          <CardDescription>{t('settings.adminOnlyDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  const toggleStatus = (status: TaskCleanupStatus, checked: boolean) => {
    setStatuses((prev) => {
      if (checked) {
        return prev.includes(status) ? prev : [...prev, status]
      }
      return prev.filter((item) => item !== status)
    })
  }

  const handleSave = (event: FormEvent) => {
    event.preventDefault()
    const parsedDays = Number(retentionDays)
    if (!Number.isInteger(parsedDays) || parsedDays < 1) {
      toast.error(t('settings.taskCleanup.validationRetention'))
      return
    }
    if (!TIME_RE.test(scheduleTime.trim())) {
      toast.error(t('settings.taskCleanup.validationTime'))
      return
    }
    if (statuses.length === 0) {
      toast.error(t('settings.taskCleanup.validationStatuses'))
      return
    }
    saveMutation.mutate({
      enabled,
      retention_days: parsedDays,
      schedule_time: scheduleTime.trim(),
      statuses,
    })
  }

  const handleEventSave = (event: FormEvent) => {
    event.preventDefault()
    const parsedDays = Number(eventRetentionDays)
    if (!Number.isInteger(parsedDays) || parsedDays < 1) {
      toast.error(t('settings.eventCleanup.validationRetention'))
      return
    }
    if (!TIME_RE.test(eventScheduleTime.trim())) {
      toast.error(t('settings.eventCleanup.validationTime'))
      return
    }
    eventSaveMutation.mutate({
      enabled: eventEnabled,
      retention_days: parsedDays,
      schedule_time: eventScheduleTime.trim(),
    })
  }

  const toggleExcludedQueue = (queueName: string, checked: boolean) => {
    setDlqExcludedQueues((prev) => {
      if (checked) {
        return prev.includes(queueName) ? prev : [...prev, queueName]
      }
      return prev.filter((item) => item !== queueName)
    })
  }

  const handleAddCustomExcludedQueue = () => {
    const trimmed = dlqCustomQueueInput.trim()
    if (!trimmed) return
    setDlqExcludedQueues((prev) => (prev.includes(trimmed) ? prev : [...prev, trimmed]))
    setDlqCustomQueueInput('')
  }

  const handleDlqSave = (event: FormEvent) => {
    event.preventDefault()
    if (!TIME_RE.test(dlqScheduleTime.trim())) {
      toast.error(t('settings.dlqAutoRetry.validationTime'))
      return
    }
    const parsedMax = Number(dlqMaxRetries)
    if (!Number.isInteger(parsedMax) || parsedMax < 1) {
      toast.error(t('settings.dlqAutoRetry.validationMaxRetries'))
      return
    }
    dlqSaveMutation.mutate({
      enabled: dlqEnabled,
      schedule_time: dlqScheduleTime.trim(),
      max_dlq_retries: parsedMax,
      excluded_queues: dlqExcludedQueues,
    })
  }

  const lastRun = settingsQuery.data?.last_run ?? null
  const savedPolicy = settingsQuery.data
  const eventLastRun = eventSettingsQuery.data?.last_run ?? null
  const eventSavedPolicy = eventSettingsQuery.data
  const dlqLastRun = dlqSettingsQuery.data?.last_run ?? null
  const dlqSavedPolicy = dlqSettingsQuery.data
  const registeredQueueNames = (adminQueuesQuery.data ?? [])
    .map((q) => q.queue)
    .sort((a, b) => a.localeCompare(b))
  const isRefreshing =
    settingsQuery.isFetching ||
    eventSettingsQuery.isFetching ||
    dlqSettingsQuery.isFetching ||
    adminQueuesQuery.isFetching

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('settings.title')}</h1>
          <p className="mt-1 text-sm text-muted-foreground">{t('settings.subtitle')}</p>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => {
            void settingsQuery.refetch()
            void eventSettingsQuery.refetch()
            void dlqSettingsQuery.refetch()
            void adminQueuesQuery.refetch()
          }}
          disabled={isRefreshing}
        >
          <RefreshCw
            className={`mr-2 h-4 w-4 ${isRefreshing ? 'animate-spin' : ''}`}
          />
          {t('common.refresh')}
        </Button>
      </div>

      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <CardTitle>{t('settings.taskCleanup.title')}</CardTitle>
              <CardDescription className="mt-1">
                {t('settings.taskCleanup.description')}
              </CardDescription>
            </div>
            <Badge variant={savedPolicy?.enabled ? 'default' : 'secondary'}>
              {savedPolicy?.enabled ? t('common.enabled') : t('common.disabled')}
            </Badge>
          </div>
        </CardHeader>

        <CardContent className="space-y-6">
          <form onSubmit={handleSave} className="space-y-5">
            <div className="flex items-center justify-between rounded-lg border p-4">
              <div className="space-y-0.5">
                <Label htmlFor="cleanup-enabled" className="text-sm font-medium">
                  {t('settings.taskCleanup.enabled')}
                </Label>
                <p className="text-xs text-muted-foreground">
                  {t('settings.taskCleanup.enabledHint')}
                </p>
              </div>
              <Switch
                id="cleanup-enabled"
                checked={enabled}
                onCheckedChange={setEnabled}
                disabled={settingsQuery.isLoading || saveMutation.isPending}
              />
            </div>

            <div className="grid gap-5 md:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="cleanup-retention-days">
                  {t('settings.taskCleanup.retentionDays')}
                </Label>
                <Input
                  id="cleanup-retention-days"
                  type="number"
                  min={1}
                  step={1}
                  value={retentionDays}
                  onChange={(e) => setRetentionDays(e.target.value)}
                  disabled={settingsQuery.isLoading || saveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.taskCleanup.retentionDaysHint')}
                </p>
              </div>

              <div className="space-y-2">
                <Label htmlFor="cleanup-schedule-time">
                  {t('settings.taskCleanup.scheduleTime')}
                </Label>
                <Input
                  id="cleanup-schedule-time"
                  type="text"
                  placeholder="03:00"
                  value={scheduleTime}
                  onChange={(e) => setScheduleTime(e.target.value)}
                  disabled={settingsQuery.isLoading || saveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.taskCleanup.scheduleTimeHint')}
                </p>
              </div>
            </div>

            <div className="space-y-3">
              <Label>{t('settings.taskCleanup.statuses')}</Label>
              <div className="flex flex-wrap gap-6">
                {STATUS_OPTIONS.map((status) => (
                  <label
                    key={status}
                    className="flex cursor-pointer items-center gap-2 text-sm font-medium"
                  >
                    <Checkbox
                      checked={statuses.includes(status)}
                      onCheckedChange={(checked) => toggleStatus(status, checked === true)}
                      disabled={settingsQuery.isLoading || saveMutation.isPending}
                    />
                    <span>{status}</span>
                  </label>
                ))}
              </div>
              <div className="flex items-start gap-2 rounded-md border border-emerald-200 bg-emerald-50/70 p-3 text-xs text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/40 dark:text-emerald-300">
                <ShieldCheck className="mt-0.5 h-4 w-4 shrink-0" />
                <span>{t('settings.taskCleanup.protectedNotice')}</span>
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <Button type="submit" disabled={saveMutation.isPending || settingsQuery.isLoading}>
                <Save className="mr-2 h-4 w-4" />
                {saveMutation.isPending
                  ? t('settings.taskCleanup.saving')
                  : t('settings.taskCleanup.save')}
              </Button>
              <Button
                type="button"
                variant="outline"
                onClick={() => setConfirmOpen(true)}
                disabled={runMutation.isPending || settingsQuery.isLoading}
              >
                <Play className="mr-2 h-4 w-4" />
                {runMutation.isPending
                  ? t('settings.taskCleanup.running')
                  : t('settings.taskCleanup.runNow')}
              </Button>
            </div>
          </form>

          <Separator />

          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-sm font-semibold">{t('settings.taskCleanup.lastRunTitle')}</h3>
              {savedPolicy?.last_scheduled_date && (
                <span className="text-xs text-muted-foreground">
                  {t('settings.taskCleanup.lastScheduledDate')}: {savedPolicy.last_scheduled_date}
                </span>
              )}
            </div>

            {!lastRun ? (
              <p className="text-sm text-muted-foreground">
                {t('settings.taskCleanup.noLastRun')}
              </p>
            ) : (
              <div className="grid gap-3 rounded-lg border bg-muted/30 p-4 text-sm sm:grid-cols-2 lg:grid-cols-3">
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.triggeredBy')}
                  </div>
                  <div className="mt-0.5 font-medium">
                    {lastRun.triggered_by === 'scheduled'
                      ? t('settings.taskCleanup.triggeredScheduled')
                      : t('settings.taskCleanup.triggeredManual')}
                  </div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.startedAt')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">{lastRun.started_at}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.duration')}
                  </div>
                  <div className="mt-0.5 font-medium">{lastRun.duration_ms} ms</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.droppedPartitions')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">
                    {lastRun.dropped_partitions.length > 0
                      ? `${lastRun.dropped_partitions.length} (${lastRun.dropped_partitions.join(', ')})`
                      : t('settings.taskCleanup.none')}
                  </div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.deletedRows')}
                  </div>
                  <div className="mt-0.5 font-medium">{lastRun.deleted_rows}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.taskCleanup.skippedPartitions')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">
                    {lastRun.skipped_partitions.length > 0
                      ? `${lastRun.skipped_partitions.length} (${lastRun.skipped_partitions.join(', ')})`
                      : t('settings.taskCleanup.none')}
                  </div>
                </div>
                {lastRun.error && (
                  <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-xs text-destructive sm:col-span-2 lg:col-span-3">
                    <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                    <div>
                      <span className="font-semibold">{t('settings.taskCleanup.error')}: </span>
                      <span>{lastRun.error}</span>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <CardTitle>{t('settings.eventCleanup.title')}</CardTitle>
              <CardDescription className="mt-1">
                {t('settings.eventCleanup.description')}
              </CardDescription>
            </div>
            <Badge variant={eventSavedPolicy?.enabled ? 'default' : 'secondary'}>
              {eventSavedPolicy?.enabled ? t('common.enabled') : t('common.disabled')}
            </Badge>
          </div>
        </CardHeader>

        <CardContent className="space-y-6">
          <form onSubmit={handleEventSave} className="space-y-5">
            <div className="flex items-center justify-between rounded-lg border p-4">
              <div className="space-y-0.5">
                <Label htmlFor="event-cleanup-enabled" className="text-sm font-medium">
                  {t('settings.eventCleanup.enabled')}
                </Label>
                <p className="text-xs text-muted-foreground">
                  {t('settings.eventCleanup.enabledHint')}
                </p>
              </div>
              <Switch
                id="event-cleanup-enabled"
                checked={eventEnabled}
                onCheckedChange={setEventEnabled}
                disabled={eventSettingsQuery.isLoading || eventSaveMutation.isPending}
              />
            </div>

            <div className="grid gap-5 md:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="event-cleanup-retention-days">
                  {t('settings.eventCleanup.retentionDays')}
                </Label>
                <Input
                  id="event-cleanup-retention-days"
                  type="number"
                  min={1}
                  step={1}
                  value={eventRetentionDays}
                  onChange={(e) => setEventRetentionDays(e.target.value)}
                  disabled={eventSettingsQuery.isLoading || eventSaveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.eventCleanup.retentionDaysHint')}
                </p>
              </div>

              <div className="space-y-2">
                <Label htmlFor="event-cleanup-schedule-time">
                  {t('settings.eventCleanup.scheduleTime')}
                </Label>
                <Input
                  id="event-cleanup-schedule-time"
                  type="text"
                  placeholder="03:30"
                  value={eventScheduleTime}
                  onChange={(e) => setEventScheduleTime(e.target.value)}
                  disabled={eventSettingsQuery.isLoading || eventSaveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.eventCleanup.scheduleTimeHint')}
                </p>
              </div>
            </div>

            <div className="flex items-start gap-2 rounded-md border border-emerald-200 bg-emerald-50/70 p-3 text-xs text-emerald-800 dark:border-emerald-900 dark:bg-emerald-950/40 dark:text-emerald-300">
              <ShieldCheck className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{t('settings.eventCleanup.protectedNotice')}</span>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <Button
                type="submit"
                disabled={eventSaveMutation.isPending || eventSettingsQuery.isLoading}
              >
                <Save className="mr-2 h-4 w-4" />
                {eventSaveMutation.isPending
                  ? t('settings.eventCleanup.saving')
                  : t('settings.eventCleanup.save')}
              </Button>
              <Button
                type="button"
                variant="outline"
                onClick={() => setEventConfirmOpen(true)}
                disabled={eventRunMutation.isPending || eventSettingsQuery.isLoading}
              >
                <Play className="mr-2 h-4 w-4" />
                {eventRunMutation.isPending
                  ? t('settings.eventCleanup.running')
                  : t('settings.eventCleanup.runNow')}
              </Button>
            </div>
          </form>

          <Separator />

          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-sm font-semibold">{t('settings.eventCleanup.lastRunTitle')}</h3>
              {eventSavedPolicy?.last_scheduled_date && (
                <span className="text-xs text-muted-foreground">
                  {t('settings.eventCleanup.lastScheduledDate')}:{' '}
                  {eventSavedPolicy.last_scheduled_date}
                </span>
              )}
            </div>

            {!eventLastRun ? (
              <p className="text-sm text-muted-foreground">
                {t('settings.eventCleanup.noLastRun')}
              </p>
            ) : (
              <div className="grid gap-3 rounded-lg border bg-muted/30 p-4 text-sm sm:grid-cols-2 lg:grid-cols-3">
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.triggeredBy')}
                  </div>
                  <div className="mt-0.5 font-medium">
                    {eventLastRun.triggered_by === 'scheduled'
                      ? t('settings.eventCleanup.triggeredScheduled')
                      : t('settings.eventCleanup.triggeredManual')}
                  </div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.startedAt')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">{eventLastRun.started_at}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.duration')}
                  </div>
                  <div className="mt-0.5 font-medium">{eventLastRun.duration_ms} ms</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.deletedOutboxRows')}
                  </div>
                  <div className="mt-0.5 font-medium">{eventLastRun.deleted_outbox_rows}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.deletedDispatchRows')}
                  </div>
                  <div className="mt-0.5 font-medium">{eventLastRun.deleted_dispatch_rows}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.deletedEventRows')}
                  </div>
                  <div className="mt-0.5 font-medium">{eventLastRun.deleted_event_rows}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.eventCleanup.skippedEventRows')}
                  </div>
                  <div className="mt-0.5 font-medium">{eventLastRun.skipped_event_rows}</div>
                </div>
                {eventLastRun.error && (
                  <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-xs text-destructive sm:col-span-2 lg:col-span-3">
                    <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                    <div>
                      <span className="font-semibold">{t('settings.eventCleanup.error')}: </span>
                      <span>{eventLastRun.error}</span>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <CardTitle>{t('settings.dlqAutoRetry.title')}</CardTitle>
              <CardDescription className="mt-1">
                {t('settings.dlqAutoRetry.description')}
              </CardDescription>
            </div>
            <Badge variant={dlqSavedPolicy?.enabled ? 'default' : 'secondary'}>
              {dlqSavedPolicy?.enabled ? t('common.enabled') : t('common.disabled')}
            </Badge>
          </div>
        </CardHeader>

        <CardContent className="space-y-6">
          <form onSubmit={handleDlqSave} className="space-y-5">
            <div className="flex items-center justify-between rounded-lg border p-4">
              <div className="space-y-0.5">
                <Label htmlFor="dlq-auto-retry-enabled" className="text-sm font-medium">
                  {t('settings.dlqAutoRetry.enabled')}
                </Label>
                <p className="text-xs text-muted-foreground">
                  {t('settings.dlqAutoRetry.enabledHint')}
                </p>
              </div>
              <Switch
                id="dlq-auto-retry-enabled"
                checked={dlqEnabled}
                onCheckedChange={setDlqEnabled}
                disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
              />
            </div>

            <div className="grid gap-5 md:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="dlq-auto-retry-schedule-time">
                  {t('settings.dlqAutoRetry.scheduleTime')}
                </Label>
                <Input
                  id="dlq-auto-retry-schedule-time"
                  type="text"
                  placeholder="04:00"
                  value={dlqScheduleTime}
                  onChange={(e) => setDlqScheduleTime(e.target.value)}
                  disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.dlqAutoRetry.scheduleTimeHint')}
                </p>
              </div>

              <div className="space-y-2">
                <Label htmlFor="dlq-auto-retry-max-retries">
                  {t('settings.dlqAutoRetry.maxDlqRetries')}
                </Label>
                <Input
                  id="dlq-auto-retry-max-retries"
                  type="number"
                  min={1}
                  step={1}
                  value={dlqMaxRetries}
                  onChange={(e) => setDlqMaxRetries(e.target.value)}
                  disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
                />
                <p className="text-xs text-muted-foreground">
                  {t('settings.dlqAutoRetry.maxDlqRetriesHint')}
                </p>
              </div>
            </div>

            <div className="space-y-3">
              <div>
                <Label>{t('settings.dlqAutoRetry.excludedQueues')}</Label>
                <p className="mt-0.5 text-xs text-muted-foreground">
                  {t('settings.dlqAutoRetry.excludedQueuesHint')}
                </p>
              </div>

              {registeredQueueNames.length > 0 && (
                <div className="flex flex-wrap gap-x-6 gap-y-2 rounded-lg border p-3">
                  {registeredQueueNames.map((qName) => (
                    <label
                      key={qName}
                      className="flex cursor-pointer items-center gap-2 font-mono text-xs"
                    >
                      <Checkbox
                        checked={dlqExcludedQueues.includes(qName)}
                        onCheckedChange={(checked) => toggleExcludedQueue(qName, checked === true)}
                        disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
                      />
                      <span>{qName}</span>
                    </label>
                  ))}
                </div>
              )}

              <div className="flex max-w-md items-center gap-2">
                <Input
                  type="text"
                  placeholder={t('settings.dlqAutoRetry.addQueuePlaceholder')}
                  value={dlqCustomQueueInput}
                  onChange={(e) => setDlqCustomQueueInput(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter') {
                      e.preventDefault()
                      handleAddCustomExcludedQueue()
                    }
                  }}
                  disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
                  className="font-mono text-xs"
                />
                <Button
                  type="button"
                  variant="secondary"
                  size="sm"
                  onClick={handleAddCustomExcludedQueue}
                  disabled={
                    !dlqCustomQueueInput.trim() ||
                    dlqSettingsQuery.isLoading ||
                    dlqSaveMutation.isPending
                  }
                >
                  <Plus className="mr-1 h-3.5 w-3.5" />
                  {t('settings.dlqAutoRetry.addQueue')}
                </Button>
              </div>

              <div className="flex flex-wrap items-center gap-2">
                {dlqExcludedQueues.length === 0 ? (
                  <span className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.noExcludedQueues')}
                  </span>
                ) : (
                  dlqExcludedQueues.map((qName) => (
                    <Badge key={qName} variant="secondary" className="gap-1 font-mono text-xs">
                      <span>{qName}</span>
                      <button
                        type="button"
                        aria-label={t('settings.dlqAutoRetry.removeQueue', { queue: qName })}
                        onClick={() => toggleExcludedQueue(qName, false)}
                        disabled={dlqSettingsQuery.isLoading || dlqSaveMutation.isPending}
                        className="rounded-sm hover:bg-muted-foreground/20"
                      >
                        <X className="h-3 w-3" />
                      </button>
                    </Badge>
                  ))
                )}
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <Button
                type="submit"
                disabled={dlqSaveMutation.isPending || dlqSettingsQuery.isLoading}
              >
                <Save className="mr-2 h-4 w-4" />
                {dlqSaveMutation.isPending
                  ? t('settings.dlqAutoRetry.saving')
                  : t('settings.dlqAutoRetry.save')}
              </Button>
              <Button
                type="button"
                variant="outline"
                onClick={() => setDlqConfirmOpen(true)}
                disabled={dlqRunMutation.isPending || dlqSettingsQuery.isLoading}
              >
                <Play className="mr-2 h-4 w-4" />
                {dlqRunMutation.isPending
                  ? t('settings.dlqAutoRetry.running')
                  : t('settings.dlqAutoRetry.runNow')}
              </Button>
            </div>
          </form>

          <Separator />

          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-sm font-semibold">{t('settings.dlqAutoRetry.lastRunTitle')}</h3>
              {dlqSavedPolicy?.last_scheduled_date && (
                <span className="text-xs text-muted-foreground">
                  {t('settings.dlqAutoRetry.lastScheduledDate')}:{' '}
                  {dlqSavedPolicy.last_scheduled_date}
                </span>
              )}
            </div>

            {!dlqLastRun ? (
              <p className="text-sm text-muted-foreground">
                {t('settings.dlqAutoRetry.noLastRun')}
              </p>
            ) : (
              <div className="grid gap-3 rounded-lg border bg-muted/30 p-4 text-sm sm:grid-cols-2 lg:grid-cols-3">
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.triggeredBy')}
                  </div>
                  <div className="mt-0.5 font-medium">
                    {dlqLastRun.triggered_by === 'scheduled'
                      ? t('settings.dlqAutoRetry.triggeredScheduled')
                      : t('settings.dlqAutoRetry.triggeredManual')}
                  </div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.startedAt')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">{dlqLastRun.started_at}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.duration')}
                  </div>
                  <div className="mt-0.5 font-medium">{dlqLastRun.duration_ms} ms</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.retriedCount')}
                  </div>
                  <div className="mt-0.5 font-medium">{dlqLastRun.retried_count}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.skippedMaxRetriesCount')}
                  </div>
                  <div className="mt-0.5 font-medium">{dlqLastRun.skipped_max_retries_count}</div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.processedQueues')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">
                    {dlqLastRun.processed_queues.length > 0
                      ? dlqLastRun.processed_queues.join(', ')
                      : t('settings.dlqAutoRetry.none')}
                  </div>
                </div>
                <div>
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.skippedPausedQueues')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">
                    {dlqLastRun.skipped_paused_queues.length > 0
                      ? dlqLastRun.skipped_paused_queues.join(', ')
                      : t('settings.dlqAutoRetry.none')}
                  </div>
                </div>
                <div className="sm:col-span-2">
                  <div className="text-xs text-muted-foreground">
                    {t('settings.dlqAutoRetry.skippedExcludedQueues')}
                  </div>
                  <div className="mt-0.5 font-mono text-xs">
                    {dlqLastRun.skipped_excluded_queues.length > 0
                      ? dlqLastRun.skipped_excluded_queues.join(', ')
                      : t('settings.dlqAutoRetry.none')}
                  </div>
                </div>
                {dlqLastRun.error && (
                  <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-2.5 text-xs text-destructive sm:col-span-2 lg:col-span-3">
                    <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                    <div>
                      <span className="font-semibold">{t('settings.dlqAutoRetry.error')}: </span>
                      <span>{dlqLastRun.error}</span>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        </CardContent>
      </Card>

      <Dialog open={confirmOpen} onOpenChange={setConfirmOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('settings.taskCleanup.confirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('settings.taskCleanup.confirmDescription', {
                days: savedPolicy?.retention_days ?? Number(retentionDays || 7),
                statuses: (savedPolicy?.statuses ?? statuses).join(', '),
              })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => setConfirmOpen(false)}
              disabled={runMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              variant="destructive"
              onClick={() => runMutation.mutate()}
              disabled={runMutation.isPending}
            >
              {runMutation.isPending
                ? t('settings.taskCleanup.running')
                : t('settings.taskCleanup.confirmAction')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={eventConfirmOpen} onOpenChange={setEventConfirmOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('settings.eventCleanup.confirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('settings.eventCleanup.confirmDescription', {
                days: eventSavedPolicy?.retention_days ?? Number(eventRetentionDays || 30),
              })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => setEventConfirmOpen(false)}
              disabled={eventRunMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              variant="destructive"
              onClick={() => eventRunMutation.mutate()}
              disabled={eventRunMutation.isPending}
            >
              {eventRunMutation.isPending
                ? t('settings.eventCleanup.running')
                : t('settings.eventCleanup.confirmAction')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog open={dlqConfirmOpen} onOpenChange={setDlqConfirmOpen}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('settings.dlqAutoRetry.confirmTitle')}</DialogTitle>
            <DialogDescription>
              {t('settings.dlqAutoRetry.confirmDescription', {
                maxRetries: dlqSavedPolicy?.max_dlq_retries ?? Number(dlqMaxRetries || 3),
              })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => setDlqConfirmOpen(false)}
              disabled={dlqRunMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              onClick={() => dlqRunMutation.mutate()}
              disabled={dlqRunMutation.isPending}
            >
              {dlqRunMutation.isPending
                ? t('settings.dlqAutoRetry.running')
                : t('settings.dlqAutoRetry.confirmAction')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
