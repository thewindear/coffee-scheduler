import { apiClient } from '@/api/client'

export type TaskCleanupStatus = 'SUCCEEDED' | 'EXPIRED' | 'DEAD'

export interface TaskCleanupLastRun {
  triggered_by: 'scheduled' | 'manual'
  started_at: string
  finished_at: string
  duration_ms: number
  dropped_partitions: string[]
  skipped_partitions: string[]
  deleted_rows: number
  error: string | null
}

export interface TaskCleanupSettings {
  enabled: boolean
  retention_days: number
  schedule_time: string
  statuses: TaskCleanupStatus[]
  last_scheduled_date: string | null
  last_run: TaskCleanupLastRun | null
}

export interface TaskCleanupSettingsUpdate {
  enabled?: boolean
  retention_days?: number
  schedule_time?: string
  statuses?: TaskCleanupStatus[]
}

export async function getTaskCleanupSettings(): Promise<TaskCleanupSettings> {
  const { data } = await apiClient.get<TaskCleanupSettings>(
    '/api/v1/admin/settings/task-cleanup',
  )
  return data
}

export async function updateTaskCleanupSettings(
  payload: TaskCleanupSettingsUpdate,
): Promise<TaskCleanupSettings> {
  const { data } = await apiClient.patch<TaskCleanupSettings>(
    '/api/v1/admin/settings/task-cleanup',
    payload,
  )
  return data
}

export async function runTaskCleanupNow(): Promise<TaskCleanupLastRun> {
  const { data } = await apiClient.post<TaskCleanupLastRun>(
    '/api/v1/admin/settings/task-cleanup/run',
  )
  return data
}

export interface EventCleanupLastRun {
  triggered_by: 'scheduled' | 'manual'
  started_at: string
  finished_at: string
  duration_ms: number
  deleted_outbox_rows: number
  deleted_dispatch_rows: number
  deleted_event_rows: number
  skipped_event_rows: number
  error: string | null
}

export interface EventCleanupSettings {
  enabled: boolean
  retention_days: number
  schedule_time: string
  last_scheduled_date: string | null
  last_run: EventCleanupLastRun | null
}

export interface EventCleanupSettingsUpdate {
  enabled?: boolean
  retention_days?: number
  schedule_time?: string
}

export async function getEventCleanupSettings(): Promise<EventCleanupSettings> {
  const { data } = await apiClient.get<EventCleanupSettings>(
    '/api/v1/admin/settings/event-cleanup',
  )
  return data
}

export async function updateEventCleanupSettings(
  payload: EventCleanupSettingsUpdate,
): Promise<EventCleanupSettings> {
  const { data } = await apiClient.patch<EventCleanupSettings>(
    '/api/v1/admin/settings/event-cleanup',
    payload,
  )
  return data
}

export async function runEventCleanupNow(): Promise<EventCleanupLastRun> {
  const { data } = await apiClient.post<EventCleanupLastRun>(
    '/api/v1/admin/settings/event-cleanup/run',
  )
  return data
}

export interface DlqAutoRetryLastRun {
  triggered_by: 'scheduled' | 'manual'
  started_at: string
  finished_at: string
  duration_ms: number
  processed_queues: string[]
  skipped_paused_queues: string[]
  skipped_excluded_queues: string[]
  retried_count: number
  skipped_max_retries_count: number
  error: string | null
}

export interface DlqAutoRetrySettings {
  enabled: boolean
  schedule_time: string
  max_dlq_retries: number
  excluded_queues: string[]
  last_scheduled_date: string | null
  last_run: DlqAutoRetryLastRun | null
}

export interface DlqAutoRetrySettingsUpdate {
  enabled?: boolean
  schedule_time?: string
  max_dlq_retries?: number
  excluded_queues?: string[]
}

export async function getDlqAutoRetrySettings(): Promise<DlqAutoRetrySettings> {
  const { data } = await apiClient.get<DlqAutoRetrySettings>(
    '/api/v1/admin/settings/dlq-auto-retry',
  )
  return data
}

export async function updateDlqAutoRetrySettings(
  payload: DlqAutoRetrySettingsUpdate,
): Promise<DlqAutoRetrySettings> {
  const { data } = await apiClient.patch<DlqAutoRetrySettings>(
    '/api/v1/admin/settings/dlq-auto-retry',
    payload,
  )
  return data
}

export async function runDlqAutoRetryNow(): Promise<DlqAutoRetryLastRun> {
  const { data } = await apiClient.post<DlqAutoRetryLastRun>(
    '/api/v1/admin/settings/dlq-auto-retry/run',
  )
  return data
}
