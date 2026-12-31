import { apiClient } from './client'

export type QueueType = 'task' | 'event' | 'cron'
export type TaskRetentionAction = 'expire' | 'delete'

export interface QueueStatsResponse {
  queue: string
  queue_type: QueueType
  ready_count: number
  running_count: number
  dlq_count: number
  worker_count: number
}

export interface AdminQueueResponse extends QueueStatsResponse {
  registered: boolean
  business_id: string | null
  default_event_type: string | null
  default_event_delivery_modes: string[]
  missing_event_emit_services: string[]
  description: string | null
  default_max_retries: number | null
  default_lease_seconds: number | null
  task_retention_seconds: number | null
  task_retention_action: TaskRetentionAction | null
  effective_task_retention_seconds: number
  effective_task_retention_action: TaskRetentionAction
  paused: boolean
  created_at: string | null
  updated_at: string | null
}

export interface AdminQueueListParams {
  business_id?: string
  registered?: boolean
  paused?: boolean
  queue_type?: QueueType
  search?: string
}

export interface QueueListParams {
  queue_type?: QueueType
}

export interface QueueCreateRequest {
  queue: string
  business_id?: string | null
  default_event_type?: string | null
  description?: string | null
  default_max_retries?: number | null
  default_lease_seconds?: number | null
  task_retention_seconds?: number | null
  task_retention_action?: TaskRetentionAction | null
  paused?: boolean
}

export interface QueueUpdateRequest {
  business_id?: string | null
  default_event_type?: string | null
  description?: string | null
  default_max_retries?: number | null
  default_lease_seconds?: number | null
  task_retention_seconds?: number | null
  task_retention_action?: TaskRetentionAction | null
  paused?: boolean
}

export async function fetchQueues(params?: QueueListParams): Promise<QueueStatsResponse[]> {
  const response = await apiClient.get<QueueStatsResponse[]>('/api/v1/queues', {
    params: params?.queue_type ? { queue_type: params.queue_type } : undefined,
  })
  return response.data
}

export async function fetchQueueStats(queue: string): Promise<QueueStatsResponse> {
  const response = await apiClient.get<QueueStatsResponse>(
    `/api/v1/queues/${encodeURIComponent(queue)}/stats`,
  )
  return response.data
}

export async function listAdminQueues(
  params?: AdminQueueListParams,
): Promise<AdminQueueResponse[]> {
  const response = await apiClient.get<AdminQueueResponse[]>('/api/v1/admin/queues', {
    params,
  })
  return response.data
}

export async function createQueue(body: QueueCreateRequest): Promise<AdminQueueResponse> {
  const response = await apiClient.post<AdminQueueResponse>('/api/v1/admin/queues', body)
  return response.data
}

export async function updateQueue(
  queue: string,
  body: QueueUpdateRequest,
): Promise<AdminQueueResponse> {
  const response = await apiClient.patch<AdminQueueResponse>(
    `/api/v1/admin/queues/${encodeURIComponent(queue)}`,
    body,
  )
  return response.data
}

export interface QueuePurgeResponse {
  queue: string
  deleted_count: number
  skipped_running_count: number
}

export async function deleteQueue(queue: string): Promise<void> {
  await apiClient.delete(`/api/v1/admin/queues/${encodeURIComponent(queue)}`)
}

export async function purgeQueue(queue: string): Promise<QueuePurgeResponse> {
  const response = await apiClient.post<QueuePurgeResponse>(
    `/api/v1/admin/queues/${encodeURIComponent(queue)}/purge`,
  )
  return response.data
}
