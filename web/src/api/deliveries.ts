import { apiClient } from './client'

export interface ArtifactRef {
  storage: string
  uri: string
  meta: Record<string, unknown>
}

export interface ArtifactAccessRequest {
  storage: string
  uri: string
}

export interface ArtifactDownloadUrlResponse {
  url: string
  expires_in_seconds: number
  filename: string
}

export interface ArtifactPreviewResponse {
  kind: 'json' | 'text' | 'unsupported'
  filename: string
  content_type: string | null
  decompressed: boolean
  truncated: boolean
  size_bytes: number
  json_value: unknown
  text_value: string | null
  message: string | null
}

export interface TargetTaskTrace {
  task_id: string
  status: string
  retry_count: number
  worker_id: string | null
  rerun_of_task_id: string | null
  receipt: Record<string, unknown> | null
  finished_at_ms: number | null
}

export interface DispatchTraceItem {
  event_id: string
  trace_id: string
  dispatch_id: string
  recipient_service: string
  step: string
  delivery_mode?: string
  target_queue: string | null
  kafka_topic?: string | null
  kafka_group_id?: string | null
  kafka_published_at_ms?: number | null
  kafka_partition?: number | null
  kafka_offset?: number | null
  consumed_at_ms?: number | null
  duration_ms?: number | null
  receipt?: Record<string, unknown> | null
  dispatch_kind: string
  status: string
  target_task_id: string | null
  parent_dispatch_id: string | null
  rerun_idempotency_key: string | null
  last_error: string | null
  target_status: string
  target_task: TargetTaskTrace | null
}

export interface RerunStepRequest {
  idempotency_key: string
  priority?: number | null
}

export interface RerunStepResponse {
  dispatch_id: string
  target_task_id: string
  event_id: string
  trace_id: string
  recipient_service: string
  step: string
  status: string
  deduplicated: boolean
}

export interface DeliveryStatsParams {
  business_id?: string
  recipient_service?: string
  start_time?: string
  end_time?: string
  queue?: string
}

export interface DeliveryStatsResponse {
  business_id: string | null
  recipient_service: string | null
  event_emitted_count: number
  target_succeeded_count: number
  target_failed_count: number
  auto_retry_count: number
  manual_rerun_count: number
  e2e_timeout_count: number
  kafka_published_count?: number
  kafka_consumed_count?: number
  kafka_failed_count?: number
}

export interface DeliveryBacklogParams {
  business_id?: string
  queue?: string
}

export interface BacklogBucket {
  count: number
  oldest_wait_ms: number
}

export type BacklogSegment = BacklogBucket

export interface DeliveryBacklogResponse {
  dispatch_pending: BacklogBucket
  target_ready: BacklogBucket
}

export async function rerunDeliveryStep(
  eventId: string,
  recipientService: string,
  step: string,
  req: RerunStepRequest,
): Promise<RerunStepResponse> {
  const response = await apiClient.post<RerunStepResponse>(
    `/api/v1/events/${encodeURIComponent(eventId)}/deliveries/${encodeURIComponent(recipientService)}/${encodeURIComponent(step)}/rerun`,
    req,
  )
  return response.data
}

export async function fetchDeliveryStats(
  params: DeliveryStatsParams = {},
): Promise<DeliveryStatsResponse> {
  const cleanParams = Object.fromEntries(
    Object.entries(params).filter(([, v]) => v !== undefined && v !== ''),
  )
  const response = await apiClient.get<DeliveryStatsResponse>('/api/v1/deliveries/stats', {
    params: cleanParams,
  })
  return response.data
}

export async function fetchDeliveryBacklog(
  params: DeliveryBacklogParams = {},
): Promise<DeliveryBacklogResponse> {
  const cleanParams = Object.fromEntries(
    Object.entries(params).filter(([, v]) => v !== undefined && v !== ''),
  )
  const response = await apiClient.get<DeliveryBacklogResponse>('/api/v1/deliveries/backlog', {
    params: cleanParams,
  })
  return response.data
}
