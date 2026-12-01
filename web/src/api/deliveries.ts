import { apiClient } from './client'
import type { TaskSubmitResponse } from './tasks'

export interface ArtifactRef {
  storage: string
  uri: string
  meta: Record<string, unknown>
}

export interface TaskArtifactsResponse {
  source_task_id: string
  completion_id: string
  business_id: string
  artifacts: ArtifactRef[]
  artifact_expires_at_ms: number | null
  artifact_expired: boolean
  artifact_deleted: boolean
}

export interface ProcessingTaskTrace {
  task_id: string
  status: string
  retry_count: number
  worker_id: string | null
  parent_task_id: string | null
  rerun_of_task_id: string | null
  processing_result: Record<string, unknown> | null
  receipt: Record<string, unknown> | null
  finished_at_ms: number | null
}

export interface DispatchTraceItem {
  dispatch_id: string
  recipient_service: string
  step: string
  target_queue: string
  delivery_mode: string
  dispatch_kind: string
  status: string
  processing_task_id: string | null
  parent_dispatch_id: string | null
  rerun_idempotency_key: string | null
  kafka_delivery_id: string | null
  kafka_topic: string | null
  kafka_published_at_ms: number | null
  last_error: string | null
  processing_status: string
  processing_task: ProcessingTaskTrace | null
}

export interface CompletionTrace {
  completion_id: string
  lease_generation: number
  worker_id: string
  completed_at_ms: number
  summary: Record<string, unknown>
  artifacts: ArtifactRef[]
  artifact_expires_at_ms: number | null
  artifact_expired: boolean
  artifact_deleted: boolean
}

export interface TaskDeliveriesResponse {
  source_task_id: string
  business_id: string | null
  business_request_id: string | null
  task_type: string | null
  status: string
  parent_task_id: string | null
  child_source_task_ids: string[]
  completion: CompletionTrace | null
  deliveries: DispatchTraceItem[]
}

export interface RerunStepRequest {
  idempotency_key: string
  priority?: number | null
}

export interface RerunStepResponse {
  dispatch_id: string
  processing_task_id: string
  source_task_id: string
  completion_id: string
  recipient_service: string
  step: string
  status: string
  deduplicated: boolean
}

export interface SourceRerunRequest {
  idempotency_key?: string | null
  priority?: number | null
  delay_seconds?: number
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
  source_succeeded_count: number
  processing_succeeded_count: number
  processing_failed_count: number
  auto_retry_count: number
  manual_rerun_count: number
  kafka_published_count: number
  kafka_failed_count: number
  kafka_unknown_processing_count: number
  e2e_timeout_count: number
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
  source_ready: BacklogBucket
  dispatch_pending: BacklogBucket
  processing_ready: BacklogBucket
}

export async function fetchTaskArtifacts(taskId: string): Promise<TaskArtifactsResponse> {
  const response = await apiClient.get<TaskArtifactsResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/artifacts`,
  )
  return response.data
}

export async function fetchTaskDeliveries(taskId: string): Promise<TaskDeliveriesResponse> {
  const response = await apiClient.get<TaskDeliveriesResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/deliveries`,
  )
  return response.data
}

export async function rerunDeliveryStep(
  taskId: string,
  recipientService: string,
  step: string,
  req: RerunStepRequest,
): Promise<RerunStepResponse> {
  const response = await apiClient.post<RerunStepResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/deliveries/${encodeURIComponent(recipientService)}/${encodeURIComponent(step)}/rerun`,
    req,
  )
  return response.data
}

export async function rerunSourceTask(
  taskId: string,
  req: SourceRerunRequest = {},
): Promise<TaskSubmitResponse> {
  const response = await apiClient.post<TaskSubmitResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/rerun`,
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
