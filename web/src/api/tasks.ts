import { apiClient } from './client'
import type {
  ArtifactAccessRequest,
  ArtifactDownloadUrlResponse,
  ArtifactPreviewResponse,
} from './deliveries'

export type { ArtifactAccessRequest, ArtifactDownloadUrlResponse, ArtifactPreviewResponse }

export interface TaskDetailResponse {
  task_id: string
  queue: string
  priority: number
  status: string
  payload: Record<string, unknown>
  receipt: Record<string, unknown> | null
  retry_count: number
  dlq_retry_count: number
  worker_id: string | null
  scheduled_at_ms: number
  pulled_at_ms: number | null
  finished_at_ms: number | null
  created_at: string | null
  source: string
  business_id: string | null
  trigger_event_id: string | null
  trace_id: string | null
  depth: number
  lease_generation: number
  recipient_service: string | null
  step: string | null
  rerun_of_task_id: string | null
}

export interface TaskListResponse {
  items: TaskDetailResponse[]
  next_cursor: string | null
}

export interface TaskListParams {
  queue?: string
  status?: string
  worker_id?: string
  business_id?: string
  trace_id?: string
  trigger_event_id?: string
  start_time?: string
  end_time?: string
  cursor?: string
  limit?: number
}

export interface TaskSubmitRequest {
  trace_id?: string
  queue: string
  payload?: Record<string, unknown>
  priority?: number
  delay_seconds?: number
  run_at_ms?: number
  max_retries?: number
  lease_seconds?: number
  idempotency_key?: string
  business_id?: string
}

export interface TaskSubmitResponse {
  task_id: string
  queue: string
  status: string
  trace_id: string | null
  deduplicated: boolean
  business_id: string | null
}

export interface TaskRetryRequest {
  payload?: Record<string, unknown> | null
  priority?: number | null
  delay_seconds?: number
}

export interface TaskDeleteResponse {
  task_id: string
  queue: string
  status: string
}

export async function fetchTasks(params: TaskListParams = {}): Promise<TaskListResponse> {
  const cleanParams = Object.fromEntries(
    Object.entries(params).filter(([, v]) => v !== undefined && v !== ''),
  )
  const response = await apiClient.get<TaskListResponse>('/api/v1/tasks', {
    params: cleanParams,
  })
  return response.data
}

export async function fetchTaskDetail(taskId: string): Promise<TaskDetailResponse> {
  const response = await apiClient.get<TaskDetailResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}`,
  )
  return response.data
}

export async function submitTask(req: TaskSubmitRequest): Promise<TaskSubmitResponse> {
  const response = await apiClient.post<TaskSubmitResponse>('/api/v1/tasks', req)
  return response.data
}

export async function retryTask(
  taskId: string,
  req: TaskRetryRequest = {},
): Promise<TaskSubmitResponse> {
  const response = await apiClient.post<TaskSubmitResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/retry`,
    req,
  )
  return response.data
}

export async function deleteTask(taskId: string): Promise<TaskDeleteResponse> {
  const response = await apiClient.delete<TaskDeleteResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}`,
  )
  return response.data
}

export async function createTaskArtifactDownloadUrl(
  taskId: string,
  req: ArtifactAccessRequest,
): Promise<ArtifactDownloadUrlResponse> {
  const response = await apiClient.post<ArtifactDownloadUrlResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/artifacts/download-url`,
    req,
  )
  return response.data
}

export async function previewTaskArtifact(
  taskId: string,
  req: ArtifactAccessRequest,
): Promise<ArtifactPreviewResponse> {
  const response = await apiClient.post<ArtifactPreviewResponse>(
    `/api/v1/tasks/${encodeURIComponent(taskId)}/artifacts/preview`,
    req,
  )
  return response.data
}
