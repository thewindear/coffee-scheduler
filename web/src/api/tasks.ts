import { apiClient } from './client'

export type TaskKind = 'normal' | 'source' | 'processing'

export interface TaskDetailResponse {
  task_id: string
  queue: string
  priority: number
  status: string
  payload: Record<string, unknown>
  receipt: Record<string, unknown> | null
  retry_count: number
  worker_id: string | null
  scheduled_at_ms: number
  pulled_at_ms: number | null
  finished_at_ms: number | null
  created_at: string | null
  source: string
  task_kind: TaskKind
  business_id: string | null
  business_request_id: string | null
  task_type: string | null
  lease_generation: number
  source_task_id: string | null
  completion_id: string | null
  recipient_service: string | null
  step: string | null
  parent_task_id: string | null
  rerun_of_task_id: string | null
  processing_result: Record<string, unknown> | null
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
  task_type?: string
  start_time?: string
  end_time?: string
  cursor?: string
  limit?: number
}

export interface TaskSubmitRequest {
  queue?: string
  payload?: Record<string, unknown>
  priority?: number
  delay_seconds?: number
  run_at_ms?: number
  max_retries?: number
  lease_seconds?: number
  idempotency_key?: string
  task_type?: string
  business_id?: string
  business_request_id?: string
  recipient_services?: string[]
}

export interface TaskSubmitResponse {
  task_id: string
  queue: string
  status: string
  deduplicated: boolean
  task_kind: TaskKind
  business_id: string | null
  task_type: string | null
}

export interface TaskRetryRequest {
  payload?: Record<string, unknown> | null
  priority?: number | null
  delay_seconds?: number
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
