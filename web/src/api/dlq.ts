import { apiClient } from './client'
import type { TaskDetailResponse, TaskSubmitResponse } from './tasks'

export interface DlqBatchRetryRequest {
  task_ids?: string[] | null
  limit?: number
}

export interface DlqRetryAllResponse {
  queue: string
  retried_count: number
  skipped_count: number
}

export interface DlqBatchDeleteRequest {
  task_ids?: string[] | null
  limit?: number
}

export interface DlqBatchDeleteResponse {
  deleted_count: number
  skipped_count: number
  deleted_task_ids: string[]
}

export async function fetchDlqTasks(queue: string, limit = 100): Promise<TaskDetailResponse[]> {
  const response = await apiClient.get<TaskDetailResponse[]>(
    `/api/v1/dlq/${encodeURIComponent(queue)}`,
    { params: { limit } },
  )
  return response.data
}

export async function retryDlqTasks(
  queue: string,
  req: DlqBatchRetryRequest = {},
): Promise<TaskSubmitResponse[]> {
  const response = await apiClient.post<TaskSubmitResponse[]>(
    `/api/v1/dlq/${encodeURIComponent(queue)}/retry`,
    req,
  )
  return response.data
}

export async function retryAllDlqTasks(queue: string): Promise<DlqRetryAllResponse> {
  const response = await apiClient.post<DlqRetryAllResponse>(
    `/api/v1/dlq/${encodeURIComponent(queue)}/retry-all`,
  )
  return response.data
}

export async function deleteDlqTasks(
  queue: string,
  req: DlqBatchDeleteRequest = {},
): Promise<DlqBatchDeleteResponse> {
  const response = await apiClient.post<DlqBatchDeleteResponse>(
    `/api/v1/dlq/${encodeURIComponent(queue)}/delete`,
    req,
  )
  return response.data
}
