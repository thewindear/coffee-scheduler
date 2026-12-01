import { apiClient } from './client'
import type { TaskDetailResponse, TaskSubmitResponse } from './tasks'

export interface DlqBatchRetryRequest {
  task_ids?: string[] | null
  limit?: number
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
