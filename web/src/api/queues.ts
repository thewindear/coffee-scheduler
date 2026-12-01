import { apiClient } from './client'

export interface QueueStatsResponse {
  queue: string
  ready_count: number
  running_count: number
  dlq_count: number
  worker_count: number
}

export async function fetchQueues(): Promise<QueueStatsResponse[]> {
  const response = await apiClient.get<QueueStatsResponse[]>('/api/v1/queues')
  return response.data
}

export async function fetchQueueStats(queue: string): Promise<QueueStatsResponse> {
  const response = await apiClient.get<QueueStatsResponse>(
    `/api/v1/queues/${encodeURIComponent(queue)}/stats`,
  )
  return response.data
}
