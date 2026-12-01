import { apiClient } from './client'

export interface WorkerActivity {
  worker_id: string
  service_name: string
  queues: string[]
  last_seen_ip: string | null
  last_seen_at: number
}

export interface WorkersResponse {
  online_count: number
  online_window_seconds: number
  workers: WorkerActivity[]
}

export interface WorkersParams {
  service_name?: string
  queue?: string
}

export async function fetchWorkers(params: WorkersParams = {}): Promise<WorkersResponse> {
  const cleanParams: Record<string, string> = {}
  const serviceName = params.service_name?.trim()
  const queue = params.queue?.trim()
  if (serviceName) cleanParams.service_name = serviceName
  if (queue) cleanParams.queue = queue

  const response = await apiClient.get<WorkersResponse>('/api/v1/admin/workers', {
    params: cleanParams,
  })
  return response.data
}
