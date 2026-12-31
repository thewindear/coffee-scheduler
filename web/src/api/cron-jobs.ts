import { apiClient } from './client'
import type { TaskSubmitResponse } from './tasks'

export interface CronJobResponse {
  id: number
  name: string
  queue: string
  priority: number
  cron_expr: string
  payload: Record<string, unknown>
  max_retries: number
  lease_seconds: number
  enabled: boolean
  next_run_at: number
  owner_service: string | null
  business_id: string | null
  version: number
  created_at: string
  updated_at: string
}

export interface CronJobListParams {
  queue?: string
  enabled?: boolean
  limit?: number
  offset?: number
}

export interface CronJobCreateRequest {
  name: string
  queue: string
  business_id?: string | null
  priority?: number
  cron_expr: string
  payload?: Record<string, unknown>
  max_retries?: number
  lease_seconds?: number
  enabled?: boolean
}

export interface CronJobUpdateRequest {
  queue?: string
  priority?: number
  cron_expr?: string
  payload?: Record<string, unknown>
  max_retries?: number
  lease_seconds?: number
  enabled?: boolean
}

export async function listCronJobs(params?: CronJobListParams): Promise<CronJobResponse[]> {
  const response = await apiClient.get<CronJobResponse[]>('/api/v1/cron-jobs', { params })
  return response.data
}

export async function getCronJob(jobId: number): Promise<CronJobResponse> {
  const response = await apiClient.get<CronJobResponse>(`/api/v1/cron-jobs/${jobId}`)
  return response.data
}

export async function createCronJob(body: CronJobCreateRequest): Promise<CronJobResponse> {
  const response = await apiClient.post<CronJobResponse>('/api/v1/cron-jobs', body)
  return response.data
}

export async function updateCronJob(
  jobId: number,
  body: CronJobUpdateRequest,
): Promise<CronJobResponse> {
  // CronJobUpdate rejects null values on the backend; strip undefined and null keys.
  const cleaned = Object.fromEntries(
    Object.entries(body).filter(([, value]) => value !== undefined && value !== null),
  )
  const response = await apiClient.patch<CronJobResponse>(`/api/v1/cron-jobs/${jobId}`, cleaned)
  return response.data
}

export async function deleteCronJob(jobId: number): Promise<void> {
  await apiClient.delete(`/api/v1/cron-jobs/${jobId}`)
}

export async function triggerCronJob(jobId: number): Promise<TaskSubmitResponse> {
  const response = await apiClient.post<TaskSubmitResponse>(`/api/v1/cron-jobs/${jobId}/trigger`)
  return response.data
}
