import { apiClient } from './client'

export type DeliveryMode = 'http' | 'kafka'

export interface RecipientRule {
  recipient_service: string
  step: string
  queue: string
  delivery_mode: DeliveryMode
  kafka_topic?: string | null
  kafka_handoff_confirmed: boolean
  enabled: boolean
}

export interface TaskTypeConfigResponse {
  business_id: string
  task_type: string
  queue: string
  delivery_enabled: boolean
  default_services: RecipientRule[]
  shared_grants: RecipientRule[]
  artifact_retention_seconds: number | null
  e2e_timeout_seconds: number | null
  created_at: string
  updated_at: string
}

export interface TaskTypeUpsertRequest {
  queue: string
  delivery_enabled?: boolean
  default_services?: RecipientRule[]
  shared_grants?: RecipientRule[]
  artifact_retention_seconds?: number | null
  e2e_timeout_seconds?: number | null
}

export interface TaskTypeDeleteResponse {
  deleted: boolean
  business_id: string
  task_type: string
}

export interface TaskTypeListParams {
  business_id?: string
  task_type?: string
}

export async function listTaskTypes(params?: TaskTypeListParams): Promise<TaskTypeConfigResponse[]> {
  const response = await apiClient.get<TaskTypeConfigResponse[]>('/api/v1/admin/task-types', {
    params,
  })
  return response.data
}

export async function getTaskType(
  businessId: string,
  taskType: string,
): Promise<TaskTypeConfigResponse> {
  const response = await apiClient.get<TaskTypeConfigResponse>(
    `/api/v1/admin/task-types/${encodeURIComponent(businessId)}/${encodeURIComponent(taskType)}`,
  )
  return response.data
}

export async function upsertTaskType(
  businessId: string,
  taskType: string,
  body: TaskTypeUpsertRequest,
): Promise<TaskTypeConfigResponse> {
  const response = await apiClient.put<TaskTypeConfigResponse>(
    `/api/v1/admin/task-types/${encodeURIComponent(businessId)}/${encodeURIComponent(taskType)}`,
    body,
  )
  return response.data
}

export async function deleteTaskType(
  businessId: string,
  taskType: string,
): Promise<TaskTypeDeleteResponse> {
  const response = await apiClient.delete<TaskTypeDeleteResponse>(
    `/api/v1/admin/task-types/${encodeURIComponent(businessId)}/${encodeURIComponent(taskType)}`,
  )
  return response.data
}
