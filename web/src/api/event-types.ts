import { apiClient } from './client'

export interface EventTypeConfigResponse {
  business_id: string
  event_type: string
  enabled: boolean
  kafka_topic?: string | null
  kafka_partitions?: number | null
  artifact_retention_seconds: number | null
  e2e_timeout_seconds: number | null
  bound_queues: string[]
  delivery_modes: string[]
  created_at: string
  updated_at: string
}

export interface EventTypeUpsertRequest {
  enabled?: boolean
  kafka_topic?: string | null
  kafka_partitions?: number | null
  artifact_retention_seconds?: number | null
  e2e_timeout_seconds?: number | null
}

export interface EventTypeDeleteResponse {
  deleted: boolean
  business_id: string
  event_type: string
}

export interface EventTypeListParams {
  business_id?: string
  event_type?: string
}

export async function listEventTypes(params?: EventTypeListParams): Promise<EventTypeConfigResponse[]> {
  const response = await apiClient.get<EventTypeConfigResponse[]>('/api/v1/admin/event-types', {
    params,
  })
  return response.data
}

export async function getEventType(
  businessId: string,
  eventType: string,
): Promise<EventTypeConfigResponse> {
  const response = await apiClient.get<EventTypeConfigResponse>(
    `/api/v1/admin/event-types/${encodeURIComponent(businessId)}/${encodeURIComponent(eventType)}`,
  )
  return response.data
}

export async function upsertEventType(
  businessId: string,
  eventType: string,
  body: EventTypeUpsertRequest,
): Promise<EventTypeConfigResponse> {
  const response = await apiClient.put<EventTypeConfigResponse>(
    `/api/v1/admin/event-types/${encodeURIComponent(businessId)}/${encodeURIComponent(eventType)}`,
    body,
  )
  return response.data
}

export async function deleteEventType(
  businessId: string,
  eventType: string,
): Promise<EventTypeDeleteResponse> {
  const response = await apiClient.delete<EventTypeDeleteResponse>(
    `/api/v1/admin/event-types/${encodeURIComponent(businessId)}/${encodeURIComponent(eventType)}`,
  )
  return response.data
}
