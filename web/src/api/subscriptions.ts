import { apiClient } from './client'

export interface SubscriptionResponse {
  business_id: string
  event_type: string
  recipient_service: string
  step: string
  delivery_mode: 'queue' | 'kafka'
  queue: string | null
  kafka_group_id: string | null
  kafka_topic: string | null
  enabled: boolean
}

export interface SubscriptionListParams {
  business_id?: string
  event_type?: string
}

export interface SubscriptionCreateRequest {
  business_id: string
  event_type: string
  recipient_service: string
  step: string
  delivery_mode?: 'queue' | 'kafka'
  queue?: string | null
  kafka_group_id?: string | null
}

export interface SubscriptionUpdateRequest {
  enabled: boolean
}

export async function listSubscriptions(
  params?: SubscriptionListParams,
): Promise<SubscriptionResponse[]> {
  const response = await apiClient.get<SubscriptionResponse[]>('/api/v1/admin/subscriptions', {
    params,
  })
  return response.data
}

export async function createSubscription(
  body: SubscriptionCreateRequest,
): Promise<SubscriptionResponse> {
  const response = await apiClient.post<SubscriptionResponse>('/api/v1/admin/subscriptions', body)
  return response.data
}

export async function updateSubscriptionEnabled(
  businessId: string,
  eventType: string,
  recipientService: string,
  step: string,
  body: SubscriptionUpdateRequest,
): Promise<SubscriptionResponse> {
  const response = await apiClient.patch<SubscriptionResponse>(
    `/api/v1/admin/subscriptions/${encodeURIComponent(businessId)}/${encodeURIComponent(eventType)}/${encodeURIComponent(recipientService)}/${encodeURIComponent(step)}`,
    body,
  )
  return response.data
}
