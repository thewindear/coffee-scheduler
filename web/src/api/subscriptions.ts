import { apiClient } from './client'

export interface SubscriptionResponse {
  business_id: string
  event_type: string
  recipient_service: string
  step: string
  delivery_mode: 'queue' | 'kafka' | 'webhook'
  queue: string | null
  kafka_group_id: string | null
  kafka_topic: string | null
  webhook_url: string | null
  has_webhook_secret: boolean
  webhook_headers: Record<string, string> | null
  webhook_timeout_seconds: number | null
  webhook_max_retries: number | null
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
  delivery_mode?: 'queue' | 'kafka' | 'webhook'
  queue?: string | null
  kafka_group_id?: string | null
  webhook_url?: string | null
  webhook_secret?: string | null
  webhook_headers?: Record<string, string> | null
  webhook_timeout_seconds?: number | null
  webhook_max_retries?: number | null
  queue_description?: string | null
  queue_default_max_retries?: number | null
  queue_default_lease_seconds?: number | null
}

export interface SubscriptionUpdateRequest {
  enabled: boolean
}

export interface SubscriptionDeleteResponse {
  deleted: boolean
  queue_unbound: boolean
  queue_deleted: boolean
  queue: string | null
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

export async function deleteSubscription(
  businessId: string,
  eventType: string,
  recipientService: string,
  step: string,
  options?: { cleanup_queue?: boolean },
): Promise<SubscriptionDeleteResponse> {
  const response = await apiClient.delete<SubscriptionDeleteResponse>(
    `/api/v1/admin/subscriptions/${encodeURIComponent(businessId)}/${encodeURIComponent(eventType)}/${encodeURIComponent(recipientService)}/${encodeURIComponent(step)}`,
    {
      params: options?.cleanup_queue ? { cleanup_queue: true } : undefined,
    },
  )
  return response.data
}
