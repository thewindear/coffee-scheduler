import { apiClient } from './client'

export interface SubscriptionResponse {
  business_id: string
  task_type: string
  recipient_service: string
  step: string
  queue: string
  enabled: boolean
}

export interface SubscriptionListParams {
  business_id?: string
  task_type?: string
}

export interface SubscriptionCreateRequest {
  business_id: string
  task_type: string
  recipient_service: string
  step: string
  queue: string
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
  taskType: string,
  recipientService: string,
  step: string,
  body: SubscriptionUpdateRequest,
): Promise<SubscriptionResponse> {
  const response = await apiClient.patch<SubscriptionResponse>(
    `/api/v1/admin/subscriptions/${encodeURIComponent(businessId)}/${encodeURIComponent(taskType)}/${encodeURIComponent(recipientService)}/${encodeURIComponent(step)}`,
    body,
  )
  return response.data
}
