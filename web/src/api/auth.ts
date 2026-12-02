import { apiClient } from './client'

export interface Grant {
  operation: string
  business_id: string
  queue: string
  event_type: string
}

export interface AuthMeResponse {
  service_name: string
  business_id: string | null
  administrator: boolean
  credential_id: string | null
  grants: Grant[]
}

export async function fetchAuthMe(tokenOverride?: string): Promise<AuthMeResponse> {
  const response = await apiClient.get<AuthMeResponse>('/api/v1/auth/me', {
    headers: tokenOverride ? { Authorization: `Bearer ${tokenOverride}` } : undefined,
  })
  return response.data
}
