import type { Grant } from './auth'
import { apiClient } from './client'

export const SERVICE_OPERATIONS = [
  'submit',
  'event_emit',
  'pull',
  'task_read',
  'task_retry',
  'task_rerun',
  'task_delete',
  'dlq_read',
  'dlq_retry',
  'dlq_delete',
  'monitor',
  'metrics',
  'cron_read',
  'cron_manage',
] as const

export type ServiceOperation = (typeof SERVICE_OPERATIONS)[number]

export interface ServiceKafkaConfigResponse {
  service_name: string
  bootstrap_servers: string
  security_protocol: string
  sasl_mechanism: string | null
  sasl_username: string | null
  has_sasl_password: boolean
  has_ssl_ca_pem: boolean
  config_version: number
  updated_at: string
}

export interface ServiceKafkaConfigUpsertRequest {
  bootstrap_servers: string
  security_protocol: 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL'
  sasl_mechanism?: 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512' | null
  sasl_username?: string | null
  sasl_password?: string | null
  ssl_ca_pem?: string | null
}

export interface ServiceSummaryResponse {
  service_name: string
  business_id: string | null
  administrator: boolean
  active_credential_count: number
  total_credential_count: number
  grant_count: number
  kafka_configured?: boolean
}

export interface CredentialResponse {
  credential_id: string
  revoked: boolean
}

export interface CredentialIssueResponse extends CredentialResponse {
  token: string
}

export interface ServiceDetailResponse {
  service_name: string
  business_id: string | null
  administrator: boolean
  credentials: CredentialResponse[]
  grants: Grant[]
  kafka_config?: ServiceKafkaConfigResponse | null
}

export interface ServiceListParams {
  business_id?: string
  administrator?: boolean
  search?: string
}

export interface ServiceCreateRequest {
  service_name: string
  business_id?: string | null
  administrator?: boolean
}

export interface ServiceUpdateRequest {
  business_id?: string | null
  administrator?: boolean
}

export interface GrantMutationRequest {
  operation: string
  business_id?: string
  queue?: string
  event_type?: string
}

export async function listServices(params?: ServiceListParams): Promise<ServiceSummaryResponse[]> {
  const response = await apiClient.get<ServiceSummaryResponse[]>('/api/v1/admin/services', {
    params,
  })
  return response.data
}

export async function createService(body: ServiceCreateRequest): Promise<ServiceDetailResponse> {
  const response = await apiClient.post<ServiceDetailResponse>('/api/v1/admin/services', body)
  return response.data
}

export async function getService(serviceName: string): Promise<ServiceDetailResponse> {
  const response = await apiClient.get<ServiceDetailResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}`,
  )
  return response.data
}

export async function updateService(
  serviceName: string,
  body: ServiceUpdateRequest,
): Promise<ServiceDetailResponse> {
  const response = await apiClient.patch<ServiceDetailResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}`,
    body,
  )
  return response.data
}

export async function deleteService(serviceName: string): Promise<void> {
  await apiClient.delete(`/api/v1/admin/services/${encodeURIComponent(serviceName)}`)
}

export async function issueServiceCredential(
  serviceName: string,
): Promise<CredentialIssueResponse> {
  const response = await apiClient.post<CredentialIssueResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/credentials`,
  )
  return response.data
}

export async function revokeServiceCredential(
  serviceName: string,
  credentialId: string,
): Promise<CredentialResponse> {
  const response = await apiClient.post<CredentialResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/credentials/${encodeURIComponent(credentialId)}/revoke`,
  )
  return response.data
}

export async function addServiceGrant(
  serviceName: string,
  body: GrantMutationRequest,
): Promise<Grant> {
  const response = await apiClient.post<Grant>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/grants`,
    body,
  )
  return response.data
}

export async function revokeServiceGrant(
  serviceName: string,
  body: GrantMutationRequest,
): Promise<void> {
  await apiClient.post(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/grants/revoke`,
    body,
  )
}

export async function getServiceKafkaConfig(
  serviceName: string,
): Promise<ServiceKafkaConfigResponse> {
  const response = await apiClient.get<ServiceKafkaConfigResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/kafka-config`,
  )
  return response.data
}

export async function upsertServiceKafkaConfig(
  serviceName: string,
  body: ServiceKafkaConfigUpsertRequest,
): Promise<ServiceKafkaConfigResponse> {
  const response = await apiClient.put<ServiceKafkaConfigResponse>(
    `/api/v1/admin/services/${encodeURIComponent(serviceName)}/kafka-config`,
    body,
  )
  return response.data
}

export async function deleteServiceKafkaConfig(serviceName: string): Promise<void> {
  await apiClient.delete(`/api/v1/admin/services/${encodeURIComponent(serviceName)}/kafka-config`)
}
