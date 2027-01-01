import { apiClient } from './client'
import type {
  ArtifactAccessRequest,
  ArtifactDownloadUrlResponse,
  ArtifactPreviewResponse,
  ArtifactRef,
  DispatchTraceItem,
} from './deliveries'
import type { TaskDetailResponse } from './tasks'

export type { ArtifactAccessRequest, ArtifactDownloadUrlResponse, ArtifactPreviewResponse }

export interface EventEmitRequest {
  event_type: string
  business_id?: string
  business_request_id?: string
  producer_id?: string
  idempotency_key?: string
  summary?: Record<string, unknown>
  artifacts?: Array<Omit<ArtifactRef, 'meta'> & { meta?: ArtifactRef['meta'] }>
  extra?: Record<string, unknown>
}

export interface EventEmitResponse {
  event_id: string
  event_type: string
  business_id: string
  trace_id: string
  depth: number
  dispatch_count: number
  deduplicated: boolean
}

export interface EventArtifactsResponse {
  event_id: string
  trace_id: string
  business_id: string
  artifacts: ArtifactRef[]
  artifact_expires_at_ms: number | null
  artifact_deleted: boolean
  artifact_expired: boolean
}

export interface EventDetailResponse extends EventArtifactsResponse {
  event_type: string
  business_request_id: string | null
  producer_id: string
  producer_service: string | null
  parent_event_id: string | null
  source_task_id: string | null
  idempotency_key: string | null
  depth: number
  emitted_at_ms: number
  created_at: string | null
  summary: Record<string, unknown>
  extra: Record<string, unknown>
  recipient_snapshot: Record<string, unknown>[]
}

export interface TraceResponse {
  trace_id: string
  events: EventDetailResponse[]
  tasks: TaskDetailResponse[]
  dispatches: DispatchTraceItem[]
}

const eventPath = (id: string) => `/api/v1/events/${encodeURIComponent(id)}`

export async function emitEvent(body: EventEmitRequest) {
  return (await apiClient.post<EventEmitResponse>('/api/v1/events', body)).data
}

export async function fetchEvents(
  params: {
    business_id?: string
    event_type?: string
    trace_id?: string
    cursor?: string
    limit?: number
  } = {},
) {
  return (
    await apiClient.get<{ items: EventDetailResponse[]; next_cursor: string | null }>(
      '/api/v1/events',
      { params },
    )
  ).data
}

export async function fetchEvent(eventId: string) {
  return (await apiClient.get<EventDetailResponse>(eventPath(eventId))).data
}

export async function fetchEventDeliveries(eventId: string) {
  return (
    await apiClient.get<{ event: EventDetailResponse; deliveries: DispatchTraceItem[] }>(
      `${eventPath(eventId)}/deliveries`,
    )
  ).data
}

export async function fetchEventArtifacts(eventId: string) {
  return (await apiClient.get<EventArtifactsResponse>(`${eventPath(eventId)}/artifacts`)).data
}

export async function createEventArtifactDownloadUrl(
  eventId: string,
  req: ArtifactAccessRequest,
): Promise<ArtifactDownloadUrlResponse> {
  return (
    await apiClient.post<ArtifactDownloadUrlResponse>(
      `${eventPath(eventId)}/artifacts/download-url`,
      req,
    )
  ).data
}

export async function previewEventArtifact(
  eventId: string,
  req: ArtifactAccessRequest,
): Promise<ArtifactPreviewResponse> {
  return (
    await apiClient.post<ArtifactPreviewResponse>(`${eventPath(eventId)}/artifacts/preview`, req)
  ).data
}

export async function fetchTrace(traceId: string) {
  return (await apiClient.get<TraceResponse>(`/api/v1/traces/${encodeURIComponent(traceId)}`)).data
}
