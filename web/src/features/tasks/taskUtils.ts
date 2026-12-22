import axios from 'axios'
import dayjs from 'dayjs'
import utc from 'dayjs/plugin/utc'
import type { AuthMeResponse } from '@/api/auth'
import { hasPermission } from '@/lib/permissions'
import type { TimezoneMode } from '@/stores/uiStore'

dayjs.extend(utc)

export const ALL_FILTER_VALUE = '__all__'
export const MAX_QUERY_SPAN_MS = 7 * 24 * 60 * 60 * 1000

export type TimeRangePreset = '1h' | '6h' | '24h' | '3d' | '7d' | 'custom'

export const PRESET_SPAN_MS: Record<Exclude<TimeRangePreset, 'custom'>, number> = {
  '1h': 60 * 60 * 1000,
  '6h': 6 * 60 * 60 * 1000,
  '24h': 24 * 60 * 60 * 1000,
  '3d': 3 * 24 * 60 * 60 * 1000,
  '7d': 7 * 24 * 60 * 60 * 1000 - 1000,
}

export interface ApiErrorDetail {
  status?: number
  code?: string
  message: string
}

export function extractApiDetail(err: unknown, fallback: string): ApiErrorDetail {
  if (axios.isAxiosError(err)) {
    const status = err.response?.status
    const data = err.response?.data as { detail?: unknown } | undefined
    const detail = data?.detail

    if (typeof detail === 'string' && detail.trim()) {
      return { status, message: detail }
    }

    if (detail && typeof detail === 'object' && !Array.isArray(detail)) {
      const obj = detail as Record<string, unknown>
      const code = typeof obj.code === 'string' ? obj.code : undefined
      const message =
        typeof obj.message === 'string' && obj.message.trim() ? obj.message : fallback
      return { status, code, message }
    }

    if (Array.isArray(detail) && detail.length > 0) {
      const messages = detail
        .map((item) => {
          if (item && typeof item === 'object') {
            const entry = item as Record<string, unknown>
            const loc = Array.isArray(entry.loc) ? entry.loc.join('.') : ''
            const msg = typeof entry.msg === 'string' ? entry.msg : ''
            return loc && msg ? `${loc}: ${msg}` : msg
          }
          return String(item)
        })
        .filter(Boolean)
      if (messages.length > 0) {
        return { status, message: messages.join('; ') }
      }
    }

    if (err.message) {
      return { status, message: err.message }
    }
  }

  if (err instanceof Error && err.message) {
    return { message: err.message }
  }

  return { message: fallback }
}

export function isHttpStatus(err: unknown, statusCode: number): boolean {
  return axios.isAxiosError(err) && err.response?.status === statusCode
}

export function parseJsonObject(
  raw: string,
  allowEmptyAsEmptyObject = false,
): Record<string, unknown> | null {
  const trimmed = raw.trim()
  if (!trimmed) {
    return allowEmptyAsEmptyObject ? {} : null
  }
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>
    }
    return null
  } catch {
    return null
  }
}

export function getGrantQueues(
  identity: AuthMeResponse | null | undefined,
  operations?: string[],
): string[] {
  if (!identity) return []
  const set = new Set<string>()
  for (const grant of identity.grants) {
    if (operations && !operations.includes(grant.operation)) continue
    if (grant.queue && grant.queue !== '*') {
      set.add(grant.queue)
    }
  }
  return Array.from(set).sort((a, b) => a.localeCompare(b))
}

export function hasWildcardQueueGrant(
  identity: AuthMeResponse | null | undefined,
  operation: string,
): boolean {
  if (!identity) return false
  if (identity.administrator) return true
  return identity.grants.some(
    (grant) => grant.operation === operation && (!grant.queue || grant.queue === '*'),
  )
}

export function formatDatetimeLocalInput(
  isoString: string | undefined,
  timezone: TimezoneMode,
): string {
  if (!isoString) return ''
  const parsed = dayjs(isoString)
  if (!parsed.isValid()) return ''
  return timezone === 'utc'
    ? parsed.utc().format('YYYY-MM-DDTHH:mm')
    : parsed.format('YYYY-MM-DDTHH:mm')
}

export function parseDatetimeInputToIso(value: string, timezone: TimezoneMode): string | null {
  const trimmed = value.trim()
  if (!trimmed) return null

  const hasExplicitOffset = /(?:Z|[+-]\d{2}:\d{2})$/i.test(trimmed)
  const parsed =
    hasExplicitOffset || timezone === 'local' ? dayjs(trimmed) : dayjs.utc(trimmed)

  if (!parsed.isValid()) return null
  return parsed.toISOString()
}

export function generateRerunKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `ui-rerun-${crypto.randomUUID()}`
  }
  return `ui-rerun-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`
}

export function readStringField(
  obj: Record<string, unknown> | null | undefined,
  key: string,
): string | null {
  if (!obj) return null
  const val = obj[key]
  if (typeof val === 'string' && val.trim()) return val
  return null
}

export function readNumberField(
  obj: Record<string, unknown> | null | undefined,
  key: string,
): number | null {
  if (!obj) return null
  const val = obj[key]
  return typeof val === 'number' && Number.isFinite(val) ? val : null
}

export function readBooleanField(
  obj: Record<string, unknown> | null | undefined,
  key: string,
): boolean | null {
  if (!obj) return null
  const val = obj[key]
  return typeof val === 'boolean' ? val : null
}

export const DELETABLE_TASK_STATUSES = new Set(['DELAYED', 'READY', 'DEAD'])

export function canDeleteTask(
  identity: AuthMeResponse | null | undefined,
  status: string | undefined,
): boolean {
  if (!status || !DELETABLE_TASK_STATUSES.has(status)) return false
  if (status === 'DEAD') {
    return hasPermission(identity, 'task_delete') || hasPermission(identity, 'dlq_delete')
  }
  return hasPermission(identity, 'task_delete')
}
