import axios from 'axios'
import { CronExpressionParser } from 'cron-parser'
import cronstrue from 'cronstrue/i18n'
import { formatTime } from '@/lib/time'
import type { LocaleCode, TimezoneMode } from '@/stores/uiStore'

export interface CronPreviewResult {
  valid: boolean
  isEmpty: boolean
  description: string | null
  nextRuns: string[]
  errorMessage: string | null
}

function normalizeCronError(err: unknown): string {
  if (typeof err === 'string') return err
  if (err instanceof Error) return err.message
  return 'Invalid cron expression'
}

const CRONITER_ALIASES: Record<string, string> = {
  '@midnight': '0 0 * * *',
  '@hourly': '@hourly',
  '@daily': '@daily',
  '@weekly': '@weekly',
  '@monthly': '@monthly',
  '@yearly': '@yearly',
  '@annually': '@annually',
}

type NormalizeCronResult =
  | { ok: true; normalized: string }
  | { ok: false; errorMessage: string }

function normalizeCronForLibraries(trimmed: string): NormalizeCronResult {
  if (trimmed.length < 5 || trimmed.length > 64) {
    return {
      ok: false,
      errorMessage: 'Cron expression length must be between 5 and 64 characters',
    }
  }

  if (trimmed.startsWith('@')) {
    const mapped = CRONITER_ALIASES[trimmed.toLowerCase()]
    if (!mapped) {
      return {
        ok: false,
        errorMessage: `Unsupported cron alias "${trimmed}"`,
      }
    }
    return { ok: true, normalized: mapped }
  }

  const parts = trimmed.split(/\s+/)
  if (parts.length !== 5 && parts.length !== 6) {
    return {
      ok: false,
      errorMessage: `Expected 5 or 6 cron fields, got ${parts.length}`,
    }
  }

  if (parts.length === 6) {
    // Backend croniter uses seconds-last: [min, hour, dom, mon, dow, sec].
    // Both cron-parser and cronstrue expect seconds-first: [sec, min, hour, dom, mon, dow].
    const [min, hour, dom, mon, dow, sec] = parts
    return { ok: true, normalized: `${sec} ${min} ${hour} ${dom} ${mon} ${dow}` }
  }

  return { ok: true, normalized: trimmed }
}

export function evaluateCronExpression(
  expr: string,
  locale: LocaleCode,
  timezone: TimezoneMode,
): CronPreviewResult {
  const trimmed = expr.trim()
  if (!trimmed) {
    return {
      valid: false,
      isEmpty: true,
      description: null,
      nextRuns: [],
      errorMessage: null,
    }
  }

  const normalizedResult = normalizeCronForLibraries(trimmed)
  if (!normalizedResult.ok) {
    return {
      valid: false,
      isEmpty: false,
      description: null,
      nextRuns: [],
      errorMessage: normalizedResult.errorMessage,
    }
  }

  try {
    const interval = CronExpressionParser.parse(normalizedResult.normalized, {
      currentDate: new Date(),
      tz: 'UTC',
    })
    const nextRuns = interval.take(5).map((date) => formatTime(date.toDate(), timezone))
    const description = cronstrue.toString(normalizedResult.normalized, {
      locale: locale === 'zh-CN' ? 'zh_CN' : 'en',
      throwExceptionOnParseError: true,
      use24HourTimeFormat: true,
    })
    return {
      valid: true,
      isEmpty: false,
      description,
      nextRuns,
      errorMessage: null,
    }
  } catch (err) {
    return {
      valid: false,
      isEmpty: false,
      description: null,
      nextRuns: [],
      errorMessage: normalizeCronError(err),
    }
  }
}

export function describeCronSafe(expr: string, locale: LocaleCode): string | null {
  const trimmed = expr.trim()
  if (!trimmed) return null
  const normalizedResult = normalizeCronForLibraries(trimmed)
  if (!normalizedResult.ok) return null
  try {
    return cronstrue.toString(normalizedResult.normalized, {
      locale: locale === 'zh-CN' ? 'zh_CN' : 'en',
      throwExceptionOnParseError: true,
      use24HourTimeFormat: true,
    })
  } catch {
    return null
  }
}

export function extractApiDetail(err: unknown, fallback: string): string {
  if (!axios.isAxiosError(err)) {
    return err instanceof Error ? err.message : fallback
  }
  const detail = (err.response?.data as { detail?: unknown } | undefined)?.detail
  if (typeof detail === 'string' && detail.trim()) {
    return detail
  }
  if (Array.isArray(detail) && detail.length > 0) {
    const msgs = detail
      .map((item) => {
        if (typeof item === 'object' && item !== null && 'msg' in item) {
          return String((item as { msg: unknown }).msg)
        }
        return null
      })
      .filter((m): m is string => Boolean(m))
    if (msgs.length > 0) return msgs.join('; ')
  }
  return err.message || fallback
}
