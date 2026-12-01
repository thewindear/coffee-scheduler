import dayjs from 'dayjs'
import relativeTime from 'dayjs/plugin/relativeTime'
import utc from 'dayjs/plugin/utc'
import 'dayjs/locale/zh-cn'
import type { LocaleCode, TimezoneMode } from '@/stores/uiStore'

dayjs.extend(utc)
dayjs.extend(relativeTime)

const OFFSETLESS_ISO_DATETIME_RE = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$/

export function toDayjs(value: string | number | Date | null | undefined) {
  if (value === null || value === undefined || value === '') return null
  if (typeof value === 'string') {
    const trimmed = value.trim()
    if (!trimmed) return null
    const parsed = OFFSETLESS_ISO_DATETIME_RE.test(trimmed)
      ? dayjs.utc(trimmed).local()
      : dayjs(trimmed)
    return parsed.isValid() ? parsed : null
  }
  const parsed = dayjs(value)
  return parsed.isValid() ? parsed : null
}

export function formatTime(
  value: string | number | Date | null | undefined,
  timezone: TimezoneMode,
  pattern = 'YYYY-MM-DD HH:mm:ss',
): string {
  const d = toDayjs(value)
  if (!d) return '-'
  return timezone === 'utc' ? `${d.utc().format(pattern)} UTC` : d.local().format(pattern)
}

export function formatRelativeTime(
  value: string | number | Date | null | undefined,
  locale: LocaleCode,
): string {
  const d = toDayjs(value)
  if (!d) return '-'
  return d.locale(locale === 'zh-CN' ? 'zh-cn' : 'en').fromNow()
}
