const MAX_QUEUE_LENGTH = 64
const EVENT_STATUS_SUFFIX_RE = /\.(completed|complete|created|finished|done|succeeded)$/i
const SERVICE_SUFFIX_RE = /[-_]service$/i

function normalizeSegment(raw: string): string {
  return raw
    .trim()
    .replace(/[\/\s]+/g, '_')
    .replace(/_+/g, '_')
    .replace(/\.+/g, '.')
    .replace(/^[._]+|[._]+$/g, '')
}

function stripTrailingDotsAndUnderscores(value: string): string {
  return value.replace(/[._]+$/g, '')
}

export function suggestSubscriptionQueueName(
  businessId: string,
  recipientService: string,
  eventType: string,
  step: string,
): string {
  const biz = normalizeSegment(businessId)
  const svcRaw = normalizeSegment(recipientService)
  const evtRaw = normalizeSegment(eventType)
  const stepPart = normalizeSegment(step)

  if (!biz || !svcRaw || !evtRaw || !stepPart) {
    return ''
  }

  const strippedSvc = svcRaw.replace(SERVICE_SUFFIX_RE, '')
  const serviceShort = normalizeSegment(strippedSvc) || svcRaw

  const strippedEvt = evtRaw.replace(EVENT_STATUS_SUFFIX_RE, '')
  let eventTopic = normalizeSegment(strippedEvt) || evtRaw

  let candidate = `${biz}.${serviceShort}.${eventTopic}.${stepPart}`
  if (candidate.length > MAX_QUEUE_LENGTH) {
    const fixedLength = biz.length + serviceShort.length + stepPart.length + 3
    const availableForEvent = MAX_QUEUE_LENGTH - fixedLength
    if (availableForEvent > 0) {
      eventTopic = stripTrailingDotsAndUnderscores(eventTopic.slice(0, availableForEvent))
      candidate = eventTopic
        ? `${biz}.${serviceShort}.${eventTopic}.${stepPart}`
        : `${biz}.${serviceShort}.${stepPart}`
    }
  }

  if (candidate.length > MAX_QUEUE_LENGTH) {
    candidate = stripTrailingDotsAndUnderscores(candidate.slice(0, MAX_QUEUE_LENGTH))
  }

  candidate = candidate.replace(/\//g, '_')
  if (!candidate || candidate === '.' || candidate === '..') {
    return ''
  }

  return candidate
}
