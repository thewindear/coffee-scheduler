import { Plus, Trash2 } from 'lucide-react'
import { useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import type { DeliveryMode, RecipientRule } from '@/api/event-types'
import { JsonEditor } from '@/components/common/JsonEditor'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Switch } from '@/components/ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

interface RecipientRulesEditorProps {
  label: string
  hint?: string
  allowHttp: boolean
  rules: RecipientRule[]
  resetVersion: number
  onChange: (rules: RecipientRule[]) => void
  onJsonValidityChange?: (valid: boolean) => void
}

type NormalizeRulesResult =
  | { ok: true; rules: RecipientRule[] }
  | { ok: false; reason: 'invalid_format' | 'http_forbidden' }

function normalizeRulesArray(raw: string, allowHttp: boolean): NormalizeRulesResult {
  try {
    const parsed: unknown = JSON.parse(raw)
    if (!Array.isArray(parsed)) return { ok: false, reason: 'invalid_format' }
    const result: RecipientRule[] = []
    for (const item of parsed) {
      if (typeof item !== 'object' || item === null || Array.isArray(item)) {
        return { ok: false, reason: 'invalid_format' }
      }
      const record = item as Record<string, unknown>
      const deliveryModeRaw = record.delivery_mode ?? 'http'
      if (deliveryModeRaw !== 'http' && deliveryModeRaw !== 'kafka') {
        return { ok: false, reason: 'invalid_format' }
      }
      if (!allowHttp && deliveryModeRaw === 'http') {
        return { ok: false, reason: 'http_forbidden' }
      }
      if (
        (record.recipient_service !== undefined && typeof record.recipient_service !== 'string') ||
        (record.step !== undefined && typeof record.step !== 'string') ||
        (record.queue !== undefined && typeof record.queue !== 'string') ||
        (record.kafka_topic !== undefined &&
          record.kafka_topic !== null &&
          typeof record.kafka_topic !== 'string')
      ) {
        return { ok: false, reason: 'invalid_format' }
      }
      result.push({
        recipient_service: typeof record.recipient_service === 'string' ? record.recipient_service : '',
        step: typeof record.step === 'string' ? record.step : '',
        queue: typeof record.queue === 'string' ? record.queue : '',
        delivery_mode: deliveryModeRaw,
        kafka_topic: typeof record.kafka_topic === 'string' ? record.kafka_topic : null,
        kafka_handoff_confirmed: Boolean(record.kafka_handoff_confirmed),
        enabled: record.enabled === undefined ? true : Boolean(record.enabled),
      })
    }
    return { ok: true, rules: result }
  } catch {
    return { ok: false, reason: 'invalid_format' }
  }
}

export function RecipientRulesEditor({
  label,
  hint,
  allowHttp,
  rules,
  resetVersion,
  onChange,
  onJsonValidityChange,
}: RecipientRulesEditorProps) {
  const { t } = useTranslation()
  const [mode, setMode] = useState<'structured' | 'json'>('structured')
  const [jsonText, setJsonText] = useState(() => JSON.stringify(rules, null, 2))
  const [jsonError, setJsonError] = useState<string | null>(null)

  useEffect(() => {
    setMode('structured')
    setJsonText(JSON.stringify(rules, null, 2))
    setJsonError(null)
    onJsonValidityChange?.(true)
    // Intentionally only reset when drawer re-opens or switches target record
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [resetVersion])

  const handleModeChange = (nextMode: string) => {
    if (nextMode === mode) return
    if (nextMode === 'json') {
      setJsonText(JSON.stringify(rules, null, 2))
      setJsonError(null)
      onJsonValidityChange?.(true)
      setMode('json')
      return
    }
    const parsed = normalizeRulesArray(jsonText, allowHttp)
    if (!parsed.ok) {
      setJsonError(
        parsed.reason === 'http_forbidden'
          ? t('eventTypes.validation.defaultHttpForbidden')
          : t('eventTypes.validation.fixJsonBeforeSwitch'),
      )
      onJsonValidityChange?.(false)
      return
    }
    setJsonError(null)
    onJsonValidityChange?.(true)
    onChange(parsed.rules)
    setMode('structured')
  }

  const handleJsonChange = (nextText: string) => {
    setJsonText(nextText)
    const parsed = normalizeRulesArray(nextText, allowHttp)
    if (!parsed.ok) {
      setJsonError(
        parsed.reason === 'http_forbidden'
          ? t('eventTypes.validation.defaultHttpForbidden')
          : t('eventTypes.validation.invalidJsonArray'),
      )
      onJsonValidityChange?.(false)
      return
    }
    setJsonError(null)
    onJsonValidityChange?.(true)
    onChange(parsed.rules)
  }

  const handleAddRule = () => {
    const nextRule: RecipientRule = {
      recipient_service: '',
      step: '',
      queue: '',
      delivery_mode: allowHttp ? 'http' : 'kafka',
      kafka_topic: '',
      kafka_handoff_confirmed: false,
      enabled: true,
    }
    onChange([...rules, nextRule])
  }

  const handleUpdateRule = (index: number, patch: Partial<RecipientRule>) => {
    const next = rules.map((rule, idx) => (idx === index ? { ...rule, ...patch } : rule))
    onChange(next)
  }

  const handleRemoveRule = (index: number) => {
    onChange(rules.filter((_, idx) => idx !== index))
  }

  return (
    <div className="space-y-2 rounded-lg border p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <Label className="text-sm font-semibold">{label}</Label>
          {hint && <p className="mt-0.5 text-xs text-muted-foreground">{hint}</p>}
        </div>
        <Tabs value={mode} onValueChange={handleModeChange}>
          <TabsList className="h-8">
            <TabsTrigger value="structured" className="px-2.5 py-0.5 text-xs">
              {t('eventTypes.form.modeStructured')}
            </TabsTrigger>
            <TabsTrigger value="json" className="px-2.5 py-0.5 text-xs">
              {t('eventTypes.form.modeJson')}
            </TabsTrigger>
          </TabsList>
        </Tabs>
      </div>

      {mode === 'structured' ? (
        <div className="space-y-3">
          {rules.length === 0 ? (
            <div className="rounded-md border border-dashed px-3 py-4 text-center text-xs text-muted-foreground">
              {t('eventTypes.form.emptyRules')}
            </div>
          ) : (
            <div className="space-y-3">
              {rules.map((rule, idx) => (
                <div key={idx} className="space-y-3 rounded-md border bg-muted/20 p-3">
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-3">
                    <div className="space-y-1">
                      <Label className="text-xs">{t('eventTypes.rule.recipientService')}</Label>
                      <Input
                        value={rule.recipient_service}
                        onChange={(e) =>
                          handleUpdateRule(idx, { recipient_service: e.target.value })
                        }
                        className="h-8 text-xs"
                      />
                    </div>
                    <div className="space-y-1">
                      <Label className="text-xs">{t('eventTypes.rule.step')}</Label>
                      <Input
                        value={rule.step}
                        onChange={(e) => handleUpdateRule(idx, { step: e.target.value })}
                        className="h-8 text-xs"
                      />
                    </div>
                    <div className="space-y-1">
                      <Label className="text-xs">{t('eventTypes.rule.queue')}</Label>
                      <Input
                        value={rule.queue}
                        onChange={(e) => handleUpdateRule(idx, { queue: e.target.value })}
                        className="h-8 font-mono text-xs"
                      />
                    </div>
                  </div>

                  <div className="grid grid-cols-1 items-end gap-2 sm:grid-cols-3">
                    <div className="space-y-1">
                      <Label className="text-xs">{t('eventTypes.rule.deliveryMode')}</Label>
                      <Select
                        value={rule.delivery_mode}
                        onValueChange={(value) => {
                          const nextMode = value as DeliveryMode
                          handleUpdateRule(idx, {
                            delivery_mode: nextMode,
                            kafka_topic: nextMode === 'kafka' ? (rule.kafka_topic ?? '') : null,
                            kafka_handoff_confirmed:
                              nextMode === 'kafka' ? rule.kafka_handoff_confirmed : false,
                          })
                        }}
                      >
                        <SelectTrigger className="h-8 text-xs">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {allowHttp && (
                            <SelectItem value="http">{t('eventTypes.rule.modeHttp')}</SelectItem>
                          )}
                          <SelectItem value="kafka">{t('eventTypes.rule.modeKafka')}</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>

                    {rule.delivery_mode === 'kafka' ? (
                      <div className="space-y-1 sm:col-span-2">
                        <Label className="text-xs">{t('eventTypes.rule.kafkaTopic')}</Label>
                        <Input
                          value={rule.kafka_topic ?? ''}
                          onChange={(e) => handleUpdateRule(idx, { kafka_topic: e.target.value })}
                          placeholder={t('eventTypes.rule.kafkaTopicPlaceholder')}
                          className="h-8 font-mono text-xs"
                        />
                      </div>
                    ) : (
                      <div className="sm:col-span-2" />
                    )}
                  </div>

                  <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                    <div className="flex flex-wrap items-center gap-4">
                      <div className="flex items-center gap-2">
                        <Switch
                          checked={rule.enabled}
                          onCheckedChange={(checked) => handleUpdateRule(idx, { enabled: checked })}
                        />
                        <span className="text-xs">{t('eventTypes.rule.enabled')}</span>
                      </div>

                      {rule.delivery_mode === 'kafka' && (
                        <div className="flex items-center gap-2">
                          <Checkbox
                            id={`kafka-confirm-${label}-${idx}`}
                            checked={rule.kafka_handoff_confirmed}
                            onCheckedChange={(checked) =>
                              handleUpdateRule(idx, { kafka_handoff_confirmed: checked === true })
                            }
                          />
                          <Label
                            htmlFor={`kafka-confirm-${label}-${idx}`}
                            className="cursor-pointer text-xs font-normal"
                          >
                            {t('eventTypes.rule.kafkaHandoffConfirmed')}
                          </Label>
                        </div>
                      )}
                    </div>

                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      className="h-7 text-xs text-destructive hover:text-destructive"
                      onClick={() => handleRemoveRule(idx)}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                      <span>{t('eventTypes.rule.remove')}</span>
                    </Button>
                  </div>
                </div>
              ))}
            </div>
          )}

          <Button type="button" variant="outline" size="sm" onClick={handleAddRule}>
            <Plus className="h-3.5 w-3.5" />
            <span>{t('eventTypes.form.addRule')}</span>
          </Button>
        </div>
      ) : (
        <Tabs value="json">
          <TabsContent value="json" className="mt-1">
            <JsonEditor
              value={jsonText}
              onChange={handleJsonChange}
              minHeight="140px"
              maxHeight="260px"
            />
          </TabsContent>
        </Tabs>
      )}

      {jsonError && <p className="text-xs text-destructive">{jsonError}</p>}
    </div>
  )
}
