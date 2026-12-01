import { json } from '@codemirror/lang-json'
import CodeMirror from '@uiw/react-codemirror'
import { Check, Copy } from 'lucide-react'
import { useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { resolveEffectiveTheme, useUiStore } from '@/stores/uiStore'

interface JsonViewerProps {
  value: unknown
  maxHeight?: string
  className?: string
}

export function JsonViewer({ value, maxHeight = '320px', className }: JsonViewerProps) {
  const { t } = useTranslation()
  const theme = useUiStore((s) => s.theme)
  const [copied, setCopied] = useState(false)

  const formatted = useMemo(() => {
    if (typeof value === 'string') {
      try {
        return JSON.stringify(JSON.parse(value), null, 2)
      } catch {
        return value
      }
    }
    try {
      return JSON.stringify(value ?? null, null, 2)
    } catch {
      return String(value)
    }
  }, [value])

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(formatted)
      setCopied(true)
      toast.success(t('common.copied'))
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      // Ignore clipboard failure
    }
  }

  return (
    <div className={className}>
      <div className="mb-1.5 flex justify-end">
        <Button type="button" variant="outline" size="sm" onClick={handleCopy}>
          {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
          <span>{copied ? t('common.copied') : t('common.copy')}</span>
        </Button>
      </div>
      <div className="overflow-hidden rounded-md border">
        <CodeMirror
          value={formatted}
          editable={false}
          readOnly
          maxHeight={maxHeight}
          theme={resolveEffectiveTheme(theme)}
          extensions={[json()]}
          basicSetup={{
            lineNumbers: true,
            foldGutter: true,
            highlightActiveLine: false,
          }}
        />
      </div>
    </div>
  )
}
