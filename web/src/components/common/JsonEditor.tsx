import { json } from '@codemirror/lang-json'
import CodeMirror from '@uiw/react-codemirror'
import { Wand2 } from 'lucide-react'
import { useMemo } from 'react'
import { useTranslation } from 'react-i18next'
import { Button } from '@/components/ui/button'
import { cn } from '@/lib/utils'
import { resolveEffectiveTheme, useUiStore } from '@/stores/uiStore'

interface JsonEditorProps {
  value: string
  onChange: (value: string) => void
  minHeight?: string
  maxHeight?: string
  className?: string
}

export function JsonEditor({
  value,
  onChange,
  minHeight = '160px',
  maxHeight = '320px',
  className,
}: JsonEditorProps) {
  const { t } = useTranslation()
  const theme = useUiStore((s) => s.theme)

  const parseError = useMemo(() => {
    if (!value.trim()) return null
    try {
      JSON.parse(value)
      return null
    } catch (err) {
      return err instanceof Error ? err.message : t('json.invalidSyntax')
    }
  }, [value, t])

  const handleFormat = () => {
    try {
      const parsed = JSON.parse(value || '{}')
      onChange(JSON.stringify(parsed, null, 2))
    } catch {
      // Keep invalid text as-is
    }
  }

  return (
    <div className={cn('space-y-1.5', className)}>
      <div className="flex items-center justify-between text-xs">
        <span className={parseError ? 'text-destructive' : 'text-muted-foreground'}>
          {parseError ? `${t('json.invalidSyntax')}: ${parseError}` : t('json.valid')}
        </span>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={handleFormat}
          disabled={Boolean(parseError)}
        >
          <Wand2 className="h-3.5 w-3.5" />
          <span>{t('common.format')}</span>
        </Button>
      </div>
      <div className={cn('overflow-hidden rounded-md border', parseError && 'border-destructive')}>
        <CodeMirror
          value={value}
          onChange={onChange}
          minHeight={minHeight}
          maxHeight={maxHeight}
          theme={resolveEffectiveTheme(theme)}
          extensions={[json()]}
        />
      </div>
    </div>
  )
}
