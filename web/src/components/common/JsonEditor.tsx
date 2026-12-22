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
    <div className={cn('min-w-0 w-full space-y-1.5', className)}>
      <div className="flex items-center justify-between gap-2 text-xs">
        <span
          className={cn(
            'min-w-0 flex-1 break-words',
            parseError ? 'text-destructive' : 'text-muted-foreground',
          )}
        >
          {parseError ? `${t('json.invalidSyntax')}: ${parseError}` : t('json.valid')}
        </span>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="shrink-0"
          onClick={handleFormat}
          disabled={Boolean(parseError)}
        >
          <Wand2 className="h-3.5 w-3.5" />
          <span>{t('common.format')}</span>
        </Button>
      </div>
      <div
        className={cn(
          'min-w-0 w-full max-w-full overflow-hidden rounded-md border',
          parseError && 'border-destructive',
        )}
      >
        <CodeMirror
          value={value}
          onChange={onChange}
          width="100%"
          minHeight={minHeight}
          maxHeight={maxHeight}
          theme={resolveEffectiveTheme(theme)}
          extensions={[json()]}
          className="w-full max-w-full text-xs [&_.cm-editor]:max-w-full [&_.cm-scroller]:overflow-x-auto"
        />
      </div>
    </div>
  )
}
