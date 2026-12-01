import { Layers } from 'lucide-react'
import { useTranslation } from 'react-i18next'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

interface PlaceholderPageProps {
  titleKey: string
  permissionLabel: string
}

export function PlaceholderPage({ titleKey, permissionLabel }: PlaceholderPageProps) {
  const { t } = useTranslation()

  return (
    <Card>
      <CardHeader>
        <div className="flex items-center justify-between gap-4">
          <div className="flex items-center gap-2">
            <Layers className="h-5 w-5 text-muted-foreground" />
            <CardTitle>{t(titleKey)}</CardTitle>
          </div>
          <Badge variant="secondary">{t('common.comingSoon')}</Badge>
        </div>
        <CardDescription>{t('placeholder.description')}</CardDescription>
      </CardHeader>
      <CardContent>
        <div className="text-sm text-muted-foreground">
          {t('placeholder.requiredPermission')}:{' '}
          <code className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
            {permissionLabel}
          </code>
        </div>
      </CardContent>
    </Card>
  )
}
