import {
  AlertTriangle,
  Check,
  Copy,
  Download,
  ExternalLink,
  Eye,
  FileArchive,
  FileQuestion,
  Loader2,
} from 'lucide-react'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import type {
  ArtifactDownloadUrlResponse,
  ArtifactPreviewResponse,
  ArtifactRef,
} from '@/api/deliveries'
import { JsonViewer } from '@/components/common/JsonViewer'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Skeleton } from '@/components/ui/skeleton'
import { extractApiDetail } from '@/features/tasks/taskUtils'

export interface ArtifactListProps {
  artifacts: ArtifactRef[]
  title?: string
  onDownloadUrl: (artifact: ArtifactRef) => Promise<ArtifactDownloadUrlResponse>
  onPreview: (artifact: ArtifactRef) => Promise<ArtifactPreviewResponse>
}

export function extractArtifactRefs(raw: unknown): ArtifactRef[] {
  if (!Array.isArray(raw)) return []
  const items: ArtifactRef[] = []
  for (const entry of raw) {
    if (!entry || typeof entry !== 'object') continue
    const record = entry as Record<string, unknown>
    if (typeof record.storage !== 'string' || typeof record.uri !== 'string') continue
    const storage = record.storage.trim()
    const uri = record.uri.trim()
    if (!storage || !uri) continue
    const meta =
      record.meta && typeof record.meta === 'object' && !Array.isArray(record.meta)
        ? (record.meta as Record<string, unknown>)
        : {}
    items.push({ storage, uri, meta })
  }
  return items
}

function getArtifactFilename(uri: string): string {
  const cleaned = uri.split('?')[0].split('#')[0]
  const withoutScheme = cleaned.replace(/^[a-z]+:\/\/[^/]*\/?/i, '')
  const segments = withoutScheme.split('/').filter(Boolean)
  const last = segments[segments.length - 1]
  if (!last) return uri
  try {
    return decodeURIComponent(last)
  } catch {
    return last
  }
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`
}

export function ArtifactList({
  artifacts,
  title,
  onDownloadUrl,
  onPreview,
}: ArtifactListProps) {
  const { t } = useTranslation()
  const [copiedKey, setCopiedKey] = useState<string | null>(null)
  const [downloadingKey, setDownloadingKey] = useState<string | null>(null)
  const [blockedDownload, setBlockedDownload] = useState<{
    key: string
    url: string
    filename: string
  } | null>(null)

  const [previewOpen, setPreviewOpen] = useState(false)
  const [previewArtifact, setPreviewArtifact] = useState<ArtifactRef | null>(null)
  const [previewLoading, setPreviewLoading] = useState(false)
  const [previewError, setPreviewError] = useState<string | null>(null)
  const [previewData, setPreviewData] = useState<ArtifactPreviewResponse | null>(null)

  if (artifacts.length === 0) {
    return null
  }

  const copyText = async (key: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text)
      setCopiedKey(key)
      toast.success(t('common.copied'))
      window.setTimeout(() => {
        setCopiedKey((prev) => (prev === key ? null : prev))
      }, 1500)
    } catch {
      // Ignore clipboard failure
    }
  }

  const handleDownload = async (artifact: ArtifactRef, key: string) => {
    setDownloadingKey(key)
    setBlockedDownload((prev) => (prev?.key === key ? null : prev))
    try {
      const res = await onDownloadUrl(artifact)
      const opened = window.open(res.url, '_blank', 'noopener,noreferrer')
      if (!opened) {
        setBlockedDownload({ key, url: res.url, filename: res.filename })
        toast.warning(t('artifacts.popupBlocked'))
      }
    } catch (err) {
      const message = extractApiDetail(err, t('artifacts.downloadFailed')).message
      toast.error(message)
    } finally {
      setDownloadingKey((prev) => (prev === key ? null : prev))
    }
  }

  const handlePreview = async (artifact: ArtifactRef) => {
    setPreviewArtifact(artifact)
    setPreviewData(null)
    setPreviewError(null)
    setPreviewLoading(true)
    setPreviewOpen(true)
    try {
      const res = await onPreview(artifact)
      setPreviewData(res)
    } catch (err) {
      setPreviewError(extractApiDetail(err, t('artifacts.previewFailed')).message)
    } finally {
      setPreviewLoading(false)
    }
  }

  return (
    <>
      <div className="space-y-2">
        {title && <h3 className="text-xs font-semibold text-muted-foreground">{title}</h3>}
        <div className="space-y-2">
          {artifacts.map((artifact, idx) => {
            const key = `${artifact.storage}:${artifact.uri}:${idx}`
            const filename = getArtifactFilename(artifact.uri)
            const isDownloading = downloadingKey === key
            const isBlocked = blockedDownload?.key === key

            return (
              <div
                key={key}
                className="space-y-2 rounded-md border bg-muted/20 px-3 py-2.5"
              >
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="min-w-0 flex-1 space-y-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge variant="outline" className="font-mono text-[10px] uppercase">
                        {artifact.storage}
                      </Badge>
                      <span className="truncate font-mono text-xs font-medium">{filename}</span>
                    </div>
                    <div className="flex items-start gap-1.5">
                      <span className="min-w-0 flex-1 font-mono text-[11px] break-all text-muted-foreground">
                        {artifact.uri}
                      </span>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="h-5 w-5 shrink-0 p-0"
                        title={t('common.copy')}
                        onClick={() => void copyText(`uri-${key}`, artifact.uri)}
                      >
                        {copiedKey === `uri-${key}` ? (
                          <Check className="h-3 w-3" />
                        ) : (
                          <Copy className="h-3 w-3" />
                        )}
                      </Button>
                    </div>
                  </div>
                  <div className="flex shrink-0 items-center gap-1.5">
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      onClick={() => void handlePreview(artifact)}
                    >
                      <Eye className="h-3.5 w-3.5" />
                      <span>{t('artifacts.preview')}</span>
                    </Button>
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      disabled={isDownloading}
                      onClick={() => void handleDownload(artifact, key)}
                    >
                      {isDownloading ? (
                        <Loader2 className="h-3.5 w-3.5 animate-spin" />
                      ) : (
                        <Download className="h-3.5 w-3.5" />
                      )}
                      <span>{t('artifacts.download')}</span>
                    </Button>
                  </div>
                </div>

                {isBlocked && blockedDownload && (
                  <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 px-2.5 py-1.5 text-xs text-amber-800 dark:text-amber-300">
                    <span>{t('artifacts.popupBlockedHint')}</span>
                    <div className="flex items-center gap-1.5">
                      <a
                        href={blockedDownload.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 font-medium underline"
                      >
                        <span>{t('artifacts.openLink')}</span>
                        <ExternalLink className="h-3 w-3" />
                      </a>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="h-6 px-2 text-xs"
                        onClick={() =>
                          void copyText(`dl-${key}`, blockedDownload.url)
                        }
                      >
                        <Copy className="h-3 w-3" />
                        <span>{t('artifacts.copyLink')}</span>
                      </Button>
                    </div>
                  </div>
                )}
              </div>
            )
          })}
        </div>
      </div>

      <Dialog open={previewOpen} onOpenChange={setPreviewOpen}>
        <DialogContent className="flex max-h-[85vh] flex-col sm:max-w-3xl">
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 font-mono text-sm break-all">
              <FileArchive className="h-4 w-4 shrink-0" />
              <span>
                {previewData?.filename ??
                  (previewArtifact ? getArtifactFilename(previewArtifact.uri) : t('artifacts.previewTitle'))}
              </span>
            </DialogTitle>
            <DialogDescription className="flex flex-wrap items-center gap-2 font-mono text-xs break-all">
              {previewArtifact && (
                <>
                  <Badge variant="outline" className="text-[10px] uppercase">
                    {previewArtifact.storage}
                  </Badge>
                  <span>{previewArtifact.uri}</span>
                </>
              )}
              {previewData && (
                <>
                  <span>· {formatBytes(previewData.size_bytes)}</span>
                  {previewData.decompressed && (
                    <Badge variant="secondary" className="text-[10px]">
                      {t('artifacts.decompressed')}
                    </Badge>
                  )}
                </>
              )}
            </DialogDescription>
          </DialogHeader>

          <div className="min-h-0 flex-1 overflow-y-auto py-1">
            {previewLoading ? (
              <div className="space-y-2 py-2">
                <Skeleton className="h-6 w-1/3" />
                <Skeleton className="h-48 w-full" />
              </div>
            ) : previewError ? (
              <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-xs text-destructive">
                <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                <span>{previewError}</span>
              </div>
            ) : previewData?.kind === 'json' ? (
              <JsonViewer value={previewData.json_value} maxHeight="55vh" />
            ) : previewData?.kind === 'text' ? (
              <div className="space-y-2">
                {previewData.truncated && (
                  <div className="flex items-start gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-xs text-amber-800 dark:text-amber-300">
                    <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0" />
                    <span>{previewData.message || t('artifacts.truncatedWarning')}</span>
                  </div>
                )}
                <div className="flex justify-end">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={() =>
                      void copyText('preview-text', previewData.text_value ?? '')
                    }
                  >
                    {copiedKey === 'preview-text' ? (
                      <Check className="h-3.5 w-3.5" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" />
                    )}
                    <span>
                      {copiedKey === 'preview-text' ? t('common.copied') : t('common.copy')}
                    </span>
                  </Button>
                </div>
                <pre className="max-h-[55vh] overflow-auto rounded-md border bg-muted/30 p-3 font-mono text-xs break-all whitespace-pre-wrap">
                  {previewData.text_value ?? ''}
                </pre>
              </div>
            ) : previewData?.kind === 'unsupported' ? (
              <div className="flex flex-col items-center justify-center gap-2 rounded-md border border-dashed px-4 py-10 text-center text-sm text-muted-foreground">
                <FileQuestion className="h-8 w-8" />
                <p>{previewData.message || t('artifacts.unsupportedMessage')}</p>
              </div>
            ) : null}
          </div>

          <DialogFooter>
            {previewArtifact && (
              <Button
                type="button"
                variant="outline"
                disabled={downloadingKey === 'dialog-download'}
                onClick={() => void handleDownload(previewArtifact, 'dialog-download')}
              >
                {downloadingKey === 'dialog-download' ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Download className="h-3.5 w-3.5" />
                )}
                <span>{t('artifacts.downloadOriginal')}</span>
              </Button>
            )}
            <Button type="button" onClick={() => setPreviewOpen(false)}>
              {t('artifacts.close')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
