import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertTriangle, Check, Copy, KeyRound, Plus, Shield, Trash2 } from 'lucide-react'
import { type FormEvent, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import type { Grant } from '@/api/auth'
import {
  type CredentialIssueResponse,
  SERVICE_OPERATIONS,
  addServiceGrant,
  getService,
  issueServiceCredential,
  revokeServiceCredential,
  revokeServiceGrant,
} from '@/api/services'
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
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'

const NO_EVENT_TYPE_OPS = new Set([
  'monitor',
  'cron_read',
  'cron_manage',
  'dlq_read',
  'dlq_retry',
])

interface ServiceDetailDrawerProps {
  serviceName: string | null
  currentCredentialId?: string | null
  onClose: () => void
}

export function ServiceDetailDrawer({
  serviceName,
  currentCredentialId,
  onClose,
}: ServiceDetailDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()

  const [issuedToken, setIssuedToken] = useState<CredentialIssueResponse | null>(null)
  const [copiedToken, setCopiedToken] = useState(false)
  const [revokeTarget, setRevokeTarget] = useState<string | null>(null)

  const [grantOperation, setGrantOperation] = useState<string>('submit')
  const [grantBusiness, setGrantBusiness] = useState('')
  const [grantQueue, setGrantQueue] = useState('')
  const [grantEventType, setGrantEventType] = useState('')

  const detailQuery = useQuery({
    queryKey: ['service', serviceName],
    queryFn: () => getService(serviceName!),
    enabled: Boolean(serviceName),
  })

  const invalidateServiceQueries = () => {
    void queryClient.invalidateQueries({ queryKey: ['services'] })
    if (serviceName) {
      void queryClient.invalidateQueries({ queryKey: ['service', serviceName] })
    }
  }

  const issueMutation = useMutation({
    mutationFn: () => issueServiceCredential(serviceName!),
    onSuccess: (res) => {
      setIssuedToken(res)
      setCopiedToken(false)
      invalidateServiceQueries()
      toast.success(t('services.toast.credentialIssued'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const revokeCredMutation = useMutation({
    mutationFn: (credentialId: string) => revokeServiceCredential(serviceName!, credentialId),
    onSuccess: () => {
      setRevokeTarget(null)
      invalidateServiceQueries()
      toast.success(t('services.toast.credentialRevoked'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const addGrantMutation = useMutation({
    mutationFn: (body: {
      operation: string
      business_id: string
      queue: string
      event_type: string
    }) => addServiceGrant(serviceName!, body),
    onSuccess: () => {
      setGrantBusiness('')
      setGrantQueue('')
      setGrantEventType('')
      invalidateServiceQueries()
      toast.success(t('services.toast.grantAdded'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const revokeGrantMutation = useMutation({
    mutationFn: (grant: Grant) => revokeServiceGrant(serviceName!, grant),
    onSuccess: () => {
      invalidateServiceQueries()
      toast.success(t('services.toast.grantRevoked'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const isMetricsOp = grantOperation === 'metrics'
  const isEventTypeDisabled = isMetricsOp || NO_EVENT_TYPE_OPS.has(grantOperation)

  const handleOperationChange = (op: string) => {
    setGrantOperation(op)
    if (op === 'metrics') {
      setGrantBusiness('')
      setGrantQueue('')
      setGrantEventType('')
    } else if (NO_EVENT_TYPE_OPS.has(op)) {
      setGrantEventType('')
    }
  }

  const handleAddGrant = (e: FormEvent) => {
    e.preventDefault()
    if (!serviceName) return
    addGrantMutation.mutate({
      operation: grantOperation,
      business_id: isMetricsOp ? '' : grantBusiness.trim(),
      queue: isMetricsOp ? '' : grantQueue.trim(),
      event_type: isEventTypeDisabled ? '' : grantEventType.trim(),
    })
  }

  const handleCopyToken = async () => {
    if (!issuedToken) return
    try {
      await navigator.clipboard.writeText(issuedToken.token)
      setCopiedToken(true)
      toast.success(t('common.copied'))
    } catch {
      toast.error(t('errors.unknown'))
    }
  }

  const detail = detailQuery.data

  return (
    <>
      <Sheet open={Boolean(serviceName)} onOpenChange={(open) => !open && onClose()}>
        <SheetContent className="flex w-full flex-col gap-4 overflow-y-auto sm:max-w-2xl">
          <SheetHeader>
            <SheetTitle className="flex items-center gap-2 font-mono">
              <span>{serviceName}</span>
              {detail?.administrator && <Badge>{t('common.admin')}</Badge>}
            </SheetTitle>
            <SheetDescription>
              {detail
                ? `${t('services.columns.businessId')}: ${detail.business_id || t('auth.globalScope')}`
                : t('common.loading')}
            </SheetDescription>
          </SheetHeader>

          {detailQuery.isError ? (
            <div className="flex items-center gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
              <AlertTriangle className="h-4 w-4 shrink-0" />
              <span>{extractApiDetail(detailQuery.error, t('errors.unknown'))}</span>
            </div>
          ) : (
            <Tabs defaultValue="credentials" className="flex-1">
              <TabsList className="grid w-full grid-cols-2">
                <TabsTrigger value="credentials" className="gap-1.5">
                  <KeyRound className="h-3.5 w-3.5" />
                  <span>
                    {t('services.drawer.tabCredentials')} ({detail?.credentials.length ?? 0})
                  </span>
                </TabsTrigger>
                <TabsTrigger value="grants" className="gap-1.5">
                  <Shield className="h-3.5 w-3.5" />
                  <span>
                    {t('services.drawer.tabGrants')} ({detail?.grants.length ?? 0})
                  </span>
                </TabsTrigger>
              </TabsList>

              <TabsContent value="credentials" className="mt-4 space-y-4">
                <div className="flex items-center justify-between gap-2">
                  <p className="text-xs text-muted-foreground">
                    {t('services.drawer.credentialsHint')}
                  </p>
                  <Button
                    type="button"
                    size="sm"
                    onClick={() => issueMutation.mutate()}
                    disabled={issueMutation.isPending || !detail}
                  >
                    <Plus className="h-4 w-4" />
                    <span>{t('services.drawer.issueCredential')}</span>
                  </Button>
                </div>

                <div className="rounded-md border">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>{t('services.drawer.credentialId')}</TableHead>
                        <TableHead>{t('services.drawer.credentialStatus')}</TableHead>
                        <TableHead className="text-right">{t('common.actions')}</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {!detail || detail.credentials.length === 0 ? (
                        <TableRow>
                          <TableCell
                            colSpan={3}
                            className="py-6 text-center text-sm text-muted-foreground"
                          >
                            {t('services.drawer.noCredentials')}
                          </TableCell>
                        </TableRow>
                      ) : (
                        detail.credentials.map((cred) => {
                          const isCurrentSession =
                            Boolean(currentCredentialId) &&
                            cred.credential_id === currentCredentialId
                          return (
                            <TableRow key={cred.credential_id}>
                              <TableCell className="font-mono text-xs">
                                <div className="flex items-center gap-2">
                                  <span>{cred.credential_id}</span>
                                  {isCurrentSession && (
                                    <Badge variant="outline" className="text-[10px]">
                                      {t('services.drawer.currentSession')}
                                    </Badge>
                                  )}
                                </div>
                              </TableCell>
                              <TableCell>
                                {cred.revoked ? (
                                  <Badge variant="destructive">
                                    {t('services.drawer.revoked')}
                                  </Badge>
                                ) : (
                                  <Badge variant="secondary">{t('services.drawer.active')}</Badge>
                                )}
                              </TableCell>
                              <TableCell className="text-right">
                                <Button
                                  type="button"
                                  variant="outline"
                                  size="sm"
                                  className="h-7 px-2.5 text-xs"
                                  disabled={
                                    cred.revoked ||
                                    isCurrentSession ||
                                    revokeCredMutation.isPending
                                  }
                                  title={
                                    isCurrentSession
                                      ? t('services.drawer.cannotRevokeCurrent')
                                      : undefined
                                  }
                                  onClick={() => setRevokeTarget(cred.credential_id)}
                                >
                                  {t('services.drawer.revoke')}
                                </Button>
                              </TableCell>
                            </TableRow>
                          )
                        })
                      )}
                    </TableBody>
                  </Table>
                </div>
              </TabsContent>

              <TabsContent value="grants" className="mt-4 space-y-4">
                <form onSubmit={handleAddGrant} className="space-y-3 rounded-md border p-3">
                  <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.drawer.operation')}</Label>
                      <Select value={grantOperation} onValueChange={handleOperationChange}>
                        <SelectTrigger className="font-mono text-xs">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {SERVICE_OPERATIONS.map((op) => (
                            <SelectItem key={op} value={op} className="font-mono text-xs">
                              {op}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>

                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.drawer.scopeBusiness')}</Label>
                      <Input
                        value={grantBusiness}
                        onChange={(e) => setGrantBusiness(e.target.value)}
                        placeholder={t('services.drawer.scopeAnyPlaceholder')}
                        disabled={isMetricsOp || addGrantMutation.isPending}
                        className="font-mono text-xs"
                      />
                    </div>

                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.drawer.scopeQueue')}</Label>
                      <Input
                        value={grantQueue}
                        onChange={(e) => setGrantQueue(e.target.value)}
                        placeholder={t('services.drawer.scopeAnyPlaceholder')}
                        disabled={isMetricsOp || addGrantMutation.isPending}
                        className="font-mono text-xs"
                      />
                    </div>

                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.drawer.scopeEventType')}</Label>
                      <Input
                        value={grantEventType}
                        onChange={(e) => setGrantEventType(e.target.value)}
                        placeholder={t('services.drawer.scopeAnyPlaceholder')}
                        disabled={isEventTypeDisabled || addGrantMutation.isPending}
                        className="font-mono text-xs"
                      />
                    </div>
                  </div>

                  <div className="flex items-center justify-between gap-2">
                    <span className="text-[11px] text-muted-foreground">
                      {isMetricsOp
                        ? t('services.drawer.metricsScopeHint')
                        : isEventTypeDisabled
                          ? t('services.drawer.noEventTypeScopeHint')
                          : t('services.drawer.scopeBlankHint')}
                    </span>
                    <Button type="submit" size="sm" disabled={addGrantMutation.isPending || !detail}>
                      <Plus className="h-4 w-4" />
                      <span>{t('services.drawer.addGrant')}</span>
                    </Button>
                  </div>
                </form>

                <div className="rounded-md border">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>{t('services.drawer.operation')}</TableHead>
                        <TableHead>{t('services.drawer.scopeBusiness')}</TableHead>
                        <TableHead>{t('services.drawer.scopeQueue')}</TableHead>
                        <TableHead>{t('services.drawer.scopeEventType')}</TableHead>
                        <TableHead className="text-right">{t('common.actions')}</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {!detail || detail.grants.length === 0 ? (
                        <TableRow>
                          <TableCell
                            colSpan={5}
                            className="py-6 text-center text-sm text-muted-foreground"
                          >
                            {t('services.drawer.noGrants')}
                          </TableCell>
                        </TableRow>
                      ) : (
                        detail.grants.map((grant) => {
                          const key = `${grant.operation}:${grant.business_id}:${grant.queue}:${grant.event_type}`
                          return (
                            <TableRow key={key}>
                              <TableCell>
                                <Badge variant="outline" className="font-mono text-xs">
                                  {grant.operation}
                                </Badge>
                              </TableCell>
                              <TableCell className="font-mono text-xs">
                                {grant.business_id || '*'}
                              </TableCell>
                              <TableCell className="font-mono text-xs">
                                {grant.queue || '*'}
                              </TableCell>
                              <TableCell className="font-mono text-xs">
                                {grant.event_type || '*'}
                              </TableCell>
                              <TableCell className="text-right">
                                <Button
                                  type="button"
                                  variant="ghost"
                                  size="sm"
                                  className="h-7 px-2 text-destructive hover:text-destructive"
                                  disabled={revokeGrantMutation.isPending}
                                  onClick={() => revokeGrantMutation.mutate(grant)}
                                >
                                  <Trash2 className="h-3.5 w-3.5" />
                                </Button>
                              </TableCell>
                            </TableRow>
                          )
                        })
                      )}
                    </TableBody>
                  </Table>
                </div>
              </TabsContent>
            </Tabs>
          )}
        </SheetContent>
      </Sheet>

      {/* One-time Token Reveal Dialog */}
      <Dialog open={Boolean(issuedToken)} onOpenChange={(open) => !open && setIssuedToken(null)}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>{t('services.tokenDialog.title')}</DialogTitle>
            <DialogDescription>{t('services.tokenDialog.description')}</DialogDescription>
          </DialogHeader>
          {issuedToken && (
            <div className="space-y-3">
              <div className="rounded-md border bg-muted p-3 font-mono text-xs break-all select-all">
                {issuedToken.token}
              </div>
              <div className="text-xs text-muted-foreground">
                {t('services.drawer.credentialId')}:{' '}
                <span className="font-mono">{issuedToken.credential_id}</span>
              </div>
            </div>
          )}
          <DialogFooter>
            <Button type="button" variant="outline" onClick={handleCopyToken}>
              {copiedToken ? <Check className="h-4 w-4" /> : <Copy className="h-4 w-4" />}
              <span>{copiedToken ? t('common.copied') : t('common.copy')}</span>
            </Button>
            <Button type="button" onClick={() => setIssuedToken(null)}>
              {t('services.tokenDialog.done')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Revoke Credential Confirm Dialog */}
      <Dialog open={Boolean(revokeTarget)} onOpenChange={(open) => !open && setRevokeTarget(null)}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{t('services.revokeDialog.title')}</DialogTitle>
            <DialogDescription>
              {t('services.revokeDialog.description', { credentialId: revokeTarget })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setRevokeTarget(null)}
              disabled={revokeCredMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={revokeCredMutation.isPending || !revokeTarget}
              onClick={() => revokeTarget && revokeCredMutation.mutate(revokeTarget)}
            >
              {t('services.drawer.revoke')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  )
}
