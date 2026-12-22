import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertTriangle, Check, Copy, KeyRound, Plus, Radio, Shield, Trash2 } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import type { Grant } from '@/api/auth'
import {
  type CredentialIssueResponse,
  SERVICE_OPERATIONS,
  type ServiceKafkaConfigUpsertRequest,
  addServiceGrant,
  deleteServiceKafkaConfig,
  getService,
  issueServiceCredential,
  revokeServiceCredential,
  revokeServiceGrant,
  upsertServiceKafkaConfig,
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
  'task_delete',
  'dlq_delete',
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

  const [kafkaBootstrap, setKafkaBootstrap] = useState('')
  const [kafkaProtocol, setKafkaProtocol] = useState<'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL'>('PLAINTEXT')
  const [kafkaMechanism, setKafkaMechanism] = useState<string>('NONE')
  const [kafkaUsername, setKafkaUsername] = useState('')
  const [kafkaPassword, setKafkaPassword] = useState('')
  const [kafkaCaPem, setKafkaCaPem] = useState('')

  const detailQuery = useQuery({
    queryKey: ['service', serviceName],
    queryFn: () => getService(serviceName!),
    enabled: Boolean(serviceName),
  })

  const detail = detailQuery.data

  useEffect(() => {
    const kc = detail?.kafka_config
    if (kc) {
      setKafkaBootstrap(kc.bootstrap_servers)
      setKafkaProtocol(
        (kc.security_protocol as 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL') ||
          'PLAINTEXT',
      )
      setKafkaMechanism(kc.sasl_mechanism || 'NONE')
      setKafkaUsername(kc.sasl_username || '')
      setKafkaPassword('')
      setKafkaCaPem('')
    } else {
      setKafkaBootstrap('')
      setKafkaProtocol('PLAINTEXT')
      setKafkaMechanism('NONE')
      setKafkaUsername('')
      setKafkaPassword('')
      setKafkaCaPem('')
    }
  }, [detail?.service_name, detail?.kafka_config?.config_version])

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

  const upsertKafkaMutation = useMutation({
    mutationFn: (body: ServiceKafkaConfigUpsertRequest) =>
      upsertServiceKafkaConfig(serviceName!, body),
    onSuccess: () => {
      setKafkaPassword('')
      invalidateServiceQueries()
      toast.success(t('services.toast.kafkaSaved'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const deleteKafkaMutation = useMutation({
    mutationFn: () => deleteServiceKafkaConfig(serviceName!),
    onSuccess: () => {
      invalidateServiceQueries()
      toast.success(t('services.toast.kafkaCleared'))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleSaveKafkaConfig = (e: FormEvent) => {
    e.preventDefault()
    if (!serviceName || !kafkaBootstrap.trim()) return
    const payload: ServiceKafkaConfigUpsertRequest = {
      bootstrap_servers: kafkaBootstrap.trim(),
      security_protocol: kafkaProtocol,
      sasl_mechanism:
        kafkaMechanism === 'NONE'
          ? null
          : (kafkaMechanism as 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512'),
      sasl_username: kafkaUsername.trim() ? kafkaUsername.trim() : null,
      ssl_ca_pem: kafkaCaPem.trim() ? kafkaCaPem.trim() : null,
    }
    if (kafkaPassword.length > 0) {
      payload.sasl_password = kafkaPassword
    }
    upsertKafkaMutation.mutate(payload)
  }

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
              <TabsList className="grid w-full grid-cols-3">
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
                <TabsTrigger value="kafka" className="gap-1.5">
                  <Radio className="h-3.5 w-3.5" />
                  <span>{t('services.drawer.tabKafka')}</span>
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

              <TabsContent value="kafka" className="mt-4 space-y-4">
                <div className="flex items-center justify-between gap-2">
                  <p className="text-xs text-muted-foreground">{t('services.kafka.hint')}</p>
                  {detail?.kafka_config && (
                    <Badge variant="outline" className="font-mono text-[11px]">
                      v{detail.kafka_config.config_version}
                    </Badge>
                  )}
                </div>

                <form onSubmit={handleSaveKafkaConfig} className="space-y-3 rounded-md border p-3">
                  <div className="space-y-1.5">
                    <Label className="text-xs">{t('services.kafka.bootstrapServers')}</Label>
                    <Input
                      required
                      value={kafkaBootstrap}
                      onChange={(e) => setKafkaBootstrap(e.target.value)}
                      placeholder="kafka.example.com:9094"
                      className="font-mono text-xs"
                    />
                  </div>

                  <div className="grid grid-cols-2 gap-3">
                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.kafka.securityProtocol')}</Label>
                      <Select
                        value={kafkaProtocol}
                        onValueChange={(v) =>
                          setKafkaProtocol(
                            v as 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL',
                          )
                        }
                      >
                        <SelectTrigger className="font-mono text-xs">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="PLAINTEXT" className="font-mono text-xs">
                            PLAINTEXT
                          </SelectItem>
                          <SelectItem value="SSL" className="font-mono text-xs">
                            SSL
                          </SelectItem>
                          <SelectItem value="SASL_PLAINTEXT" className="font-mono text-xs">
                            SASL_PLAINTEXT
                          </SelectItem>
                          <SelectItem value="SASL_SSL" className="font-mono text-xs">
                            SASL_SSL
                          </SelectItem>
                        </SelectContent>
                      </Select>
                    </div>

                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.kafka.saslMechanism')}</Label>
                      <Select value={kafkaMechanism} onValueChange={setKafkaMechanism}>
                        <SelectTrigger className="font-mono text-xs">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="NONE" className="font-mono text-xs">
                            {t('services.kafka.noneOption')}
                          </SelectItem>
                          <SelectItem value="PLAIN" className="font-mono text-xs">
                            PLAIN
                          </SelectItem>
                          <SelectItem value="SCRAM-SHA-256" className="font-mono text-xs">
                            SCRAM-SHA-256
                          </SelectItem>
                          <SelectItem value="SCRAM-SHA-512" className="font-mono text-xs">
                            SCRAM-SHA-512
                          </SelectItem>
                        </SelectContent>
                      </Select>
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-3">
                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.kafka.saslUsername')}</Label>
                      <Input
                        value={kafkaUsername}
                        onChange={(e) => setKafkaUsername(e.target.value)}
                        placeholder="consumer-user"
                        className="font-mono text-xs"
                      />
                    </div>

                    <div className="space-y-1.5">
                      <Label className="text-xs">{t('services.kafka.saslPassword')}</Label>
                      <Input
                        type="password"
                        value={kafkaPassword}
                        onChange={(e) => setKafkaPassword(e.target.value)}
                        placeholder={
                          detail?.kafka_config?.has_sasl_password
                            ? t('services.kafka.passwordUnchangedPlaceholder')
                            : t('services.kafka.passwordPlaceholder')
                        }
                        className="font-mono text-xs"
                      />
                    </div>
                  </div>

                  <div className="space-y-1.5">
                    <Label className="text-xs">
                      {t('services.kafka.sslCaPem')}
                      {detail?.kafka_config?.has_ssl_ca_pem && (
                        <span className="ml-2 text-[11px] text-emerald-600 dark:text-emerald-400">
                          ({t('services.kafka.configured')})
                        </span>
                      )}
                    </Label>
                    <textarea
                      value={kafkaCaPem}
                      onChange={(e) => setKafkaCaPem(e.target.value)}
                      rows={3}
                      placeholder="-----BEGIN CERTIFICATE-----"
                      className="flex w-full rounded-md border border-input bg-transparent px-3 py-2 font-mono text-xs shadow-xs placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
                    />
                  </div>

                  <div className="flex items-center justify-between gap-2 pt-1">
                    {detail?.kafka_config ? (
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="text-destructive hover:text-destructive"
                        disabled={deleteKafkaMutation.isPending}
                        onClick={() => deleteKafkaMutation.mutate()}
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                        <span>{t('services.kafka.clear')}</span>
                      </Button>
                    ) : (
                      <span />
                    )}
                    <Button
                      type="submit"
                      size="sm"
                      disabled={upsertKafkaMutation.isPending || !kafkaBootstrap.trim()}
                    >
                      <span>{t('services.kafka.save')}</span>
                    </Button>
                  </div>
                </form>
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
