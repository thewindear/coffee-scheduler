import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate, useSearch } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import { AlertTriangle, Info, Plus, RefreshCw, ShieldAlert, Trash2 } from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type SubscriptionResponse,
  listSubscriptions,
  updateSubscriptionEnabled,
} from '@/api/subscriptions'
import { DataTable } from '@/components/common/DataTable'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { isAdmin } from '@/lib/permissions'
import type { SubscriptionsSearch } from '@/routes/router'
import { useAuthStore } from '@/stores/authStore'
import { CreateSubscriptionDialog } from './CreateSubscriptionDialog'
import { DeleteSubscriptionDialog } from './DeleteSubscriptionDialog'

function subscriptionRowKey(row: SubscriptionResponse): string {
  return `${row.business_id}\u0000${row.event_type}\u0000${row.recipient_service}\u0000${row.step}`
}

export function SubscriptionsPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)
  const navigate = useNavigate()
  const search = useSearch({ strict: false }) as SubscriptionsSearch

  const [businessInput, setBusinessInput] = useState(search.business_id ?? '')
  const [eventTypeInput, setEventTypeInput] = useState(search.event_type ?? '')
  const [appliedBusiness, setAppliedBusiness] = useState(search.business_id ?? '')
  const [appliedEventType, setAppliedEventType] = useState(search.event_type ?? '')
  const [createOpen, setCreateOpen] = useState(false)
  const [deleteTarget, setDeleteTarget] = useState<SubscriptionResponse | null>(null)
  const [togglingKey, setTogglingKey] = useState<string | null>(null)

  useEffect(() => {
    const nextBiz = search.business_id ?? ''
    const nextEvt = search.event_type ?? ''
    setBusinessInput(nextBiz)
    setEventTypeInput(nextEvt)
    setAppliedBusiness(nextBiz)
    setAppliedEventType(nextEvt)
  }, [search.business_id, search.event_type])

  const queryParams = useMemo(() => {
    const params: { business_id?: string; event_type?: string } = {}
    if (appliedBusiness.trim()) params.business_id = appliedBusiness.trim()
    if (appliedEventType.trim()) params.event_type = appliedEventType.trim()
    return params
  }, [appliedBusiness, appliedEventType])

  const subscriptionsQuery = useQuery({
    queryKey: ['subscriptions', queryParams],
    queryFn: () => listSubscriptions(queryParams),
    enabled: admin,
  })

  const toggleMutation = useMutation({
    mutationFn: ({ sub, nextEnabled }: { sub: SubscriptionResponse; nextEnabled: boolean }) =>
      updateSubscriptionEnabled(sub.business_id, sub.event_type, sub.recipient_service, sub.step, {
        enabled: nextEnabled,
      }),
    onMutate: ({ sub }) => {
      setTogglingKey(subscriptionRowKey(sub))
    },
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: ['subscriptions'] })
      toast.success(
        updated.enabled
          ? t('subscriptions.toast.toggledOn', {
              service: updated.recipient_service,
              step: updated.step,
            })
          : t('subscriptions.toast.toggledOff', {
              service: updated.recipient_service,
              step: updated.step,
            }),
      )
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
    onSettled: () => {
      setTogglingKey(null)
    },
  })

  const handleFilterSubmit = (e: FormEvent) => {
    e.preventDefault()
    const nextBiz = businessInput.trim()
    const nextEvt = eventTypeInput.trim()
    setAppliedBusiness(nextBiz)
    setAppliedEventType(nextEvt)
    void navigate({
      to: '/admin/subscriptions',
      search: {
        business_id: nextBiz || undefined,
        event_type: nextEvt || undefined,
      },
      replace: true,
    })
  }

  const handleResetFilters = () => {
    setBusinessInput('')
    setEventTypeInput('')
    setAppliedBusiness('')
    setAppliedEventType('')
    void navigate({
      to: '/admin/subscriptions',
      search: {},
      replace: true,
    })
  }

  const columns = useMemo<ColumnDef<SubscriptionResponse>[]>(
    () => [
      {
        accessorKey: 'business_id',
        header: t('subscriptions.columns.businessId'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs"
            title={row.original.business_id}
          >
            {row.original.business_id}
          </span>
        ),
      },
      {
        accessorKey: 'event_type',
        header: t('subscriptions.columns.eventType'),
        cell: ({ row }) => (
          <span
            className="font-mono text-xs font-medium"
            title={row.original.event_type}
          >
            {row.original.event_type}
          </span>
        ),
      },
      {
        accessorKey: 'recipient_service',
        header: t('subscriptions.columns.recipientService'),
        cell: ({ row }) => (
          <span
            className="text-xs font-medium"
            title={row.original.recipient_service}
          >
            {row.original.recipient_service}
          </span>
        ),
      },
      {
        accessorKey: 'step',
        header: t('subscriptions.columns.step'),
        cell: ({ row }) => (
          <span className="font-mono text-xs" title={row.original.step}>
            {row.original.step}
          </span>
        ),
      },
      {
        accessorKey: 'delivery_mode',
        header: t('subscriptions.columns.deliveryMode'),
        cell: ({ row }) => (
          <Badge
            variant={row.original.delivery_mode === 'kafka' ? 'default' : 'outline'}
            className="font-mono text-[11px]"
          >
            {row.original.delivery_mode}
          </Badge>
        ),
      },
      {
        id: 'target',
        header: t('subscriptions.columns.target'),
        cell: ({ row }) =>
          row.original.delivery_mode === 'kafka' ? (
            <div className="flex items-center gap-1.5 font-mono text-xs">
              <span title={row.original.kafka_topic || undefined}>
                {row.original.kafka_topic || '-'}
              </span>
              <span className="text-muted-foreground">/</span>
              <span
                className="text-[11px] text-muted-foreground"
                title={row.original.kafka_group_id || undefined}
              >
                {row.original.kafka_group_id || '-'}
              </span>
            </div>
          ) : row.original.delivery_mode === 'webhook' ? (
            <div className="flex items-center gap-1.5 font-mono text-xs">
              <span className="max-w-lg truncate" title={row.original.webhook_url || undefined}>
                {row.original.webhook_url || '-'}
              </span>
              {row.original.has_webhook_secret && (
                <Badge variant="secondary" className="text-[10px]">
                  {t('subscriptions.columns.secretConfigured')}
                </Badge>
              )}
            </div>
          ) : row.original.queue ? (
            <Link
              to="/queues"
              search={{ search: row.original.queue }}
              onClick={(e) => e.stopPropagation()}
            >
              <Badge
                variant="outline"
                className="cursor-pointer font-mono text-xs hover:bg-accent hover:underline"
                title={t('subscriptions.columns.queueLinkTitle', { queue: row.original.queue })}
              >
                {row.original.queue}
              </Badge>
            </Link>
          ) : (
            <span className="text-xs text-muted-foreground">-</span>
          ),
      },
      {
        accessorKey: 'enabled',
        header: t('subscriptions.columns.enabled'),
        cell: ({ row }) => {
          const sub = row.original
          const rowKey = subscriptionRowKey(sub)
          const busy = togglingKey === rowKey
          return (
            <div className="flex items-center gap-2">
              <Switch
                checked={sub.enabled}
                disabled={busy}
                aria-label={`${sub.recipient_service}:${sub.step}`}
                onCheckedChange={(checked) =>
                  toggleMutation.mutate({ sub, nextEnabled: checked })
                }
              />
              <Badge variant={sub.enabled ? 'default' : 'secondary'} className="text-[11px]">
                {sub.enabled ? t('common.enabled') : t('common.disabled')}
              </Badge>
            </div>
          )
        },
      },
      {
        id: 'actions',
        header: t('common.actions'),
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="text-destructive hover:text-destructive"
            onClick={(e) => {
              e.stopPropagation()
              setDeleteTarget(row.original)
            }}
          >
            <Trash2 className="h-3.5 w-3.5" />
            <span>{t('common.delete')}</span>
          </Button>
        ),
      },
    ],
    [t, togglingKey, toggleMutation],
  )

  if (!admin) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('subscriptions.permissionDeniedTitle')}</CardTitle>
          </div>
          <CardDescription>{t('subscriptions.permissionDeniedDesc')}</CardDescription>
        </CardHeader>
        <CardContent>
          <div className="text-sm text-muted-foreground">
            {t('placeholder.requiredPermission')}:{' '}
            <code className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-foreground">
              administrator
            </code>
          </div>
        </CardContent>
      </Card>
    )
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">{t('subscriptions.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('subscriptions.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void subscriptionsQuery.refetch()}
            disabled={subscriptionsQuery.isFetching}
          >
            <RefreshCw className={`h-4 w-4 ${subscriptionsQuery.isFetching ? 'animate-spin' : ''}`} />
            <span>{t('common.refresh')}</span>
          </Button>
          <Button type="button" size="sm" onClick={() => setCreateOpen(true)}>
            <Plus className="h-4 w-4" />
            <span>{t('subscriptions.create')}</span>
          </Button>
        </div>
      </div>

      <div className="flex items-start gap-2.5 rounded-lg border border-sky-500/30 bg-sky-500/5 px-3.5 py-2.5 text-xs text-foreground">
        <Info className="mt-0.5 h-4 w-4 shrink-0 text-sky-600 dark:text-sky-400" />
        <span>{t('subscriptions.notice')}</span>
      </div>

      <form
        onSubmit={handleFilterSubmit}
        className="flex flex-wrap items-center gap-2 rounded-lg border bg-card p-3"
      >
        <Input
          value={businessInput}
          onChange={(e) => setBusinessInput(e.target.value)}
          placeholder={t('subscriptions.filters.businessIdPlaceholder')}
          className="h-9 w-52"
        />
        <Input
          value={eventTypeInput}
          onChange={(e) => setEventTypeInput(e.target.value)}
          placeholder={t('subscriptions.filters.eventTypePlaceholder')}
          className="h-9 w-52"
        />
        <Button type="submit" variant="secondary" size="sm">
          {t('subscriptions.filters.search')}
        </Button>
        {(appliedBusiness || appliedEventType) && (
          <Button type="button" variant="ghost" size="sm" onClick={handleResetFilters}>
            {t('subscriptions.filters.reset')}
          </Button>
        )}
      </form>

      {subscriptionsQuery.isError && (
        <div
          role="alert"
          className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive"
        >
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>
              {extractApiDetail(subscriptionsQuery.error, t('subscriptions.errorBanner'))}
            </span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void subscriptionsQuery.refetch()}
          >
            {t('subscriptions.retry')}
          </Button>
        </div>
      )}

      <DataTable
        columns={columns}
        data={subscriptionsQuery.data ?? []}
        isLoading={subscriptionsQuery.isLoading}
        getRowId={(row) =>
          `${row.business_id}:${row.event_type}:${row.recipient_service}:${row.step}`
        }
      />

      <CreateSubscriptionDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        initialBusinessId={appliedBusiness || undefined}
        initialEventType={appliedEventType || undefined}
      />

      <DeleteSubscriptionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) setDeleteTarget(null)
        }}
        subscription={deleteTarget}
      />
    </div>
  )
}
