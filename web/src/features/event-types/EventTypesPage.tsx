import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useNavigate, useSearch } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import axios from 'axios'
import { AlertTriangle, ArrowRight, Pencil, Plus, RefreshCw, ShieldAlert, Trash2 } from 'lucide-react'
import { type FormEvent, useEffect, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type EventTypeConfigResponse,
  deleteEventType,
  listEventTypes,
} from '@/api/event-types'
import { DataTable } from '@/components/common/DataTable'
import { TimeDisplay } from '@/components/common/TimeDisplay'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { CreateSubscriptionDialog } from '@/features/subscriptions/CreateSubscriptionDialog'
import { isAdmin } from '@/lib/permissions'
import type { EventTypesSearch } from '@/routes/router'
import { useAuthStore } from '@/stores/authStore'
import { EventTypeDrawer } from './EventTypeDrawer'

function normalizeUtcIso(iso: string): string {
  if (!iso) return iso
  return /Z$|[+-]\d{2}:\d{2}$/.test(iso) ? iso : `${iso}Z`
}

export function EventTypesPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)
  const navigate = useNavigate()
  const search = useSearch({ strict: false }) as EventTypesSearch

  const [businessInput, setBusinessInput] = useState(search.business_id ?? '')
  const [eventTypeInput, setEventTypeInput] = useState(search.event_type ?? '')
  const [appliedBusiness, setAppliedBusiness] = useState(search.business_id ?? '')
  const [appliedEventType, setAppliedEventType] = useState(search.event_type ?? '')

  useEffect(() => {
    const nextBiz = search.business_id ?? ''
    const nextEvt = search.event_type ?? ''
    setBusinessInput(nextBiz)
    setEventTypeInput(nextEvt)
    setAppliedBusiness(nextBiz)
    setAppliedEventType(nextEvt)
  }, [search.business_id, search.event_type])

  const [drawerOpen, setDrawerOpen] = useState(false)
  const [editingConfig, setEditingConfig] = useState<EventTypeConfigResponse | null>(null)
  const [quickSubTarget, setQuickSubTarget] = useState<{
    business_id: string
    event_type: string
  } | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<EventTypeConfigResponse | null>(null)
  const [deleteConflictDetail, setDeleteConflictDetail] = useState<string | null>(null)

  const queryParams = useMemo(() => {
    const params: { business_id?: string; event_type?: string } = {}
    if (appliedBusiness.trim()) params.business_id = appliedBusiness.trim()
    if (appliedEventType.trim()) params.event_type = appliedEventType.trim()
    return params
  }, [appliedBusiness, appliedEventType])

  const eventTypesQuery = useQuery({
    queryKey: ['event-types', queryParams],
    queryFn: () => listEventTypes(queryParams),
    enabled: admin,
  })

  const deleteMutation = useMutation({
    mutationFn: (cfg: EventTypeConfigResponse) => deleteEventType(cfg.business_id, cfg.event_type),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['event-types'] })
      toast.success(t('eventTypes.toast.deleted'))
      setDeleteConflictDetail(null)
      setDeleteTarget(null)
    },
    onError: (err) => {
      if (axios.isAxiosError(err) && err.response?.status === 409) {
        setDeleteConflictDetail(extractApiDetail(err, t('eventTypes.deleteDialog.conflictTitle')))
        return
      }
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleFilterSubmit = (e: FormEvent) => {
    e.preventDefault()
    const nextBiz = businessInput.trim()
    const nextEvt = eventTypeInput.trim()
    setAppliedBusiness(nextBiz)
    setAppliedEventType(nextEvt)
    void navigate({
      to: '/admin/event-types',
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
      to: '/admin/event-types',
      search: {},
      replace: true,
    })
  }

  const handleOpenCreate = () => {
    setEditingConfig(null)
    setDrawerOpen(true)
  }

  const handleOpenEdit = (cfg: EventTypeConfigResponse) => {
    setEditingConfig(cfg)
    setDrawerOpen(true)
  }

  const handleOpenDelete = (cfg: EventTypeConfigResponse) => {
    setDeleteConflictDetail(null)
    setDeleteTarget(cfg)
  }

  const columns = useMemo<ColumnDef<EventTypeConfigResponse>[]>(
    () => [
      {
        accessorKey: 'business_id',
        header: t('eventTypes.columns.businessId'),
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
        header: t('eventTypes.columns.eventType'),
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
        accessorKey: 'enabled',
        header: t('eventTypes.columns.enabled'),
        cell: ({ row }) => (
          <Badge variant={row.original.enabled ? 'default' : 'secondary'} className="whitespace-nowrap">
            {row.original.enabled ? t('common.enabled') : t('common.disabled')}
          </Badge>
        ),
      },
      {
        accessorKey: 'bound_queues',
        header: t('eventTypes.columns.boundQueues'),
        cell: ({ row }) =>
          row.original.bound_queues.length > 0 ? (
            <div className="flex items-center gap-1">
              {row.original.bound_queues.map((q) => (
                <Link key={q} to="/queues" search={{ search: q }}>
                  <Badge
                    variant="secondary"
                    title={q}
                    className="cursor-pointer font-mono text-[11px] hover:bg-secondary/80 hover:underline"
                  >
                    {q}
                  </Badge>
                </Link>
              ))}
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">-</span>
          ),
      },
      {
        accessorKey: 'delivery_modes',
        header: t('eventTypes.columns.deliveryModes'),
        cell: ({ row }) =>
          row.original.delivery_modes.length > 0 ? (
            <div className="flex items-center gap-1">
              {row.original.delivery_modes.includes('kafka') && (
                <Badge variant="outline" className="whitespace-nowrap px-1.5 py-0 text-[11px]">
                  {t('queues.form.deliveryModeKafka')}
                </Badge>
              )}
              {row.original.delivery_modes.includes('queue') && (
                <Badge variant="outline" className="whitespace-nowrap px-1.5 py-0 text-[11px]">
                  {t('queues.form.deliveryModeQueue')}
                </Badge>
              )}
              {row.original.delivery_modes.includes('webhook') && (
                <Badge variant="outline" className="whitespace-nowrap px-1.5 py-0 text-[11px]">
                  {t('queues.form.deliveryModeWebhook')}
                </Badge>
              )}
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">-</span>
          ),
      },
      {
        accessorKey: 'kafka_topic',
        header: t('eventTypes.columns.kafkaTopic'),
        cell: ({ row }) => {
          const topic =
            row.original.kafka_topic ||
            `cs.events.${row.original.business_id}.${row.original.event_type}`
          return (
            <span
              className="font-mono text-xs text-muted-foreground"
              title={topic}
            >
              {topic}
            </span>
          )
        },
      },
      {
        accessorKey: 'kafka_partitions',
        header: t('eventTypes.columns.kafkaPartitions'),
        cell: ({ row }) => (
          <span className="whitespace-nowrap tabular-nums text-xs">
            {row.original.kafka_partitions != null ? (
              row.original.kafka_partitions
            ) : (
              <span className="text-muted-foreground">3 (default)</span>
            )}
          </span>
        ),
      },
      {
        accessorKey: 'artifact_retention_seconds',
        header: t('eventTypes.columns.retention'),
        cell: ({ row }) => (
          <span className="whitespace-nowrap tabular-nums text-xs">
            {row.original.artifact_retention_seconds ?? '-'}
          </span>
        ),
      },
      {
        accessorKey: 'e2e_timeout_seconds',
        header: t('eventTypes.columns.e2eTimeout'),
        cell: ({ row }) => (
          <span className="whitespace-nowrap tabular-nums text-xs">
            {row.original.e2e_timeout_seconds ?? '-'}
          </span>
        ),
      },
      {
        accessorKey: 'updated_at',
        header: t('eventTypes.columns.updatedAt'),
        cell: ({ row }) => (
          <TimeDisplay
            value={normalizeUtcIso(row.original.updated_at)}
            className="whitespace-nowrap text-xs"
          />
        ),
      },
      {
        id: 'actions',
        header: t('common.actions'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1 whitespace-nowrap">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={() =>
                setQuickSubTarget({
                  business_id: row.original.business_id,
                  event_type: row.original.event_type,
                })
              }
            >
              <Plus className="h-3.5 w-3.5" />
              <span>{t('eventTypes.addSubscriptionAction')}</span>
            </Button>
            <Button asChild type="button" variant="ghost" size="sm">
              <Link
                to="/admin/subscriptions"
                search={{
                  business_id: row.original.business_id,
                  event_type: row.original.event_type,
                }}
              >
                <span>{t('queues.form.manageSubscriptions')}</span>
              </Link>
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={() => handleOpenEdit(row.original)}
            >
              <Pencil className="h-3.5 w-3.5" />
              <span>{t('eventTypes.editAction')}</span>
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="text-destructive hover:text-destructive"
              onClick={() => handleOpenDelete(row.original)}
            >
              <Trash2 className="h-3.5 w-3.5" />
              <span>{t('common.delete')}</span>
            </Button>
          </div>
        ),
      },
    ],
    [t],
  )

  if (!admin) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('eventTypes.permissionDeniedTitle')}</CardTitle>
          </div>
          <CardDescription>{t('eventTypes.permissionDeniedDesc')}</CardDescription>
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
          <h1 className="text-xl font-semibold tracking-tight">{t('eventTypes.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('eventTypes.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void eventTypesQuery.refetch()}
            disabled={eventTypesQuery.isFetching}
          >
            <RefreshCw className={`h-4 w-4 ${eventTypesQuery.isFetching ? 'animate-spin' : ''}`} />
            <span>{t('common.refresh')}</span>
          </Button>
          <Button type="button" size="sm" onClick={handleOpenCreate}>
            <Plus className="h-4 w-4" />
            <span>{t('eventTypes.create')}</span>
          </Button>
        </div>
      </div>

      <form
        onSubmit={handleFilterSubmit}
        className="flex flex-wrap items-center gap-2 rounded-lg border bg-card p-3"
      >
        <Input
          value={businessInput}
          onChange={(e) => setBusinessInput(e.target.value)}
          placeholder={t('eventTypes.filters.businessIdPlaceholder')}
          className="h-9 w-52"
        />
        <Input
          value={eventTypeInput}
          onChange={(e) => setEventTypeInput(e.target.value)}
          placeholder={t('eventTypes.filters.eventTypePlaceholder')}
          className="h-9 w-52"
        />
        <Button type="submit" variant="secondary" size="sm">
          {t('eventTypes.filters.search')}
        </Button>
        {(appliedBusiness || appliedEventType) && (
          <Button type="button" variant="ghost" size="sm" onClick={handleResetFilters}>
            {t('eventTypes.filters.reset')}
          </Button>
        )}
      </form>

      {eventTypesQuery.isError && (
        <div
          role="alert"
          className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive"
        >
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{extractApiDetail(eventTypesQuery.error, t('eventTypes.errorBanner'))}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void eventTypesQuery.refetch()}
          >
            {t('eventTypes.retry')}
          </Button>
        </div>
      )}

      <DataTable
        columns={columns}
        data={eventTypesQuery.data ?? []}
        isLoading={eventTypesQuery.isLoading}
        getRowId={(row) => `${row.business_id}:${row.event_type}`}
      />

      <EventTypeDrawer
        open={drawerOpen}
        onOpenChange={setDrawerOpen}
        editingConfig={editingConfig}
        onAddSubscription={setQuickSubTarget}
        suppressOutsideDismiss={quickSubTarget !== null}
      />

      <CreateSubscriptionDialog
        open={quickSubTarget !== null}
        onOpenChange={(open) => {
          if (!open) setQuickSubTarget(null)
        }}
        initialBusinessId={quickSubTarget?.business_id}
        initialEventType={quickSubTarget?.event_type}
        lockEventContext
      />

      <Dialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null)
            setDeleteConflictDetail(null)
          }
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>{t('eventTypes.deleteDialog.title')}</DialogTitle>
            <DialogDescription>
              {t('eventTypes.deleteDialog.description', {
                businessId: deleteTarget?.business_id ?? '',
                eventType: deleteTarget?.event_type ?? '',
              })}
            </DialogDescription>
          </DialogHeader>

          {deleteConflictDetail && (
            <div className="space-y-2 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-xs text-destructive">
              <div className="flex items-center gap-2 font-semibold">
                <AlertTriangle className="h-4 w-4 shrink-0" />
                <span>{t('eventTypes.deleteDialog.conflictTitle')}</span>
              </div>
              <p className="text-foreground/90">
                {t('eventTypes.deleteDialog.conflictGuide', {
                  businessId: deleteTarget?.business_id ?? '',
                  eventType: deleteTarget?.event_type ?? '',
                })}
              </p>
              <p className="font-mono text-[11px] opacity-90">{deleteConflictDetail}</p>
              <div>
                <Button asChild type="button" variant="outline" size="sm">
                  <Link
                    to="/admin/subscriptions"
                    search={{
                      business_id: deleteTarget?.business_id || undefined,
                      event_type: deleteTarget?.event_type || undefined,
                    }}
                    onClick={() => {
                      setDeleteTarget(null)
                      setDeleteConflictDetail(null)
                    }}
                  >
                    <span>{t('eventTypes.deleteDialog.goToSubscriptions')}</span>
                    <ArrowRight className="h-3.5 w-3.5" />
                  </Link>
                </Button>
              </div>
            </div>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                setDeleteTarget(null)
                setDeleteConflictDetail(null)
              }}
              disabled={deleteMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={deleteMutation.isPending || !deleteTarget}
              onClick={() => deleteTarget && deleteMutation.mutate(deleteTarget)}
            >
              {deleteMutation.isPending ? t('common.loading') : t('common.delete')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
