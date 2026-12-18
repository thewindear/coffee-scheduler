import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import type { ColumnDef } from '@tanstack/react-table'
import {
  AlertTriangle,
  KeyRound,
  Pencil,
  Plus,
  RefreshCw,
  Search,
  ShieldAlert,
  Trash2,
  X,
} from 'lucide-react'
import { type FormEvent, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type ServiceSummaryResponse,
  deleteService,
  listServices,
} from '@/api/services'
import { DataTable } from '@/components/common/DataTable'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'
import { isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { ServiceDetailDrawer } from './ServiceDetailDrawer'
import { ServiceFormDialog } from './ServiceFormDialog'

export function ServicesPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)

  const [searchInput, setSearchInput] = useState('')
  const [businessInput, setBusinessInput] = useState('')
  const [roleFilter, setRoleFilter] = useState<'all' | 'admin' | 'service'>('all')

  const [appliedSearch, setAppliedSearch] = useState('')
  const [appliedBusiness, setAppliedBusiness] = useState('')

  const [formOpen, setFormOpen] = useState(false)
  const [editingService, setEditingService] = useState<ServiceSummaryResponse | null>(null)
  const [selectedServiceName, setSelectedServiceName] = useState<string | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<ServiceSummaryResponse | null>(null)

  const queryParams = useMemo(() => {
    const params: { business_id?: string; administrator?: boolean; search?: string } = {}
    if (appliedBusiness.trim()) params.business_id = appliedBusiness.trim()
    if (appliedSearch.trim()) params.search = appliedSearch.trim()
    if (roleFilter === 'admin') params.administrator = true
    if (roleFilter === 'service') params.administrator = false
    return params
  }, [appliedBusiness, appliedSearch, roleFilter])

  const servicesQuery = useQuery({
    queryKey: ['services', queryParams],
    queryFn: () => listServices(queryParams),
    enabled: admin,
  })

  const deleteMutation = useMutation({
    mutationFn: (serviceName: string) => deleteService(serviceName),
    onSuccess: (_, serviceName) => {
      void queryClient.invalidateQueries({ queryKey: ['services'] })
      if (selectedServiceName === serviceName) {
        setSelectedServiceName(null)
      }
      setDeleteTarget(null)
      toast.success(t('services.toast.deleted', { service: serviceName }))
    },
    onError: (err) => {
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleFilterSubmit = (e: FormEvent) => {
    e.preventDefault()
    setAppliedSearch(searchInput)
    setAppliedBusiness(businessInput)
  }

  const handleResetFilters = () => {
    setSearchInput('')
    setBusinessInput('')
    setRoleFilter('all')
    setAppliedSearch('')
    setAppliedBusiness('')
  }

  const columns = useMemo<ColumnDef<ServiceSummaryResponse>[]>(
    () => [
      {
        accessorKey: 'service_name',
        header: () => t('services.columns.serviceName'),
        cell: ({ row }) => {
          const isCurrent = row.original.service_name === identity?.service_name
          return (
            <div className="flex items-center gap-2">
              <span
                className="max-w-48 truncate font-mono text-xs font-medium"
                title={row.original.service_name}
              >
                {row.original.service_name}
              </span>
              {row.original.kafka_configured && (
                <Badge variant="outline" className="font-mono text-[10px]">
                  Kafka
                </Badge>
              )}
              {isCurrent && (
                <Badge variant="outline" className="text-[10px]">
                  {t('services.currentAccount')}
                </Badge>
              )}
            </div>
          )
        },
      },
      {
        accessorKey: 'business_id',
        header: () => t('services.columns.businessId'),
        cell: ({ row }) => (
          <span
            className="block max-w-36 truncate font-mono text-xs text-muted-foreground"
            title={row.original.business_id || t('auth.globalScope')}
          >
            {row.original.business_id || t('auth.globalScope')}
          </span>
        ),
      },
      {
        accessorKey: 'administrator',
        header: () => t('services.columns.role'),
        cell: ({ row }) =>
          row.original.administrator ? (
            <Badge>{t('common.admin')}</Badge>
          ) : (
            <Badge variant="secondary">{t('common.service')}</Badge>
          ),
      },
      {
        id: 'credentials',
        header: () => t('services.columns.credentials'),
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">
            {row.original.active_credential_count} / {row.original.total_credential_count}
          </span>
        ),
      },
      {
        accessorKey: 'grant_count',
        header: () => t('services.columns.grants'),
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums">{row.original.grant_count}</span>
        ),
      },
      {
        id: 'actions',
        header: () => t('common.actions'),
        cell: ({ row }) => {
          const item = row.original
          const isSelf = item.service_name === identity?.service_name
          return (
            <div className="flex items-center gap-1.5">
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 px-2.5 text-xs"
                onClick={() => setSelectedServiceName(item.service_name)}
              >
                <KeyRound className="h-3 w-3" />
                <span>{t('services.actions.manage')}</span>
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 px-2 text-xs"
                onClick={() => {
                  setEditingService(item)
                  setFormOpen(true)
                }}
              >
                <Pencil className="h-3 w-3" />
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 px-2 text-xs text-destructive hover:text-destructive"
                disabled={isSelf}
                title={isSelf ? t('services.actions.cannotDeleteSelf') : undefined}
                onClick={() => setDeleteTarget(item)}
              >
                <Trash2 className="h-3 w-3" />
              </Button>
            </div>
          )
        },
      },
    ],
    [t, identity?.service_name],
  )

  if (!admin) {
    return (
      <Card>
        <CardHeader>
          <div className="flex items-center gap-2 text-destructive">
            <ShieldAlert className="h-5 w-5" />
            <CardTitle>{t('services.noPermissionTitle')}</CardTitle>
          </div>
          <CardDescription>{t('services.noPermissionDesc')}</CardDescription>
        </CardHeader>
      </Card>
    )
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight">{t('services.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('services.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Badge variant="secondary" className="font-mono text-xs">
            {t('services.totalCount', { count: servicesQuery.data?.length ?? 0 })}
          </Badge>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void servicesQuery.refetch()}
            disabled={servicesQuery.isFetching}
          >
            <RefreshCw className={cn('h-4 w-4', servicesQuery.isFetching && 'animate-spin')} />
            <span>{t('common.refresh')}</span>
          </Button>
          <Button
            type="button"
            size="sm"
            onClick={() => {
              setEditingService(null)
              setFormOpen(true)
            }}
          >
            <Plus className="h-4 w-4" />
            <span>{t('services.createButton')}</span>
          </Button>
        </div>
      </div>

      {servicesQuery.isError && (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive">
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{t('services.errorBanner')}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void servicesQuery.refetch()}
          >
            {t('common.refresh')}
          </Button>
        </div>
      )}

      <form onSubmit={handleFilterSubmit} className="flex flex-wrap items-center gap-2">
        <div className="relative w-full sm:w-56">
          <Search className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-muted-foreground" />
          <Input
            value={searchInput}
            onChange={(e) => setSearchInput(e.target.value)}
            placeholder={t('services.filters.searchPlaceholder')}
            className="pl-9 font-mono text-sm"
          />
        </div>
        <Input
          value={businessInput}
          onChange={(e) => setBusinessInput(e.target.value)}
          placeholder={t('services.filters.businessPlaceholder')}
          className="w-full font-mono text-sm sm:w-44"
        />
        <Select
          value={roleFilter}
          onValueChange={(value) => setRoleFilter(value as 'all' | 'admin' | 'service')}
        >
          <SelectTrigger className="w-full text-sm sm:w-36">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">{t('services.filters.roleAll')}</SelectItem>
            <SelectItem value="admin">{t('common.admin')}</SelectItem>
            <SelectItem value="service">{t('common.service')}</SelectItem>
          </SelectContent>
        </Select>
        <Button type="submit" variant="secondary" size="sm">
          {t('services.filters.apply')}
        </Button>
        {(appliedSearch || appliedBusiness || roleFilter !== 'all') && (
          <Button type="button" variant="ghost" size="sm" onClick={handleResetFilters}>
            <X className="h-4 w-4" />
            <span>{t('services.filters.reset')}</span>
          </Button>
        )}
      </form>

      <DataTable
        columns={columns}
        data={servicesQuery.data ?? []}
        isLoading={servicesQuery.isLoading}
        emptyText={t('services.empty')}
        getRowId={(row) => row.service_name}
      />

      <ServiceFormDialog
        open={formOpen}
        onOpenChange={setFormOpen}
        editingService={editingService}
        currentServiceName={identity?.service_name}
        onCreated={(detail) => setSelectedServiceName(detail.service_name)}
      />

      <ServiceDetailDrawer
        serviceName={selectedServiceName}
        currentCredentialId={identity?.credential_id}
        onClose={() => setSelectedServiceName(null)}
      />

      <Dialog open={Boolean(deleteTarget)} onOpenChange={(open) => !open && setDeleteTarget(null)}>
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>{t('services.deleteDialog.title')}</DialogTitle>
            <DialogDescription>
              {t('services.deleteDialog.description', {
                service: deleteTarget?.service_name ?? '',
              })}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setDeleteTarget(null)}
              disabled={deleteMutation.isPending}
            >
              {t('common.cancel')}
            </Button>
            <Button
              type="button"
              variant="destructive"
              disabled={deleteMutation.isPending || !deleteTarget}
              onClick={() => deleteTarget && deleteMutation.mutate(deleteTarget.service_name)}
            >
              {t('common.delete')}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  )
}
