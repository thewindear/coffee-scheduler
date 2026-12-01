import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Link } from '@tanstack/react-router'
import type { ColumnDef } from '@tanstack/react-table'
import axios from 'axios'
import { AlertTriangle, ArrowRight, Pencil, Plus, RefreshCw, ShieldAlert, Trash2 } from 'lucide-react'
import { type FormEvent, useMemo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type TaskTypeConfigResponse,
  deleteTaskType,
  listTaskTypes,
} from '@/api/task-types'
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
import { isAdmin } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'
import { TaskTypeDrawer } from './TaskTypeDrawer'

function normalizeUtcIso(iso: string): string {
  if (!iso) return iso
  return /Z$|[+-]\d{2}:\d{2}$/.test(iso) ? iso : `${iso}Z`
}

export function TaskTypesPage() {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const identity = useAuthStore((s) => s.identity)
  const admin = isAdmin(identity)

  const [businessInput, setBusinessInput] = useState('')
  const [taskTypeInput, setTaskTypeInput] = useState('')
  const [appliedBusiness, setAppliedBusiness] = useState('')
  const [appliedTaskType, setAppliedTaskType] = useState('')

  const [drawerOpen, setDrawerOpen] = useState(false)
  const [editingConfig, setEditingConfig] = useState<TaskTypeConfigResponse | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<TaskTypeConfigResponse | null>(null)
  const [deleteConflictDetail, setDeleteConflictDetail] = useState<string | null>(null)

  const queryParams = useMemo(() => {
    const params: { business_id?: string; task_type?: string } = {}
    if (appliedBusiness.trim()) params.business_id = appliedBusiness.trim()
    if (appliedTaskType.trim()) params.task_type = appliedTaskType.trim()
    return params
  }, [appliedBusiness, appliedTaskType])

  const taskTypesQuery = useQuery({
    queryKey: ['task-types', queryParams],
    queryFn: () => listTaskTypes(queryParams),
    enabled: admin,
  })

  const deleteMutation = useMutation({
    mutationFn: (cfg: TaskTypeConfigResponse) => deleteTaskType(cfg.business_id, cfg.task_type),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['task-types'] })
      toast.success(t('taskTypes.toast.deleted'))
      setDeleteConflictDetail(null)
      setDeleteTarget(null)
    },
    onError: (err) => {
      if (axios.isAxiosError(err) && err.response?.status === 409) {
        setDeleteConflictDetail(extractApiDetail(err, t('taskTypes.deleteDialog.conflictTitle')))
        return
      }
      toast.error(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleFilterSubmit = (e: FormEvent) => {
    e.preventDefault()
    setAppliedBusiness(businessInput)
    setAppliedTaskType(taskTypeInput)
  }

  const handleResetFilters = () => {
    setBusinessInput('')
    setTaskTypeInput('')
    setAppliedBusiness('')
    setAppliedTaskType('')
  }

  const handleOpenCreate = () => {
    setEditingConfig(null)
    setDrawerOpen(true)
  }

  const handleOpenEdit = (cfg: TaskTypeConfigResponse) => {
    setEditingConfig(cfg)
    setDrawerOpen(true)
  }

  const handleOpenDelete = (cfg: TaskTypeConfigResponse) => {
    setDeleteConflictDetail(null)
    setDeleteTarget(cfg)
  }

  const columns = useMemo<ColumnDef<TaskTypeConfigResponse>[]>(
    () => [
      {
        accessorKey: 'business_id',
        header: t('taskTypes.columns.businessId'),
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.business_id}</span>,
      },
      {
        accessorKey: 'task_type',
        header: t('taskTypes.columns.taskType'),
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium">{row.original.task_type}</span>
        ),
      },
      {
        accessorKey: 'queue',
        header: t('taskTypes.columns.queue'),
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.queue}
          </Badge>
        ),
      },
      {
        accessorKey: 'delivery_enabled',
        header: t('taskTypes.columns.deliveryEnabled'),
        cell: ({ row }) => (
          <Badge variant={row.original.delivery_enabled ? 'default' : 'secondary'}>
            {row.original.delivery_enabled ? t('common.enabled') : t('common.disabled')}
          </Badge>
        ),
      },
      {
        id: 'rules',
        header: t('taskTypes.columns.rulesSummary'),
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">
            {t('taskTypes.rulesCount', {
              defaults: row.original.default_services.length,
              shared: row.original.shared_grants.length,
            })}
          </span>
        ),
      },
      {
        accessorKey: 'artifact_retention_seconds',
        header: t('taskTypes.columns.retention'),
        cell: ({ row }) => (
          <span className="tabular-nums text-xs">
            {row.original.artifact_retention_seconds ?? '-'}
          </span>
        ),
      },
      {
        accessorKey: 'e2e_timeout_seconds',
        header: t('taskTypes.columns.e2eTimeout'),
        cell: ({ row }) => (
          <span className="tabular-nums text-xs">{row.original.e2e_timeout_seconds ?? '-'}</span>
        ),
      },
      {
        accessorKey: 'updated_at',
        header: t('taskTypes.columns.updatedAt'),
        cell: ({ row }) => (
          <TimeDisplay value={normalizeUtcIso(row.original.updated_at)} className="text-xs" />
        ),
      },
      {
        id: 'actions',
        header: t('common.actions'),
        cell: ({ row }) => (
          <div className="flex items-center gap-1">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={() => handleOpenEdit(row.original)}
            >
              <Pencil className="h-3.5 w-3.5" />
              <span>{t('taskTypes.editAction')}</span>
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
            <CardTitle>{t('taskTypes.permissionDeniedTitle')}</CardTitle>
          </div>
          <CardDescription>{t('taskTypes.permissionDeniedDesc')}</CardDescription>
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
          <h1 className="text-xl font-semibold tracking-tight">{t('taskTypes.title')}</h1>
          <p className="text-sm text-muted-foreground">{t('taskTypes.subtitle')}</p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void taskTypesQuery.refetch()}
            disabled={taskTypesQuery.isFetching}
          >
            <RefreshCw className={`h-4 w-4 ${taskTypesQuery.isFetching ? 'animate-spin' : ''}`} />
            <span>{t('common.refresh')}</span>
          </Button>
          <Button type="button" size="sm" onClick={handleOpenCreate}>
            <Plus className="h-4 w-4" />
            <span>{t('taskTypes.create')}</span>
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
          placeholder={t('taskTypes.filters.businessIdPlaceholder')}
          className="h-9 w-52"
        />
        <Input
          value={taskTypeInput}
          onChange={(e) => setTaskTypeInput(e.target.value)}
          placeholder={t('taskTypes.filters.taskTypePlaceholder')}
          className="h-9 w-52"
        />
        <Button type="submit" variant="secondary" size="sm">
          {t('taskTypes.filters.search')}
        </Button>
        {(appliedBusiness || appliedTaskType) && (
          <Button type="button" variant="ghost" size="sm" onClick={handleResetFilters}>
            {t('taskTypes.filters.reset')}
          </Button>
        )}
      </form>

      {taskTypesQuery.isError && (
        <div
          role="alert"
          className="flex items-center justify-between gap-3 rounded-lg border border-destructive/40 bg-destructive/10 px-4 py-3 text-sm text-destructive"
        >
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            <span>{extractApiDetail(taskTypesQuery.error, t('taskTypes.errorBanner'))}</span>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => void taskTypesQuery.refetch()}
          >
            {t('taskTypes.retry')}
          </Button>
        </div>
      )}

      <DataTable
        columns={columns}
        data={taskTypesQuery.data ?? []}
        isLoading={taskTypesQuery.isLoading}
        getRowId={(row) => `${row.business_id}:${row.task_type}`}
      />

      <TaskTypeDrawer
        open={drawerOpen}
        onOpenChange={setDrawerOpen}
        editingConfig={editingConfig}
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
            <DialogTitle>{t('taskTypes.deleteDialog.title')}</DialogTitle>
            <DialogDescription>
              {t('taskTypes.deleteDialog.description', {
                businessId: deleteTarget?.business_id ?? '',
                taskType: deleteTarget?.task_type ?? '',
              })}
            </DialogDescription>
          </DialogHeader>

          {deleteConflictDetail && (
            <div className="space-y-2 rounded-md border border-destructive/40 bg-destructive/10 p-3 text-xs text-destructive">
              <div className="flex items-center gap-2 font-semibold">
                <AlertTriangle className="h-4 w-4 shrink-0" />
                <span>{t('taskTypes.deleteDialog.conflictTitle')}</span>
              </div>
              <p className="text-foreground/90">
                {t('taskTypes.deleteDialog.conflictGuide', {
                  businessId: deleteTarget?.business_id ?? '',
                  taskType: deleteTarget?.task_type ?? '',
                })}
              </p>
              <p className="font-mono text-[11px] opacity-90">{deleteConflictDetail}</p>
              <div>
                <Button asChild type="button" variant="outline" size="sm">
                  <Link
                    to="/admin/subscriptions"
                    onClick={() => {
                      setDeleteTarget(null)
                      setDeleteConflictDetail(null)
                    }}
                  >
                    <span>{t('taskTypes.deleteDialog.goToSubscriptions')}</span>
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
