import { useMutation, useQueryClient } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import { type FormEvent, useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import {
  type ServiceDetailResponse,
  type ServiceSummaryResponse,
  createService,
  updateService,
} from '@/api/services'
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
import { Switch } from '@/components/ui/switch'
import { extractApiDetail } from '@/features/cron-jobs/cronUtils'

interface ServiceFormDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  editingService: ServiceSummaryResponse | null
  currentServiceName?: string
  onCreated?: (detail: ServiceDetailResponse) => void
}

export function ServiceFormDialog({
  open,
  onOpenChange,
  editingService,
  currentServiceName,
  onCreated,
}: ServiceFormDialogProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const isEdit = editingService !== null
  const isSelf = isEdit && editingService.service_name === currentServiceName

  const [serviceName, setServiceName] = useState('')
  const [businessId, setBusinessId] = useState('')
  const [administrator, setAdministrator] = useState(false)
  const [formError, setFormError] = useState<string | null>(null)

  useEffect(() => {
    if (!open) return
    if (editingService) {
      setServiceName(editingService.service_name)
      setBusinessId(editingService.business_id ?? '')
      setAdministrator(editingService.administrator)
    } else {
      setServiceName('')
      setBusinessId('')
      setAdministrator(false)
    }
    setFormError(null)
  }, [open, editingService])

  const createMutation = useMutation({
    mutationFn: () =>
      createService({
        service_name: serviceName.trim(),
        business_id: businessId.trim() ? businessId.trim() : null,
        administrator,
      }),
    onSuccess: (detail) => {
      void queryClient.invalidateQueries({ queryKey: ['services'] })
      toast.success(t('services.toast.created', { service: detail.service_name }))
      onOpenChange(false)
      onCreated?.(detail)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const updateMutation = useMutation({
    mutationFn: () =>
      updateService(editingService!.service_name, {
        business_id: businessId.trim() ? businessId.trim() : null,
        administrator,
      }),
    onSuccess: (detail) => {
      void queryClient.invalidateQueries({ queryKey: ['services'] })
      void queryClient.invalidateQueries({ queryKey: ['service', detail.service_name] })
      toast.success(t('services.toast.updated', { service: detail.service_name }))
      onOpenChange(false)
    },
    onError: (err) => {
      setFormError(extractApiDetail(err, t('errors.unknown')))
    },
  })

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault()
    setFormError(null)
    const trimmedName = serviceName.trim()
    if (!isEdit && !trimmedName) {
      setFormError(t('services.form.nameRequired'))
      return
    }
    if (trimmedName.length > 64) {
      setFormError(t('services.form.nameMaxLen'))
      return
    }
    if (businessId.trim().length > 64) {
      setFormError(t('services.form.businessMaxLen'))
      return
    }
    if (isEdit) {
      updateMutation.mutate()
    } else {
      createMutation.mutate()
    }
  }

  const pending = createMutation.isPending || updateMutation.isPending

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>
            {isEdit ? t('services.form.editTitle') : t('services.form.createTitle')}
          </DialogTitle>
          <DialogDescription>
            {isEdit ? t('services.form.editDesc') : t('services.form.createDesc')}
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="space-y-2">
            <Label htmlFor="svc-name">{t('services.form.serviceName')}</Label>
            <Input
              id="svc-name"
              value={serviceName}
              onChange={(e) => setServiceName(e.target.value)}
              placeholder={t('services.form.serviceNamePlaceholder')}
              disabled={isEdit || pending}
              className="font-mono text-sm"
            />
          </div>

          <div className="space-y-2">
            <Label htmlFor="svc-biz">{t('services.form.businessId')}</Label>
            <Input
              id="svc-biz"
              value={businessId}
              onChange={(e) => setBusinessId(e.target.value)}
              placeholder={t('services.form.businessIdPlaceholder')}
              disabled={pending}
              className="font-mono text-sm"
            />
          </div>

          <div className="flex items-center justify-between rounded-md border p-3">
            <div className="space-y-0.5 pr-4">
              <Label htmlFor="svc-admin" className="text-sm font-medium">
                {t('services.form.administrator')}
              </Label>
              <p className="text-xs text-muted-foreground">
                {isSelf ? t('services.form.selfAdminLocked') : t('services.form.administratorHint')}
              </p>
            </div>
            <Switch
              id="svc-admin"
              checked={administrator}
              onCheckedChange={setAdministrator}
              disabled={pending || isSelf}
            />
          </div>

          {formError && (
            <div className="flex items-start gap-2 rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-xs text-destructive">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{formError}</span>
            </div>
          )}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={pending}
            >
              {t('common.cancel')}
            </Button>
            <Button type="submit" disabled={pending}>
              {pending ? t('services.form.saving') : t('common.save')}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
