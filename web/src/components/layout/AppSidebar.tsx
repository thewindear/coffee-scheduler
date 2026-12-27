import { Link, useRouterState } from '@tanstack/react-router'
import {
  Activity,
  BellRing,
  Clock,
  Coffee,
  Cpu,
  Layers,
  LayoutDashboard,
  ListChecks,
  OctagonAlert,
  Settings,
  Settings2,
  Users,
} from 'lucide-react'
import type { ComponentType } from 'react'
import { useTranslation } from 'react-i18next'
import { hasPermission, isAdmin } from '@/lib/permissions'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/authStore'
import { useUiStore } from '@/stores/uiStore'

interface NavItem {
  to: string
  labelKey: string
  icon: ComponentType<{ className?: string }>
  operation?: string
  alternateOperation?: string
  adminOnly?: boolean
}

const NAV_GROUPS: Array<{ titleKey: string; items: NavItem[] }> = [
  {
    titleKey: 'nav.groupMonitoring',
    items: [
      { to: '/', labelKey: 'nav.dashboard', icon: LayoutDashboard, operation: 'monitor' },
      { to: '/tasks', labelKey: 'nav.tasks', icon: ListChecks, operation: 'task_read' },
      { to: '/events', labelKey: 'nav.events', icon: BellRing, operation: 'task_read', alternateOperation: 'event_emit' },
      { to: '/dlq', labelKey: 'nav.dlq', icon: OctagonAlert, operation: 'dlq_read' },
      { to: '/queues', labelKey: 'nav.queues', icon: Activity, operation: 'monitor' },
      { to: '/workers', labelKey: 'nav.workers', icon: Cpu, adminOnly: true },
    ],
  },
  {
    titleKey: 'nav.groupManagement',
    items: [
      { to: '/cron-jobs', labelKey: 'nav.cronJobs', icon: Clock, operation: 'cron_read' },
      { to: '/admin/event-types', labelKey: 'nav.eventTypes', icon: Settings2, adminOnly: true },
      {
        to: '/admin/subscriptions',
        labelKey: 'nav.subscriptions',
        icon: BellRing,
        adminOnly: true,
      },
      {
        to: '/admin/services',
        labelKey: 'nav.services',
        icon: Users,
        adminOnly: true,
      },
      {
        to: '/admin/settings',
        labelKey: 'nav.settings',
        icon: Settings,
        adminOnly: true,
      },
    ],
  },
]

export function AppSidebar() {
  const { t } = useTranslation()
  const identity = useAuthStore((s) => s.identity)
  const collapsed = useUiStore((s) => s.sidebarCollapsed)
  const pathname = useRouterState({ select: (s) => s.location.pathname })

  return (
    <aside
      className={cn(
        'flex h-screen shrink-0 flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground transition-all duration-200',
        collapsed ? 'w-16' : 'w-60',
      )}
    >
      <div className="flex h-14 items-center gap-2.5 border-b border-sidebar-border px-4">
        <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground">
          <Coffee className="h-4 w-4" />
        </div>
        {!collapsed && (
          <div className="min-w-0">
            <div className="truncate text-sm font-semibold">{t('common.appName')}</div>
            <div className="truncate text-[11px] text-muted-foreground">
              {t('common.appSubtitle')}
            </div>
          </div>
        )}
      </div>

      <nav className="flex-1 space-y-5 overflow-y-auto p-3">
        {NAV_GROUPS.map((group) => {
          const visibleItems = group.items.filter((item) => {
            if (item.adminOnly) return isAdmin(identity)
            if (item.alternateOperation && hasPermission(identity, item.alternateOperation)) return true
            if (item.operation) return hasPermission(identity, item.operation)
            return true
          })
          if (visibleItems.length === 0) return null

          return (
            <div key={group.titleKey} className="space-y-1">
              {!collapsed && (
                <div className="px-2.5 pb-1 text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                  {t(group.titleKey)}
                </div>
              )}
              {visibleItems.map((item) => {
                const Icon = item.icon
                const active =
                  item.to === '/' ? pathname === '/' : pathname.startsWith(item.to)
                return (
                  <Link
                    key={item.to}
                    to={item.to}
                    title={collapsed ? t(item.labelKey) : undefined}
                    className={cn(
                      'flex items-center gap-2.5 rounded-md px-2.5 py-2 text-sm font-medium transition-colors',
                      active
                        ? 'bg-sidebar-accent text-sidebar-accent-foreground'
                        : 'text-muted-foreground hover:bg-sidebar-accent/60 hover:text-sidebar-foreground',
                      collapsed && 'justify-center px-0',
                    )}
                  >
                    <Icon className="h-4 w-4 shrink-0" />
                    {!collapsed && <span className="truncate">{t(item.labelKey)}</span>}
                  </Link>
                )
              })}
            </div>
          )
        })}
      </nav>

      {!collapsed && (
        <div className="border-t border-sidebar-border px-4 py-2.5 text-[11px] text-muted-foreground">
          <div className="flex items-center gap-1.5">
            <Layers className="h-3.5 w-3.5" />
            <span>v0.2.0</span>
          </div>
        </div>
      )}
    </aside>
  )
}
