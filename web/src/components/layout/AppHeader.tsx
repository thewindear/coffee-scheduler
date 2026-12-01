import { useNavigate } from '@tanstack/react-router'
import {
  Clock,
  Globe,
  KeyRound,
  LogOut,
  Monitor,
  Moon,
  PanelLeft,
  RefreshCw,
  Search,
  Sun,
  UserCheck,
} from 'lucide-react'
import { type FormEvent, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import i18n from '@/i18n'
import { useAuthStore } from '@/stores/authStore'
import { type PollIntervalMs, type ThemeMode, useUiStore } from '@/stores/uiStore'

export function AppHeader() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const identity = useAuthStore((s) => s.identity)
  const logout = useAuthStore((s) => s.logout)

  const locale = useUiStore((s) => s.locale)
  const timezone = useUiStore((s) => s.timezone)
  const theme = useUiStore((s) => s.theme)
  const pollInterval = useUiStore((s) => s.pollInterval)
  const setLocale = useUiStore((s) => s.setLocale)
  const setTimezone = useUiStore((s) => s.setTimezone)
  const setTheme = useUiStore((s) => s.setTheme)
  const setPollInterval = useUiStore((s) => s.setPollInterval)
  const toggleSidebar = useUiStore((s) => s.toggleSidebar)

  const [taskSearch, setTaskSearch] = useState('')

  const handleTaskSearch = (e: FormEvent) => {
    e.preventDefault()
    const trimmed = taskSearch.trim()
    if (!trimmed) return
    void navigate({ to: '/tasks', search: { task_id: trimmed } })
    setTaskSearch('')
  }

  const handleToggleLocale = () => {
    const next = locale === 'zh-CN' ? 'en-US' : 'zh-CN'
    setLocale(next)
    void i18n.changeLanguage(next)
  }

  const handleToggleTimezone = () => {
    setTimezone(timezone === 'local' ? 'utc' : 'local')
  }

  const handleLogout = () => {
    logout()
    void navigate({ to: '/login', search: {} })
  }

  const ThemeIcon = theme === 'dark' ? Moon : theme === 'light' ? Sun : Monitor

  return (
    <header className="flex h-14 shrink-0 items-center justify-between gap-3 border-b bg-background px-4">
      <div className="flex items-center gap-3">
        <Button type="button" variant="ghost" size="icon" onClick={toggleSidebar}>
          <PanelLeft className="h-4 w-4" />
        </Button>

        <form onSubmit={handleTaskSearch} className="relative hidden w-72 sm:block">
          <Search className="pointer-events-none absolute top-2.5 left-2.5 h-4 w-4 text-muted-foreground" />
          <Input
            value={taskSearch}
            onChange={(e) => setTaskSearch(e.target.value)}
            placeholder={t('header.searchTaskPlaceholder')}
            className="h-8 pl-8 text-xs font-mono"
          />
        </form>
      </div>

      <div className="flex items-center gap-2">
        <div className="hidden items-center gap-1.5 md:flex">
          <RefreshCw className="h-3.5 w-3.5 text-muted-foreground" />
          <Select
            value={String(pollInterval)}
            onValueChange={(v) => setPollInterval(Number(v) as PollIntervalMs)}
          >
            <SelectTrigger className="h-8 w-24 text-xs">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="0">{t('header.pollOff')}</SelectItem>
              <SelectItem value="5000">5s</SelectItem>
              <SelectItem value="10000">10s</SelectItem>
              <SelectItem value="30000">30s</SelectItem>
            </SelectContent>
          </Select>
        </div>

        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-8 gap-1.5 text-xs"
          onClick={handleToggleTimezone}
        >
          <Clock className="h-3.5 w-3.5" />
          <span>{timezone === 'utc' ? t('header.timezoneUtc') : t('header.timezoneLocal')}</span>
        </Button>

        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-8 gap-1.5 text-xs"
          onClick={handleToggleLocale}
        >
          <Globe className="h-3.5 w-3.5" />
          <span>{locale === 'zh-CN' ? '中文' : 'EN'}</span>
        </Button>

        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button type="button" variant="outline" size="icon" className="h-8 w-8">
              <ThemeIcon className="h-4 w-4" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            {(['light', 'dark', 'system'] as ThemeMode[]).map((mode) => (
              <DropdownMenuItem key={mode} onClick={() => setTheme(mode)}>
                {mode === 'light'
                  ? t('header.themeLight')
                  : mode === 'dark'
                    ? t('header.themeDark')
                    : t('header.themeSystem')}
              </DropdownMenuItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>

        {identity && (
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button" variant="outline" size="sm" className="h-8 gap-2">
                <UserCheck className="h-3.5 w-3.5" />
                <span className="max-w-28 truncate text-xs font-medium">
                  {identity.service_name}
                </span>
                <Badge variant={identity.administrator ? 'default' : 'secondary'} className="text-[10px]">
                  {identity.administrator ? t('common.admin') : t('common.service')}
                </Badge>
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="w-56">
              <DropdownMenuLabel className="space-y-1">
                <div className="text-xs font-semibold text-foreground">{identity.service_name}</div>
                <div className="text-[11px] font-normal text-muted-foreground">
                  {t('auth.businessLabel')}: {identity.business_id || t('auth.globalScope')}
                </div>
              </DropdownMenuLabel>
              <DropdownMenuSeparator />
              <DropdownMenuItem onClick={handleLogout}>
                <KeyRound className="h-4 w-4" />
                <span>{t('auth.switchToken')}</span>
              </DropdownMenuItem>
              <DropdownMenuItem onClick={handleLogout} className="text-destructive">
                <LogOut className="h-4 w-4" />
                <span>{t('auth.logout')}</span>
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        )}
      </div>
    </header>
  )
}
