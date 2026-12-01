import { Outlet, useNavigate, useRouterState } from '@tanstack/react-router'
import { useEffect } from 'react'
import { useTranslation } from 'react-i18next'
import { fetchAuthMe } from '@/api/auth'
import { useAuthStore } from '@/stores/authStore'
import { AppHeader } from './AppHeader'
import { AppSidebar } from './AppSidebar'

export function AuthGuard() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const locationHref = useRouterState({ select: (s) => `${s.location.pathname}${s.location.searchStr}` })

  const token = useAuthStore((s) => s.token)
  const identity = useAuthStore((s) => s.identity)
  const setIdentity = useAuthStore((s) => s.setIdentity)
  const logout = useAuthStore((s) => s.logout)

  useEffect(() => {
    if (!token) {
      const shouldRedirect =
        Boolean(locationHref) && locationHref !== '/' && !locationHref.startsWith('/login')
      void navigate({
        to: '/login',
        search: shouldRedirect ? { redirect: locationHref } : {},
        replace: true,
      })
      return
    }

    if (!identity) {
      let active = true
      fetchAuthMe()
        .then((me) => {
          if (active) setIdentity(me)
        })
        .catch(() => {
          if (active) {
            logout()
            void navigate({ to: '/login', search: {}, replace: true })
          }
        })
      return () => {
        active = false
      }
    }
  }, [token, identity, locationHref, navigate, setIdentity, logout])

  if (!token || !identity) {
    return (
      <div className="flex h-screen items-center justify-center text-sm text-muted-foreground">
        {t('common.loading')}
      </div>
    )
  }

  return (
    <div className="flex h-screen w-full overflow-hidden bg-background">
      <AppSidebar />
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <AppHeader />
        <main className="flex-1 overflow-y-auto bg-muted/20 p-4 md:p-6">
          <Outlet />
        </main>
      </div>
    </div>
  )
}
