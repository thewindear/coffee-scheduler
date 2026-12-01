import { useNavigate, useSearch } from '@tanstack/react-router'
import axios from 'axios'
import { Coffee, Eye, EyeOff, Globe, KeyRound, Moon, Sun } from 'lucide-react'
import { type FormEvent, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { fetchAuthMe } from '@/api/auth'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import i18n from '@/i18n'
import { getFirstAllowedPath } from '@/lib/permissions'
import { useAuthStore } from '@/stores/authStore'
import { resolveEffectiveTheme, useUiStore } from '@/stores/uiStore'

export function resolveSafeRedirect(rawRedirect?: string): string | null {
  if (typeof rawRedirect !== 'string') return null
  const candidate = rawRedirect.trim()
  if (!candidate || !candidate.startsWith('/') || candidate.startsWith('//')) {
    return null
  }
  if (/[\u0000-\u001f\u007f]/.test(candidate)) {
    return null
  }
  const pathPart = candidate.split(/[?#]/, 1)[0] ?? ''
  if (pathPart.includes('\\')) {
    return null
  }
  try {
    const baseOrigin = 'https://app.invalid'
    const parsed = new URL(candidate, baseOrigin)
    if (parsed.origin !== baseOrigin || parsed.protocol !== 'https:') {
      return null
    }
    if (parsed.pathname.startsWith('//')) {
      return null
    }
    if (parsed.pathname === '/login' || parsed.pathname.startsWith('/login/')) {
      return null
    }
    return `${parsed.pathname}${parsed.search}${parsed.hash}`
  } catch {
    return null
  }
}

export function LoginPage() {
  const { t } = useTranslation()
  const navigate = useNavigate()
  const search = useSearch({ strict: false }) as { redirect?: string }

  const setSession = useAuthStore((s) => s.setSession)
  const initialRemember = useAuthStore((s) => s.rememberMe)
  const locale = useUiStore((s) => s.locale)
  const theme = useUiStore((s) => s.theme)
  const setLocale = useUiStore((s) => s.setLocale)
  const setTheme = useUiStore((s) => s.setTheme)

  const [token, setToken] = useState('')
  const [rememberMe, setRememberMe] = useState(initialRemember)
  const [showToken, setShowToken] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault()
    const trimmed = token.trim()
    if (!trimmed) {
      setErrorMsg(t('auth.tokenRequired'))
      return
    }
    setSubmitting(true)
    setErrorMsg(null)
    try {
      const identity = await fetchAuthMe(trimmed)
      setSession(trimmed, identity, rememberMe)
      const safeRedirect = resolveSafeRedirect(search?.redirect)
      if (safeRedirect) {
        void navigate({ href: safeRedirect, replace: true })
      } else {
        void navigate({ to: getFirstAllowedPath(identity), replace: true })
      }
    } catch (err) {
      if (axios.isAxiosError(err) && err.response?.status === 401) {
        setErrorMsg(t('auth.invalidToken'))
      } else {
        setErrorMsg(t('auth.networkError'))
      }
    } finally {
      setSubmitting(false)
    }
  }

  const effectiveTheme = resolveEffectiveTheme(theme)

  return (
    <div className="relative flex min-h-screen items-center justify-center bg-muted/30 p-4">
      <div className="absolute top-4 right-4 flex items-center gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => {
            const next = locale === 'zh-CN' ? 'en-US' : 'zh-CN'
            setLocale(next)
            void i18n.changeLanguage(next)
          }}
        >
          <Globe className="h-4 w-4" />
          <span>{locale === 'zh-CN' ? '中文' : 'EN'}</span>
        </Button>
        <Button
          type="button"
          variant="outline"
          size="icon"
          onClick={() => setTheme(effectiveTheme === 'dark' ? 'light' : 'dark')}
        >
          {effectiveTheme === 'dark' ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
        </Button>
      </div>

      <Card className="w-full max-w-md">
        <CardHeader className="space-y-2 text-center">
          <div className="mx-auto flex h-11 w-11 items-center justify-center rounded-xl bg-primary text-primary-foreground">
            <Coffee className="h-5 w-5" />
          </div>
          <CardTitle className="text-xl">{t('auth.title')}</CardTitle>
          <CardDescription>{t('auth.subtitle')}</CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleSubmit} className="space-y-4">
            <div className="space-y-2">
              <Label htmlFor="bearer-token">{t('auth.tokenLabel')}</Label>
              <div className="relative">
                <KeyRound className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-muted-foreground" />
                <Input
                  id="bearer-token"
                  type={showToken ? 'text' : 'password'}
                  value={token}
                  onChange={(e) => setToken(e.target.value)}
                  placeholder={t('auth.tokenPlaceholder')}
                  className="pr-9 pl-9 font-mono text-sm"
                  autoFocus
                />
                <button
                  type="button"
                  onClick={() => setShowToken((v) => !v)}
                  className="absolute top-2.5 right-3 text-muted-foreground hover:text-foreground"
                >
                  {showToken ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
                </button>
              </div>
            </div>

            <div className="space-y-1">
              <div className="flex items-center space-x-2">
                <Checkbox
                  id="remember-me"
                  checked={rememberMe}
                  onCheckedChange={(checked) => setRememberMe(checked === true)}
                />
                <Label htmlFor="remember-me" className="cursor-pointer font-normal">
                  {t('auth.rememberMe')}
                </Label>
              </div>
              <p className="pl-6 text-xs text-muted-foreground">{t('auth.rememberHint')}</p>
            </div>

            {errorMsg && (
              <div className="rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                {errorMsg}
              </div>
            )}

            <Button type="submit" className="w-full" disabled={submitting}>
              {submitting ? t('auth.verifying') : t('auth.submit')}
            </Button>
          </form>
        </CardContent>
      </Card>
    </div>
  )
}
