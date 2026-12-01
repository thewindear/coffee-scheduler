import { create } from 'zustand'
import { persist } from 'zustand/middleware'

export type LocaleCode = 'zh-CN' | 'en-US'
export type TimezoneMode = 'local' | 'utc'
export type ThemeMode = 'light' | 'dark' | 'system'
export type PollIntervalMs = 0 | 5000 | 10000 | 30000

export function resolveEffectiveTheme(theme: ThemeMode): 'light' | 'dark' {
  if (theme === 'system') {
    if (typeof window !== 'undefined' && window.matchMedia('(prefers-color-scheme: dark)').matches) {
      return 'dark'
    }
    return 'light'
  }
  return theme
}

export function applyTheme(theme: ThemeMode): void {
  if (typeof document === 'undefined') return
  const effective = resolveEffectiveTheme(theme)
  document.documentElement.classList.toggle('dark', effective === 'dark')
}

interface UiState {
  locale: LocaleCode
  timezone: TimezoneMode
  theme: ThemeMode
  pollInterval: PollIntervalMs
  sidebarCollapsed: boolean
  setLocale: (locale: LocaleCode) => void
  setTimezone: (timezone: TimezoneMode) => void
  setTheme: (theme: ThemeMode) => void
  setPollInterval: (pollInterval: PollIntervalMs) => void
  setSidebarCollapsed: (collapsed: boolean) => void
  toggleSidebar: () => void
}

export const useUiStore = create<UiState>()(
  persist(
    (set) => ({
      locale: 'zh-CN',
      timezone: 'local',
      theme: 'system',
      pollInterval: 0,
      sidebarCollapsed: false,
      setLocale: (locale) => set({ locale }),
      setTimezone: (timezone) => set({ timezone }),
      setTheme: (theme) => {
        applyTheme(theme)
        set({ theme })
      },
      setPollInterval: (pollInterval) => set({ pollInterval }),
      setSidebarCollapsed: (sidebarCollapsed) => set({ sidebarCollapsed }),
      toggleSidebar: () => set((s) => ({ sidebarCollapsed: !s.sidebarCollapsed })),
    }),
    {
      name: 'cs_admin_ui',
      onRehydrateStorage: () => (state) => {
        if (state) {
          applyTheme(state.theme)
        }
      },
    },
  ),
)
