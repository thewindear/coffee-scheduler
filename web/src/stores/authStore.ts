import { create } from 'zustand'
import type { AuthMeResponse } from '@/api/auth'

const TOKEN_STORAGE_KEY = 'cs_admin_token'

export function getStoredToken(): string | null {
  try {
    return (
      window.localStorage.getItem(TOKEN_STORAGE_KEY) ||
      window.sessionStorage.getItem(TOKEN_STORAGE_KEY)
    )
  } catch {
    return null
  }
}

export function getRememberPreference(): boolean {
  try {
    return window.localStorage.getItem(TOKEN_STORAGE_KEY) !== null
  } catch {
    return false
  }
}

interface AuthState {
  token: string | null
  identity: AuthMeResponse | null
  rememberMe: boolean
  hydrated: boolean
  setSession: (token: string, identity: AuthMeResponse, rememberMe: boolean) => void
  setIdentity: (identity: AuthMeResponse | null) => void
  setHydrated: (hydrated: boolean) => void
  logout: () => void
}

export const useAuthStore = create<AuthState>((set) => ({
  token: getStoredToken(),
  identity: null,
  rememberMe: getRememberPreference(),
  hydrated: false,
  setSession: (token, identity, rememberMe) => {
    try {
      window.localStorage.removeItem(TOKEN_STORAGE_KEY)
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY)
      if (rememberMe) {
        window.localStorage.setItem(TOKEN_STORAGE_KEY, token)
      } else {
        window.sessionStorage.setItem(TOKEN_STORAGE_KEY, token)
      }
    } catch {
      // Ignore storage quota errors
    }
    set({ token, identity, rememberMe, hydrated: true })
  },
  setIdentity: (identity) => set({ identity, hydrated: true }),
  setHydrated: (hydrated) => set({ hydrated }),
  logout: () => {
    try {
      window.localStorage.removeItem(TOKEN_STORAGE_KEY)
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY)
    } catch {
      // Ignore storage errors
    }
    set({ token: null, identity: null, hydrated: true })
  },
}))
