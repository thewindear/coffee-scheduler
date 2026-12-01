import axios, { AxiosError, type InternalAxiosRequestConfig } from 'axios'
import { toast } from 'sonner'
import i18n from '@/i18n'
import { getStoredToken, useAuthStore } from '@/stores/authStore'

export const apiClient = axios.create({
  baseURL: '',
  timeout: 30_000,
})

apiClient.interceptors.request.use((config: InternalAxiosRequestConfig) => {
  const hasExplicitAuth =
    config.headers.has('Authorization') || config.headers.has('authorization')
  if (!hasExplicitAuth) {
    const token = useAuthStore.getState().token ?? getStoredToken()
    if (token) {
      config.headers.set('Authorization', `Bearer ${token}`)
    }
  }
  return config
})

apiClient.interceptors.response.use(
  (response) => response,
  (error: AxiosError<{ detail?: string }>) => {
    const status = error.response?.status
    if (status === 401) {
      const currentPath =
        typeof window !== 'undefined'
          ? `${window.location.pathname}${window.location.search}`
          : '/'
      useAuthStore.getState().logout()
      if (typeof window !== 'undefined' && !window.location.pathname.startsWith('/login')) {
        toast.error(i18n.t('errors.unauthorized'))
        const redirect = encodeURIComponent(currentPath)
        window.location.replace(`/login?redirect=${redirect}`)
      }
    } else if (status === 403) {
      toast.error(error.response?.data?.detail || i18n.t('errors.forbidden'))
    }
    return Promise.reject(error)
  },
)
