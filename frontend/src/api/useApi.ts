import { useCallback, useEffect, useState } from 'react';

import { ApiError, apiGet, buildUrl, type Params } from './client';
import type { ApiResponse, Meta } from './types';

export type ApiState<T> = {
  data: T | null;
  meta: Meta | null;
  error: ApiError | null;
  loading: boolean;
  reload: () => void;
};

// Cache ngắn hạn để chuyển trang không phải tải lại taxonomy/freshness... (Gold chỉ đổi khi job R2 chạy)
const CACHE_TTL_MS = 60_000;
const cache = new Map<string, { at: number; value: ApiResponse<unknown> }>();

export function clearApiCache() {
  cache.clear();
}

/** Gọi một endpoint GET. path = null thì không gọi (dùng khi thiếu tham số bắt buộc). */
export function useApi<T>(path: string | null, params: Params = {}): ApiState<T> {
  const key = path === null ? null : buildUrl(path, params);
  const cached = key ? (cache.get(key) as { at: number; value: ApiResponse<T> } | undefined) : undefined;
  const fresh = cached && Date.now() - cached.at < CACHE_TTL_MS ? cached.value : null;

  const [state, setState] = useState<Omit<ApiState<T>, 'reload'>>({
    data: fresh?.data ?? null,
    meta: fresh?.meta ?? null,
    error: null,
    loading: key !== null && !fresh,
  });
  const [version, setVersion] = useState(0);

  useEffect(() => {
    if (key === null || path === null) {
      setState({ data: null, meta: null, error: null, loading: false });
      return;
    }
    const hit = cache.get(key) as { at: number; value: ApiResponse<T> } | undefined;
    if (version === 0 && hit && Date.now() - hit.at < CACHE_TTL_MS) {
      setState({ data: hit.value.data, meta: hit.value.meta, error: null, loading: false });
      return;
    }
    const controller = new AbortController();
    // Giữ dữ liệu cũ trong lúc tải lại (thẻ biểu đồ mờ đi thay vì nhấp nháy trống)
    setState((previous) => ({ ...previous, error: null, loading: true }));
    apiGet<T>(path, params, controller.signal)
      .then((response) => {
        cache.set(key, { at: Date.now(), value: response as ApiResponse<unknown> });
        setState({ data: response.data, meta: response.meta, error: null, loading: false });
      })
      .catch((error: unknown) => {
        if (error instanceof DOMException && error.name === 'AbortError') return;
        const apiError = error instanceof ApiError ? error : new ApiError(0, 'NETWORK_ERROR', String(error));
        setState({ data: null, meta: null, error: apiError, loading: false });
      });
    return () => controller.abort();
  }, [key, version]);

  const reload = useCallback(() => {
    if (key) cache.delete(key);
    setVersion((v) => v + 1);
  }, [key]);

  return { ...state, reload };
}
