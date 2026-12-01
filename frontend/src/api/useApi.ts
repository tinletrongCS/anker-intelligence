import { useCallback, useEffect, useState } from 'react';

import { ApiError, apiGet, buildUrl, type Params } from './client';
import type { ApiResponse, Meta, Page } from './types';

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

const readCache = <T,>(key: string | null) => {
  const hit = key ? (cache.get(key) as { at: number; value: ApiResponse<T> } | undefined) : undefined;
  return hit && Date.now() - hit.at < CACHE_TTL_MS ? hit.value : null;
};

/** Phần chung của useApi và useAllPages: cache, hủy request cũ, giữ dữ liệu cũ khi tải lại. */
function useCachedRequest<T>(
  key: string | null,
  load: (signal: AbortSignal) => Promise<ApiResponse<T>>,
): ApiState<T> {
  const fresh = readCache<T>(key);
  const [state, setState] = useState<Omit<ApiState<T>, 'reload'>>({
    data: fresh?.data ?? null,
    meta: fresh?.meta ?? null,
    error: null,
    loading: key !== null && !fresh,
  });
  const [version, setVersion] = useState(0);

  useEffect(() => {
    if (key === null) {
      setState({ data: null, meta: null, error: null, loading: false });
      return;
    }
    const hit = readCache<T>(key);
    if (version === 0 && hit) {
      setState({ data: hit.data, meta: hit.meta, error: null, loading: false });
      return;
    }
    const controller = new AbortController();
    // Giữ dữ liệu cũ trong lúc tải lại (thẻ biểu đồ mờ đi thay vì nhấp nháy trống)
    setState((previous) => ({ ...previous, error: null, loading: true }));
    load(controller.signal)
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
    // load đổi mỗi lần render; key đã mô tả đủ request nên chỉ theo dõi key
  }, [key, version]);

  const reload = useCallback(() => {
    if (key) cache.delete(key);
    setVersion((v) => v + 1);
  }, [key]);

  return { ...state, reload };
}

/** Gọi một endpoint GET. path = null thì không gọi (dùng khi thiếu tham số bắt buộc). */
export function useApi<T>(path: string | null, params: Params = {}): ApiState<T> {
  const key = path === null ? null : buildUrl(path, params);
  return useCachedRequest<T>(key, (signal) => apiGet<T>(path!, params, signal));
}

/**
 * Gọi endpoint phân trang bằng cursor và gom đủ mọi trang (API giới hạn 100 bản ghi mỗi trang).
 * Dùng cho danh sách nhỏ cần hiện đủ, vd. 273 sản phẩm. Kết quả có next_cursor = null.
 */
export function useAllPages<T>(path: string | null, params: Params = {}): ApiState<Page<T>> {
  const key = path === null ? null : `${buildUrl(path, params)}#all`;
  return useCachedRequest<Page<T>>(key, async (signal) => {
    const items: T[] = [];
    let cursor: string | null = null;
    let meta: Meta | null = null;
    const seen = new Set<string>();
    do {
      const response: ApiResponse<Page<T>> = await apiGet<Page<T>>(path!, { ...params, limit: 100, cursor }, signal);
      items.push(...response.data.items);
      meta = response.meta;
      cursor = response.data.next_cursor;
      if (cursor && seen.has(cursor)) throw new ApiError(0, 'INVALID_CURSOR', 'Cursor phân trang bị lặp.');
      if (cursor) seen.add(cursor);
    } while (cursor);
    return { data: { items, next_cursor: null }, meta: meta! };
  });
}
