import { useCallback, useMemo } from 'react';
import { useSearchParams } from 'react-router-dom';

/**
 * Trạng thái bộ lọc lưu trên URL (giống Metabase: chia sẻ link là giữ nguyên bộ lọc).
 * Giá trị bằng mặc định hoặc rỗng thì không ghi lên URL.
 */
export function useSearchState<T extends Record<string, string>>(defaults: T) {
  const [params, setParams] = useSearchParams();
  const key = params.toString();

  const values = useMemo(() => {
    const current = new URLSearchParams(key);
    return Object.fromEntries(Object.entries(defaults).map(([name, fallback]) => [name, current.get(name) ?? fallback])) as T;
  }, [key]);

  const update = useCallback(
    (patch: Partial<T>) => {
      setParams(
        (previous) => {
          const next = new URLSearchParams(previous);
          for (const [name, value] of Object.entries(patch)) {
            if (!value || value === defaults[name]) next.delete(name);
            else next.set(name, value as string);
          }
          return next;
        },
        { replace: true },
      );
    },
    [setParams],
  );

  return [values, update] as const;
}

/** Danh sách window_start không trùng, đã sắp xếp tăng dần. */
export const uniqueSorted = (values: string[]) => [...new Set(values)].sort();
