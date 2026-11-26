import { useCallback, useEffect, useMemo, useRef } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';

/**
 * Modal mở theo tham số URL (vd. ?review=rv_12): chia sẻ link là mở đúng modal, nút Back của trình duyệt đóng modal.
 * Mở lần đầu thêm một mục lịch sử; chuyển sang bản ghi khác trong modal thì thay mục đó (không làm dài lịch sử).
 */
export function useModalParam(name: string) {
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const value = params.get(name);
  const pushed = useRef(false);

  // Modal đóng bằng nút Back thì mục lịch sử đã được gỡ
  useEffect(() => {
    if (value === null) pushed.current = false;
  }, [value]);

  const open = useCallback(
    (next: string) => {
      const isOpen = params.has(name);
      setParams(
        (previous) => {
          const updated = new URLSearchParams(previous);
          updated.set(name, next);
          return updated;
        },
        { replace: isOpen },
      );
      if (!isOpen) pushed.current = true;
    },
    [name, params, setParams],
  );

  const close = useCallback(() => {
    if (pushed.current) {
      pushed.current = false;
      navigate(-1);
      return;
    }
    setParams(
      (previous) => {
        const updated = new URLSearchParams(previous);
        updated.delete(name);
        return updated;
      },
      { replace: true },
    );
  }, [name, navigate, setParams]);

  return [value, open, close] as const;
}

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
