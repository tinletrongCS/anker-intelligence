import { useState, type ReactNode } from 'react';
import { Link } from 'react-router-dom';

import type { ApiState } from '../api/useApi';
import { date } from '../lib/format.mjs';
import { Icon } from './Icon';
import { EmptyState, ErrorState, LoadingState } from './States';

type CardProps<T> = {
  title: string;
  description?: string;
  /** Liên kết ở tiêu đề thẻ (giống Metabase: bấm tiêu đề để mở câu hỏi gốc) */
  to?: string;
  state?: ApiState<T>;
  isEmpty?: (data: T) => boolean;
  emptyText?: string;
  /** Hiện mốc "cập nhật đến" ở chân thẻ */
  showFreshness?: boolean;
  className?: string;
  minHeight?: number;
  /** Nội dung dạng bảng của biểu đồ; có thì thẻ có nút chuyển "biểu đồ ↔ bảng" như Metabase */
  table?: (data: T) => ReactNode;
  children: (data: T) => ReactNode;
};

export function Card<T>({
  title,
  description,
  to,
  state,
  isEmpty,
  emptyText,
  showFreshness = false,
  className = 'span-12',
  minHeight,
  table,
  children,
}: CardProps<T>) {
  const [asTable, setAsTable] = useState(false);
  const data = state ? state.data : (null as T);
  const hasData = !state || state.data !== null;

  let body: ReactNode;
  if (state && state.error) body = <ErrorState error={state.error} onRetry={state.reload} />;
  else if (!hasData) body = <LoadingState />;
  else if (isEmpty?.(data as T)) body = <EmptyState title={emptyText ?? 'Không có kết quả'} />;
  else body = asTable && table ? table(data as T) : children(data as T);

  return (
    <section className={`card ${className}`} style={minHeight ? { minHeight } : undefined}>
      <header className="card-header">
        <div>
          <h2 className="card-title">{to ? <Link to={to}>{title}</Link> : title}</h2>
          {description && <p className="card-description">{description}</p>}
        </div>
        <div className="card-actions">
          {table && hasData && !state?.error && (
            <button
              type="button"
              className={`icon-btn ${asTable ? 'active' : ''}`}
              onClick={() => setAsTable((v) => !v)}
              aria-pressed={asTable}
              title={asTable ? 'Xem dạng biểu đồ' : 'Xem dạng bảng'}
            >
              <Icon name={asTable ? 'chart' : 'table'} />
            </button>
          )}
          {state && (
            <button type="button" className="icon-btn" onClick={state.reload} title="Tải lại">
              <Icon name="refresh" />
            </button>
          )}
        </div>
      </header>
      <div className={`card-body ${state?.loading && hasData ? 'is-loading' : ''}`}>{body}</div>
      {state?.loading && hasData && (
        <div className="card-spinner">
          <div className="spinner" />
        </div>
      )}
      {showFreshness && state?.meta?.data_as_of && (
        <footer className="card-footer">Số liệu cập nhật đến {date(state.meta.data_as_of)}</footer>
      )}
    </section>
  );
}

export function ScalarCard({
  title,
  value,
  caption,
  className = 'span-3',
  loading,
}: {
  title: string;
  value: ReactNode;
  caption?: ReactNode;
  className?: string;
  loading?: boolean;
}) {
  return (
    <section className={`card ${className}`}>
      <header className="card-header">
        <h2 className="card-title">{title}</h2>
      </header>
      <div className={`scalar ${loading ? 'card-body is-loading' : ''}`}>
        <div className="scalar-value">{value}</div>
        {caption && <div className="scalar-caption">{caption}</div>}
      </div>
    </section>
  );
}
