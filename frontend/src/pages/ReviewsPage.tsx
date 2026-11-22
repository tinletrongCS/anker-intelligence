import { useEffect, useMemo, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Page, Product, Review } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { EvidenceText, SentimentChips, Stars, StatusBadge } from '../components/Badges';
import { Card } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterWidget } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { date, number, sentiment, status } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { useSearchState } from '../lib/useSearchState';

const PAGE_SIZE = 20;
const DEFAULTS = { category_id: '', product_uid: '', aspect_id: '', sentiment: '', status: '', cursor: '' };
const STATUSES = ['ok', 'pending', 'invalid_output', 'model_error', 'not_applicable'];
const SENTIMENTS = ['negative', 'positive', 'neutral', 'mixed'];

export function ReviewsPage() {
  usePageTitle('Đánh giá khách hàng');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Đánh giá khách hàng' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState(DEFAULTS);
  // Các cursor đã đi qua, để có nút "trang trước" với API phân trang bằng cursor
  const [history, setHistory] = useState<string[]>([]);

  const filterKey = `${filters.category_id}|${filters.product_uid}|${filters.aspect_id}|${filters.sentiment}|${filters.status}`;
  useEffect(() => setHistory([]), [filterKey]);

  const reviews = useApi<Page<Review>>('/reviews', { ...filters, limit: PAGE_SIZE });
  const products = useApi<Page<Product>>('/products', { category_id: filters.category_id, limit: 100 });
  const productNames = useMemo(
    () => new Map((products.data?.items ?? []).map((p) => [p.product_uid, p.product_name])),
    [products.data],
  );

  const setFilter = (patch: Partial<typeof DEFAULTS>) => setFilters({ ...patch, cursor: '' });
  const pageIndex = history.length;
  const count = reviews.data?.items.length ?? 0;

  const goNext = () => {
    if (!reviews.data?.next_cursor) return;
    setHistory((h) => [...h, filters.cursor]);
    setFilters({ cursor: reviews.data.next_cursor });
  };
  const goPrevious = () => {
    const previous = history.at(-1) ?? '';
    setHistory((h) => h.slice(0, -1));
    setFilters({ cursor: previous });
  };

  const activeFilters = Object.entries(filters).some(([key, value]) => key !== 'cursor' && value);

  return (
    <div className="page">
      <PageHeader
        icon="comment"
        title="Đánh giá khách hàng"
        description="Đánh giá kèm nhãn khía cạnh, cảm xúc và đoạn bằng chứng của AI. Đánh giá chưa phân tích không có nhãn."
      />
      <DemoBanner meta={reviews.meta} />
      <div className="filter-bar">
        <FilterWidget
          label="Nhóm sản phẩm"
          value={filters.category_id}
          options={labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
          onChange={(value) => setFilter({ category_id: value, product_uid: '', aspect_id: '' })}
        />
        <FilterWidget
          label="Sản phẩm"
          value={filters.product_uid}
          options={(products.data?.items ?? []).map((p) => ({ value: p.product_uid, label: p.product_name }))}
          onChange={(value) => setFilter({ product_uid: value })}
        />
        <FilterWidget
          label="Khía cạnh"
          value={filters.aspect_id}
          options={labels.aspectsFor(filters.category_id).map((a) => ({ value: a.aspect_id, label: a.display_name }))}
          onChange={(value) => setFilter({ aspect_id: value })}
        />
        <FilterWidget
          label="Cảm xúc"
          value={filters.sentiment}
          options={SENTIMENTS.map((value) => ({ value, label: sentiment(value) }))}
          onChange={(value) => setFilter({ sentiment: value })}
        />
        <FilterWidget
          label="Trạng thái AI"
          value={filters.status}
          options={STATUSES.map((value) => ({ value, label: status(value) }))}
          onChange={(value) => setFilter({ status: value })}
        />
        {activeFilters && (
          <button type="button" className="btn" onClick={() => setFilters({ ...DEFAULTS })}>
            Xóa bộ lọc
          </button>
        )}
      </div>

      <Card
        title="Kết quả"
        state={reviews}
        isEmpty={(d) => d.items.length === 0}
        emptyText="Không có đánh giá phù hợp với bộ lọc"
      >
        {(d) => (
          <DataTable
            rows={d.items}
            rowKey={(r) => r.review_uid}
            onRowClick={(r) => navigate(`/reviews/${r.review_uid}`)}
            footer={
              <>
                <span>
                  Hàng {number(pageIndex * PAGE_SIZE + 1)}–{number(pageIndex * PAGE_SIZE + count)}
                </span>
                <span className="pager">
                  <button
                    type="button"
                    className="icon-btn"
                    onClick={goPrevious}
                    disabled={pageIndex === 0}
                    aria-label="Trang trước"
                  >
                    <Icon name="chevronLeft" />
                  </button>
                  <button
                    type="button"
                    className="icon-btn"
                    onClick={goNext}
                    disabled={!d.next_cursor}
                    aria-label="Trang sau"
                  >
                    <Icon name="chevronRight" />
                  </button>
                </span>
              </>
            }
            columns={[
              {
                key: 'id',
                header: 'Mã',
                render: (r) => (
                  <Link className="cell-link" to={`/reviews/${r.review_uid}`} onClick={(e) => e.stopPropagation()}>
                    {r.review_uid}
                  </Link>
                ),
              },
              {
                key: 'date',
                nowrap: true,
                header: 'Ngày đăng',
                sortValue: (r) => r.review_created_at,
                render: (r) => (r.review_created_at ? date(r.review_created_at) : '—'),
              },
              {
                key: 'product',
                header: 'Sản phẩm',
                render: (r) => (
                  <>
                    <Link to={`/products/${r.product_uid}`} onClick={(e) => e.stopPropagation()}>
                      {productNames.get(r.product_uid) ?? r.product_uid}
                    </Link>
                    <span className="cell-sub">{labels.category(r.category_id)}</span>
                  </>
                ),
              },
              { key: 'rating', header: 'Sao', sortValue: (r) => r.rating, render: (r) => <Stars value={r.rating} /> },
              {
                key: 'text',
                header: 'Nội dung',
                render: (r) => (
                  <div className="review-text">
                    <EvidenceText text={r.text} predictions={r.predictions} />
                  </div>
                ),
              },
              {
                key: 'labels',
                header: 'Nhãn AI',
                render: (r) =>
                  r.absa_status === 'ok' ? (
                    r.predictions.length ? (
                      <SentimentChips predictions={r.predictions} />
                    ) : (
                      <span className="muted">Không nhắc khía cạnh nào</span>
                    )
                  ) : (
                    <span className="muted">Chưa có nhãn AI</span>
                  ),
              },
              { key: 'status', header: 'Trạng thái AI', render: (r) => <StatusBadge value={r.absa_status} /> },
            ]}
          />
        )}
      </Card>
    </div>
  );
}
