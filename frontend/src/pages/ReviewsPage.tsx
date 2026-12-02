import { useEffect, useId, useMemo, useState, type MouseEvent } from 'react';
import { Link } from 'react-router-dom';

import type { Page, Prediction, Product, Review } from '../api/types';
import { useAllPages, useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { CategoryTag, EvidenceText, Stars, StatusBadge } from '../components/Badges';
import { Card } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterResultCount, FilterWidget } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { ReviewModal } from '../components/ReviewDetail';
import { Truncate } from '../components/Truncate';
import { day, number, sentiment, status } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { useModalParam, useSearchState } from '../lib/useSearchState';

const PAGE_SIZES = ['20', '50', '100'];
const DEFAULTS = { category_id: '', product_uid: '', aspect_id: '', sentiment: '', status: '', cursor: '', limit: '20' };
const STATUSES = ['ok', 'pending', 'invalid_output', 'model_error', 'not_applicable'];
const SENTIMENTS = ['negative', 'positive', 'neutral', 'mixed'];

/** Bấm thường vào link trong dòng thì mở modal; Ctrl/Cmd/Shift/chuột giữa vẫn mở trang riêng ở tab mới. */
const openInModal = (event: MouseEvent) => {
  if (event.metaKey || event.ctrlKey || event.shiftKey || event.button !== 0) {
    event.stopPropagation();
    return;
  }
  event.preventDefault();
};

export function ReviewsPage() {
  usePageTitle('Đánh giá khách hàng');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Đánh giá khách hàng' }]);
  const labels = useLabels();
  const [filters, setFilters] = useSearchState(DEFAULTS);
  const [openUid, openReview, closeReview] = useModalParam('review');
  // Các cursor đã đi qua, để có nút "trang trước" với API phân trang bằng cursor
  const [history, setHistory] = useState<string[]>([]);
  const pageSize = Number(filters.limit) || 20;

  const filterKey = `${filters.category_id}|${filters.product_uid}|${filters.aspect_id}|${filters.sentiment}|${filters.status}|${filters.limit}`;
  useEffect(() => setHistory([]), [filterKey]);

  const reviews = useApi<Page<Review> & { total_count: number }>('/reviews', { ...filters, limit: pageSize });
  // Đủ mọi sản phẩm (API trả tối đa 100 mỗi trang) để hiện tên và cho bộ lọc Sản phẩm
  const products = useAllPages<Product>('/products', { category_id: filters.category_id });
  const productNames = useMemo(
    () => new Map((products.data?.items ?? []).map((p) => [p.product_uid, p.product_name])),
    [products.data],
  );

  const setFilter = (patch: Partial<typeof DEFAULTS>) => setFilters({ ...patch, cursor: '' });
  const pageIndex = history.length;
  const items = reviews.data?.items ?? [];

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

  const activeFilters = Object.entries(filters).some(
    ([key, value]) => !['cursor', 'limit'].includes(key) && value,
  );

  return (
    <div className="page">
      <PageHeader
        icon="comment"
        title="Đánh giá khách hàng"
        description="Đánh giá kèm nhãn khía cạnh, cảm xúc và đoạn bằng chứng của AI. Bấm vào một dòng để xem chi tiết."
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
          <button
            type="button"
            className="btn"
            onClick={() => setFilters({ ...DEFAULTS, limit: filters.limit })}
          >
            Xóa bộ lọc
          </button>
        )}
        {activeFilters && !reviews.loading && reviews.data?.total_count != null && (
          <FilterResultCount count={reviews.data.total_count} unit="đánh giá" />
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
            onRowClick={(r) => openReview(r.review_uid)}
            activeRowKey={openUid}
            paginate={false}
            layout="fixed"
            rowHeight={64}
            minWidth={1020}
            maxHeight="max(420px, calc(100dvh - 330px))"
            footer={`Hàng ${number(pageIndex * pageSize + 1)}–${number(pageIndex * pageSize + d.items.length)}`}
            pager={
              <>
                <label className="page-size">
                  Số dòng mỗi trang
                  <select value={filters.limit} onChange={(event) => setFilter({ limit: event.target.value })}>
                    {PAGE_SIZES.map((size) => (
                      <option key={size} value={size}>
                        {size}
                      </option>
                    ))}
                  </select>
                </label>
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
                  <span className="page-indicator">Trang {number(pageIndex + 1)}</span>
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
                width: 104,
                sortValue: (r) => Number(r.review_uid.replace(/\D/g, '')),
                render: (r) => (
                  <Link className="cell-link code" to={`/reviews/${r.review_uid}`} onClick={openInModal}>
                    {r.review_uid}
                  </Link>
                ),
              },
              {
                key: 'date',
                header: 'Ngày đăng',
                width: 100,
                nowrap: true,
                sortValue: (r) => r.review_created_at,
                render: (r) => day(r.review_created_at),
              },
              {
                key: 'product',
                header: 'Sản phẩm',
                width: 210,
                sortValue: (r) => productNames.get(r.product_uid) ?? r.product_uid,
                render: (r) => (
                  <Link
                    to={`/products/${encodeURIComponent(r.product_uid)}`}
                    onClick={(event) => event.stopPropagation()}
                  >
                    <Truncate>{productNames.get(r.product_uid) ?? r.product_uid}</Truncate>
                  </Link>
                ),
              },
              {
                key: 'category',
                header: 'Nhóm',
                width: 140,
                sortValue: (r) => labels.category(r.category_id),
                render: (r) => <CategoryTag id={r.category_id} />,
              },
              {
                key: 'rating',
                header: 'Sao',
                width: 88,
                sortValue: (r) => r.rating,
                render: (r) => <Stars value={r.rating} />,
              },
              {
                key: 'text',
                header: 'Nội dung',
                render: (r) =>
                  r.text ? (
                    <Truncate lines={2} tip={r.text}>
                      <EvidenceText text={r.text} predictions={r.predictions} />
                    </Truncate>
                  ) : (
                    <span className="muted">Không có nội dung</span>
                  ),
              },
              {
                key: 'ai',
                header: 'Kết quả AI',
                width: 168,
                render: (r) => <AiResult status={r.absa_status} predictions={r.predictions} />,
              },
            ]}
          />
        )}
      </Card>

      {openUid && (
        <ReviewModal
          reviewUid={openUid}
          siblings={items.map((r) => r.review_uid)}
          onNavigate={openReview}
          onClose={closeReview}
        />
      )}
    </div>
  );
}

/**
 * Một cột cho kết quả AI: đã phân tích thì hiện nhãn khía cạnh, chưa thì hiện trạng thái.
 * Hai thông tin này loại trừ nhau nên gộp được, không cần hai cột.
 */
export function AiResult({ status: value, predictions }: { status: string; predictions: Prediction[] }) {
  const labels = useLabels();
  const popoverId = useId();
  if (value !== 'ok') return <StatusBadge value={value} />;
  if (predictions.length === 0) return <span className="muted">Không nhắc khía cạnh nào</span>;
  const badge = (p: Prediction) => {
    const text = `${labels.aspect(p.aspect_id)} · ${sentiment(p.sentiment)}`;
    return <span key={p.aspect_id} className={`badge ${p.sentiment}`} title={text}>{text}</span>;
  };
  return (
    <div className="ai-result">
      {badge(predictions[0])}
      {predictions.length > 1 && (
        <>
          <button type="button" className="ai-result-more" popoverTarget={popoverId}
            aria-label={`Xem tất cả ${predictions.length} khía cạnh`}
            onClick={(event) => event.stopPropagation()}>…</button>
          <div id={popoverId} popover="auto" role="tooltip" className="ai-result-popover"
            onClick={(event) => event.stopPropagation()}>
            <div className="chips">{predictions.map(badge)}</div>
          </div>
        </>
      )}
    </div>
  );
}
