import { useMemo } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Product } from '../api/types';
import { useAllPages } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { CategoryTag } from '../components/Badges';
import { Card } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterResultCount, FilterWidget, normalizeText } from '../components/FilterWidget';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { Truncate } from '../components/Truncate';
import { number, percent } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { barWidth } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

export function ProductsPage() {
  usePageTitle('Sản phẩm');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Sản phẩm' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState({ category_id: '', q: '' });
  // API trả tối đa 100 sản phẩm mỗi trang: gom đủ mọi trang, bảng tự phân trang phía client
  const products = useAllPages<Product>('/products', { category_id: filters.category_id });

  const rows = useMemo(() => {
    const items = products.data?.items ?? [];
    if (!filters.q) return items;
    const term = normalizeText(filters.q);
    return items.filter((p) => normalizeText(`${p.product_name} ${p.product_uid}`).includes(term));
  }, [products.data, filters.q]);

  const maxReviews = useMemo(() => Math.max(0, ...rows.map((r) => r.review_count ?? 0)), [rows]);

  return (
    <div className="page">
      <PageHeader
        icon="table"
        title="Sản phẩm"
        description="Số đánh giá và độ phủ AI của từng sản phẩm (toàn thời gian, từ bảng Gold). Bấm vào một dòng để mở dashboard sản phẩm."
      />
      <DemoBanner meta={products.meta} />
      <div className="filter-bar">
        <FilterWidget
          label="Nhóm sản phẩm"
          value={filters.category_id}
          options={labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
          onChange={(value) => setFilters({ category_id: value })}
        />
        {filters.q && (
          <FilterWidget
            label="Tên chứa"
            value={filters.q}
            options={[{ value: filters.q, label: `“${filters.q}”` }]}
            onChange={(value) => setFilters({ q: value })}
          />
        )}
        {(filters.q || filters.category_id) && !products.loading && products.data && (
          <FilterResultCount count={rows.length} unit="sản phẩm" />
        )}
      </div>
      <Card
        title={`${number(rows.length)} sản phẩm`}
        state={products}
        isEmpty={() => rows.length === 0}
        emptyText="Không có sản phẩm phù hợp"
        showFreshness
      >
        {() => (
          <DataTable
            rows={rows}
            rowKey={(r) => r.product_uid}
            onRowClick={(r) => navigate(`/products/${encodeURIComponent(r.product_uid)}`)}
            layout="fixed"
            rowHeight={48}
            minWidth={980}
            columns={[
              {
                key: 'uid',
                header: 'Mã sản phẩm',
                width: 120,
                sortValue: (r) => r.product_uid,
                render: (r) => <span className="code">{r.product_uid}</span>,
              },
              {
                key: 'name',
                header: 'Sản phẩm',
                sortValue: (r) => r.product_name,
                render: (r) => (
                  <Link
                    className="cell-link"
                    to={`/products/${encodeURIComponent(r.product_uid)}`}
                    onClick={(e) => e.stopPropagation()}
                  >
                    <Truncate>{r.product_name}</Truncate>
                  </Link>
                ),
              },
              {
                key: 'cat',
                header: 'Nhóm',
                width: 160,
                sortValue: (r) => labels.category(r.category_id),
                render: (r) => <CategoryTag id={r.category_id} />,
              },
              {
                key: 'reviews',
                header: 'Số đánh giá',
                width: 170,
                numeric: true,
                sortValue: (r) => r.review_count,
                render: (r) =>
                  r.review_count == null ? (
                    <span className="muted">Chưa có số liệu</span>
                  ) : (
                    <span className="mini-bar">
                      {number(r.review_count)}
                      <span className="mini-bar-track">
                        <span
                          className="mini-bar-fill"
                          style={{ width: `${barWidth(r.review_count, maxReviews)}%`, display: 'block' }}
                        />
                      </span>
                    </span>
                  ),
              },
              {
                key: 'text',
                header: 'Có nội dung',
                width: 120,
                numeric: true,
                sortValue: (r) => r.text_review_count,
                render: (r) => number(r.text_review_count),
              },
              {
                key: 'coverage',
                header: 'Độ phủ AI',
                width: 110,
                numeric: true,
                sortValue: (r) => r.predicted_coverage,
                render: (r) => percent(r.predicted_coverage),
              },
            ]}
          />
        )}
      </Card>
    </div>
  );
}
