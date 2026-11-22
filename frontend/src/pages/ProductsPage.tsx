import { useMemo } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Page, Product } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { Card } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterWidget } from '../components/FilterWidget';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { number, percent } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { barWidth } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

const normalize = (value: string) =>
  value
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .replace(/đ/g, 'd')
    .toLowerCase();

export function ProductsPage() {
  usePageTitle('Sản phẩm');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Sản phẩm' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState({ category_id: '', q: '' });
  const products = useApi<Page<Product>>('/products', { category_id: filters.category_id, limit: 100 });

  const rows = useMemo(() => {
    const items = products.data?.items ?? [];
    if (!filters.q) return items;
    const term = normalize(filters.q);
    return items.filter((p) => normalize(`${p.product_name} ${p.product_uid}`).includes(term));
  }, [products.data, filters.q]);

  return (
    <div className="page">
      <PageHeader
        icon="table"
        title="Sản phẩm"
        description="Số đánh giá và độ phủ AI của từng sản phẩm (toàn thời gian, từ bảng Gold)."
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
      </div>
      <Card
        title={`${number(rows.length)} sản phẩm`}
        state={products}
        isEmpty={() => rows.length === 0}
        emptyText="Không có sản phẩm phù hợp"
        showFreshness
      >
        {(d) => {
          const maxReviews = Math.max(0, ...rows.map((r) => r.review_count ?? 0));
          return (
            <DataTable
              rows={rows}
              rowKey={(r) => r.product_uid}
              onRowClick={(r) => navigate(`/products/${encodeURIComponent(r.product_uid)}`)}
              footer={d.next_cursor ? 'Đang hiển thị 100 sản phẩm đầu tiên' : undefined}
              columns={[
                {
                  key: 'name',
                  header: 'Sản phẩm',
                  sortValue: (r) => r.product_name,
                  render: (r) => (
                    <>
                      <Link className="cell-link" to={`/products/${encodeURIComponent(r.product_uid)}`} onClick={(e) => e.stopPropagation()}>
                        {r.product_name}
                      </Link>
                      <span className="cell-sub">{r.product_uid}</span>
                    </>
                  ),
                },
                { key: 'cat', header: 'Nhóm', sortValue: (r) => labels.category(r.category_id), render: (r) => labels.category(r.category_id) },
                {
                  key: 'reviews',
                  header: 'Số đánh giá',
                  numeric: true,
                  sortValue: (r) => r.review_count,
                  render: (r) =>
                    r.review_count == null ? (
                      <span className="muted">Chưa có số liệu</span>
                    ) : (
                      <span className="mini-bar">
                        {number(r.review_count)}
                        <span className="mini-bar-track">
                          <span className="mini-bar-fill" style={{ width: `${barWidth(r.review_count, maxReviews)}%`, display: 'block' }} />
                        </span>
                      </span>
                    ),
                },
                { key: 'text', header: 'Có nội dung', numeric: true, sortValue: (r) => r.text_review_count, render: (r) => number(r.text_review_count) },
                {
                  key: 'coverage',
                  header: 'Độ phủ AI',
                  numeric: true,
                  sortValue: (r) => r.predicted_coverage,
                  render: (r) => percent(r.predicted_coverage),
                },
              ]}
            />
          );
        }}
      </Card>
    </div>
  );
}
