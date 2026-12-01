import { useMemo } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Alert, Product } from '../api/types';
import { useAllPages } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { AlertBadge, CategoryTag } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterResultCount, FilterWidget } from '../components/FilterWidget';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { Truncate } from '../components/Truncate';
import { alertStatus, day, number, percent, windowLabel } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { alertHeatColor } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

const STATUSES: Alert['status'][] = ['emerging', 'watch', 'insufficient_sample'];

export function AlertsPage() {
  usePageTitle('Cảnh báo phàn nàn');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Cảnh báo phàn nàn' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState({ category_id: '', status: '', window: '' });
  // Đủ mọi trang: cảnh báo theo sản phẩm có thể nhiều hơn 100 mục
  const alerts = useAllPages<Alert>('/alerts', { category_id: filters.category_id });
  const products = useAllPages<Product>('/products', { category_id: filters.category_id });
  const productNames = useMemo(
    () => new Map((products.data?.items ?? []).map((p) => [p.product_uid, p.product_name])),
    [products.data],
  );

  const all = (alerts.data?.items ?? []).filter((a) => !filters.window || a.window_type === filters.window);
  const rows = useMemo(
    () => (filters.status ? all.filter((a) => a.status === filters.status) : all),
    [all, filters.status],
  );
  const countOf = (value: Alert['status']) => all.filter((a) => a.status === value).length;

  return (
    <div className="page">
      <PageHeader
        icon="bell"
        title="Cảnh báo phàn nàn"
        description="So sánh tỷ lệ chê của kỳ mới nhất với các kỳ trước. Nhóm chưa đủ số mẫu chỉ được theo dõi, không bị gắn cảnh báo. Bấm vào một dòng để xem các đánh giá chê."
      />
      <DemoBanner meta={alerts.meta} />
      <div className="filter-bar">
        <FilterWidget
          label="Nhóm sản phẩm"
          value={filters.category_id}
          options={labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
          onChange={(value) => setFilters({ category_id: value })}
        />
        <FilterWidget
          label="Trạng thái"
          value={filters.status}
          options={STATUSES.map((value) => ({ value, label: alertStatus(value) }))}
          onChange={(value) => setFilters({ status: value })}
        />
        <FilterWidget label="Kỳ" value={filters.window}
          options={['week', '28d'].map((value) => ({ value, label: windowLabel(value) }))}
          onChange={(value) => setFilters({ window: value })} />
        {(filters.category_id || filters.status || filters.window) && !alerts.loading && alerts.data && (
          <FilterResultCount count={rows.length} unit="cảnh báo" />
        )}
      </div>
      <div className="dash-grid">
        {STATUSES.map((value) => (
          <ScalarCard
            key={value}
            className="span-4"
            title={alertStatus(value)}
            value={number(countOf(value))}
            caption="mục"
            loading={alerts.loading}
          />
        ))}
        <Card
          title="Danh sách"
          state={alerts}
          isEmpty={() => rows.length === 0}
          emptyText="Chưa có mục theo dõi trong bản Gold này phù hợp với bộ lọc"
          showFreshness
        >
          {() => (
            <DataTable
              rows={rows}
              rowKey={(r) => String(r.alert_id)}
              onRowClick={(r) =>
                navigate(
                  `/reviews?${new URLSearchParams({
                    category_id: r.category_id,
                    aspect_id: r.aspect_id,
                    sentiment: 'negative',
                    ...(r.product_uid ? { product_uid: r.product_uid } : {}),
                  })}`,
                )
              }
              layout="fixed"
              rowHeight={52}
              minWidth={1420}
              columns={[
                {
                  key: 's',
                  header: 'Trạng thái',
                  width: 150,
                  render: (r) => <AlertBadge value={r.status} />,
                  sortValue: (r) => STATUSES.indexOf(r.status),
                },
                {
                  key: 'a',
                  header: 'Khía cạnh',
                  width: 160,
                  sortValue: (r) => labels.aspect(r.aspect_id),
                  render: (r) => <Truncate className="cell-strong">{labels.aspect(r.aspect_id)}</Truncate>,
                },
                {
                  key: 'c',
                  header: 'Nhóm',
                  width: 150,
                  sortValue: (r) => labels.category(r.category_id),
                  render: (r) => <CategoryTag id={r.category_id} />,
                },
                {
                  key: 'p',
                  header: 'Sản phẩm',
                  sortValue: (r) => (r.product_uid ? (productNames.get(r.product_uid) ?? r.product_uid) : ''),
                  render: (r) =>
                    r.product_uid ? (
                      <Link
                        to={`/products/${encodeURIComponent(r.product_uid)}`}
                        onClick={(event) => event.stopPropagation()}
                      >
                        <Truncate>{productNames.get(r.product_uid) ?? r.product_uid}</Truncate>
                      </Link>
                    ) : (
                      <span className="muted">Cả nhóm</span>
                    ),
                },
                {
                  key: 'w',
                  header: 'Kỳ bắt đầu',
                  width: 110,
                  nowrap: true,
                  render: (r) => day(r.window_start),
                  sortValue: (r) => r.window_start,
                },
                {
                  key: 'n',
                  header: 'Số mẫu',
                  width: 90,
                  numeric: true,
                  render: (r) => number(r.support_n),
                  sortValue: (r) => r.support_n,
                },
                {
                  key: 'x',
                  header: 'Lượt chê',
                  width: 90,
                  numeric: true,
                  render: (r) => number(r.negative_count),
                  sortValue: (r) => r.negative_count,
                },
                {
                  key: 'r',
                  header: 'Tỷ lệ chê',
                  width: 100,
                  numeric: true,
                  sortValue: (r) => r.negative_rate,
                  render: (r) => (
                    <span className="heat-cell" style={{ background: alertHeatColor(r.negative_rate, r.status) ?? undefined }}>
                      {percent(r.negative_rate)}
                    </span>
                  ),
                },
                {
                  key: 'b',
                  header: 'Lịch sử',
                  width: 90,
                  numeric: true,
                  render: (r) => percent(r.baseline),
                  sortValue: (r) => r.baseline,
                },
                {
                  key: 'why',
                  header: 'Lý do',
                  width: 220,
                  render: (r) => <Truncate lines={2}>{r.reason}</Truncate>,
                },
              ]}
            />
          )}
        </Card>
      </div>
    </div>
  );
}
