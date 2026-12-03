import { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Alert, AlertPageData } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { AlertBadge, CategoryTag } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterResultCount, FilterWidget } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { Truncate } from '../components/Truncate';
import { alertStatus, day, number, percent, windowLabel } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { alertHeatColor } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

const STATUSES: Alert['status'][] = ['emerging', 'watch', 'insufficient_sample'];
const DEFAULTS = { category_id: '', status: '', window: '', cursor: '', limit: '25', sort: '', direction: 'asc' };

export function AlertsPage() {
  usePageTitle('Cảnh báo phàn nàn');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Cảnh báo phàn nàn' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState(DEFAULTS);
  const [history, setHistory] = useState<string[]>([]);
  const pageSize = Number(filters.limit) || 25;
  const filterKey = `${filters.category_id}|${filters.status}|${filters.window}|${filters.limit}|${filters.sort}|${filters.direction}`;
  useEffect(() => setHistory([]), [filterKey]);
  const setFilter = (patch: Partial<typeof DEFAULTS>) => setFilters({ ...patch, cursor: '' });
  const alerts = useApi<AlertPageData>('/alerts', { ...filters, limit: pageSize });
  const rows = alerts.data?.items ?? [];
  const countOf = (value: Alert['status']) => alerts.data?.status_counts[value] ?? 0;

  return (
    <div className="page">
      <PageHeader
        icon="bell"
        title="Cảnh báo phàn nàn"
        description="Các mục theo dõi qua các kỳ, sắp xếp từ mới nhất. Nhóm chưa đủ số mẫu không bị gắn cảnh báo tăng đáng chú ý. Bấm vào một dòng để xem các đánh giá chê của khía cạnh qua các kỳ."
      />
      <DemoBanner meta={alerts.meta} />
      <div className="filter-bar">
        <FilterWidget
          label="Nhóm sản phẩm"
          value={filters.category_id}
          options={labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
          onChange={(value) => setFilter({ category_id: value })}
        />
        <FilterWidget
          label="Trạng thái"
          value={filters.status}
          options={STATUSES.map((value) => ({ value, label: alertStatus(value) }))}
          onChange={(value) => setFilter({ status: value })}
        />
        <FilterWidget label="Kỳ" value={filters.window}
          options={['week', '28d'].map((value) => ({ value, label: windowLabel(value) }))}
          onChange={(value) => setFilter({ window: value })} />
        {(filters.category_id || filters.status || filters.window) && !alerts.loading && alerts.data && (
          <FilterResultCount count={alerts.data.total_count} unit="cảnh báo" />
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
              paginate={false}
              sort={filters.sort ? { key: filters.sort, dir: filters.direction === 'desc' ? -1 : 1 } : null}
              onSortChange={(sort) => setFilter({ sort: sort?.key ?? '', direction: sort?.dir === -1 ? 'desc' : 'asc' })}
              footer={`Hiển thị ${number(history.length * pageSize + 1)}–${number(history.length * pageSize + rows.length)} / ${number(alerts.data?.total_count)} dòng`}
              pager={
                <>
                  <label className="page-size">
                    Số dòng mỗi trang
                    <select value={String(pageSize)} onChange={(event) => setFilter({ limit: event.target.value })}>
                      {[10, 25, 50, 100].map((size) => <option key={size} value={size}>{size}</option>)}
                    </select>
                  </label>
                  <span className="pager">
                    <button type="button" className="icon-btn" aria-label="Trang trước" disabled={!history.length || alerts.loading}
                      onClick={() => {
                        setFilters({ cursor: history.at(-1) ?? '' });
                        setHistory((previous) => previous.slice(0, -1));
                      }}><Icon name="chevronLeft" /></button>
                    <span className="page-indicator">Trang {number(history.length + 1)}</span>
                    <button type="button" className="icon-btn" aria-label="Trang sau" disabled={!alerts.data?.next_cursor || alerts.loading}
                      onClick={() => {
                        setHistory((previous) => [...previous, filters.cursor]);
                        setFilters({ cursor: alerts.data?.next_cursor ?? '' });
                      }}><Icon name="chevronRight" /></button>
                  </span>
                </>
              }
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
                  key: 'status',
                  header: 'Trạng thái',
                  width: 150,
                  render: (r) => <AlertBadge value={r.status} />,
                  sortValue: (r) => STATUSES.indexOf(r.status),
                },
                {
                  key: 'aspect',
                  header: 'Khía cạnh',
                  width: 160,
                  sortValue: (r) => labels.aspect(r.aspect_id),
                  render: (r) => <Truncate className="cell-strong">{labels.aspect(r.aspect_id)}</Truncate>,
                },
                {
                  key: 'category',
                  header: 'Nhóm',
                  width: 150,
                  sortValue: (r) => labels.category(r.category_id),
                  render: (r) => <CategoryTag id={r.category_id} />,
                },
                {
                  key: 'product',
                  header: 'Sản phẩm',
                  sortValue: (r) => r.product_name ?? '',
                  render: (r) =>
                    r.product_uid ? (
                      <Link
                        to={`/products/${encodeURIComponent(r.product_uid)}`}
                        onClick={(event) => event.stopPropagation()}
                      >
                        <Truncate>{r.product_name ?? r.product_uid}</Truncate>
                      </Link>
                    ) : (
                      <span className="muted">Cả nhóm</span>
                    ),
                },
                {
                  key: 'window_start',
                  header: 'Kỳ bắt đầu',
                  width: 110,
                  nowrap: true,
                  render: (r) => day(r.window_start),
                  sortValue: (r) => r.window_start,
                },
                {
                  key: 'support_n',
                  header: 'Số mẫu',
                  width: 90,
                  numeric: true,
                  render: (r) => number(r.support_n),
                  sortValue: (r) => r.support_n,
                },
                {
                  key: 'negative_count',
                  header: 'Lượt chê',
                  width: 90,
                  numeric: true,
                  render: (r) => number(r.negative_count),
                  sortValue: (r) => r.negative_count,
                },
                {
                  key: 'negative_rate',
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
                  key: 'baseline',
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
