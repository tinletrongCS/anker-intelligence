import { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Params } from '../api/client';
import type { Alert, AlertPageData, AlertPriority } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { CategoryTag, PriorityBadge } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable, type Column, type TableSort } from '../components/DataTable';
import { FilterResultCount, FilterWidget } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { DemoBanner, PageHeader, Tabs, usePageTitle } from '../components/Page';
import { Truncate } from '../components/Truncate';
import { alertAction, day, number, percent, priorityLabel, windowLabel } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { alertHeatColor } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

const PRIORITIES: AlertPriority[] = ['urgent', 'act', 'watch'];
const DEFAULTS = { scope: 'product', category_id: '', status: 'actionable', window: '28d' };
type Scope = 'product' | 'category';
type TablePage = { key: string; cursor: string; history: string[]; limit: number; sort: TableSort };

function useAlertPage(scope: Scope, params: Params) {
  const key = JSON.stringify(params);
  const initial: TablePage = { key, cursor: '', history: [], limit: 100, sort: null };
  const [saved, setSaved] = useState(initial);
  // Không dùng cursor cũ cho bộ lọc mới, kể cả trước khi effect có thể chạy.
  const page = saved.key === key ? saved : initial;
  const api = useApi<AlertPageData>('/alerts', {
    ...params, scope, limit: page.limit, cursor: page.cursor,
    sort: page.sort?.key, direction: page.sort?.dir === -1 ? 'desc' : 'asc',
  });
  return { api, page, update: (patch: Partial<TablePage>) => setSaved({ ...page, ...patch }) };
}

export function AlertsPage() {
  usePageTitle('Việc cần làm');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Việc cần làm' }]);
  const labels = useLabels();
  const [filters, setFilters] = useSearchState(DEFAULTS);
  const scope: Scope = filters.scope === 'category' ? 'category' : 'product';
  const actionable = !filters.status || filters.status === 'actionable';
  const params: Params = {
    category_id: filters.category_id,
    window: filters.window || '28d',
    status: actionable ? undefined : filters.status,
    exclude_status: actionable ? 'insufficient_sample' : undefined,
  };
  const products = useAlertPage('product', params);
  const categories = useAlertPage('category', params);
  const ready = products.api.data && categories.api.data && !products.api.error && !categories.api.error;
  const loading = products.api.loading || categories.api.loading;
  const total = ready ? products.api.data!.total_count + categories.api.data!.total_count : null;

  return (
    <div className="page">
      <PageHeader icon="bell" title="Việc cần làm"
        description="Việc cần làm từ đánh giá của khách: Kiểm tra gấp (an toàn), Cần xử lý (tỷ lệ chê tăng rõ so với 4 tuần trước), Theo dõi. Bấm một dòng để xem các đánh giá chê." />
      <DemoBanner meta={products.api.meta ?? categories.api.meta} />
      <div className="filter-bar">
        <FilterWidget label="Nhóm sản phẩm" value={filters.category_id}
          options={labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
          onChange={(category_id) => setFilters({ category_id })} />
        <FilterWidget label="Trạng thái" value={actionable ? 'actionable' : filters.status} clearable={false}
          options={[
            { value: 'actionable', label: 'Cần hành động và theo dõi' },
            { value: 'emerging', label: 'Kiểm tra gấp / Cần xử lý' },
            { value: 'watch', label: 'Theo dõi' },
            { value: 'insufficient_sample', label: 'Chưa đủ mẫu' },
          ]}
          onChange={(status) => setFilters({ status })} />
        <FilterWidget label="Kỳ" value={String(params.window)} clearable={false} icon="calendar"
          options={['28d', 'week'].map((value) => ({ value, label: windowLabel(value) }))}
          onChange={(window) => setFilters({ window })} />
        {!loading && total !== null && <FilterResultCount count={total} unit="mục theo sản phẩm và danh mục" />}
      </div>
      <div className="dash-grid">
        {PRIORITIES.map((priority) => (
          <ScalarCard key={priority} className="span-4" title={priorityLabel(priority)} loading={loading}
            value={number(ready ? products.api.data!.priority_counts[priority] + categories.api.data!.priority_counts[priority] : null)}
            caption="mục theo nhóm sản phẩm và kỳ đã chọn" />
        ))}
        <div className="span-12">
          <Tabs<Scope> value={scope}
            tabs={[
              { value: 'product', label: 'Theo sản phẩm' },
              { value: 'category', label: 'Theo danh mục' },
            ]}
            onChange={(scope) => setFilters({ scope })} />
          <AlertList key={scope} scope={scope} table={scope === 'product' ? products : categories} />
        </div>
      </div>
    </div>
  );
}

function AlertList({ scope, table }: { scope: Scope; table: ReturnType<typeof useAlertPage> }) {
  const labels = useLabels();
  const navigate = useNavigate();
  const { api, page, update } = table;
  const productScope = scope === 'product';
  const columns: Column<Alert>[] = [
    { key: 'status', header: 'Mức', width: 130,
      sortValue: (r) => ['urgent', 'act', 'watch', 'insufficient'].indexOf(r.priority),
      render: (r) => <PriorityBadge value={r.priority} /> },
    ...(productScope ? [{
      key: 'product', header: 'Sản phẩm', width: 200,
      sortValue: (r: Alert) => r.product_name ?? '',
      render: (r: Alert) => r.product_uid ? (
        <Link to={`/products/${encodeURIComponent(r.product_uid)}`} onClick={(event) => event.stopPropagation()}>
          <Truncate lines={2}>{r.product_name ?? r.product_uid}</Truncate>
        </Link>
      ) : <span className="muted">—</span>,
    }] : []),
    { key: 'category', header: 'Nhóm', width: 120, sortValue: (r) => labels.category(r.category_id),
      render: (r) => <CategoryTag id={r.category_id} /> },
    { key: 'aspect', header: 'Khía cạnh', width: 140, sortValue: (r) => labels.aspect(r.aspect_id),
      render: (r) => <Truncate lines={2} className="cell-strong">{labels.aspect(r.aspect_id)}</Truncate> },
    { key: 'window_start', header: 'Kỳ', width: 120, sortValue: (r) => r.window_start,
      render: (r) => <span>{windowLabel(r.window_type)}<br /><span className="muted">{day(r.window_start)}</span></span> },
    { key: 'support_n', header: 'Lượt nhắc', width: 80, numeric: true,
      sortValue: (r) => r.support_n, render: (r) => number(r.support_n) },
    { key: 'negative_count', header: 'Lượt chê', width: 80, numeric: true,
      sortValue: (r) => r.negative_count, render: (r) => number(r.negative_count) },
    { key: 'negative_rate', header: 'Tỷ lệ chê', width: 90, numeric: true, sortValue: (r) => r.negative_rate,
      render: (r) => <span className="heat-cell" style={{ background: alertHeatColor(r.negative_rate, r.status) ?? undefined }}>{percent(r.negative_rate)}</span> },
    { key: 'baseline', header: 'Kỳ trước', width: 90, numeric: true,
      sortValue: (r) => r.baseline, render: (r) => percent(r.baseline) },
    { key: 'action', header: 'Hành động', width: 360,
      render: (r) => <Truncate lines={3}>{alertAction(r.reason)}</Truncate> },
  ];

  return (
    <Card title={productScope ? 'Cảnh báo theo sản phẩm' : 'Cảnh báo theo danh mục'} state={api}
      isEmpty={(data) => data.items.length === 0} emptyText="Chưa có mục phù hợp với bộ lọc trong bản Gold này" showFreshness>
      {(data) => (
        <DataTable rows={data.items} columns={columns} rowKey={(r) => String(r.alert_id)}
          layout="fixed" rowHeight={88} minWidth={productScope ? 1420 : 1220} maxHeight={560}
          paginate={false} sort={page.sort}
          onSortChange={(sort) => update({ sort, cursor: '', history: [] })}
          onRowClick={(r) => navigate(`/reviews?${new URLSearchParams({
            category_id: r.category_id, aspect_id: r.aspect_id, sentiment: 'negative',
            ...(r.product_uid ? { product_uid: r.product_uid } : {}),
          })}`)}
          footer={`Hiển thị ${number(page.history.length * page.limit + 1)}–${number(page.history.length * page.limit + data.items.length)} / ${number(data.total_count)} mục`}
          pager={
            <>
              <label className="page-size">Số dòng mỗi trang
                <select value={page.limit} onChange={(event) => update({ limit: Number(event.target.value), cursor: '', history: [] })}>
                  {[25, 50, 100].map((size) => <option key={size} value={size}>{size}</option>)}
                </select>
              </label>
              <span className="pager">
                <button type="button" className="icon-btn" aria-label="Trang trước" disabled={!page.history.length || api.loading}
                  onClick={() => update({ cursor: page.history.at(-1) ?? '', history: page.history.slice(0, -1) })}>
                  <Icon name="chevronLeft" />
                </button>
                <span className="page-indicator">Trang {number(page.history.length + 1)}</span>
                <button type="button" className="icon-btn" aria-label="Trang sau" disabled={!data.next_cursor || api.loading}
                  onClick={() => update({ cursor: data.next_cursor!, history: [...page.history, page.cursor] })}>
                  <Icon name="chevronRight" />
                </button>
              </span>
            </>
          } />
      )}
    </Card>
  );
}
