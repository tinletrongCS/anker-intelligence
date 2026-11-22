import { useMemo } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import type { Alert } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { AlertBadge } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterWidget } from '../components/FilterWidget';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { alertStatus, number, percent } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { alertHeatColor } from '../lib/scale.mjs';
import { useSearchState } from '../lib/useSearchState';

const STATUSES: Alert['status'][] = ['emerging', 'watch', 'insufficient_sample'];

export function AlertsPage() {
  usePageTitle('Cảnh báo phàn nàn');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Cảnh báo phàn nàn' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState({ category_id: '', status: '' });
  const alerts = useApi<{ items: Alert[] }>('/alerts', { category_id: filters.category_id, limit: 100 });

  const all = alerts.data?.items ?? [];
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
        description="So sánh tỷ lệ chê của kỳ mới nhất với các kỳ trước. Nhóm chưa đủ số mẫu chỉ được theo dõi, không bị gắn cảnh báo."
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
          emptyText="Chưa có vấn đề nào đủ dữ liệu để theo dõi"
          showFreshness
        >
          {() => (
            <DataTable
              rows={rows}
              rowKey={(r) => String(r.alert_id)}
              onRowClick={(r) =>
                navigate(`/reviews?category_id=${r.category_id}&aspect_id=${r.aspect_id}&sentiment=negative`)
              }
              columns={[
                { key: 's', header: 'Trạng thái', render: (r) => <AlertBadge value={r.status} />, sortValue: (r) => STATUSES.indexOf(r.status) },
                {
                  key: 'a',
                  header: 'Khía cạnh',
                  sortValue: (r) => labels.aspect(r.aspect_id),
                  render: (r) => (
                    <>
                      <span className="cell-link">{labels.aspect(r.aspect_id)}</span>
                      <span className="cell-sub">
                        {labels.category(r.category_id)}
                        {r.product_uid && (
                          <>
                            {' · '}
                            <Link to={`/products/${r.product_uid}`} onClick={(e) => e.stopPropagation()}>
                              {r.product_uid}
                            </Link>
                          </>
                        )}
                      </span>
                    </>
                  ),
                },
                { key: 'w', header: 'Kỳ bắt đầu', nowrap: true, render: (r) => r.window_start, sortValue: (r) => r.window_start },
                { key: 'n', header: 'Số mẫu', numeric: true, render: (r) => number(r.support_n), sortValue: (r) => r.support_n },
                { key: 'x', header: 'Lượt chê', numeric: true, render: (r) => number(r.negative_count), sortValue: (r) => r.negative_count },
                {
                  key: 'r',
                  header: 'Tỷ lệ chê',
                  numeric: true,
                  sortValue: (r) => r.negative_rate,
                  render: (r) => (
                    <span className="heat-cell" style={{ background: alertHeatColor(r.negative_rate, r.status) ?? undefined }}>
                      {percent(r.negative_rate)}
                    </span>
                  ),
                },
                { key: 'b', header: 'Lịch sử', numeric: true, render: (r) => percent(r.baseline), sortValue: (r) => r.baseline },
                { key: 'why', header: 'Lý do', render: (r) => <span style={{ whiteSpace: 'normal' }}>{r.reason}</span> },
              ]}
            />
          )}
        </Card>
      </div>
    </div>
  );
}
