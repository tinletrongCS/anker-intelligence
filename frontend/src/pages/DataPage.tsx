import { Link } from 'react-router-dom';

import { API_BASE } from '../api/client';
import type { Freshness, Taxonomy } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { Icon } from '../components/Icon';
import { PageHeader, usePageTitle } from '../components/Page';
import { date, number } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';

export function DataPage() {
  usePageTitle('Danh mục & tình trạng dữ liệu');
  useBreadcrumbs([{ label: 'Dữ liệu' }, { label: 'Danh mục & tình trạng' }]);
  const labels = useLabels();
  const freshness = useApi<Freshness>('/system/freshness');
  const taxonomy = useApi<Taxonomy>('/taxonomy');
  const docsUrl = API_BASE.replace(/\/api\/v1$/, '') + '/docs';

  return (
    <div className="page">
      <PageHeader
        icon="database"
        title="Danh mục & tình trạng dữ liệu"
        description="Mốc cập nhật của bảng Gold, số đánh giá đang chờ AI và bộ khía cạnh (taxonomy) đang dùng."
        actions={
          <a className="btn" href={docsUrl} target="_blank" rel="noreferrer">
            Tài liệu API <Icon name="external" />
          </a>
        }
      />
      <div className="dash-grid">
        <ScalarCard
          className="span-4"
          title="Số liệu Gold cập nhật đến"
          value={<span style={{ fontSize: 22 }}>{freshness.data?.data_as_of ? date(freshness.data.data_as_of) : '—'}</span>}
          loading={freshness.loading}
        />
        <ScalarCard
          className="span-4"
          title="Đánh giá mới nhất nhận lúc"
          value={<span style={{ fontSize: 22 }}>{freshness.data?.last_ingested_at ? date(freshness.data.last_ingested_at) : '—'}</span>}
          loading={freshness.loading}
        />
        <ScalarCard
          className="span-4"
          title="Đang chờ AI"
          value={number(freshness.data?.pending_count)}
          caption={freshness.meta?.prediction_set_id ? `Phiên bản AI: ${freshness.meta.prediction_set_id}` : undefined}
          loading={freshness.loading}
        />

        <Card className="span-5" title="Nhóm sản phẩm" state={taxonomy} isEmpty={(d) => d.categories.length === 0}>
          {(d) => (
            <DataTable
              rows={d.applicability}
              rowKey={(r) => r.category_id}
              columns={[
                {
                  key: 'c',
                  header: 'Nhóm',
                  render: (r) => (
                    <Link className="cell-link" to={`/dashboard?category_id=${r.category_id}`}>
                      {labels.category(r.category_id)}
                    </Link>
                  ),
                },
                { key: 'n', header: 'Số khía cạnh áp dụng', numeric: true, render: (r) => number(r.aspect_ids.length) },
              ]}
            />
          )}
        </Card>

        <Card className="span-7" title="Khía cạnh (taxonomy)" state={taxonomy} isEmpty={(d) => d.aspects.length === 0} emptyText="R3 chưa nạp taxonomy">
          {(d) => (
            <DataTable
              rows={d.aspects}
              rowKey={(r) => r.aspect_id}
              columns={[
                {
                  key: 'n',
                  header: 'Khía cạnh',
                  sortValue: (r) => r.display_name,
                  render: (r) => (
                    <>
                      <strong>{r.display_name}</strong>
                      <span className="cell-sub">{r.aspect_id}</span>
                    </>
                  ),
                },
                { key: 'd', header: 'Mô tả', render: (r) => r.description ?? '—' },
                {
                  key: 'c',
                  header: 'Áp dụng cho',
                  render: (r) =>
                    d.applicability
                      .filter((a) => a.aspect_ids.includes(r.aspect_id))
                      .map((a) => labels.category(a.category_id))
                      .join(', ') || '—',
                },
              ]}
            />
          )}
        </Card>
      </div>
    </div>
  );
}

export function NotFoundPage() {
  usePageTitle('Không tìm thấy trang');
  useBreadcrumbs([]);
  return (
    <div className="page">
      <section className="card">
        <div className="state">
          <Icon name="search" />
          <strong>Không tìm thấy trang này</strong>
          <Link to="/">Về trang chủ</Link>
        </div>
      </section>
    </div>
  );
}
