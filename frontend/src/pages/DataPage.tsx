import { useEffect, useRef } from 'react';
import { Link, useSearchParams } from 'react-router-dom';

import { API_BASE } from '../api/client';
import type { Freshness, Taxonomy } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { Icon } from '../components/Icon';
import { PageHeader, usePageTitle } from '../components/Page';
import { date, number } from '../lib/format.mjs';

export function DataPage() {
  usePageTitle('Danh mục & tình trạng dữ liệu');
  useBreadcrumbs([{ label: 'Dữ liệu' }, { label: 'Danh mục & tình trạng' }]);
  const [params, setParams] = useSearchParams();
  const freshness = useApi<Freshness>('/system/freshness');
  const taxonomy = useApi<Taxonomy>('/taxonomy');
  const docsUrl = API_BASE.replace(/\/api\/v1$/, '') + '/docs';
  const data = taxonomy.data;
  const category = data?.categories.find((row) => row.category_id === params.get('category_id'));
  const aspect = data?.aspects.find((row) => row.aspect_id === params.get('aspect_id'));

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
              rows={d.categories}
              rowKey={(r) => r.category_id}
              columns={[
                {
                  key: 'c',
                  header: 'Nhóm',
                  render: (r) => (
                    <button type="button" className="taxonomy-trigger" aria-haspopup="dialog"
                      onClick={() => setParams({ category_id: r.category_id })}>
                      {r.display_name}
                    </button>
                  ),
                },
                { key: 'n', header: 'Số khía cạnh áp dụng', numeric: true,
                  render: (r) => number(d.applicability.find((a) => a.category_id === r.category_id)?.aspect_ids.length ?? 0) },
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
                      <button type="button" className="taxonomy-trigger" aria-haspopup="dialog"
                        onClick={() => setParams({ aspect_id: r.aspect_id })}>
                        {r.display_name}
                      </button>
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
                      .map((a) => d.categories.find((c) => c.category_id === a.category_id)?.display_name ?? a.category_id)
                      .join(', ') || '—',
                },
              ]}
            />
          )}
        </Card>
      </div>
      {data && (category || aspect) && (
        <TaxonomyDetail data={data} category={category} aspect={aspect} onClose={() => setParams({}, { replace: true })} />
      )}
    </div>
  );
}

function TaxonomyDetail({ data, category, aspect, onClose }: {
  data: Taxonomy;
  category?: Taxonomy['categories'][number];
  aspect?: Taxonomy['aspects'][number];
  onClose: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (!dialog.current?.open) dialog.current?.showModal();
  }, []);

  const applicable = data.applicability.find((row) => row.category_id === category?.category_id);
  const rows = category
    ? data.aspects.filter((a) => applicable?.aspect_ids.includes(a.aspect_id)).map((a) => ({
        id: a.aspect_id, name: a.display_name, description: a.description,
        categoryId: category.category_id, aspectId: a.aspect_id,
      }))
    : data.categories.filter((c) => data.applicability.some((row) =>
        row.category_id === c.category_id && aspect && row.aspect_ids.includes(aspect.aspect_id)
      )).map((c) => ({
        id: c.category_id, name: c.display_name, description: null,
        categoryId: c.category_id, aspectId: aspect!.aspect_id,
      }));

  return (
    <dialog ref={dialog} className="taxonomy-dialog" aria-labelledby="taxonomy-title" onClose={onClose}>
      <header>
        <span className="taxonomy-symbol"><Icon name={category ? 'box' : 'table'} /></span>
        <div>
          <h2 id="taxonomy-title">{category?.display_name ?? aspect?.display_name}</h2>
          <code>{category?.category_id ?? aspect?.aspect_id}</code>
        </div>
        <form method="dialog"><button className="icon-btn" aria-label="Đóng"><Icon name="close" /></button></form>
      </header>
      <div className="taxonomy-body">
        {!category && aspect?.description && <p className="taxonomy-definition" lang="en">{aspect.description}</p>}
        <h3 id="taxonomy-list-heading">
          {category ? 'Khía cạnh áp dụng' : 'Nhóm sản phẩm áp dụng'} <span>{rows.length}</span>
        </h3>
        <ul aria-labelledby="taxonomy-list-heading" className={category ? 'aspect-list' : undefined}>
          {rows.map((row) => (
            <li key={row.id}>
              <div className="taxonomy-name">
                <strong>{row.name}</strong>
                <code>{row.id}</code>
              </div>
              {category && <p lang="en">{row.description}</p>}
              <Link className="taxonomy-review" to={`/reviews?${new URLSearchParams({ category_id: row.categoryId, aspect_id: row.aspectId })}`}
                aria-label={`Xem đánh giá về ${category ? row.name : aspect?.display_name} của ${category?.display_name ?? row.name}`}>
                Xem đánh giá <Icon name="chevronRight" />
              </Link>
            </li>
          ))}
        </ul>
      </div>
      {category && <footer><Link className="btn" to={`/dashboard?${new URLSearchParams({ category_id: category.category_id })}`}>
        <Icon name="dashboard" /> Mở dashboard nhóm
      </Link></footer>}
    </dialog>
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
