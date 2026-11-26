import { useMemo } from 'react';
import { Link } from 'react-router-dom';

import { API_BASE } from '../api/client';
import type { Freshness, MatrixItem, Overview, Taxonomy } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { CategoryIcons, CategoryTag, CountBadge } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterWidget, normalizeText } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { Modal } from '../components/Modal';
import { PageHeader, usePageTitle } from '../components/Page';
import { EmptyState } from '../components/States';
import { Truncate } from '../components/Truncate';
import { date, number } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { useModalParam, useSearchState } from '../lib/useSearchState';

type Category = Taxonomy['categories'][number];
type Aspect = Taxonomy['aspects'][number];

/** Số đánh giá AI đã gắn khía cạnh, theo cặp nhóm × khía cạnh (bảng Gold, toàn thời gian). null = chưa biết. */
function useMentionCounts() {
  const matrix = useApi<{ items: MatrixItem[] }>('/aspects/matrix');
  return useMemo(() => {
    if (!matrix.data) return null;
    return new Map(matrix.data.items.map((i) => [`${i.category_id}|${i.aspect_id}`, i]));
  }, [matrix.data]);
}

export function DataPage() {
  usePageTitle('Danh mục & tình trạng dữ liệu');
  useBreadcrumbs([{ label: 'Dữ liệu' }, { label: 'Danh mục & tình trạng' }]);
  // Modal theo tham số URL; dùng useModalParam để mở/đóng không xóa bộ lọc của bảng khía cạnh
  const [categoryParam, openCategory, closeCategory] = useModalParam('category_id');
  const [aspectParam, openAspect, closeAspect] = useModalParam('aspect_id');
  const [aspectFilters, setAspectFilters] = useSearchState({ ap_category: '', ap_q: '' });
  const freshness = useApi<Freshness>('/system/freshness');
  const taxonomy = useApi<Taxonomy>('/taxonomy');
  const mentions = useMentionCounts();
  const docsUrl = API_BASE.replace(/\/api\/v1$/, '') + '/docs';
  const data = taxonomy.data;
  const category = data?.categories.find((row) => row.category_id === categoryParam);
  const aspect = data?.aspects.find((row) => row.aspect_id === aspectParam);

  const applicableCount = (categoryId: string) =>
    data?.applicability.find((a) => a.category_id === categoryId)?.aspect_ids.length ?? 0;
  const categoriesOf = (aspectId: string) =>
    (data?.applicability ?? []).filter((a) => a.aspect_ids.includes(aspectId)).map((a) => a.category_id);

  const filteredAspects = useMemo(() => {
    const term = normalizeText(aspectFilters.ap_q.trim());
    return (data?.aspects ?? []).filter((a) => {
      if (aspectFilters.ap_category && !categoriesOf(a.aspect_id).includes(aspectFilters.ap_category)) return false;
      if (!term) return true;
      return normalizeText(`${a.display_name} ${a.aspect_id} ${a.description ?? ''}`).includes(term);
    });
    // categoriesOf chỉ phụ thuộc data
  }, [data, aspectFilters.ap_category, aspectFilters.ap_q]);

  return (
    <div className="page">
      <PageHeader
        icon="database"
        title="Danh mục & tình trạng dữ liệu"
        description="Mốc cập nhật của bảng Gold, số đánh giá đang chờ AI và bộ khía cạnh (taxonomy) đang dùng. Bấm vào một dòng để xem chi tiết."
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
          value={<span className="scalar-text">{freshness.data?.data_as_of ? date(freshness.data.data_as_of) : '—'}</span>}
          loading={freshness.loading}
        />
        <ScalarCard
          className="span-4"
          title="Đánh giá mới nhất nhận lúc"
          value={
            <span className="scalar-text">
              {freshness.data?.last_ingested_at ? date(freshness.data.last_ingested_at) : '—'}
            </span>
          }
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
              onRowClick={(r) => openCategory(r.category_id)}
              activeRowKey={category?.category_id}
              layout="fixed"
              rowHeight={48}
              columns={[
                {
                  key: 'c',
                  header: 'Nhóm',
                  sortValue: (r) => r.display_name,
                  render: (r) => (
                    <button
                      type="button"
                      className="taxonomy-trigger"
                      aria-haspopup="dialog"
                      onClick={(event) => {
                        event.stopPropagation();
                        openCategory(r.category_id);
                      }}
                    >
                      <CategoryTag id={r.category_id} />
                    </button>
                  ),
                },
                {
                  key: 'id',
                  header: 'Mã',
                  width: 140,
                  sortValue: (r) => r.category_id,
                  render: (r) => <Truncate className="code">{r.category_id}</Truncate>,
                },
                {
                  key: 'n',
                  header: 'Số khía cạnh',
                  width: 112,
                  numeric: true,
                  sortValue: (r) => applicableCount(r.category_id),
                  render: (r) => number(applicableCount(r.category_id)),
                },
              ]}
            />
          )}
        </Card>

        <Card
          className="span-7"
          title="Khía cạnh (taxonomy)"
          state={taxonomy}
          isEmpty={(d) => d.aspects.length === 0}
          emptyText="R3 chưa nạp taxonomy"
        >
          {(d) => (
            <>
              <div className="card-filter-bar">
                <label className="table-search">
                  <Icon name="search" />
                  <input
                    type="search"
                    value={aspectFilters.ap_q}
                    placeholder="Tìm theo tên, mã hoặc mô tả…"
                    aria-label="Tìm khía cạnh"
                    onChange={(event) => setAspectFilters({ ap_q: event.target.value })}
                  />
                </label>
                <FilterWidget
                  label="Áp dụng cho nhóm"
                  value={aspectFilters.ap_category}
                  options={d.categories.map((c) => ({ value: c.category_id, label: c.display_name }))}
                  onChange={(value) => setAspectFilters({ ap_category: value })}
                />
                {(aspectFilters.ap_q || aspectFilters.ap_category) && (
                  <button type="button" className="btn" onClick={() => setAspectFilters({ ap_category: '', ap_q: '' })}>
                    Xóa bộ lọc
                  </button>
                )}
              </div>
              {filteredAspects.length === 0 ? (
                <EmptyState title="Không có khía cạnh phù hợp" body="Thử từ khóa khác hoặc xóa bộ lọc." />
              ) : (
                <DataTable
                  rows={filteredAspects}
                  rowKey={(r) => r.aspect_id}
                  onRowClick={(r) => openAspect(r.aspect_id)}
                  activeRowKey={aspect?.aspect_id}
                  defaultPageSize={10}
                  layout="fixed"
                  rowHeight={64}
                  minWidth={570}
                  columns={[
                    {
                      key: 'n',
                      header: 'Khía cạnh',
                      width: 128,
                      sortValue: (r) => r.display_name,
                      render: (r) => (
                        <button
                          type="button"
                          className="taxonomy-trigger"
                          aria-haspopup="dialog"
                          onClick={(event) => {
                            event.stopPropagation();
                            openAspect(r.aspect_id);
                          }}
                        >
                          <Truncate>{r.display_name}</Truncate>
                        </button>
                      ),
                    },
                    {
                      key: 'id',
                      header: 'Mã',
                      width: 124,
                      sortValue: (r) => r.aspect_id,
                      render: (r) => <Truncate className="code">{r.aspect_id}</Truncate>,
                    },
                    {
                      key: 'd',
                      header: 'Mô tả',
                      render: (r) =>
                        r.description ? (
                          <Truncate lines={2}>{r.description}</Truncate>
                        ) : (
                          <span className="muted">—</span>
                        ),
                    },
                    {
                      key: 'c',
                      header: 'Áp dụng cho',
                      width: 118,
                      sortValue: (r) => categoriesOf(r.aspect_id).length,
                      render: (r) => <CategoryIcons ids={categoriesOf(r.aspect_id)} />,
                    },
                  ]}
                />
              )}
            </>
          )}
        </Card>
      </div>
      {data && (category || aspect) && (
        <TaxonomyDetail
          data={data}
          category={category}
          aspect={aspect}
          mentions={mentions}
          pendingTotal={freshness.data?.pending_count ?? null}
          onClose={category ? closeCategory : closeAspect}
        />
      )}
    </div>
  );
}

type DetailRow = { id: string; categoryId: string; aspectId: string; name: string; description: string | null };

function TaxonomyDetail({
  data,
  category,
  aspect,
  mentions,
  pendingTotal,
  onClose,
}: {
  data: Taxonomy;
  category?: Category;
  aspect?: Aspect;
  mentions: Map<string, MatrixItem> | null;
  pendingTotal: number | null;
  onClose: () => void;
}) {
  const labels = useLabels();
  const overview = useApi<Overview>(category ? '/overview' : null, { category_id: category?.category_id });

  const rows: DetailRow[] = category
    ? data.aspects
        .filter((a) =>
          data.applicability.find((row) => row.category_id === category.category_id)?.aspect_ids.includes(a.aspect_id),
        )
        .map((a) => ({
          id: a.aspect_id,
          categoryId: category.category_id,
          aspectId: a.aspect_id,
          name: a.display_name,
          description: a.description,
        }))
    : data.categories
        .filter((c) => data.applicability.some((row) => row.category_id === c.category_id && row.aspect_ids.includes(aspect!.aspect_id)))
        .map((c) => ({
          id: c.category_id,
          categoryId: c.category_id,
          aspectId: aspect!.aspect_id,
          name: c.display_name,
          description: null,
        }));

  const countOf = (row: DetailRow) => (mentions ? (mentions.get(`${row.categoryId}|${row.aspectId}`) ?? null) : undefined);
  const totalMentions = mentions ? rows.reduce((sum, row) => sum + (countOf(row)?.mention_count ?? 0), 0) : null;
  const pending = category ? (overview.data?.pending_count ?? null) : pendingTotal;

  const reviewsLink = (row: DetailRow) =>
    `/reviews?${new URLSearchParams({ category_id: row.categoryId, aspect_id: row.aspectId })}`;

  return (
    <Modal
      wide
      icon={category ? 'box' : 'table'}
      title={category?.display_name ?? aspect?.display_name}
      onClose={onClose}
      subtitle={
        <>
          {category ? <CategoryTag id={category.category_id} /> : <span className="code">{aspect?.aspect_id}</span>}
          {category && <span className="code">{category.category_id}</span>}
          {category && <CountBadge value={overview.data?.review_count} unit="đánh giá" />}
          <CountBadge value={totalMentions} unit="lượt nhắc khía cạnh" emptyText="Chưa có nhãn AI" />
          {pending != null && pending > 0 && <CountBadge value={pending} unit="chờ AI" tone="pending" />}
        </>
      }
      footer={
        category ? (
          <>
            <Link className="action-link" to={`/reviews?${new URLSearchParams({ category_id: category.category_id })}`}>
              Xem mọi đánh giá của nhóm <Icon name="chevronRight" />
            </Link>
            <Link className="btn" to={`/dashboard?${new URLSearchParams({ category_id: category.category_id })}`}>
              <Icon name="dashboard" /> Mở dashboard nhóm
            </Link>
          </>
        ) : undefined
      }
    >
      {!category && aspect?.description && (
        <p className="taxonomy-definition" lang="en">
          {aspect.description}
        </p>
      )}
      {totalMentions === 0 && (
        <p className="modal-note">
          Chưa có đánh giá nào được AI gắn {category ? 'khía cạnh của nhóm này' : 'khía cạnh này'}
          {pending ? `: ${number(pending)} đánh giá đang chờ AI phân tích.` : '.'} Số liệu sẽ có sau khi kết quả AI được
          ghi và bảng Gold được dựng lại.
        </p>
      )}
      <h3 className="modal-section-title">
        {category ? 'Khía cạnh áp dụng' : 'Nhóm sản phẩm áp dụng'} <span className="badge">{rows.length}</span>
      </h3>
      <DataTable
        rows={rows}
        rowKey={(r) => r.id}
        layout="fixed"
        rowHeight={category ? 60 : 48}
        minWidth={category ? 820 : 560}
        columns={[
          {
            key: 'name',
            header: category ? 'Khía cạnh' : 'Nhóm',
            width: category ? 170 : undefined,
            sortValue: (r) => r.name,
            render: (r) => (category ? <Truncate className="cell-strong">{r.name}</Truncate> : <CategoryTag id={r.id} />),
          },
          {
            key: 'id',
            header: 'Mã',
            width: 150,
            sortValue: (r) => r.id,
            render: (r) => <Truncate className="code">{r.id}</Truncate>,
          },
          ...(category
            ? [
                {
                  key: 'desc',
                  header: 'Mô tả',
                  render: (r: DetailRow) =>
                    r.description ? (
                      <Truncate lines={2}>{r.description}</Truncate>
                    ) : (
                      <span className="muted">—</span>
                    ),
                },
              ]
            : []),
          {
            key: 'mentions',
            header: 'Đánh giá nhắc tới',
            width: 150,
            sortValue: (r) => countOf(r)?.mention_count ?? 0,
            render: (r) => (
              <CountBadge value={countOf(r) === undefined ? null : (countOf(r)?.mention_count ?? 0)} unit="đánh giá" emptyText="Chưa có" />
            ),
          },
          {
            key: 'negative',
            header: 'Lượt chê',
            width: 110,
            sortValue: (r) => countOf(r)?.negative_count ?? 0,
            render: (r) => (
              <CountBadge
                value={countOf(r) === undefined ? null : (countOf(r)?.negative_count ?? 0)}
                unit="chê"
                tone="negative"
                emptyText="0"
              />
            ),
          },
          {
            key: 'go',
            header: '',
            width: 120,
            render: (r) => {
              // Chưa biết số liệu (API lỗi) thì vẫn cho xem; biết chắc bằng 0 thì khóa để không mở trang trống
              const empty = countOf(r) !== undefined && (countOf(r)?.mention_count ?? 0) === 0;
              return empty ? (
                <span className="link-disabled" title="Chưa có đánh giá nào được AI gắn khía cạnh này">
                  Xem đánh giá <Icon name="chevronRight" />
                </span>
              ) : (
                <Link
                  className="action-link"
                  to={reviewsLink(r)}
                  aria-label={`Xem đánh giá về ${category ? r.name : aspect?.display_name} của ${
                    category ? labels.category(category.category_id) : r.name
                  }`}
                >
                  Xem đánh giá <Icon name="chevronRight" />
                </Link>
              );
            },
          },
        ]}
      />
    </Modal>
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
