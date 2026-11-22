import { useMemo } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';

import type { Page, Product, ProductAspects, Review } from '../api/types';
import { useApi } from '../api/useApi';
import { EChart } from '../charts/EChart';
import { lineTrendChart, rowChart } from '../charts/options';
import { useBreadcrumbs } from '../components/AppShell';
import { EvidenceText, SentimentChips, Stars, StatusBadge } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterWidget } from '../components/FilterWidget';
import { DemoBanner, PageHeader, usePageTitle } from '../components/Page';
import { ErrorState } from '../components/States';
import { date, number, percent, shortDate, windowLabel } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';
import { heatColor } from '../lib/scale.mjs';
import { uniqueSorted, useSearchState } from '../lib/useSearchState';

export function ProductDashboard() {
  const { productUid = '' } = useParams();
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState({ window: 'week' });
  const aspects = useApi<ProductAspects>(`/products/${encodeURIComponent(productUid)}/aspects`, { window: filters.window });
  const category = aspects.data?.category_id;
  const products = useApi<Page<Product>>(category ? '/products' : null, { category_id: category, limit: 100 });
  const reviews = useApi<Page<Review>>('/reviews', { product_uid: productUid, limit: 5 });
  const product = products.data?.items.find((p) => p.product_uid === productUid);
  const name = aspects.data?.product_name ?? productUid;

  usePageTitle(name);
  useBreadcrumbs([{ label: 'Sản phẩm', to: '/products' }, { label: name }]);

  const items = aspects.data?.items ?? [];
  const windows = uniqueSorted(items.map((i) => i.window_start));
  const latest = windows.at(-1);
  const mentioned = uniqueSorted(items.filter((i) => i.mention_count > 0).map((i) => i.aspect_id));
  const latestComplaints = items
    .filter((i) => i.window_start === latest && i.negative_count > 0)
    .sort((a, b) => b.negative_count - a.negative_count);

  const lineOption = useMemo(
    () =>
      lineTrendChart(
        windows.map(shortDate),
        mentioned.map((a) => ({
          name: labels.aspect(a),
          points: windows.map((w) => {
            const item = items.find((i) => i.aspect_id === a && i.window_start === w);
            return item ? { value: item.negative_rate, n: item.mention_count } : null;
          }),
        })),
        { percentAxis: true },
      ),
    [aspects.data, labels],
  );

  if (aspects.error) {
    return (
      <div className="page">
        <PageHeader icon="box" title="Sản phẩm" />
        <section className="card">
          <ErrorState error={aspects.error} onRetry={aspects.reload} />
          <p style={{ textAlign: 'center' }}>
            <Link to="/products">Về danh sách sản phẩm</Link>
          </p>
        </section>
      </div>
    );
  }

  return (
    <div className="page">
      <PageHeader
        icon="box"
        title={name}
        description={
          <>
            {labels.category(category)} · <span>{productUid}</span>
          </>
        }
      />
      <DemoBanner meta={aspects.meta} />
      <div className="filter-bar">
        <FilterWidget
          label="Kỳ"
          icon="calendar"
          clearable={false}
          value={filters.window}
          options={[
            { value: 'week', label: windowLabel('week') },
            { value: '28d', label: windowLabel('28d') },
          ]}
          onChange={(value) => setFilters({ window: value })}
        />
      </div>

      <div className="dash-grid">
        <ScalarCard className="span-4" title="Tổng đánh giá" value={number(product?.review_count)} loading={products.loading} />
        <ScalarCard className="span-4" title="Có nội dung" value={number(product?.text_review_count)} loading={products.loading} />
        <ScalarCard
          className="span-4"
          title="Độ phủ AI"
          value={percent(product?.predicted_coverage)}
          caption={`N=${number(product?.text_review_count)}`}
          loading={products.loading}
        />

        <Card
          className="span-8"
          title="Tỷ lệ chê theo kỳ"
          description="Mỗi đường là một khía cạnh; điểm trống là kỳ không có lượt nhắc"
          state={aspects}
          isEmpty={() => mentioned.length === 0}
          emptyText="Chưa có khía cạnh nào được nhắc tới"
          showFreshness
        >
          {() => <EChart option={lineOption} height={300} label="Biểu đồ đường tỷ lệ chê theo kỳ của sản phẩm" />}
        </Card>

        <Card
          className="span-4"
          title={latest ? `Lượt chê kỳ ${shortDate(latest)}` : 'Lượt chê kỳ gần nhất'}
          description="Bấm vào thanh để xem đánh giá"
          state={aspects}
          isEmpty={() => latestComplaints.length === 0}
          emptyText="Không có lượt chê trong kỳ này"
        >
          {() => (
            <EChart
              height={300}
              label="Biểu đồ thanh ngang lượt chê theo khía cạnh trong kỳ gần nhất"
              onClick={(event) => {
                const item = latestComplaints[event.dataIndex ?? -1];
                if (item) navigate(`/reviews?product_uid=${productUid}&aspect_id=${item.aspect_id}&sentiment=negative`);
              }}
              option={rowChart(
                latestComplaints.map((i) => ({
                  label: labels.aspect(i.aspect_id),
                  value: i.negative_count,
                  detail: `Nhắc tới ${number(i.mention_count)} lần trong kỳ`,
                })),
                'Lượt chê',
              )}
            />
          )}
        </Card>

        <Card title="Chi tiết theo kỳ" state={aspects} isEmpty={(d) => d.items.length === 0}>
          {(d) => (
            <DataTable
              rows={d.items.filter((i) => i.mention_count > 0)}
              rowKey={(r) => `${r.window_start}-${r.aspect_id}`}
              maxHeight={360}
              columns={[
                { key: 'w', header: 'Kỳ bắt đầu', nowrap: true, render: (r) => r.window_start, sortValue: (r) => r.window_start },
                { key: 'a', header: 'Khía cạnh', render: (r) => labels.aspect(r.aspect_id), sortValue: (r) => labels.aspect(r.aspect_id) },
                { key: 't', header: 'Có nội dung', numeric: true, render: (r) => number(r.text_review_count) },
                { key: 'm', header: 'Lượt nhắc', numeric: true, render: (r) => number(r.mention_count), sortValue: (r) => r.mention_count },
                { key: 'n', header: 'Lượt chê', numeric: true, render: (r) => number(r.negative_count), sortValue: (r) => r.negative_count },
                {
                  key: 'r',
                  header: 'Tỷ lệ chê',
                  numeric: true,
                  sortValue: (r) => r.negative_rate,
                  render: (r) => (
                    <span className="heat-cell" style={{ background: heatColor(r.negative_rate) ?? undefined }}>
                      {percent(r.negative_rate)}
                    </span>
                  ),
                },
                {
                  key: 'p',
                  header: 'Tỷ lệ phàn nàn',
                  numeric: true,
                  sortValue: (r) => r.complaint_prevalence,
                  render: (r) => percent(r.complaint_prevalence),
                },
              ]}
            />
          )}
        </Card>

        <Card
          title="Đánh giá gần đây"
          to={`/reviews?product_uid=${productUid}`}
          state={reviews}
          isEmpty={(d) => d.items.length === 0}
          emptyText="Sản phẩm chưa có đánh giá"
        >
          {(d) => (
            <DataTable
              rows={d.items}
              rowKey={(r) => r.review_uid}
              onRowClick={(r) => navigate(`/reviews/${r.review_uid}`)}
              footer={<Link to={`/reviews?product_uid=${productUid}`}>Xem tất cả đánh giá của sản phẩm</Link>}
              columns={[
                { key: 'd', header: 'Ngày', nowrap: true, render: (r) => (r.review_created_at ? date(r.review_created_at) : '—') },
                { key: 's', header: 'Sao', render: (r) => <Stars value={r.rating} /> },
                { key: 't', header: 'Nội dung', render: (r) => <div className="review-text"><EvidenceText text={r.text} predictions={r.predictions} /></div> },
                {
                  key: 'l',
                  header: 'Nhãn AI',
                  render: (r) =>
                    r.absa_status === 'ok' ? <SentimentChips predictions={r.predictions} /> : <StatusBadge value={r.absa_status} />,
                },
              ]}
            />
          )}
        </Card>
      </div>
    </div>
  );
}
