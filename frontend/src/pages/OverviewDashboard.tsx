import { useCallback, useMemo } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import { clearApiCache, useAllPages, useApi } from '../api/useApi';
import type { Alert, AspectTrend, MatrixItem, Overview, ReviewTrend } from '../api/types';
import { EChart, type ChartClick } from '../charts/EChart';
import { barChart, COLORS, donutChart, lineTrendChart, rowChart, statusComboChart } from '../charts/options';
import { useBreadcrumbs } from '../components/AppShell';
import { AlertBadge, CategoryTag } from '../components/Badges';
import { Card, ScalarCard } from '../components/Card';
import { DataTable } from '../components/DataTable';
import { FilterResultCount, FilterWidget } from '../components/FilterWidget';
import { Icon } from '../components/Icon';
import { DemoBanner, PageHeader, Tabs, usePageTitle } from '../components/Page';
import { ErrorState } from '../components/States';
import { number, percent, shortDate, windowLabel } from '../lib/format.mjs';
import { categoryColor, useLabels } from '../lib/labels';
import { alertHeatColor, heatColor } from '../lib/scale.mjs';
import { uniqueSorted, useSearchState } from '../lib/useSearchState';

type Tab = 'tong-quan' | 'khia-canh' | 'xu-huong';

const DEFAULTS = { tab: 'tong-quan', category_id: '', window: 'week' };

const reviewsLink = (params: Record<string, string | undefined>) => {
  const query = new URLSearchParams(Object.entries(params).filter(([, v]) => v) as [string, string][]);
  return `/reviews?${query}`;
};

export function OverviewDashboard() {
  usePageTitle('Tổng quan đánh giá');
  useBreadcrumbs([{ label: 'Bộ sưu tập' }, { label: 'Tổng quan đánh giá' }]);
  const labels = useLabels();
  const navigate = useNavigate();
  const [filters, setFilters] = useSearchState(DEFAULTS);
  const tab = filters.tab as Tab;
  const category = filters.category_id;

  const overview = useApi<Overview>('/overview', { category_id: category });
  const reviewTrend = useApi<ReviewTrend>('/trends/reviews', { category_id: category, window: filters.window });
  // Đủ mọi trang để số "Xem tất cả N mục" đúng
  const alerts = useAllPages<Alert>('/alerts', { category_id: category });
  const matrix = useApi<{ items: MatrixItem[] }>(tab === 'khia-canh' ? '/aspects/matrix' : null, {
    category_id: category,
  });
  const aspectTrend = useApi<AspectTrend>(tab === 'xu-huong' ? '/trends/aspects' : null, {
    category_id: category,
    window: filters.window,
  });

  const reloadAll = () => {
    clearApiCache();
    [overview, reviewTrend, alerts, matrix, aspectTrend].forEach((state) => state.reload());
  };

  const categoryOptions = labels.categories.map((c) => ({ value: c.category_id, label: c.display_name }));

  return (
    <div className="page">
      <PageHeader
        title="Tổng quan đánh giá"
        description="Phản hồi của khách hàng theo nhóm sản phẩm và khía cạnh, tổng hợp từ bảng Gold."
        actions={
          <>
            <button type="button" className="icon-btn" onClick={reloadAll} title="Tải lại toàn bộ dashboard">
              <Icon name="refresh" />
            </button>
            <Link className="icon-btn" to="/data" title="Về dữ liệu của dashboard">
              <Icon name="info" />
            </Link>
          </>
        }
      />
      <DemoBanner meta={overview.meta} />
      <Tabs<Tab>
        value={tab}
        onChange={(value) => setFilters({ tab: value })}
        tabs={[
          { value: 'tong-quan', label: 'Tổng quan' },
          { value: 'khia-canh', label: 'Khía cạnh' },
          { value: 'xu-huong', label: 'Xu hướng' },
        ]}
      />
      <div className="filter-bar">
        <FilterWidget
          label="Nhóm sản phẩm"
          value={category}
          options={categoryOptions}
          onChange={(value) => setFilters({ category_id: value })}
        />
        {tab !== 'khia-canh' && (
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
        )}
        {category && overview.data && !overview.loading && (
          <FilterResultCount count={overview.data.review_count} unit="đánh giá trong Gold" />
        )}
        {tab !== 'khia-canh' && filters.window !== DEFAULTS.window && (
          tab === 'tong-quan'
            ? reviewTrend.data && !reviewTrend.loading && <FilterResultCount count={reviewTrend.data.items.length} unit="kỳ có số liệu đánh giá" />
            : aspectTrend.data && !aspectTrend.loading && <FilterResultCount count={new Set(aspectTrend.data.items.map((item) => item.window_start)).size} unit="kỳ có số liệu khía cạnh" />
        )}
      </div>

      {tab === 'tong-quan' && (
        <OverviewTab
          overview={overview}
          reviewTrend={reviewTrend}
          alerts={alerts}
          category={category}
          onComplaintClick={(aspectId) =>
            navigate(reviewsLink({ aspect_id: aspectId, sentiment: 'negative', category_id: category }))
          }
        />
      )}
      {tab === 'khia-canh' && <AspectTab matrix={matrix} category={category} />}
      {tab === 'xu-huong' && <TrendTab aspectTrend={aspectTrend} reviewTrend={reviewTrend} />}
    </div>
  );
}

function OverviewTab({
  overview,
  reviewTrend,
  alerts,
  category,
  onComplaintClick,
}: {
  overview: ReturnType<typeof useApi<Overview>>;
  reviewTrend: ReturnType<typeof useApi<ReviewTrend>>;
  alerts: ReturnType<typeof useAllPages<Alert>>;
  category: string;
  onComplaintClick: (aspectId: string) => void;
}) {
  const labels = useLabels();
  const data = overview.data;
  const complaints = data?.top_complaints ?? [];
  const handleRowClick = useCallback(
    (event: ChartClick) => {
      const item = complaints[event.dataIndex ?? -1];
      if (item) onComplaintClick(item.aspect_id);
    },
    [complaints, onComplaintClick],
  );

  const comboOption = useMemo(
    () =>
      statusComboChart(
        (reviewTrend.data?.items ?? []).map((item) => ({
          label: shortDate(item.window_start),
          predicted: item.predicted_count,
          pending: item.pending_count,
          error: item.error_count,
          coverage: item.predicted_coverage,
        })),
      ),
    [reviewTrend.data],
  );

  if (overview.error) {
    return (
      <div className="dash-grid">
        <section className="card span-12">
          <ErrorState error={overview.error} onRetry={overview.reload} />
        </section>
      </div>
    );
  }

  return (
    <div className="dash-grid">
      <ScalarCard title="Tổng đánh giá" value={number(data?.review_count)} caption="Đã chống trùng" loading={overview.loading} />
      <ScalarCard
        title="Đánh giá có nội dung"
        value={number(data?.text_review_count)}
        caption="Có chữ để AI phân tích"
        loading={overview.loading}
      />
      <ScalarCard
        title="Đã phân tích AI"
        value={number(data?.predicted_count)}
        caption="Có nhãn khía cạnh hợp lệ"
        loading={overview.loading}
      />
      <ScalarCard
        title="Độ phủ AI"
        value={percent(data?.predicted_coverage)}
        caption={`Trên đánh giá có nội dung · N=${number(data?.text_review_count)}`}
        loading={overview.loading}
      />

      <Card
        className="span-8"
        title="Đánh giá có nội dung theo kỳ"
        description="Chia theo trạng thái phân tích AI; đường là độ phủ AI"
        state={reviewTrend}
        isEmpty={(d) => d.items.length === 0}
        showFreshness
        table={(d) => (
          <DataTable
            rows={d.items}
            rowKey={(r) => r.window_start}
            maxHeight={300}
            columns={[
              { key: 'w', header: 'Kỳ bắt đầu', nowrap: true, render: (r) => r.window_start, sortValue: (r) => r.window_start },
              { key: 'p', header: 'Đã phân tích', numeric: true, sortValue: (r) => r.predicted_count, render: (r) => number(r.predicted_count) },
              { key: 'q', header: 'Đang chờ AI', numeric: true, sortValue: (r) => r.pending_count, render: (r) => number(r.pending_count) },
              { key: 'e', header: 'Lỗi AI', numeric: true, sortValue: (r) => r.error_count, render: (r) => number(r.error_count) },
              { key: 'n', header: 'Có nội dung', numeric: true, sortValue: (r) => r.text_review_count, render: (r) => number(r.text_review_count) },
              { key: 'c', header: 'Độ phủ AI', numeric: true, sortValue: (r) => r.predicted_coverage, render: (r) => percent(r.predicted_coverage) },
            ]}
          />
        )}
      >
        {() => <EChart option={comboOption} height={300} label="Biểu đồ cột chồng số đánh giá theo trạng thái AI và độ phủ AI theo kỳ" />}
      </Card>

      <Card className="span-4" title="Trạng thái phân tích AI" description="Đánh giá có nội dung" state={overview}>
        {(d) => (
          <EChart
            height={300}
            label="Biểu đồ tròn trạng thái phân tích AI"
            option={donutChart(
              [
                { name: 'Đã phân tích', value: d.predicted_count, color: COLORS.brand },
                { name: 'Đang chờ AI', value: d.pending_count, color: COLORS.pending },
                { name: 'Lỗi AI', value: d.error_count, color: COLORS.danger },
              ],
              'Có nội dung',
            )}
          />
        )}
      </Card>

      <Card
        className="span-6"
        title="Khía cạnh bị chê nhiều nhất"
        description="Số đánh giá chê; bấm vào thanh để xem đánh giá"
        to={reviewsLink({ sentiment: 'negative', category_id: category })}
        state={overview}
        isEmpty={(d) => d.top_complaints.length === 0}
        emptyText="Chưa có lượt chê nào"
        table={(d) => (
          <DataTable
            rows={d.top_complaints}
            rowKey={(r) => r.aspect_id}
            columns={[
              { key: 'a', header: 'Khía cạnh', sortValue: (r) => labels.aspect(r.aspect_id), render: (r) => labels.aspect(r.aspect_id) },
              { key: 'n', header: 'Lượt chê', numeric: true, sortValue: (r) => r.negative_count, render: (r) => number(r.negative_count) },
              { key: 'm', header: 'Lượt nhắc', numeric: true, sortValue: (r) => r.mention_count, render: (r) => number(r.mention_count) },
            ]}
          />
        )}
      >
        {(d) => (
          <EChart
            height={260}
            label="Biểu đồ thanh ngang các khía cạnh bị chê nhiều nhất"
            onClick={handleRowClick}
            option={rowChart(
              d.top_complaints.map((c) => ({
                label: labels.aspect(c.aspect_id),
                value: c.negative_count,
                detail: `Được nhắc tới ${number(c.mention_count)} lần`,
              })),
              'Lượt chê',
            )}
          />
        )}
      </Card>

      <Card
        className="span-6"
        title="Cần theo dõi"
        description="Chỉ gắn “Tăng đáng chú ý” khi đủ số mẫu"
        to="/alerts"
        state={alerts}
        isEmpty={(d) => d.items.length === 0}
        emptyText="Chưa có vấn đề nào đủ dữ liệu để theo dõi"
      >
        {(d) => <AlertTable items={d.items.slice(0, 6)} total={d.items.length} />}
      </Card>
    </div>
  );
}

function AlertTable({ items, total }: { items: Alert[]; total: number }) {
  const labels = useLabels();
  const navigate = useNavigate();
  return (
    <DataTable
      rows={items}
      rowKey={(r) => String(r.alert_id)}
      onRowClick={(r) =>
        navigate(reviewsLink({ category_id: r.category_id, aspect_id: r.aspect_id, sentiment: 'negative' }))
      }
      footer={total > items.length ? <Link to="/alerts">Xem tất cả {total} mục</Link> : undefined}
      columns={[
        {
          key: 'a',
          header: 'Khía cạnh',
          sortValue: (r) => labels.aspect(r.aspect_id),
          render: (r) => <span className="cell-strong">{labels.aspect(r.aspect_id)}</span>,
        },
        { key: 'c', header: 'Nhóm', sortValue: (r) => labels.category(r.category_id), render: (r) => <CategoryTag id={r.category_id} /> },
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
        { key: 'n', header: 'Số mẫu', numeric: true, sortValue: (r) => r.support_n, render: (r) => number(r.support_n) },
        { key: 'b', header: 'Lịch sử', numeric: true, sortValue: (r) => r.baseline, render: (r) => percent(r.baseline) },
        {
          key: 's',
          header: 'Trạng thái',
          sortValue: (r) => ['emerging', 'watch', 'insufficient_sample'].indexOf(r.status),
          render: (r) => <AlertBadge value={r.status} />,
        },
      ]}
    />
  );
}

function AspectTab({ matrix, category }: { matrix: ReturnType<typeof useApi<{ items: MatrixItem[] }>>; category: string }) {
  const labels = useLabels();
  const items = matrix.data?.items ?? [];
  const aspects = uniqueSorted(items.map((i) => i.aspect_id)).sort((a, b) =>
    labels.aspect(a).localeCompare(labels.aspect(b), 'vi'),
  );
  const categories = uniqueSorted(items.map((i) => i.category_id));
  const cell = (c: string, a: string) => items.find((i) => i.category_id === c && i.aspect_id === a);

  const stackedOption = useMemo(
    () =>
      barChart(
        aspects.map((a) => labels.aspect(a)),
        categories.map((c) => ({
          name: labels.category(c),
          data: aspects.map((a) => cell(c, a)?.negative_count ?? null),
          // Cùng màu với nhãn nhóm ở mọi trang
          color: categoryColor(c),
        })),
        { stacked: true },
      ),
    [matrix.data, labels],
  );

  return (
    <div className="dash-grid">
      <Card
        title="Tỷ lệ chê theo nhóm sản phẩm và khía cạnh"
        description="Tỷ lệ chê = số đánh giá chê / số đánh giá nhắc tới khía cạnh. Màu đỏ đậm hơn là tỷ lệ cao hơn; bấm ô để xem đánh giá."
        state={matrix}
        isEmpty={(d) => d.items.length === 0}
        showFreshness
      >
        {() => (
          <div className="table-wrap">
            <table className="mb-table">
              <thead>
                <tr>
                  <th>Nhóm sản phẩm</th>
                  {aspects.map((a) => (
                    <th key={a} className="num">
                      {labels.aspect(a)}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {categories.map((c) => (
                  <tr key={c}>
                    <td>
                      <strong>{labels.category(c)}</strong>
                    </td>
                    {aspects.map((a) => {
                      const item = cell(c, a);
                      if (!item) {
                        return (
                          <td key={a} className="num muted" title="Khía cạnh không áp dụng cho nhóm này">
                            —
                          </td>
                        );
                      }
                      return (
                        <td key={a} className="num">
                          <Link
                            className="heat-cell"
                            style={{ background: heatColor(item.negative_rate) ?? undefined }}
                            to={reviewsLink({ category_id: c, aspect_id: a, sentiment: 'negative' })}
                            title={`${number(item.negative_count)} lượt chê / ${number(item.mention_count)} lượt nhắc`}
                          >
                            {percent(item.negative_rate)}
                            <small>N={item.mention_count}</small>
                          </Link>
                        </td>
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>

      <Card
        title="Lượt chê theo khía cạnh"
        description={category ? `Nhóm ${labels.category(category)}` : 'Chồng theo nhóm sản phẩm'}
        state={matrix}
        isEmpty={(d) => d.items.every((i) => i.negative_count === 0)}
        emptyText="Chưa có lượt chê nào"
      >
        {() => <EChart option={stackedOption} height={320} label="Biểu đồ cột chồng số lượt chê theo khía cạnh và nhóm sản phẩm" />}
      </Card>
    </div>
  );
}

function TrendTab({
  aspectTrend,
  reviewTrend,
}: {
  aspectTrend: ReturnType<typeof useApi<AspectTrend>>;
  reviewTrend: ReturnType<typeof useApi<ReviewTrend>>;
}) {
  const labels = useLabels();
  const items = aspectTrend.data?.items ?? [];
  const windows = uniqueSorted(items.map((i) => i.window_start));
  const windowLabels = windows.map(shortDate);
  const mentioned = uniqueSorted(items.filter((i) => i.mention_count > 0).map((i) => i.aspect_id));
  const complained = uniqueSorted(items.filter((i) => i.negative_count > 0).map((i) => i.aspect_id));
  const find = (a: string, w: string) => items.find((i) => i.aspect_id === a && i.window_start === w);

  const rateOption = useMemo(
    () =>
      lineTrendChart(
        windowLabels,
        mentioned.map((a) => ({
          name: labels.aspect(a),
          points: windows.map((w) => {
            const item = find(a, w);
            return item ? { value: item.negative_rate, n: item.mention_count } : null;
          }),
        })),
        { percentAxis: true },
      ),
    [aspectTrend.data, labels],
  );

  const negativeOption = useMemo(
    () =>
      barChart(
        windowLabels,
        complained.map((a) => ({ name: labels.aspect(a), data: windows.map((w) => find(a, w)?.negative_count ?? null) })),
        { stacked: true, horizontalLabels: true },
      ),
    [aspectTrend.data, labels],
  );

  const volumeOption = useMemo(() => {
    const trend = reviewTrend.data?.items ?? [];
    return barChart(
      trend.map((i) => shortDate(i.window_start)),
      [
        { name: 'Tổng đánh giá', data: trend.map((i) => i.review_count), color: COLORS.brand },
        { name: 'Có nội dung', data: trend.map((i) => i.text_review_count), color: COLORS.accents[6] },
      ],
      { horizontalLabels: true },
    );
  }, [reviewTrend.data]);

  return (
    <div className="dash-grid">
      <Card
        title="Tỷ lệ chê theo kỳ"
        description="Mỗi đường là một khía cạnh. Điểm trống là kỳ không có đánh giá nhắc tới khía cạnh đó."
        state={aspectTrend}
        isEmpty={(d) => d.items.length === 0}
        showFreshness
        table={(d) => (
          <DataTable
            rows={d.items.filter((i) => i.mention_count > 0)}
            rowKey={(r) => `${r.window_start}-${r.aspect_id}`}
            maxHeight={320}
            columns={[
              { key: 'w', header: 'Kỳ bắt đầu', nowrap: true, render: (r) => r.window_start, sortValue: (r) => r.window_start },
              { key: 'a', header: 'Khía cạnh', render: (r) => labels.aspect(r.aspect_id), sortValue: (r) => labels.aspect(r.aspect_id) },
              { key: 'm', header: 'Lượt nhắc', numeric: true, render: (r) => number(r.mention_count), sortValue: (r) => r.mention_count },
              { key: 'n', header: 'Lượt chê', numeric: true, render: (r) => number(r.negative_count), sortValue: (r) => r.negative_count },
              { key: 'r', header: 'Tỷ lệ chê', numeric: true, render: (r) => percent(r.negative_rate), sortValue: (r) => r.negative_rate },
            ]}
          />
        )}
      >
        {() => <EChart option={rateOption} height={320} label="Biểu đồ đường tỷ lệ chê theo kỳ của từng khía cạnh" />}
      </Card>

      <Card
        className="span-6"
        title="Lượt chê theo kỳ"
        description="Chồng theo khía cạnh"
        state={aspectTrend}
        isEmpty={(d) => d.items.every((i) => i.negative_count === 0)}
        emptyText="Chưa có lượt chê nào"
      >
        {() => <EChart option={negativeOption} height={280} label="Biểu đồ cột chồng số lượt chê theo kỳ" />}
      </Card>

      <Card
        className="span-6"
        title="Số đánh giá theo kỳ"
        description="Theo ngày khách đăng đánh giá"
        state={reviewTrend}
        isEmpty={(d) => d.items.length === 0}
      >
        {() => <EChart option={volumeOption} height={280} label="Biểu đồ cột số đánh giá theo kỳ" />}
      </Card>
    </div>
  );
}
