import { Link } from 'react-router-dom';

import type { Overview } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { ScalarCard } from '../components/Card';
import { Icon, LogoMark, type IconName } from '../components/Icon';
import { DemoBanner, usePageTitle } from '../components/Page';
import { ErrorState } from '../components/States';
import { number, percent } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';

const ENTRIES: { to: string; icon: IconName; title: string; description: string }[] = [
  { to: '/dashboard', icon: 'dashboard', title: 'Tổng quan đánh giá', description: 'Dashboard KPI, khía cạnh và xu hướng' },
  { to: '/dashboard?tab=khia-canh', icon: 'dashboard', title: 'Khía cạnh theo nhóm sản phẩm', description: 'Bảng tỷ lệ chê nhóm × khía cạnh' },
  { to: '/products', icon: 'table', title: 'Sản phẩm', description: 'Danh sách sản phẩm và độ phủ AI' },
  { to: '/reviews', icon: 'comment', title: 'Đánh giá khách hàng', description: 'Tìm đánh giá kèm bằng chứng của nhãn AI' },
  { to: '/alerts', icon: 'bell', title: 'Việc cần làm', description: 'Kiểm tra gấp, cần xử lý và theo dõi phản hồi khách hàng' },
  { to: '/data', icon: 'database', title: 'Danh mục & tình trạng dữ liệu', description: 'Taxonomy, mốc cập nhật, phiên bản AI' },
];

export function HomePage() {
  usePageTitle('Trang chủ');
  useBreadcrumbs([]);
  const labels = useLabels();
  const overview = useApi<Overview>('/overview');
  const data = overview.data;
  const top = data?.top_complaints[0];

  return (
    <div className="page">
      <div className="home-greeting">
        <LogoMark />
        <h1>Chào mừng quay lại</h1>
      </div>
      <DemoBanner meta={overview.meta} />

      <h2 className="section-title">Bắt đầu từ đây</h2>
      <div className="entity-grid">
        {ENTRIES.map((entry) => (
          <Link key={entry.title} to={entry.to} className="entity-card">
            <span className="entity-icon">
              <Icon name={entry.icon} />
            </span>
            <div>
              <strong>{entry.title}</strong>
              <span className="entity-description">{entry.description}</span>
            </div>
          </Link>
        ))}
      </div>

      <h2 className="section-title">Số liệu chính</h2>
      {overview.error ? (
        <section className="card">
          <ErrorState error={overview.error} onRetry={overview.reload} />
        </section>
      ) : (
        <div className="dash-grid">
          <ScalarCard title="Tổng đánh giá" value={number(data?.review_count)} loading={overview.loading} />
          <ScalarCard
            title="Độ phủ AI"
            value={percent(data?.predicted_coverage)}
            caption={`N=${number(data?.text_review_count)}`}
            loading={overview.loading}
          />
          <ScalarCard title="Đang chờ AI" value={number(data?.pending_count)} loading={overview.loading} />
          <ScalarCard
            title="Bị chê nhiều nhất"
            value={<span style={{ fontSize: 22 }}>{top ? labels.aspect(top.aspect_id) : '—'}</span>}
            caption={top ? `${number(top.negative_count)} lượt chê / ${number(top.mention_count)} lượt nhắc` : undefined}
            loading={overview.loading}
          />
        </div>
      )}
    </div>
  );
}
