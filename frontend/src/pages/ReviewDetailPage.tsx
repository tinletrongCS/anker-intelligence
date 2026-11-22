import { Link, useParams } from 'react-router-dom';

import type { ReviewDetail } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { EvidenceText, Stars, StatusBadge } from '../components/Badges';
import { DataTable } from '../components/DataTable';
import { Icon } from '../components/Icon';
import { DemoBanner, usePageTitle } from '../components/Page';
import { ErrorState, LoadingState } from '../components/States';
import { date, sentiment } from '../lib/format.mjs';
import { useLabels } from '../lib/labels';

/** Trang chi tiết một bản ghi, bố cục "object detail" của Metabase: tên trường bên trái, giá trị bên phải. */
export function ReviewDetailPage() {
  const { reviewUid = '' } = useParams();
  const labels = useLabels();
  const review = useApi<ReviewDetail>(`/reviews/${encodeURIComponent(reviewUid)}`);
  usePageTitle(`Đánh giá ${reviewUid}`);
  useBreadcrumbs([{ label: 'Đánh giá khách hàng', to: '/reviews' }, { label: reviewUid }]);

  const r = review.data;
  return (
    <div className="page">
      <p style={{ margin: '0 0 12px' }}>
        <Link to="/reviews">
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
            <Icon name="chevronLeft" /> Danh sách đánh giá
          </span>
        </Link>
      </p>
      <DemoBanner meta={review.meta} />
      <article className="object-detail">
        {review.error ? (
          <ErrorState error={review.error} onRetry={review.reload} />
        ) : !r ? (
          <LoadingState />
        ) : (
          <>
            <header className="object-detail-header">
              <div className="page-title-icon">
                <Icon name="comment" />
              </div>
              <h2>Đánh giá {r.review_uid}</h2>
              <StatusBadge value={r.absa_status} />
            </header>
            <dl style={{ margin: 0 }}>
              <div className="object-row">
                <dt>Sản phẩm</dt>
                <dd>
                  <Link className="cell-link" to={`/products/${r.product_uid}`}>
                    {r.product_name}
                  </Link>{' '}
                  <span className="muted">· {labels.category(r.category_id)}</span>
                </dd>
              </div>
              <div className="object-row">
                <dt>Số sao</dt>
                <dd>
                  <Stars value={r.rating} />
                </dd>
              </div>
              <div className="object-row">
                <dt>Nội dung</dt>
                <dd>
                  <p className="quote">
                    <EvidenceText text={r.text} predictions={r.predictions} />
                  </p>
                </dd>
              </div>
              <div className="object-row">
                <dt>Ngày khách đăng</dt>
                <dd>{r.review_created_at ? date(r.review_created_at) : '—'}</dd>
              </div>
              <div className="object-row">
                <dt>Thu thập lúc</dt>
                <dd>{date(r.fetched_at)}</dd>
              </div>
              <div className="object-row">
                <dt>AI phân tích lúc</dt>
                <dd>{r.predicted_at ? date(r.predicted_at) : <span className="muted">Chưa phân tích</span>}</dd>
              </div>
              {r.absa_error && (
                <div className="object-row">
                  <dt>Lỗi AI</dt>
                  <dd className="error-text">{r.absa_error}</dd>
                </div>
              )}
              <div className="object-row">
                <dt>Nhãn AI</dt>
                <dd>
                  {r.absa_status !== 'ok' ? (
                    <span className="muted">Chưa có nhãn AI. Đánh giá này không được tính là trung lập.</span>
                  ) : r.predictions.length === 0 ? (
                    <span className="muted">Không nhắc tới khía cạnh nào.</span>
                  ) : (
                    <DataTable
                      rows={r.predictions}
                      rowKey={(p) => p.aspect_id}
                      footer={`${r.predictions.length} khía cạnh`}
                      columns={[
                        { key: 'a', header: 'Khía cạnh', render: (p) => labels.aspect(p.aspect_id) },
                        {
                          key: 's',
                          header: 'Cảm xúc',
                          render: (p) => <span className={`badge ${p.sentiment}`}>{sentiment(p.sentiment)}</span>,
                        },
                        { key: 'e', header: 'Bằng chứng', render: (p) => p.evidence_text ?? '—' },
                        {
                          key: 'g',
                          header: 'Có trong đánh giá',
                          render: (p) => (p.evidence_grounded ? 'Có' : <span className="muted">Không</span>),
                        },
                      ]}
                    />
                  )}
                </dd>
              </div>
            </dl>
          </>
        )}
      </article>
    </div>
  );
}
