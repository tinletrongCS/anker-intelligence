import { Link, useParams } from 'react-router-dom';

import type { ReviewDetail } from '../api/types';
import { useApi } from '../api/useApi';
import { useBreadcrumbs } from '../components/AppShell';
import { StatusBadge } from '../components/Badges';
import { Icon } from '../components/Icon';
import { DemoBanner, usePageTitle } from '../components/Page';
import { ReviewFields } from '../components/ReviewDetail';
import { ErrorState, LoadingState } from '../components/States';

/** Trang riêng của một đánh giá (link chia sẻ được). Trong danh sách, bấm vào dòng sẽ mở modal với cùng nội dung. */
export function ReviewDetailPage() {
  const { reviewUid = '' } = useParams();
  const review = useApi<ReviewDetail>(`/reviews/${encodeURIComponent(reviewUid)}`);
  usePageTitle(`Đánh giá ${reviewUid}`);
  useBreadcrumbs([{ label: 'Đánh giá khách hàng', to: '/reviews' }, { label: reviewUid }]);

  const r = review.data;
  return (
    <div className="page">
      <p className="back-link">
        <Link to="/reviews">
          <Icon name="chevronLeft" /> Danh sách đánh giá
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
            <ReviewFields review={r} />
          </>
        )}
      </article>
    </div>
  );
}
